/*!
 * The scalar `max(X, Y, ...)` and `min(X, Y, ...)` of two or more arguments,
 * `greatest` and `least`; their result type is
 * [`extremum_result_type`].
 *
 * - Two numbers that are not `Nullable` are converted to the result type and compared
 *   there with `>` (`<` for `min`): a NaN on the left loses and on the right wins, so
 *   `max(nan, 1)` is 1 and `max(1, nan)` is NaN. `UInt64` with `Int64` compares the two
 *   values exactly before converting the one it picks.
 * - Other arguments are converted to the result type and compared by its order, the
 *   first of equal values winning: NULL and NaN lose to every other value (NULL
 *   arguments are ignored, and the result is NULL only when every argument is), and
 *   strings compare under the call's collation.
 *
 * An argument is converted as `CAST` converts it, except a 128- or 256-bit integer into
 * a `Decimal`, which `CAST` refuses and these functions do as the engine's
 * `convertToDecimal`: the integer cut to the decimal's native width, wrapping, then
 * multiplied by `10^scale` (`DECIMAL_OVERFLOW` past the width), so
 * `max(to_uint128(21474837), to_decimal32(1.5, 2))` overflows and `max(2^100, 1.5)` is 1.5
 * (2^100 cut to 32 bits is 0).
 */

use std::cmp::Ordering;

use coordinator_types::{
    ArgType, CastMode, Caster, Collation, DataType, DecimalWidth, FunctionDefaults, I256,
    NullOrder, Result, U256, Value, compare_values, decimal_from_integer, extremum_result_type,
    u128_from_limbs,
};

use crate::builtin::{Body, Call, body};

/** The defaults of `max` and `min`: they see NULL arguments, `Variant`, and `Dynamic` themselves. */
pub(crate) fn defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults {
        nulls: false,
        nothing: true,
        low_cardinality: true,
        dynamic: None,
    }
}

/**
 * The body of `max(args)` (`min(args)` when `greatest` is false) and its result type.
 *
 * # Errors
 *
 * The errors of [`extremum_result_type`], and `CANNOT_CONVERT_TYPE` (or another
 * conversion error) for an argument the result type cannot be reached from.
 */
pub(crate) fn build(greatest: bool, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let arg_types: Vec<ArgType<'_>> = args.iter().map(ArgType::column).collect();
    let result = extremum_result_type(greatest, &arg_types)?;
    let casters: Vec<Option<Conversion>> = args
        .iter()
        .map(|t| {
            if t.is_only_null() {
                Ok(None)
            } else {
                Conversion::new(t, &result).map(Some)
            }
        })
        .collect::<Result<_>>()?;
    let numbers = matches!(args, [a, b] if is_number(a) && is_number(b));
    let body = if numbers {
        two_numbers(greatest, args, casters, result.clone())
    } else {
        generic(greatest, casters, result.clone(), call.collation)
    };
    Ok((body, result))
}

/** How an argument becomes a value of the result type. */
enum Conversion {
    /** As `CAST` converts it. */
    Cast(Caster),
    /**
     * A 128- or 256-bit integer (`signed` or not) into a `Decimal` of `width` and
     * `scale`: cut to the width, then scaled.
     */
    WideToDecimal {
        signed: bool,
        width: DecimalWidth,
        scale: u8,
    },
}

impl Conversion {
    /**
     * The conversion from `from` to `to`.
     *
     * # Errors
     *
     * `CANNOT_CONVERT_TYPE` (or another conversion error) when `CAST` cannot convert
     * `from` to `to`.
     */
    fn new(from: &DataType, to: &DataType) -> Result<Conversion> {
        match (from, to) {
            (
                DataType::UInt128 | DataType::UInt256 | DataType::Int128 | DataType::Int256,
                DataType::Decimal { precision, scale },
            ) => {
                let signed = matches!(from, DataType::Int128 | DataType::Int256);
                Ok(Conversion::WideToDecimal {
                    signed,
                    width: DecimalWidth::of_precision(*precision),
                    scale: *scale,
                })
            }
            _ => Caster::new(from, to, CastMode::Cast).map(Conversion::Cast),
        }
    }

    /**
     * `v` as a value of the result type.
     *
     * # Errors
     *
     * The error of the conversion: `DECIMAL_OVERFLOW` for a scaled integer past the
     * decimal's width, the cast's error otherwise.
     */
    fn cast(&self, v: Value) -> Result<Value> {
        let (signed, width, scale) = match self {
            Conversion::Cast(caster) => return caster.cast(v),
            Conversion::WideToDecimal {
                signed,
                width,
                scale,
            } => (*signed, *width, *scale),
        };
        let n = if signed {
            v.as_i256()
        } else {
            v.as_u256().map(U256::as_i256)
        }
        .unwrap_or_default();
        // Interpret the low bits as a signed native integer.
        let cut = match width {
            DecimalWidth::W32 => I256::from_i64(i64::from(n.0[0] as u32 as i32)),
            DecimalWidth::W64 => I256::from_i64(n.0[0] as i64),
            DecimalWidth::W128 => I256::from_i128(u128_from_limbs([n.0[0], n.0[1]]) as i128),
            DecimalWidth::W256 => n,
        };
        let scaled = decimal_from_integer(cut, width, scale)?;
        Ok(match width {
            DecimalWidth::W32 | DecimalWidth::W64 => {
                Value::Int64(scaled.to_i64().unwrap_or_default())
            }
            DecimalWidth::W128 => {
                Value::from_i128(u128_from_limbs([scaled.0[0], scaled.0[1]]) as i128)
            }
            DecimalWidth::W256 => Value::Int256(Box::new(scaled)),
        })
    }
}

/** True for the types of the two-number rule: integers, floats, `Bool`, and `Decimal`. */
fn is_number(t: &DataType) -> bool {
    t.is_number() || t.is_decimal() || *t == DataType::Bool
}

/**
 * Two numbers, the engine's `GreatestBaseImpl`/`LeastBaseImpl`: both converted, then
 * `a > b ? a : b`; for `UInt64` with `Int64` (`GreatestSpecialImpl`), the exact
 * comparison of the values as they are.
 */
fn two_numbers(
    greatest: bool,
    args: &[DataType],
    casters: Vec<Option<Conversion>>,
    result: DataType,
) -> Body {
    let [Some(a), Some(b)] = <[Option<Conversion>; 2]>::try_from(casters)
        .unwrap_or_else(|_| unreachable!("two numbers"))
    else {
        unreachable!("a number is never NULL")
    };
    let exact = matches!(
        (&args[0], &args[1]),
        (DataType::UInt64, DataType::Int64) | (DataType::Int64, DataType::UInt64)
    );
    let want = if greatest {
        Ordering::Greater
    } else {
        Ordering::Less
    };
    body(move |values| {
        let first_wins = if exact {
            wide(&values[0]).cmp(&wide(&values[1])) == want
        } else {
            let (x, y) = (a.cast(values[0].clone())?, b.cast(values[1].clone())?);
            match (&x, &y) {
                // C++'s `>` and `<`: false when either side is NaN, so the right side
                // wins then, and -0 equals 0.
                (Value::Float64(x), Value::Float64(y)) => {
                    if greatest {
                        x > y
                    } else {
                        x < y
                    }
                }
                _ => {
                    compare_values(&result, &x, &y, NullOrder::Greatest, Collation::Binary) == want
                }
            }
        };
        if first_wins {
            a.cast(values[0].clone())
        } else {
            b.cast(values[1].clone())
        }
    })
}

/** A `UInt64` or `Int64` value as an `i128`, for the exact comparison. */
fn wide(v: &Value) -> i128 {
    match v {
        Value::UInt64(n) => (*n).into(),
        Value::Int64(n) => (*n).into(),
        _ => 0,
    }
}

/**
 * Any arguments: each converted to the
 * result type (a NULL argument is left out), then the first best value by the type's
 * order, NULL and NaN losing.
 */
fn generic(
    greatest: bool,
    casters: Vec<Option<Conversion>>,
    result: DataType,
    collation: Collation,
) -> Body {
    // `max` lets NULL and NaN sort below every value, `min` above it, so neither wins.
    let nulls = if greatest {
        NullOrder::Least
    } else {
        NullOrder::Greatest
    };
    let want = if greatest {
        Ordering::Greater
    } else {
        Ordering::Less
    };
    body(move |values| {
        let mut best: Option<Value> = None;
        for (v, caster) in values.iter().zip(&casters) {
            let Some(caster) = caster else { continue };
            let v = caster.cast(v.clone())?;
            match &best {
                Some(b) if compare_values(&result, &v, b, nulls, collation) != want => {}
                _ => best = Some(v),
            }
        }
        Ok(best.unwrap_or(Value::Null))
    })
}
