/*!
 * Extended mathematical functions: `log(x)` / `log(base, x)`, `even`, `signbit`,
 * `factorial`, `binom`, `gcd`, `lcm`, `div0`, `safe_divide`, `clamp`, and
 * `width_bucket`.
 */

use std::cmp::Ordering;

use coordinator_types::{
    ArgType, CastMode, Caster, Collation, DataType, Error, ErrorCode, FunctionDefaults, NullOrder,
    Result, SupertypeMode, Value, compare_values, least_supertype, u128_from_limbs,
};

use crate::builtin::{Body, Call, body};
use crate::signature::{check_args, is_native_integer, is_native_number, is_numeric};

use super::{as_f64, float_caster};

/** Precomputed exact factorials `0!..=33!` (the largest factorials that fit `Int128`). */
const FACTORIALS: [i128; 34] = {
    let mut table = [1i128; 34];
    let mut i = 1usize;
    while i < 34 {
        table[i] = table[i - 1] * (i as i128);
        i += 1;
    }
    table
};

/**
 * `log(x)` (base-10 logarithm) or `log(base, x)` (logarithm of `x` in base `base`).
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not a number.
 */
pub(crate) fn log(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if args.len() == 1 {
        check_args(&call.name, args, |_, t| is_numeric(t))?;
        let to_float = float_caster(&args[0])?;
        return Ok((
            body(move |v| {
                Ok(Value::Float64(
                    as_f64(&to_float.cast(v[0].clone())?).log10(),
                ))
            }),
            DataType::Float64,
        ));
    }
    check_args(&call.name, args, |_, t| {
        is_native_number(t) || t.is_decimal() || *t == DataType::BFloat16
    })?;
    let base_cast = float_caster(&args[0])?;
    let x_cast = float_caster(&args[1])?;
    Ok((
        body(move |v| {
            let base = as_f64(&base_cast.cast(v[0].clone())?);
            let x = as_f64(&x_cast.cast(v[1].clone())?);
            Ok(Value::Float64(x.ln() / base.ln()))
        }),
        DataType::Float64,
    ))
}

/** Round `x` away from zero to the nearest even integer, preserving sign and special floats. */
pub(crate) fn even_f64(x: f64) -> f64 {
    if !x.is_finite() || x == 0.0 {
        return x;
    }
    ((x.abs() / 2.0).ceil() * 2.0).copysign(x)
}

/** Defaults for `signbit`: fixed `UInt8` result. */
pub(crate) fn uint8_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::UInt8)
}

/**
 * `signbit(x)`: returns `UInt8` `1` if the IEEE 754 sign bit of `x` is set (including `-0.0`
 * and `-inf`), else `0`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not a number.
 */
pub(crate) fn signbit(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_numeric(t))?;
    let to_float = float_caster(&args[0])?;
    Ok((
        body(move |v| {
            let x = as_f64(&to_float.cast(v[0].clone())?);
            Ok(Value::UInt64(u64::from(x.is_sign_negative())))
        }),
        DataType::UInt8,
    ))
}

/**
 * `factorial(n)`: exact `Int128` factorial for integer `n` in `0..=33`.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when `n` is not a native integer.
 * * `ARGUMENT_OUT_OF_BOUND` when `n < 0` or `n > 33`.
 */
pub(crate) fn factorial(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_native_integer(t))?;
    Ok((
        body(|v| {
            let n = match &v[0] {
                Value::UInt64(n) if *n <= 33 => *n as usize,
                Value::Int64(n) if (0..=33).contains(n) => *n as usize,
                _ => {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "factorial argument must be between 0 and 33",
                    ));
                }
            };
            Ok(Value::from_i128(FACTORIALS[n]))
        }),
        DataType::Int128,
    ))
}

/**
 * `binom(n, k)` / `combination(n, k)`: binomial coefficient `C(n, k)` as `Int64`.
 *
 * Returns `0` when `k < 0` or `k > n` (for `n >= 0`).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when either argument is not a native integer.
 * * `ARGUMENT_OUT_OF_BOUND` when `n < 0` or the result overflows `Int64`.
 */
pub(crate) fn binom(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_native_integer(t))?;
    Ok((
        body(|v| {
            let n = match &v[0] {
                Value::UInt64(x) => u128::from(*x),
                Value::Int64(x) if *x >= 0 => *x as u128,
                _ => {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "binom requires a non-negative n",
                    ));
                }
            };
            let k = match &v[1] {
                Value::UInt64(x) => u128::from(*x),
                Value::Int64(x) if *x >= 0 => *x as u128,
                Value::Int64(_) => return Ok(Value::Int64(0)),
                _ => return Ok(Value::Int64(0)),
            };
            if k > n {
                return Ok(Value::Int64(0));
            }
            let k = k.min(n - k);
            let mut acc: u128 = 1;
            for i in 1..=k {
                let num = n - k + i;
                let g = gcd_u128(num, i);
                let a = num / g;
                let b = i / g;
                acc = (acc / b).checked_mul(a).ok_or_else(|| {
                    Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "binom result overflows Int64",
                    )
                })?;
                if acc > i64::MAX as u128 {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "binom result overflows Int64",
                    ));
                }
            }
            Ok(Value::Int64(acc as i64))
        }),
        DataType::Int64,
    ))
}

/** Euclidean GCD over `u128`. */
fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/** Whether `t` is an integer type accepted by `gcd` and `lcm` (up to 128-bit). */
fn is_gcd_integer(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
    )
}

/** Absolute magnitude of a `Value` of a `gcd`/`lcm`-eligible integer type. */
fn int_abs_u128(v: &Value) -> u128 {
    match v {
        Value::UInt64(n) => u128::from(*n),
        Value::Int64(n) => u128::from(n.unsigned_abs()),
        Value::UInt128(limbs) => u128_from_limbs(*limbs),
        Value::Int128(limbs) => (u128_from_limbs(*limbs) as i128).unsigned_abs(),
        _ => 0,
    }
}

/** Result integer type for `gcd`/`lcm` over two integer operand types. */
fn gcd_result_type(a: &DataType, b: &DataType) -> DataType {
    let signed = |t: &DataType| {
        matches!(
            t,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Int128
        )
    };
    let wide = |t: &DataType| matches!(t, DataType::Int128 | DataType::UInt128);
    if wide(a) || wide(b) {
        if signed(a) || signed(b) {
            DataType::Int128
        } else {
            DataType::UInt128
        }
    } else if !signed(a) && !signed(b) {
        DataType::UInt64
    } else if matches!(a, DataType::UInt64) || matches!(b, DataType::UInt64) {
        DataType::Int128
    } else {
        DataType::Int64
    }
}

/** Pack a non-negative `u128` into `ty`, returning `ARGUMENT_OUT_OF_BOUND` on overflow. */
fn pack_non_negative(name: &str, ty: &DataType, value: u128) -> Result<Value> {
    let overflow = || {
        Error::new(
            ErrorCode::ArgumentOutOfBound,
            format!("{name} result overflows {ty}"),
        )
    };
    match ty {
        DataType::Int64 => i64::try_from(value)
            .map(Value::Int64)
            .map_err(|_| overflow()),
        DataType::UInt64 => u64::try_from(value)
            .map(Value::UInt64)
            .map_err(|_| overflow()),
        DataType::Int128 => i128::try_from(value)
            .map(Value::from_i128)
            .map_err(|_| overflow()),
        DataType::UInt128 => Ok(Value::from_u128(value)),
        _ => unreachable!("gcd_result_type only returns 64- or 128-bit integers"),
    }
}

/**
 * `gcd(a, b)` and `lcm(a, b)`: greatest common divisor and least common multiple of two
 * integers (up to 128-bit).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when either argument is not an integer up to 128 bits.
 * * `ARGUMENT_OUT_OF_BOUND` when the result overflows the return type.
 */
pub(crate) fn gcd_lcm(is_lcm: bool, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_gcd_integer(t))?;
    let result = gcd_result_type(&args[0], &args[1]);
    let ty = result.clone();
    let name = call.name.clone();
    Ok((
        body(move |v| {
            let a = int_abs_u128(&v[0]);
            let b = int_abs_u128(&v[1]);
            let out = if is_lcm {
                if a == 0 || b == 0 {
                    0
                } else {
                    let g = gcd_u128(a, b);
                    (a / g).checked_mul(b).ok_or_else(|| {
                        Error::new(
                            ErrorCode::ArgumentOutOfBound,
                            format!("{name} result overflows {ty}"),
                        )
                    })?
                }
            } else {
                gcd_u128(a, b)
            };
            pack_non_negative(&name, &ty, out)
        }),
        result,
    ))
}

/**
 * `safe_divide(x, y)`: returns `x / y` as `Nullable(Float64)`, or `NULL` when `y == 0`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for non-numeric arguments.
 */
pub(crate) fn safe_divide(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_numeric(t))?;
    let a = float_caster(&args[0])?;
    let b = float_caster(&args[1])?;
    Ok((
        body(move |v| {
            let x = as_f64(&a.cast(v[0].clone())?);
            let y = as_f64(&b.cast(v[1].clone())?);
            if y == 0.0 {
                Ok(Value::Null)
            } else {
                Ok(Value::Float64(x / y))
            }
        }),
        DataType::Float64.make_nullable(),
    ))
}

/**
 * `clamp(x, min_val, max_val)`: constrains `x` to `[min_val, max_val]` in the common
 * numeric supertype of the three arguments.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when any argument is not numeric.
 * * `ARGUMENT_OUT_OF_BOUND` when `min_val > max_val` (or either bound is `NaN`).
 */
pub(crate) fn clamp(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_numeric(t))?;
    let result = least_supertype(args, SupertypeMode::Strict)?;
    let cx = Caster::new(&args[0], &result, CastMode::Cast)?;
    let clo = Caster::new(&args[1], &result, CastMode::Cast)?;
    let chi = Caster::new(&args[2], &result, CastMode::Cast)?;
    let ty = result.clone();
    Ok((
        body(move |v| {
            let x = cx.cast(v[0].clone())?;
            let lo = clo.cast(v[1].clone())?;
            let hi = chi.cast(v[2].clone())?;
            if let (Value::Float64(xf), Value::Float64(lof), Value::Float64(hif)) = (&x, &lo, &hi) {
                if lof.is_nan() || hif.is_nan() || lof > hif {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "clamp requires min <= max",
                    ));
                }
                if xf.is_nan() {
                    return Ok(Value::Float64(f64::NAN));
                }
                return Ok(Value::Float64(xf.clamp(*lof, *hif)));
            }
            if compare_values(&ty, &lo, &hi, NullOrder::Greatest, Collation::Binary)
                == Ordering::Greater
            {
                return Err(Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "clamp requires min <= max",
                ));
            }
            if compare_values(&ty, &x, &lo, NullOrder::Greatest, Collation::Binary)
                == Ordering::Less
            {
                Ok(lo)
            } else if compare_values(&ty, &x, &hi, NullOrder::Greatest, Collation::Binary)
                == Ordering::Greater
            {
                Ok(hi)
            } else {
                Ok(x)
            }
        }),
        result,
    ))
}

/**
 * `width_bucket(x, min_val, max_val, count)`: assigns `x` to an equi-width histogram
 * bucket in `0..=count+1` (supporting both ascending `min_val < max_val` and descending
 * `min_val > max_val` bounds per the SQL standard).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` when `x`, `min_val`, or `max_val` is not numeric, or
 *   `count` is not a native integer.
 * * `ARGUMENT_OUT_OF_BOUND` when `count <= 0`, `min_val == max_val`, or either bound is
 *   non-finite.
 */
pub(crate) fn width_bucket(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i < 3 {
            is_numeric(t)
        } else {
            is_native_integer(t)
        }
    })?;
    let cx = float_caster(&args[0])?;
    let cmin = float_caster(&args[1])?;
    let cmax = float_caster(&args[2])?;
    Ok((
        body(move |v| {
            let x = as_f64(&cx.cast(v[0].clone())?);
            let min_val = as_f64(&cmin.cast(v[1].clone())?);
            let max_val = as_f64(&cmax.cast(v[2].clone())?);
            let count = match &v[3] {
                Value::UInt64(n) if *n > 0 && *n < i64::MAX as u64 => *n as i64,
                Value::Int64(n) if *n > 0 && *n < i64::MAX => *n,
                _ => {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "width_bucket count must be a positive integer",
                    ));
                }
            };
            if !min_val.is_finite() || !max_val.is_finite() || min_val == max_val {
                return Err(Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    "width_bucket bounds must be finite and distinct",
                ));
            }
            if x.is_nan() {
                return Ok(Value::Int64(count + 1));
            }
            let bucket = if min_val < max_val {
                if x < min_val {
                    0
                } else if x >= max_val {
                    count + 1
                } else {
                    let span = max_val - min_val;
                    let frac = if span.is_finite() {
                        (x - min_val) / span
                    } else {
                        (x * 0.5 - min_val * 0.5) / (max_val * 0.5 - min_val * 0.5)
                    };
                    ((frac * (count as f64)).floor() as i64)
                        .saturating_add(1)
                        .clamp(1, count)
                }
            } else if x > min_val {
                0
            } else if x <= max_val {
                count + 1
            } else {
                let span = min_val - max_val;
                let frac = if span.is_finite() {
                    (min_val - x) / span
                } else {
                    (min_val * 0.5 - x * 0.5) / (min_val * 0.5 - max_val * 0.5)
                };
                ((frac * (count as f64)).floor() as i64)
                    .saturating_add(1)
                    .clamp(1, count)
            };
            Ok(Value::Int64(bucket))
        }),
        DataType::Int64,
    ))
}
