/*!
 * The result type of `greatest` and `least` ([`extremum_result_type`]), which are this
 * engine's scalar `max` and `min` of two or more arguments.
 *
 * The argument shapes select two result-type rules:
 *
 * - Two numbers (integers, floats, `Bool`, `Decimal`; not `Nullable`) take the type
 *   `if` would give two number branches: the smallest number type both fit in
 *   (`greatest(UInt8, Int8)` is `Int16`, `greatest(UInt32, Float32)` is `Float64`). A
 *   `Decimal` with an integer stays that `Decimal`, two `Decimal`s take the wider width
 *   at its full precision with the larger scale, and a `Decimal` with a float is
 *   `Float64`. `UInt64` with `Int64` is `UInt64` for `greatest` and `Int64` for `least`,
 *   the one pair whose extremum always fits one side. A pair no number type holds
 *   (`UInt64` with `Float32`, `UInt256` with `Int8`) is illegal.
 * - Any other arguments (more than two, `Nullable` ones, strings, dates, arrays, ...)
 *   take their least supertype without the `Variant` fallback.
 *
 * The rule sees `Nullable` and NULL arguments itself (a NULL argument makes the result
 * `Nullable`, not NULL), and `Variant` and `Dynamic` ones (`Dynamic` makes the result
 * `Dynamic`, a `Variant` has no supertype with other types); `LowCardinality` and
 * `Nothing` follow the default rules.
 */

use super::function::{ArgType, FunctionDefaults};
use super::result_type::construct;
use super::supertype::{SupertypeMode, least_supertype};
use super::{DataType, DecimalWidth};
use crate::{Error, ErrorCode, Result};

/** The wrapper defaults of `greatest` and `least`; see the module documentation. */
const DEFAULTS: FunctionDefaults = FunctionDefaults {
    nulls: false,
    nothing: true,
    low_cardinality: true,
    dynamic: None,
};

/**
 * The type of `greatest(args)` (`least(args)` when `greatest` is false).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - two numbers no number type holds both of, e.g.
 *   `UInt64` and `Float32`.
 * * `NO_COMMON_TYPE` - other arguments without a least supertype, e.g. `UInt8` and
 *   `String`, or `Nullable(UInt64)` and `Nullable(Int64)`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{extremum_result_type, ArgType, DataType, ErrorCode};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let of = |greatest: bool, a: &str, b: &str| {
 *     let (a, b) = (t(a), t(b));
 *     extremum_result_type(greatest, &[ArgType::column(&a), ArgType::column(&b)])
 * };
 * assert_eq!(of(true, "UInt8", "Int8").unwrap().to_string(), "Int16");
 * assert_eq!(of(true, "UInt64", "Int64").unwrap().to_string(), "UInt64");
 * assert_eq!(of(false, "UInt64", "Int64").unwrap().to_string(), "Int64");
 * assert_eq!(of(true, "Int32", "Decimal(9, 2)").unwrap().to_string(), "Decimal(9, 2)");
 * assert_eq!(of(true, "Nullable(Int32)", "Decimal(9, 2)").unwrap().to_string(), "Nullable(Decimal(18, 2))");
 * assert_eq!(of(true, "UInt64", "Float32").unwrap_err().error_code(), ErrorCode::IllegalTypeOfArgument);
 * assert_eq!(of(true, "UInt8", "String").unwrap_err().error_code(), ErrorCode::NoCommonType);
 * ```
 */
pub fn extremum_result_type(greatest: bool, args: &[ArgType<'_>]) -> Result<DataType> {
    let name = if greatest { "greatest" } else { "least" };
    DEFAULTS.resolve(name, args, &|types| match types {
        [a, b] if is_number(a) && is_number(b) => two_numbers(greatest, a, b).ok_or_else(|| {
            Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("Illegal types of arguments ({a}, {b}) of function {name}: no number type holds both"),
            )
        }),
        _ => least_supertype(types, SupertypeMode::Strict),
    })
}

/** True for the types of the two-number rule: integers, floats, `Bool`, and `Decimal`. */
fn is_number(t: &DataType) -> bool {
    t.is_number() || t.is_decimal() || *t == DataType::Bool
}

/** The two-number rule of the module documentation; `None` when no number type holds both. */
fn two_numbers(greatest: bool, a: &DataType, b: &DataType) -> Option<DataType> {
    match (a, b) {
        (
            DataType::Decimal {
                precision: pa,
                scale: sa,
            },
            DataType::Decimal {
                precision: pb,
                scale: sb,
            },
        ) => {
            let width = DecimalWidth::of_precision(*pa).max(DecimalWidth::of_precision(*pb));
            return Some(DataType::Decimal {
                precision: width.max_precision(),
                scale: (*sa).max(*sb),
            });
        }
        (decimal @ DataType::Decimal { .. }, other)
        | (other, decimal @ DataType::Decimal { .. }) => {
            return Some(if other.is_float() {
                DataType::Float64
            } else {
                decimal.clone()
            });
        }
        (DataType::UInt64, DataType::Int64) | (DataType::Int64, DataType::UInt64) => {
            return Some(if greatest {
                DataType::UInt64
            } else {
                DataType::Int64
            });
        }
        _ => {}
    }
    if_number_type(a, b)
}

/**
 * The common conditional result type for two integers or floats (`Bool` as
 * `UInt8`): signed when either is (floats count as signed), a float when either is, and
 * twice the larger size when an integer is at least as large as the float or an unsigned
 * integer at least as large as the signed one, else the larger size.
 */
fn if_number_type(a: &DataType, b: &DataType) -> Option<DataType> {
    let (sa, sb) = (a.number_size()?, b.number_size()?);
    let signed = |t: &DataType| !t.is_unsigned_integer() && *t != DataType::Bool;
    let size_if = |keep: bool, size: u8| if keep { size } else { 0 };
    let has_float = a.is_float() || b.is_float();
    let has_integer = !a.is_float() || !b.is_float();
    let has_signed = signed(a) || signed(b);
    let has_unsigned = !signed(a) || !signed(b);
    let max_unsigned = size_if(!signed(a), sa).max(size_if(!signed(b), sb));
    let max_signed = size_if(signed(a), sa).max(size_if(signed(b), sb));
    let max_integer = size_if(!a.is_float(), sa).max(size_if(!b.is_float(), sb));
    let max_float = size_if(a.is_float(), sa).max(size_if(b.is_float(), sb));
    let larger = sa.max(sb);
    let size = if (has_float && has_integer && max_integer >= max_float)
        || (has_signed && has_unsigned && max_unsigned >= max_signed)
    {
        larger.checked_mul(2)?
    } else {
        larger
    };
    construct(has_signed, has_float, size)
}
