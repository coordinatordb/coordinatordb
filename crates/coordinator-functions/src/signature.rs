/*! Argument-type validation for native scalar and aggregate functions. */

use coordinator_types::{DataType, Error, ErrorCode, Result};

/**
 * The error for argument `index` (from 0) of the function `name` having the type `t`,
 * which the function does not take: `ILLEGAL_TYPE_OF_ARGUMENT`.
 */
pub(crate) fn illegal_argument(name: &str, index: usize, t: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Illegal type {t} of argument {} of function {name}",
            index + 1
        ),
    )
}

/** True for the integers of up to 64 bits and `Bool` (the engine's native integers). */
pub(crate) fn is_native_integer(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
    )
}

/** True for the native integers, `Float16`, `Float32`, and `Float64` (the engine's native numbers; not `BFloat16`). */
pub(crate) fn is_native_number(t: &DataType) -> bool {
    is_native_integer(t) || matches!(t, DataType::Float16 | DataType::Float32 | DataType::Float64)
}

/** True for every integer and float, `Decimal`, and `Bool`. */
pub(crate) fn is_numeric(t: &DataType) -> bool {
    t.is_number() || t.is_decimal() || *t == DataType::Bool
}

/** True for `String` and `FixedString`. */
pub(crate) fn is_string(t: &DataType) -> bool {
    t.is_string_or_fixed_string()
}

/**
 * Check the plain argument types `args` of the function `name`: argument `i` of type `t`
 * is taken when `accepts(i, t)`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` (see [`illegal_argument`]) for the first argument `accepts`
 * refuses.
 */
pub(crate) fn check_args(
    name: &str,
    args: &[DataType],
    accepts: impl Fn(usize, &DataType) -> bool,
) -> Result<()> {
    match args.iter().enumerate().find(|(i, t)| !accepts(*i, t)) {
        Some((i, t)) => Err(illegal_argument(name, i, t)),
        None => Ok(()),
    }
}

/** An aggregate does not accept this argument type. */
pub(crate) fn illegal_aggregate_argument(name: &str, t: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!("Illegal type {t} of argument for aggregate function {name}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DataType {
        DataType::from_name(s).unwrap()
    }

    #[test]
    fn check_args_names_the_refused_argument() {
        let err = check_args("f", &[t("UInt8"), t("String")], |_, t| is_numeric(t)).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
        assert_eq!(
            err.message(),
            "Illegal type String of argument 2 of function f"
        );
    }
}
