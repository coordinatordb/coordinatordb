/*!
 * `LIMIT` and `OFFSET` values.
 *
 * A `LIMIT` or an `OFFSET` is a constant of a native integer or float type, `Bool`, or a
 * `Nullable` of one. Its value says which rows the clause takes or skips
 * ([`RowCount`]): a non-negative integer the first rows, a negative integer the last
 * rows, and a number in (0, 1) that share of all the input rows, rounded up. `OFFSET`
 * applies first, and `LIMIT` takes its rows from what remains ([`slice`]):
 *
 * | Value | As `OFFSET` | As `LIMIT` |
 * |---|---|---|
 * | `n >= 0` | skips the first `n` rows | takes the first `n` rows |
 * | `-n` | skips the last `n` rows | takes the last `n` rows |
 * | `f` in (0, 1) | skips the first ⌈f·N⌉ rows | takes the first ⌈f·N⌉ rows |
 *
 * where `N` is the number of input rows, before the `OFFSET`. the engine implements
 * neither a negative `LIMIT` with a fractional `OFFSET` nor a fractional `LIMIT` with a
 * negative `OFFSET`; both are `UNSUPPORTED_FEATURE` ([`check_row_counts`]).
 *
 * The planner computes a constant's [`RowCount`]; a constant it cannot compute (one
 * that reads a scalar subquery or the clock) stays an expression the executor
 * evaluates once ([`RowBound`]).
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{DataType, Error, ErrorCode, Result, TextStyle, Value, write_text};

/** `2^64`, the first float above the `UInt64` range. */
const TWO_POW_64: f64 = 18_446_744_073_709_551_616.0;

/** `-2^63`, the smallest `Int64`, as a float. */
const MIN_INT64: f64 = -9_223_372_036_854_775_808.0;

/**
 * Which rows a `LIMIT` takes or an `OFFSET` skips (see the module docs).
 *
 * # Examples
 *
 * ```
 * use coordinator_plan::RowCount;
 * use coordinator_types::Value;
 *
 * assert_eq!(RowCount::from_value(&Value::UInt64(3), "LIMIT")?, RowCount::Head(3));
 * assert_eq!(RowCount::from_value(&Value::Int64(-2), "LIMIT")?, RowCount::Tail(2));
 * assert_eq!(RowCount::from_value(&Value::Float64(0.5), "OFFSET")?, RowCount::Fraction(0.5));
 * assert!(RowCount::from_value(&Value::Float64(1.5), "LIMIT").is_err());
 * # Ok::<(), coordinator_types::Error>(())
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RowCount {
    /** The first `n` rows: the value `n >= 0`. */
    Head(u64),
    /** The last `n` rows: the value `-n`. */
    Tail(u64),
    /** This share of the input rows, rounded up: a value in (0, 1). */
    Fraction(f64),
}

impl RowCount {
    /**
     * Read the value of a `LIMIT` or `OFFSET` (`clause` names it in the error). A float
     * that is an integer counts as that integer, so `LIMIT 2.0` takes two rows; a
     * `Float32` value arrives widened to `Float64`, as the engine widens it.
     *
     * # Returns
     *
     * The [`RowCount`] the value stands for.
     *
     * # Errors
     *
     * `INVALID_LIMIT_EXPRESSION` - the value is NULL, a float that is neither an integer
     * in the `UInt64` range or the negative `Int64` range nor a number in (0, 1)
     * (`1.5`, `-0.5`, `nan`, `inf`), or of no number type.
     */
    pub fn from_value(value: &Value, clause: &str) -> Result<RowCount> {
        match *value {
            Value::UInt64(n) => Ok(RowCount::Head(n)),
            Value::Int64(n) if n >= 0 => Ok(RowCount::Head(n.unsigned_abs())),
            Value::Int64(n) => Ok(RowCount::Tail(n.unsigned_abs())),
            Value::Float64(f) if f > 0.0 && f < 1.0 => Ok(RowCount::Fraction(f)),
            // The casts are exact: `f` is an integer inside the target range.
            Value::Float64(f) if f.fract() == 0.0 && (0.0..TWO_POW_64).contains(&f) => {
                Ok(RowCount::Head(f as u64))
            }
            Value::Float64(f) if f.fract() == 0.0 && (MIN_INT64..0.0).contains(&f) => {
                Ok(RowCount::Tail((f as i64).unsigned_abs()))
            }
            _ => Err(Error::new(
                ErrorCode::InvalidLimitExpression,
                format!(
                    "The value {} of {clause} expression is not representable as UInt64 or Int64 or Float64 \
                     in the range (0, 1)",
                    value_text(value)
                ),
            )),
        }
    }
}

/** `value` in a LIMIT error: `NULL`, or the number. */
fn value_text(value: &Value) -> String {
    let ty = match value {
        Value::Null => return "NULL".to_owned(),
        Value::UInt64(_) => DataType::UInt64,
        Value::Int64(_) => DataType::Int64,
        Value::Float64(_) => DataType::Float64,
        other => return format!("{other:?}"),
    };
    let mut out = Vec::new();
    write_text(&ty, value, TextStyle::Plain, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

/**
 * A `LIMIT` or `OFFSET` value of a [`PlanNode::Limit`](crate::PlanNode::Limit).
 */
#[derive(Debug, Clone)]
pub enum RowBound {
    /** A value the planner computed. */
    Known(RowCount),
    /**
     * A constant the planner cannot compute (it reads an uncorrelated scalar subquery
     * or the clock): the executor evaluates it once, with no row, and reads its value
     * with [`RowCount::from_value`].
     */
    Deferred(EvalExpr),
}

/**
 * Check that a `LIMIT` and an `OFFSET` may go together.
 *
 * # Errors
 *
 * `UNSUPPORTED_FEATURE` - a negative `LIMIT` with a fractional `OFFSET`, or a
 * fractional `LIMIT` with a negative `OFFSET`, which the engine does not implement.
 */
pub fn check_row_counts(limit: Option<RowCount>, offset: Option<RowCount>) -> Result<()> {
    match (limit, offset) {
        (Some(RowCount::Tail(_)), Some(RowCount::Fraction(_))) => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "a negative LIMIT is not supported with a fractional OFFSET",
        )),
        (Some(RowCount::Fraction(_)), Some(RowCount::Tail(_))) => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "a fractional LIMIT is not supported with a negative OFFSET",
        )),
        _ => Ok(()),
    }
}

/**
 * The rows a `LIMIT` and an `OFFSET` keep of `total` input rows, as the half-open range
 * `lo..hi` of their positions (see the module docs). `None` stands for an absent clause.
 * The pair must have passed [`check_row_counts`]; an unsupported pair is read as if the
 * `OFFSET` came first, which is still a range.
 *
 * # Examples
 *
 * ```
 * use coordinator_plan::{slice, RowCount};
 *
 * // LIMIT 2 OFFSET 1 of 5 rows: the second and the third.
 * assert_eq!(slice(5, Some(RowCount::Head(2)), Some(RowCount::Head(1))), (1, 3));
 * // LIMIT -2 OFFSET -1: the last two rows before the last one.
 * assert_eq!(slice(5, Some(RowCount::Tail(2)), Some(RowCount::Tail(1))), (2, 4));
 * // LIMIT 0.4: ⌈0.4 · 5⌉ = 2 rows.
 * assert_eq!(slice(5, Some(RowCount::Fraction(0.4)), None), (0, 2));
 * ```
 */
pub fn slice(total: u64, limit: Option<RowCount>, offset: Option<RowCount>) -> (u64, u64) {
    let (lo, hi) = match offset {
        None => (0, total),
        Some(RowCount::Head(m)) => (m.min(total), total),
        Some(RowCount::Tail(m)) => (0, total.saturating_sub(m)),
        Some(RowCount::Fraction(f)) => (share(f, total), total),
    };
    let remaining = hi - lo;
    match limit {
        None => (lo, hi),
        Some(RowCount::Head(n)) => (lo, lo + n.min(remaining)),
        Some(RowCount::Tail(n)) => (hi - n.min(remaining), hi),
        Some(RowCount::Fraction(f)) => (lo, lo + share(f, total).min(remaining)),
    }
}

/** ⌈f · total⌉ for `f` in (0, 1): the rows a fractional clause counts. */
fn share(f: f64, total: u64) -> u64 {
    // The product is below `total`, so the cast back cannot overflow.
    ((f * total as f64).ceil() as u64).min(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integral_floats_count_as_integers() {
        assert_eq!(
            RowCount::from_value(&Value::Float64(2.0), "LIMIT").unwrap(),
            RowCount::Head(2)
        );
        assert_eq!(
            RowCount::from_value(&Value::Float64(-0.0), "LIMIT").unwrap(),
            RowCount::Head(0)
        );
        assert_eq!(
            RowCount::from_value(&Value::Float64(-3.0), "LIMIT").unwrap(),
            RowCount::Tail(3)
        );
        assert_eq!(
            RowCount::from_value(&Value::Float64(1e19), "LIMIT").unwrap(),
            RowCount::Head(10_000_000_000_000_000_000)
        );
        assert_eq!(
            RowCount::from_value(&Value::Float64(MIN_INT64), "LIMIT").unwrap(),
            RowCount::Tail(1 << 63)
        );
    }

    #[test]
    fn other_values_are_invalid() {
        for value in [
            Value::Null,
            Value::Float64(1.5),
            Value::Float64(-0.4),
            Value::Float64(f64::NAN),
            Value::Float64(f64::INFINITY),
            Value::Float64(1e30),
            Value::Float64(-1e19),
            Value::Float64(TWO_POW_64),
        ] {
            let err = RowCount::from_value(&value, "OFFSET").unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::InvalidLimitExpression,
                "{value:?}"
            );
        }
        let err = RowCount::from_value(&Value::Null, "LIMIT").unwrap_err();
        assert_eq!(
            err.message(),
            "The value NULL of LIMIT expression is not representable as UInt64 or Int64 or Float64 in the range (0, 1)"
        );
        let err = RowCount::from_value(&Value::Float64(1.5), "OFFSET").unwrap_err();
        assert!(
            err.message()
                .starts_with("The value 1.5 of OFFSET expression"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn negative_and_fractional_clauses_do_not_mix_both_ways() {
        let tail = Some(RowCount::Tail(1));
        let fraction = Some(RowCount::Fraction(0.5));
        assert_eq!(
            check_row_counts(tail, fraction).unwrap_err().error_code(),
            ErrorCode::UnsupportedFeature
        );
        assert_eq!(
            check_row_counts(fraction, tail).unwrap_err().error_code(),
            ErrorCode::UnsupportedFeature
        );
        assert!(check_row_counts(tail, tail).is_ok());
        assert!(check_row_counts(fraction, fraction).is_ok());
        assert!(check_row_counts(fraction, Some(RowCount::Head(1))).is_ok());
    }

    #[test]
    fn slices_match_reference() {
        // Each case was checked against the reference engine (26.8) over five rows.
        let h = RowCount::Head;
        let t = RowCount::Tail;
        let f = RowCount::Fraction;
        let cases = [
            (Some(f(0.4)), Some(h(2)), (2, 4)),
            (None, Some(f(0.5)), (3, 5)),
            (Some(f(0.5)), Some(f(0.5)), (3, 5)),
            (Some(t(2)), Some(t(1)), (2, 4)),
            (Some(h(2)), Some(t(1)), (0, 2)),
            (Some(t(2)), Some(h(1)), (3, 5)),
            (Some(t(2)), Some(h(4)), (4, 5)),
            (Some(f(0.9)), Some(h(4)), (4, 5)),
            (Some(f(0.2)), Some(f(0.9)), (5, 5)),
            (None, Some(t(7)), (0, 0)),
            (Some(t(9)), None, (0, 5)),
            (Some(h(0)), Some(t(1)), (0, 0)),
            (Some(h(u64::MAX)), Some(h(2)), (2, 5)),
        ];
        for (limit, offset, want) in cases {
            assert_eq!(
                slice(5, limit, offset),
                want,
                "LIMIT {limit:?} OFFSET {offset:?}"
            );
        }
    }
}
