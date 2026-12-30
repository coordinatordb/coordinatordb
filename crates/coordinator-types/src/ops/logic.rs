/*!
 * The logical functions over values, `and`, `or`, `xor`, and `not`,
 * and the truth of a value.
 *
 * A value of a native number type is true when it is not zero: NaN is true, `-0.0`
 * false. NULL is neither ([`truth`] gives `None`). `and` and `or` combine truths in
 * three-valued logic: false decides `and` and true decides `or` whatever the other
 * arguments are, NULL included; otherwise a NULL argument makes the result NULL. `xor`
 * and `not` follow the default rules: a NULL argument gives NULL. Every result is
 * `UInt64(0)`, `UInt64(1)`, or NULL, whether its type is `UInt8` or `Bool`.
 *
 * An evaluator that runs the arguments of `and` or `or` one at a time can stop at the
 * first that decides: [`and3`] and [`or3`] fold one more truth into the result so far.
 */

use super::dispatch::{Dispatch, KernelSource};
use crate::datatype::{logical, logical_defaults};
use crate::{ArgType, DataType, LogicalOp, Result, Value};

/**
 * The logical function `op` as a [`KernelSource`]: a [`Dispatch`] over it computes the
 * function over values of every argument type it takes.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, LogicSource, LogicalOp, Value};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (a, b) = (t("Nullable(UInt8)"), t("Float64"));
 * let and = LogicSource::dispatch(LogicalOp::And, &[ArgType::column(&a), ArgType::column(&b)]).unwrap();
 * assert_eq!(and.result_type().to_string(), "Nullable(UInt8)");
 * assert_eq!(and.apply(&[Value::Null, Value::Float64(0.0)]).unwrap(), Value::UInt64(0));
 * assert_eq!(and.apply(&[Value::Null, Value::Float64(f64::NAN)]).unwrap(), Value::Null);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicSource(pub LogicalOp);

impl LogicSource {
    /**
     * `op(args)` planned with the function's defaults: none for `and` and `or`, all for
     * `xor` and `not` (a `Dynamic` argument gives `Nullable(UInt8)`).
     *
     * # Errors
     *
     * The errors of [`logical_result_type`](crate::logical_result_type) for the types.
     */
    pub fn dispatch(op: LogicalOp, args: &[ArgType<'_>]) -> Result<Dispatch<LogicSource>> {
        Dispatch::new(
            LogicSource(op),
            op.function_name(),
            logical_defaults(op),
            args,
        )
    }
}

impl KernelSource for LogicSource {
    type Kernel = LogicalOp;

    fn build(&self, args: &[DataType]) -> Result<(LogicalOp, DataType)> {
        Ok((self.0, logical(self.0, args)?))
    }
}

impl Dispatch<LogicSource> {
    /**
     * The function over `args`, a value of each planned argument type: `UInt64(1)` for
     * true, `UInt64(0)` for false, or NULL.
     *
     * # Errors
     *
     * The error a `Variant` row raises when it holds a member the function does not take.
     */
    pub fn apply(&self, args: &[Value]) -> Result<Value> {
        self.eval(args, |op, values| Ok(truth_value(combine(*op, values))))
    }
}

/** `op` over the truths of `values`. */
fn combine(op: LogicalOp, values: &[Value]) -> Option<bool> {
    let mut truths = values.iter().map(truth);
    match op {
        LogicalOp::And => truths.fold(Some(true), and3),
        LogicalOp::Or => truths.fold(Some(false), or3),
        LogicalOp::Xor => truths.try_fold(false, |acc, t| t.map(|t| acc ^ t)),
        LogicalOp::Not => truths.next().flatten().map(|t| !t),
    }
}

/**
 * The truth of a numeric value (including wide integers and decimals, optionally wrapped
 * in `Variant` or `Dynamic`): true when it is not zero (NaN is true), `None` for NULL.
 * A value of a non-numeric type is true.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{truth, Value};
 *
 * assert_eq!(truth(&Value::UInt64(2)), Some(true));
 * assert_eq!(truth(&Value::Float64(-0.0)), Some(false));
 * assert_eq!(truth(&Value::Float64(f64::NAN)), Some(true));
 * assert_eq!(truth(&Value::from_i128(0)), Some(false));
 * assert_eq!(truth(&Value::Null), None);
 * ```
 */
pub fn truth(v: &Value) -> Option<bool> {
    match v {
        Value::Null => None,
        Value::UInt64(n) => Some(*n != 0),
        Value::Int64(n) => Some(*n != 0),
        Value::Float64(x) => Some(*x != 0.0),
        Value::UInt128(limbs) | Value::Int128(limbs) => Some(*limbs != [0, 0]),
        Value::UInt256(n) => Some(!n.is_zero()),
        Value::Int256(n) => Some(!n.is_zero()),
        Value::Variant(boxed) => truth(&boxed.1),
        Value::Dynamic(boxed) => truth(&boxed.1),
        _ => Some(true),
    }
}

/** A truth as the value of a logical result: `UInt64(1)`, `UInt64(0)`, or NULL for `None`. */
pub fn truth_value(t: Option<bool>) -> Value {
    match t {
        Some(t) => Value::UInt64(u64::from(t)),
        None => Value::Null,
    }
}

/**
 * Three-valued `and`: false wins, then NULL (`None`).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::and3;
 *
 * assert_eq!(and3(None, Some(false)), Some(false));
 * assert_eq!(and3(None, Some(true)), None);
 * ```
 */
pub fn and3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

/**
 * Three-valued `or`: true wins, then NULL (`None`).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::or3;
 *
 * assert_eq!(or3(None, Some(true)), Some(true));
 * assert_eq!(or3(None, Some(false)), None);
 * ```
 */
pub fn or3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
