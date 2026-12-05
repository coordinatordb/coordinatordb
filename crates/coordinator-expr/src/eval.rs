/*!
 * The expression evaluator: one pass over an [`EvalExpr`] tree per row.
 *
 * Every operator runs the kernel the binder planned for its operand types (see
 * [`crate::ir`]); this module adds the evaluation order: the short-circuiting
 * connectives, `CASE`, `COALESCE`, the `IN` probes, and the subquery callbacks. Truth
 * is the engine's ([`truth`]): a number that is not zero is true, NULL is unknown, and
 * the connectives follow three-valued logic. Every predicate gives `UInt64(1)`,
 * `UInt64(0)`, or NULL.
 *
 * The evaluator does not panic on malformed IR in release builds: an out-of-range
 * register (which the binder never emits) is a returned `Err`, not a crash. Recursion
 * mirrors the bound expression depth, which the SQL parser bounds upstream.
 */

use std::borrow::Cow;
use std::cmp::Ordering;

use coordinator_types::{
    ComparisonOp, Error, ErrorCode, NullOrder, Result, Value, and3, compare_values, or3, truth,
    truth_value,
};

use crate::context::EvalContext;
use crate::datetime::now_value;
use crate::ir::{BoundLambda, EvalExpr, InSet, LikeKind};
use crate::pattern::like_matches;

/**
 * Evaluate a bound expression against the current row `regs`, reaching out through
 * `ctx` for subqueries, the clock, and RNG.
 *
 * Public entry point: it discards the ephemeral value-subtype the JSON functions
 * ride on (see [`eval_with_subtype`]) — a value handed back to an operator and
 * stored to a row carries no subtype.
 *
 * # Arguments
 *
 * * `expr` - The bound expression.
 * * `regs` - The current row; [`EvalExpr::Column`] `i` reads `regs[i]`.
 * * `ctx` - Subqueries, clock, RNG, and the current database.
 *
 * # Returns
 *
 * The resulting [`Value`], a value of the type the binder gave the expression; NULL
 * is an ordinary result (e.g. unknown under three-valued logic), not an error.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - an `ESCAPE` value that is not exactly one character.
 * * `INTERNAL_ERROR` - a `Column` index past the end of `regs`, or a simple-CASE arm
 *   on a CASE without an operand (a malformed plan).
 * * The errors of the planned kernels (a conversion that fails, an integer division
 *   by zero, ...), of `ctx` (subqueries), and of scalar functions propagate unchanged.
 *
 * # Examples
 *
 * Three-valued logic over a row: `regs[0] AND regs[1]` where one side is NULL.
 *
 * ```
 * use coordinator_expr::{eval, EvalContext, EvalExpr, FnContext, SubqueryId};
 * use coordinator_types::{Result, Value};
 *
 * # struct Ctx;
 * # impl FnContext for Ctx {
 * #     fn now_unix_millis(&self) -> i64 { 0 }
 * #     fn random_i64(&mut self) -> i64 { 0 }
 * #     fn fill_random(&mut self, _buf: &mut [u8]) {}
 * # }
 * # impl EvalContext for Ctx {
 * #     fn eval_scalar_subquery(&mut self, _: SubqueryId, _: &[Value]) -> Result<Value> { unreachable!() }
 * #     fn eval_exists(&mut self, _: SubqueryId, _: &[Value]) -> Result<bool> { unreachable!() }
 * #     fn eval_in_subquery(&mut self, _: SubqueryId, _: &Value, _: &[Value]) -> Result<Option<bool>> {
 * #         unreachable!()
 * #     }
 * # }
 * # fn main() -> Result<()> {
 * let and = EvalExpr::And(Box::new(EvalExpr::Column(0)), Box::new(EvalExpr::Column(1)));
 * let unknown = eval(&and, &[Value::Null, Value::UInt64(1)], &mut Ctx)?;
 * assert!(unknown.is_null()); // NULL AND true is NULL
 * let falsy = eval(&and, &[Value::Null, Value::UInt64(0)], &mut Ctx)?;
 * assert_eq!(falsy, Value::UInt64(0)); // NULL AND false is false
 * assert!(eval(&EvalExpr::Column(5), &[], &mut Ctx).is_err()); // no such register
 * # Ok(())
 * # }
 * ```
 */
pub fn eval(expr: &EvalExpr, regs: &[Value], ctx: &mut dyn EvalContext) -> Result<Value> {
    match expr {
        EvalExpr::Literal(v) => Ok(v.clone()),

        EvalExpr::Column(i) => regs
            .get(*i)
            .cloned()
            .ok_or_else(|| Error::internal("column register index out of range")),

        EvalExpr::Now(kind) => Ok(now_value(*kind, ctx.now_unix_millis())),

        EvalExpr::Unary { call, operand, .. } => call.apply(&eval(operand, regs, ctx)?),

        EvalExpr::Arith {
            call, left, right, ..
        } => {
            let l = eval(left, regs, ctx)?;
            let r = eval(right, regs, ctx)?;
            call.apply(&[l, r])
        }

        EvalExpr::Concat { left, right } => {
            let l = eval(left, regs, ctx)?;
            let r = eval(right, regs, ctx)?;
            Ok(concat(&l, &r))
        }

        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            let l = eval(left, regs, ctx)?;
            let r = eval(right, regs, ctx)?;
            if !*null_safe {
                return call.apply(&[l, r]);
            }
            // `IS` / `IS NOT`: NULL is the same as NULL and differs from every other
            // value; `call` decides only between two values that are not NULL.
            let same = match (l.is_null(), r.is_null()) {
                (true, true) => true,
                (false, false) => truth(&call.apply(&[l, r])?) == Some(*op == ComparisonOp::Equals),
                _ => false,
            };
            Ok(truth_value(Some(same == (*op == ComparisonOp::Equals))))
        }

        EvalExpr::And(a, b) => {
            // Short-circuit: a false left operand decides without evaluating the right.
            let ta = truth(&eval(a, regs, ctx)?);
            if ta == Some(false) {
                return Ok(truth_value(ta));
            }
            let tb = truth(&eval(b, regs, ctx)?);
            Ok(truth_value(and3(ta, tb)))
        }

        EvalExpr::Or(a, b) => {
            let ta = truth(&eval(a, regs, ctx)?);
            if ta == Some(true) {
                return Ok(truth_value(ta));
            }
            let tb = truth(&eval(b, regs, ctx)?);
            Ok(truth_value(or3(ta, tb)))
        }

        EvalExpr::Logic { call, args, .. } => call.apply(&eval_all(args, regs, ctx)?),

        EvalExpr::IsNull(x) => Ok(truth_value(Some(eval(x, regs, ctx)?.is_null()))),

        EvalExpr::NotNull(x) => Ok(truth_value(Some(!eval(x, regs, ctx)?.is_null()))),

        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            let v = eval(subject, regs, ctx)?; // subject evaluated once
            let lo = eval(low, regs, ctx)?;
            let hi = eval(high, regs, ctx)?;
            let above = truth(&ge.apply(&[v.clone(), lo])?);
            let below = truth(&le.apply(&[v, hi])?);
            Ok(finish(*negated, and3(above, below)))
        }

        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            let v = eval(subject, regs, ctx)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let mut found = contains(set, &v);
            // The items that are not constant, converted to the subject's type by the
            // binder; a NULL (no such value of the type) matches nothing. Evaluation
            // stops at the first match.
            for item in items {
                if found {
                    break;
                }
                let iv = eval(item, regs, ctx)?;
                found = (coordinator_types::IN_MATCH_NULLS || !iv.is_null()) && same(set, &v, &iv);
            }
            Ok(finish(*negated, Some(found)))
        }

        EvalExpr::InSubquery {
            negated,
            subject,
            id,
        } => {
            let v = eval(subject, regs, ctx)?;
            let r = ctx.eval_in_subquery(*id, &v, regs)?;
            Ok(finish(*negated, r))
        }

        EvalExpr::InSubqueryRow {
            negated,
            subjects,
            id,
        } => {
            let probe = eval_all(subjects, regs, ctx)?;
            let r = ctx.eval_in_subquery_row(*id, &probe, regs)?;
            Ok(finish(*negated, r))
        }

        EvalExpr::Exists { negated, id } => {
            let b = ctx.eval_exists(*id, regs)?;
            Ok(truth_value(Some(b != *negated)))
        }

        EvalExpr::ScalarSubquery(id) => ctx.eval_scalar_subquery(*id, regs),

        EvalExpr::Coalesce(items) => {
            for item in items {
                let v = eval(item, regs, ctx)?;
                if !v.is_null() {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }

        EvalExpr::NullIf { left, right, call } => {
            let lv = eval(left, regs, ctx)?;
            let rv = eval(right, regs, ctx)?;
            if truth(&call.apply(&[lv.clone(), rv])?) == Some(true) {
                Ok(Value::Null)
            } else {
                Ok(lv)
            }
        }

        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            let ov = match operand {
                Some(o) => Some(eval(o, regs, ctx)?),
                None => None,
            };
            for w in whens {
                let wv = eval(&w.when, regs, ctx)?;
                // A simple-CASE arm compares the operand with its value (`=`, so a NULL
                // operand matches no arm); a searched arm is its own condition.
                let hit = match &w.cmp {
                    Some(call) => {
                        let o = ov.as_ref().ok_or_else(|| {
                            Error::internal("simple CASE arm without a CASE operand")
                        })?;
                        call.apply(&[o.clone(), wv])?
                    }
                    None => wv,
                };
                if truth(&hit) == Some(true) {
                    return eval(&w.then, regs, ctx);
                }
            }
            match else_expr {
                Some(e) => eval(e, regs, ctx),
                None => Ok(Value::Null),
            }
        }

        EvalExpr::Cast { caster, operand } => caster.cast(eval(operand, regs, ctx)?),
        EvalExpr::Subcolumn { sub, operand } => Ok(sub.extract(eval(operand, regs, ctx)?)),

        EvalExpr::Like {
            prepared,
            call,
            kind,
            subject,
            pattern,
            escape,
        } => {
            debug_assert!(
                matches!(kind, LikeKind::Like) || escape.is_none(),
                "only LIKE accepts an ESCAPE expression"
            );
            let sv = eval(subject, regs, ctx)?;
            let pv = eval(pattern, regs, ctx)?;
            // A NULL operand gives NULL before the escape is looked at, so a bad escape
            // only fails a row that has text to match.
            if sv.is_null() || pv.is_null() {
                return Ok(Value::Null);
            }
            if let Some(matcher) = prepared {
                return call.apply(&[sv, pv], |s, _| Ok(matcher.matches(s)));
            }
            let esc = match escape {
                Some(e) => {
                    let ev = eval(e, regs, ctx)?;
                    if ev.is_null() {
                        return Ok(Value::Null);
                    }
                    let et = text(&ev);
                    let mut chars = et.chars();
                    match (chars.next(), chars.next()) {
                        (Some(c), None) => Some(c),
                        _ => {
                            return Err(Error::new(
                                ErrorCode::InvalidArgument,
                                "ESCAPE expression must be a single character",
                            ));
                        }
                    }
                }
                None => Some('\\'),
            };
            call.apply(&[sv, pv], |s, p| {
                let (s, p) = (String::from_utf8_lossy(s), String::from_utf8_lossy(p));
                if let Some(escape) = esc {
                    let mut escaped = false;
                    for character in p.chars() {
                        if escaped {
                            escaped = false;
                        } else if character == escape {
                            escaped = true;
                        }
                    }
                    if escaped {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            "Invalid escape sequence at the end of LIKE pattern",
                        ));
                    }
                }
                Ok(like_matches(&s, &p, esc))
            })
        }

        EvalExpr::Func { kernel, args, .. } => {
            if let [
                EvalExpr::Func {
                    kernel: inner,
                    args: inputs,
                    ..
                },
            ] = args.as_slice()
                && kernel.is_string_length()
                && let Some(slice) = inner.slice_length()
            {
                return slice.row_length(&eval_all(inputs, regs, ctx)?);
            }
            let values = args
                .iter()
                .map(|arg| eval(arg, regs, ctx))
                .collect::<Result<Vec<_>>>()?;
            kernel.call(&values, ctx)
        }

        EvalExpr::HigherOrderFunc {
            kernel,
            args,
            lambdas,
            ..
        } => {
            let values = args
                .iter()
                .map(|arg| eval(arg, regs, ctx))
                .collect::<Result<Vec<_>>>()?;
            kernel.call(&values, lambdas, regs, ctx)
        }

        EvalExpr::Array(items) => Ok(Value::Array(eval_all(items, regs, ctx)?.into_boxed_slice())),

        EvalExpr::Tuple(items) => Ok(Value::Tuple(eval_all(items, regs, ctx)?.into_boxed_slice())),

        EvalExpr::Map(entries) => {
            let mut out = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                let key = eval(k, regs, ctx)?;
                out.push((key, eval(v, regs, ctx)?));
            }
            Ok(Value::Map(out.into_boxed_slice()))
        }
    }
}

/** Reusable captured-row storage for repeated evaluation of one or more lambdas. */
pub struct LambdaScratch {
    row: Vec<Value>,
    base: usize,
}

impl LambdaScratch {
    /** Copy the captured prefix once; subsequent calls replace only lambda parameters. */
    pub fn new(regs: &[Value], base: usize) -> Result<LambdaScratch> {
        let captured = regs.get(..base).ok_or_else(|| {
            Error::internal("lambda parameter base exceeds the captured row width")
        })?;
        Ok(LambdaScratch {
            row: captured.to_vec(),
            base,
        })
    }

    /** Evaluate `lambda` with `args` in parameter order. */
    pub fn call(
        &mut self,
        lambda: &BoundLambda,
        args: &[Value],
        ctx: &mut dyn EvalContext,
    ) -> Result<Value> {
        if lambda.parameter_base != self.base || lambda.parameters != args.len() {
            return Err(Error::internal("lambda argument layout mismatch"));
        }
        self.row.truncate(self.base);
        self.row.extend_from_slice(args);
        eval(&lambda.body, &self.row, ctx)
    }
}

/** Evaluate each of `items` in order. */
fn eval_all(items: &[EvalExpr], regs: &[Value], ctx: &mut dyn EvalContext) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(eval(item, regs, ctx)?);
    }
    Ok(out)
}

/**
 * Finish a `[NOT] <predicate>` node: apply `NOT` to a three-valued predicate result
 * (NULL stays NULL) when `negated`, then lower it to a value. Shared by BETWEEN /
 * IN-list / IN-subquery so the negate-then-lower rule has a single home.
 */
fn finish(negated: bool, res: Option<bool>) -> Value {
    truth_value(if negated { res.map(|b| !b) } else { res })
}

/**
 * Whether the constant values of `set` hold `v`, a value of `set.ty` that is not NULL:
 * a binary search, the values being sorted by `set.ty`'s order under `set.collation`.
 */
pub(crate) fn contains(set: &InSet, v: &Value) -> bool {
    set.values
        .binary_search_by(|probe| {
            compare_values(&set.ty, probe, v, NullOrder::Greatest, set.collation)
        })
        .is_ok()
}

/** Whether `a` and `b`, two values of `set.ty` that are not NULL, are equal. */
fn same(set: &InSet, a: &Value, b: &Value) -> bool {
    compare_values(&set.ty, a, b, NullOrder::Greatest, set.collation) == Ordering::Equal
}

/** The bytes of a string value as text for the pattern matchers; bytes that are not UTF-8 read as U+FFFD. */
fn text(v: &Value) -> Cow<'_, str> {
    String::from_utf8_lossy(v.as_bytes().unwrap_or_default())
}

/** `||`: the bytes of two strings joined, NULL if either is NULL. */
fn concat(l: &Value, r: &Value) -> Value {
    match (l.as_bytes(), r.as_bytes()) {
        (Some(a), Some(b)) => {
            let mut out = Vec::with_capacity(a.len() + b.len());
            out.extend_from_slice(a);
            out.extend_from_slice(b);
            Value::String(out.into_boxed_slice())
        }
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests;
