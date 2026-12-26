use coordinator_expr::{EvalContext, EvalExpr, eval};
use coordinator_plan::WindowFunc;
use coordinator_types::{Error, ErrorCode, Result, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

use super::partition::Partition;
use super::{NO_OUTER, ResolvedFrame, WindowContext, WindowInput, WindowOutput};

/** The function-specific arguments of one offset-navigation call. */
pub(super) struct OffsetArgs<'a> {
    pub expr: &'a EvalExpr,
    pub offset: &'a EvalExpr,
    pub default: &'a EvalExpr,
    pub lead: bool,
    pub in_frame: bool,
    pub ignore_nulls: bool,
}

/** Resolve a lag/lead offset and its optional in-frame bounds before partitioning. */
pub(super) fn prepare_lag_lead(
    env: Env<'_>,
    rt: &mut Runtime,
    wf: &WindowFunc,
    args: &OffsetArgs<'_>,
) -> Result<(i64, Option<ResolvedFrame>)> {
    let offset = super::integer_value(&eval_const(args.offset, env, rt)?).ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            "offset of lag/lead must be a non-null integer",
        )
    })?;
    let resolved = if args.in_frame {
        Some(super::resolve_frame(&wf.frame, env, rt)?)
    } else {
        None
    };
    Ok((offset, resolved))
}

/** Compute one partition of lag/lead with an already resolved constant offset. */
#[allow(clippy::too_many_arguments)]
pub(super) fn lag_lead_partition<C: WindowContext, I: WindowInput + ?Sized>(
    wf: &WindowFunc,
    args: OffsetArgs<'_>,
    offset: i64,
    resolved: Option<&ResolvedFrame>,
    part: &Partition,
    all_rows: &I,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    let len = part.len() as i64;
    // Signed step from current position: positive moves forward, negative moves backward.
    // `i64::MIN` cannot be negated without overflow, so `step_dir` + `distance` keeps it exact.
    let (forward, distance): (bool, u64) = if args.lead {
        if offset >= 0 {
            (true, offset as u64)
        } else {
            (false, offset.unsigned_abs())
        }
    } else if offset >= 0 {
        (false, offset as u64)
    } else {
        (true, offset.unsigned_abs())
    };

    for position in 0..part.len() {
        let value = if !args.ignore_nulls {
            let target = if args.lead {
                (position as i64).saturating_add(offset)
            } else {
                (position as i64).saturating_sub(offset)
            };
            let readable = if !(0..len).contains(&target) {
                false
            } else if let Some(frame) = resolved {
                super::frame::frame_positions(part, position, frame, &wf.order_by)
                    .contains(target as usize)
            } else {
                true
            };
            if readable {
                all_rows.eval_at(args.expr, part.input_index(target as usize), ctx)?
            } else {
                all_rows.eval_at(args.default, part.input_index(position), ctx)?
            }
        } else {
            let frame =
                resolved.map(|f| super::frame::frame_positions(part, position, f, &wf.order_by));
            let in_scope = |pos: usize| frame.as_ref().is_none_or(|f| f.contains(pos));
            if distance == 0 {
                let candidate = if in_scope(position) {
                    let v = all_rows.eval_at(args.expr, part.input_index(position), ctx)?;
                    if matches!(v, Value::Null) {
                        None
                    } else {
                        Some(v)
                    }
                } else {
                    None
                };
                match candidate {
                    Some(v) => v,
                    None => all_rows.eval_at(args.default, part.input_index(position), ctx)?,
                }
            } else {
                let mut remaining = distance;
                let mut found = None;
                if forward {
                    for (steps, pos) in ((position + 1)..part.len()).enumerate() {
                        if steps % 1024 == 0 {
                            ctx.check_deadline()?;
                        }
                        if !in_scope(pos) {
                            continue;
                        }
                        let v = all_rows.eval_at(args.expr, part.input_index(pos), ctx)?;
                        if !matches!(v, Value::Null) {
                            remaining -= 1;
                            if remaining == 0 {
                                found = Some(v);
                                break;
                            }
                        }
                    }
                } else {
                    for (steps, pos) in (0..position).rev().enumerate() {
                        if steps % 1024 == 0 {
                            ctx.check_deadline()?;
                        }
                        if !in_scope(pos) {
                            continue;
                        }
                        let v = all_rows.eval_at(args.expr, part.input_index(pos), ctx)?;
                        if !matches!(v, Value::Null) {
                            remaining -= 1;
                            if remaining == 0 {
                                found = Some(v);
                                break;
                            }
                        }
                    }
                }
                match found {
                    Some(v) => v,
                    None => all_rows.eval_at(args.default, part.input_index(position), ctx)?,
                }
            }
        };
        results.set(part.input_index(position), column, value)?;
    }
    Ok(())
}

/** Resolve `nth_value(expr, N)` and its frame before partitioning. */
pub(super) fn prepare_value_fn(
    env: Env<'_>,
    rt: &mut Runtime,
    wf: &WindowFunc,
    n_expression: &EvalExpr,
) -> Result<(usize, ResolvedFrame)> {
    let index = match super::integer_value(&eval_const(n_expression, env, rt)?) {
        Some(n) if n >= 1 => usize::try_from(n - 1).unwrap_or(usize::MAX),
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "argument of nth_value must be a positive integer",
            ));
        }
    };
    Ok((index, super::resolve_frame(&wf.frame, env, rt)?))
}

/** Compute one partition of `nth_value`. */
#[allow(clippy::too_many_arguments)]
pub(super) fn value_fn_partition<C: WindowContext, I: WindowInput + ?Sized>(
    wf: &WindowFunc,
    expression: &EvalExpr,
    default: &Value,
    index: usize,
    ignore_nulls: bool,
    resolved: &ResolvedFrame,
    part: &Partition,
    all_rows: &I,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    for position in 0..part.len() {
        let frame = super::frame::frame_positions(part, position, resolved, &wf.order_by);
        let value = if !ignore_nulls {
            match frame.nth(index) {
                Some(picked) => all_rows.eval_at(expression, part.input_index(picked), ctx)?,
                None => default.clone(),
            }
        } else {
            let mut seen = 0usize;
            let mut found = None;
            for (steps, pos) in frame.positions().enumerate() {
                if steps % 1024 == 0 {
                    ctx.check_deadline()?;
                }
                let v = all_rows.eval_at(expression, part.input_index(pos), ctx)?;
                if !matches!(v, Value::Null) {
                    if seen == index {
                        found = Some(v);
                        break;
                    }
                    seen += 1;
                }
            }
            found.unwrap_or_else(|| default.clone())
        };
        results.set(part.input_index(position), column, value)?;
    }
    Ok(())
}

/** Compute one partition of `first_value` or `last_value` with explicit NULL handling. */
#[allow(clippy::too_many_arguments)]
pub(super) fn first_last_partition<C: WindowContext, I: WindowInput + ?Sized>(
    wf: &WindowFunc,
    expression: &EvalExpr,
    default: &Value,
    last: bool,
    ignore_nulls: bool,
    resolved: &ResolvedFrame,
    part: &Partition,
    all_rows: &I,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    for position in 0..part.len() {
        let frame = super::frame::frame_positions(part, position, resolved, &wf.order_by);
        let value = if !ignore_nulls {
            let picked = if last { frame.last() } else { frame.first() };
            match picked {
                Some(picked) => all_rows.eval_at(expression, part.input_index(picked), ctx)?,
                None => default.clone(),
            }
        } else {
            let mut found = None;
            if last {
                for (steps, pos) in frame.positions().rev().enumerate() {
                    if steps % 1024 == 0 {
                        ctx.check_deadline()?;
                    }
                    let v = all_rows.eval_at(expression, part.input_index(pos), ctx)?;
                    if !matches!(v, Value::Null) {
                        found = Some(v);
                        break;
                    }
                }
            } else {
                for (steps, pos) in frame.positions().enumerate() {
                    if steps % 1024 == 0 {
                        ctx.check_deadline()?;
                    }
                    let v = all_rows.eval_at(expression, part.input_index(pos), ctx)?;
                    if !matches!(v, Value::Null) {
                        found = Some(v);
                        break;
                    }
                }
            }
            found.unwrap_or_else(|| default.clone())
        };
        results.set(part.input_index(position), column, value)?;
    }
    Ok(())
}

fn eval_const(expression: &EvalExpr, env: Env<'_>, rt: &mut Runtime) -> Result<Value> {
    let mut ctx = EvalCtx {
        rt,
        env,
        outer: NO_OUTER,
    };
    eval(expression, NO_OUTER, &mut ctx)
}

/** Bound arguments of one non-negative derivative window call. */
pub(super) struct DerivativeArgs<'a> {
    pub metric: &'a EvalExpr,
    pub timestamp: &'a EvalExpr,
    pub interval: Option<&'a EvalExpr>,
    pub interval_seconds: f64,
    pub timestamp_scale: u8,
    pub metric_scale: Option<u8>,
}

fn number(value: &Value, decimal_scale: Option<u8>) -> f64 {
    if let Some(scale) = decimal_scale {
        return coordinator_types::decimal_to_f64(value.as_i256().unwrap_or_default(), scale);
    }
    match value {
        Value::Float64(value) => *value,
        Value::Int64(value) => *value as f64,
        Value::UInt64(value) => *value as f64,
        Value::Int128(value) => coordinator_types::u128_from_limbs(*value) as i128 as f64,
        Value::UInt128(value) => coordinator_types::u128_from_limbs(*value) as f64,
        Value::Int256(value) => value.to_f64(),
        Value::UInt256(value) => value.to_f64(),
        _ => 0.0,
    }
}

/** Compute a counter's rate against the previous row in one partition. */
pub(super) fn non_negative_derivative_partition<C: EvalContext, I: WindowInput + ?Sized>(
    args: DerivativeArgs<'_>,
    part: &Partition,
    all_rows: &I,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    let timestamp_multiplier = 10f64.powi(i32::from(args.timestamp_scale));
    let mut previous_metric = 0.0;
    let mut previous_timestamp = 0.0;
    for (position, row) in (0..part.len()).enumerate() {
        let input = part.input_index(row);
        let metric = number(
            &all_rows.eval_at(args.metric, input, ctx)?,
            args.metric_scale,
        );
        let timestamp = number(&all_rows.eval_at(args.timestamp, input, ctx)?, None);
        let interval = match args.interval {
            Some(expression) => {
                number(&all_rows.eval_at(expression, input, ctx)?, None) * args.interval_seconds
            }
            None => 1.0,
        };
        let elapsed = timestamp - previous_timestamp;
        let mut derivative = if position == 0 || elapsed <= 0.0 {
            0.0
        } else {
            (metric - previous_metric) * timestamp_multiplier / elapsed * interval
        };
        if derivative < 0.0 {
            derivative = 0.0;
        }
        previous_metric = metric;
        previous_timestamp = timestamp;
        results.set(input, column, Value::Float64(derivative))?;
    }
    Ok(())
}
