/*!
 * Block evaluation for `CASE`, numeric `COALESCE` guard chains, and null-masked numerics.
 */

use super::comparison::{comparison, eval_f64_cmp, flip_comparison};
use super::numeric::exact_f64_literal;
use super::*;

/** Attach condition flags to dense primitive values without converting through scalar values. */
pub(super) fn masked_numeric(
    column: &Column,
    condition: &Column,
    ty: &DataType,
    null_when_true: bool,
) -> Result<Option<Column>> {
    if !ty.is_nullable() || column.data_type() != ty.remove_nullable() {
        return Ok(None);
    }
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    macro_rules! gather {
        ($values:expr) => {
            match selection {
                RowSelection::All => $values.to_vec(),
                RowSelection::Range { start, end } => {
                    $values[*start as usize..*end as usize].to_vec()
                }
                RowSelection::Indices(indices) => {
                    indices.iter().map(|&r| $values[r as usize]).collect()
                }
            }
        };
    }
    let values = match (column.data_type(), buffer.view().values) {
        (ty @ (DataType::Bool | DataType::UInt8), ColumnView::UInt8(v)) => {
            ColumnBuffer::from_u8(ty, gather!(v))?
        }
        (ty @ DataType::UInt16, ColumnView::UInt16(v)) => ColumnBuffer::from_unsigned(
            ty,
            (0..column.len())
                .map(|r| u64::from(v[selection.source_row(r)]))
                .collect(),
        )?,
        (ty @ DataType::UInt32, ColumnView::UInt32(v)) => ColumnBuffer::from_unsigned(
            ty,
            (0..column.len())
                .map(|r| u64::from(v[selection.source_row(r)]))
                .collect(),
        )?,
        (DataType::UInt64, ColumnView::UInt64(v)) => ColumnBuffer::from_u64(gather!(v)),
        (DataType::Int64, ColumnView::Int64(v)) => ColumnBuffer::from_i64(gather!(v)),
        (DataType::Float64, ColumnView::Float64(v)) => ColumnBuffer::from_f64(gather!(v)),
        _ => return Ok(None),
    };
    let mut nulls = Vec::with_capacity(column.len());
    if let Some((buffer, rows)) = condition.buffer()
        && let view = buffer.view()
        && view.nulls.is_none()
        && let ColumnView::UInt8(mask) = view.values
    {
        let flag = |v: u8| u8::from((v != 0) == null_when_true);
        match rows {
            RowSelection::All => nulls.extend(mask.iter().copied().map(flag)),
            RowSelection::Range { start, end } => nulls.extend(
                mask[*start as usize..*end as usize]
                    .iter()
                    .copied()
                    .map(flag),
            ),
            RowSelection::Indices(indices) => {
                nulls.extend(indices.iter().map(|&i| flag(mask[i as usize])))
            }
        }
    } else {
        nulls.extend(
            (0..column.len())
                .map(|r| u8::from((condition.truth(r) == Some(true)) == null_when_true)),
        );
    }
    Ok(Some(Column::new(Arc::new(
        values.with_numeric_nulls(nulls)?,
    ))))
}
/**
 * Evaluate CASE by narrowing the input to rows that have not matched an earlier arm.
 * Each branch runs only for its own rows, preserving the row evaluator's lazy errors and
 * first-match/NULL rules while keeping supported child expressions on their block paths.
 */
/**
 * Evaluate `COALESCE(e1, e2, ...)` directly into a flat numeric `ColumnBuffer` (`Float64`,
 * `UInt64`, or `Int64`) when every branch shares the target base type (or `Nullable(Nothing)`),
 * avoiding the generic `(branch, pos)` indirection table and per-row `Value` boxing.
 */
struct F64GuardArm {
    cmp_reg: usize,
    op: ComparisonOp,
    threshold: f64,
    null_when_true: bool,
    val_reg: usize,
}

#[derive(Clone, Copy)]
enum F64Fallback {
    Column(usize),
    Literal(f64),
}

fn is_null_expr(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Literal(Value::Null) => true,
        EvalExpr::Cast { operand, .. } => is_null_expr(operand),
        _ => false,
    }
}

fn unwrap_f64_cast(mut expr: &EvalExpr) -> &EvalExpr {
    while let EvalExpr::Cast { caster, operand } = expr {
        if *caster.result_type().remove_nullable() == DataType::Float64 {
            expr = operand.as_ref();
        } else {
            break;
        }
    }
    expr
}

fn parse_f64_guard_arm(expr: &EvalExpr) -> Option<F64GuardArm> {
    let (cond, then_e, else_e) = match expr {
        EvalExpr::Case {
            operand: None,
            whens,
            else_expr,
            ..
        } if whens.len() == 1 && whens[0].cmp.is_none() => {
            (&whens[0].when, &whens[0].then, else_expr.as_deref())
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 3 && kernel.signature().is_some_and(|(name, ..)| name == "if") =>
        {
            (&args[0], &args[1], Some(&args[2]))
        }
        _ => return None,
    };
    let (null_when_true, val_expr) = if is_null_expr(then_e) {
        (true, else_e?)
    } else if else_e.is_none_or(is_null_expr) {
        (false, then_e)
    } else {
        return None;
    };
    let EvalExpr::Column(val_reg) = *unwrap_f64_cast(val_expr) else {
        return None;
    };
    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    } = cond
    else {
        return None;
    };
    let (cmp_reg, lit, op, side) = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, *op, 0),
        (EvalExpr::Literal(l), EvalExpr::Column(r)) => (*r, l, flip_comparison(*op), 1),
        _ => return None,
    };
    let col_ty = &call.arg_types()[side];
    let lit_ty = call.arg_types()[1 - side].remove_nullable();
    if *col_ty != DataType::Float64 || !(lit_ty.is_integer() || *lit_ty == DataType::Float64) {
        return None;
    }
    let threshold = exact_f64_literal(lit)?;
    Some(F64GuardArm {
        cmp_reg,
        op,
        threshold,
        null_when_true,
        val_reg,
    })
}

/**
 * Fused single-pass evaluator for `coalesce(CASE WHEN col op lit THEN NULL ELSE col END, ..., fallback)`
 * over non-null `Float64` columns.
 *
 * Eliminates all intermediate boolean masks, `Nullable(Float64)` buffers, and `RowSelection`
 * reallocations while preserving exact IEEE-754 / NaN semantics.
 */
fn coalesce_f64_guard_chain(items: &[EvalExpr], block: &Block) -> Result<Option<Column>> {
    if items.len() < 2 {
        return Ok(None);
    }
    let (guards, last) = items.split_at(items.len() - 1);
    let mut parsed = Vec::with_capacity(guards.len());
    for item in guards {
        let Some(arm) = parse_f64_guard_arm(item) else {
            return Ok(None);
        };
        parsed.push(arm);
    }
    let fallback = match unwrap_f64_cast(&last[0]) {
        EvalExpr::Column(reg) => F64Fallback::Column(*reg),
        EvalExpr::Literal(lit) => {
            let Some(v) = exact_f64_literal(lit) else {
                return Ok(None);
            };
            F64Fallback::Literal(v)
        }
        _ => return Ok(None),
    };
    let rows = block.rows();
    let get_f64 = |reg: usize| -> Option<(&[f64], &RowSelection)> {
        let col = block.column(reg).ok()?;
        if *col.data_type() != DataType::Float64 {
            return None;
        }
        let (buf, sel) = col.buffer()?;
        let view = buf.view();
        if view.nulls.is_some() {
            return None;
        }
        let ColumnView::Float64(vals) = view.values else {
            return None;
        };
        Some((vals, sel))
    };
    let mut arm_slices = Vec::with_capacity(parsed.len());
    for arm in &parsed {
        let Some(cmp) = get_f64(arm.cmp_reg) else {
            return Ok(None);
        };
        let Some(val) = get_f64(arm.val_reg) else {
            return Ok(None);
        };
        arm_slices.push((cmp, val));
    }
    let fb_slice = match fallback {
        F64Fallback::Column(reg) => {
            let Some(fb) = get_f64(reg) else {
                return Ok(None);
            };
            Some(fb)
        }
        F64Fallback::Literal(_) => None,
    };
    let all_contig = arm_slices
        .iter()
        .all(|((c, cs), (v, vs))| cs.contiguous(c).is_some() && vs.contiguous(v).is_some())
        && fb_slice.is_none_or(|(f, fs)| fs.contiguous(f).is_some());
    let mut out = Vec::with_capacity(rows);
    if all_contig {
        macro_rules! run_two_arm_same_op {
            ($c0:expr, $v0:expr, $t0:expr, $n0:expr, $c1:expr, $v1:expr, $t1:expr, $n1:expr, $fb:expr, $op:tt) => {{
                let c0 = $c0;
                let v0 = $v0;
                let c1 = $c1;
                let v1 = $v1;
                let fb = $fb;
                for i in 0..rows {
                    let take0 = (c0[i] $op $t0) != $n0;
                    let take1 = (c1[i] $op $t1) != $n1;
                    let second = if take1 { v1[i] } else { fb(i) };
                    out.push(if take0 { v0[i] } else { second });
                }
            }};
        }
        macro_rules! run_one_arm_op {
            ($c0:expr, $v0:expr, $t0:expr, $n0:expr, $fb:expr, $op:tt) => {{
                let c0 = $c0;
                let v0 = $v0;
                let fb = $fb;
                for i in 0..rows {
                    let take0 = (c0[i] $op $t0) != $n0;
                    out.push(if take0 { v0[i] } else { fb(i) });
                }
            }};
        }
        match (parsed.as_slice(), fallback) {
            ([a0, a1], F64Fallback::Column(_)) if a0.op == a1.op => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let c1 = arm_slices[1].0.1.contiguous(arm_slices[1].0.0).unwrap();
                let v1 = arm_slices[1].1.1.contiguous(arm_slices[1].1.0).unwrap();
                let fb = fb_slice.unwrap().1.contiguous(fb_slice.unwrap().0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], <=)
                    }
                    ComparisonOp::Greater => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], >=)
                    }
                    ComparisonOp::Equals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], !=)
                    }
                }
            }
            ([a0, a1], F64Fallback::Literal(fb_val)) if a0.op == a1.op => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let c1 = arm_slices[1].0.1.contiguous(arm_slices[1].0.0).unwrap();
                let v1 = arm_slices[1].1.1.contiguous(arm_slices[1].1.0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, <=)
                    }
                    ComparisonOp::Greater => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, >=)
                    }
                    ComparisonOp::Equals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, !=)
                    }
                }
            }
            ([a0], F64Fallback::Column(_)) => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let fb = fb_slice.unwrap().1.contiguous(fb_slice.unwrap().0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], <=)
                    }
                    ComparisonOp::Greater => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], >=)
                    }
                    ComparisonOp::Equals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], !=)
                    }
                }
            }
            ([a0], F64Fallback::Literal(fb_val)) => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, <=)
                    }
                    ComparisonOp::Greater => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, >=)
                    }
                    ComparisonOp::Equals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, !=)
                    }
                }
            }
            _ => {
                let contig_arms: Vec<(&[f64], &[f64])> = arm_slices
                    .iter()
                    .map(|((c, cs), (v, vs))| {
                        (cs.contiguous(c).unwrap(), vs.contiguous(v).unwrap())
                    })
                    .collect();
                let fb_contig = fb_slice.map(|(f, fs)| fs.contiguous(f).unwrap());
                for i in 0..rows {
                    let mut picked = None;
                    for (arm, &(cs, vs)) in parsed.iter().zip(&contig_arms) {
                        if eval_f64_cmp(cs[i], arm.op, arm.threshold) != arm.null_when_true {
                            picked = Some(vs[i]);
                            break;
                        }
                    }
                    out.push(match (picked, fb_contig, fallback) {
                        (Some(v), _, _) => v,
                        (None, Some(fb), _) => fb[i],
                        (None, None, F64Fallback::Literal(v)) => v,
                        (None, None, F64Fallback::Column(_)) => unreachable!(),
                    });
                }
            }
        }
    } else {
        for i in 0..rows {
            let mut picked = None;
            for (arm, &((c, cs), (v, vs))) in parsed.iter().zip(&arm_slices) {
                let cv = c[cs.source_row(i)];
                if eval_f64_cmp(cv, arm.op, arm.threshold) != arm.null_when_true {
                    picked = Some(v[vs.source_row(i)]);
                    break;
                }
            }
            out.push(match (picked, fb_slice, fallback) {
                (Some(v), _, _) => v,
                (None, Some((f, fs)), _) => f[fs.source_row(i)],
                (None, None, F64Fallback::Literal(v)) => v,
                (None, None, F64Fallback::Column(_)) => unreachable!(),
            });
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(out)))))
}

pub(super) fn coalesce_numeric_block(
    items: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if items.is_empty() {
        return Ok(None);
    }
    if *ty == DataType::Float64
        && let Some(column) = coalesce_f64_guard_chain(items, block)?
    {
        return Ok(Some(column));
    }
    let mut item_types = Vec::with_capacity(items.len());
    for item in items {
        let Ok(item_ty) = expression_type(item, block) else {
            return Ok(None);
        };
        let base = item_ty.remove_nullable();
        if base != ty && *base != DataType::Nothing {
            return Ok(None);
        }
        item_types.push(item_ty);
    }
    macro_rules! eval_typed {
        ($rust_ty:ty, $zero:expr, $view_pat:ident, $const_arm:pat => $const_val:expr, $make_buf:expr) => {{
            let mut out = vec![$zero; rows];
            let mut remaining: Option<Vec<u32>> = None;
            for (item, item_ty) in items.iter().zip(&item_types) {
                if remaining.as_ref().is_some_and(Vec::is_empty) {
                    break;
                }
                if *item_ty.remove_nullable() == DataType::Nothing {
                    continue;
                }
                let column = match &remaining {
                    None => eval_block(item, item_ty, block, ctx)?,
                    Some(rem) => {
                        let selected = block.selected(RowSelection::indices(rem.clone()))?;
                        eval_block(item, item_ty, &selected, ctx)?
                    }
                };
                if let Some(constant) = column.constant_value() {
                    if constant.is_null() {
                        continue;
                    }
                    let val: $rust_ty = match constant {
                        $const_arm => $const_val,
                        _ => return Ok(None),
                    };
                    match &remaining {
                        None => {
                            return Ok(Some(Column::constant(ty.clone(), constant.clone(), rows)));
                        }
                        Some(rem) => {
                            for &row in rem {
                                out[row as usize] = val;
                            }
                            break;
                        }
                    }
                }
                let Some((buffer, selection)) = column.buffer() else {
                    return Ok(None);
                };
                let view = buffer.view();
                let ColumnView::$view_pat(vals) = view.values else {
                    return Ok(None);
                };
                match &remaining {
                    None => {
                        if view.nulls.is_none() {
                            if column.data_type() == ty {
                                return Ok(Some(column));
                            }
                            if let Some(slice) = selection.contiguous(vals) {
                                out.copy_from_slice(slice);
                            } else {
                                for (row, slot) in out.iter_mut().enumerate() {
                                    *slot = vals[selection.source_row(row)];
                                }
                            }
                            break;
                        }
                        let nulls = view.nulls.expect("checked is_some");
                        let mut next = Vec::new();
                        if let (Some(v_slice), Some(n_slice)) =
                            (selection.contiguous(vals), selection.contiguous(nulls))
                        {
                            for (row, (&v, &n)) in v_slice.iter().zip(n_slice).enumerate() {
                                if n == 0 {
                                    out[row] = v;
                                } else {
                                    next.push(row as u32);
                                }
                            }
                        } else {
                            for row in 0..rows {
                                let src = selection.source_row(row);
                                if nulls[src] == 0 {
                                    out[row] = vals[src];
                                } else {
                                    next.push(row as u32);
                                }
                            }
                        }
                        if next.is_empty() && column.data_type() == ty {
                            return Ok(Some(column));
                        }
                        remaining = Some(next);
                    }
                    Some(rem) => {
                        if let Some(nulls) = view.nulls {
                            let mut next = Vec::new();
                            if let (Some(v_slice), Some(n_slice)) =
                                (selection.contiguous(vals), selection.contiguous(nulls))
                            {
                                for ((&row, &v), &n) in rem.iter().zip(v_slice).zip(n_slice) {
                                    if n == 0 {
                                        out[row as usize] = v;
                                    } else {
                                        next.push(row);
                                    }
                                }
                            } else {
                                for (pos, &row) in rem.iter().enumerate() {
                                    let src = selection.source_row(pos);
                                    if nulls[src] == 0 {
                                        out[row as usize] = vals[src];
                                    } else {
                                        next.push(row);
                                    }
                                }
                            }
                            remaining = Some(next);
                        } else {
                            if let Some(v_slice) = selection.contiguous(vals) {
                                for (&row, &v) in rem.iter().zip(v_slice) {
                                    out[row as usize] = v;
                                }
                            } else {
                                for (pos, &row) in rem.iter().enumerate() {
                                    out[row as usize] = vals[selection.source_row(pos)];
                                }
                            }
                            break;
                        }
                    }
                }
            }
            Ok(Some(Column::new(Arc::new($make_buf(out)))))
        }};
    }
    match ty {
        DataType::Float64 => eval_typed!(
            f64,
            0.0f64,
            Float64,
            Value::Float64(v) => *v,
            ColumnBuffer::from_f64
        ),
        DataType::UInt64 => eval_typed!(
            u64,
            0u64,
            UInt64,
            Value::UInt64(v) => *v,
            ColumnBuffer::from_u64
        ),
        DataType::Int64 => eval_typed!(
            i64,
            0i64,
            Int64,
            Value::Int64(v) => *v,
            ColumnBuffer::from_i64
        ),
        _ => Ok(None),
    }
}

pub(super) fn case_block(
    operand: Option<&EvalExpr>,
    whens: &[crate::ir::CaseWhen],
    else_expr: Option<&EvalExpr>,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let operand_expr = operand;
    let rows = block.rows();
    fn label_condition(expr: &EvalExpr) -> bool {
        match expr {
            EvalExpr::And(a, b) | EvalExpr::Or(a, b) => label_condition(a) && label_condition(b),
            EvalExpr::Compare {
                left,
                right,
                call,
                null_safe: false,
                ..
            } => {
                let simple = |e: &EvalExpr| matches!(e, EvalExpr::Column(_) | EvalExpr::Literal(_));
                simple(left)
                    && simple(right)
                    && call.arg_types().iter().all(|ty| ty.number_size().is_some())
            }
            _ => false,
        }
    }
    // Literal labels and numeric column comparisons cannot raise errors or observe
    // evaluation order. Assign the labels backwards so the first true arm wins.
    if operand.is_none()
        && *ty == DataType::String
        && rows >= 256
        && let Some(EvalExpr::Literal(fallback @ Value::String(_))) = else_expr
        && whens.iter().all(|arm| {
            arm.cmp.is_none()
                && matches!(arm.then, EvalExpr::Literal(Value::String(_)))
                && label_condition(&arm.when)
        })
    {
        let mut labels = ColumnBuffer::new(ty);
        labels.push(fallback.clone())?;
        let mut indices = vec![0u32; rows];
        for arm in whens.iter().rev() {
            let EvalExpr::Literal(label) = &arm.then else {
                unreachable!()
            };
            let index = labels.len() as u32;
            labels.push(label.clone())?;
            let condition = eval_block_auto(&arm.when, block, ctx)?;
            if let Some((buffer, selection)) = condition.buffer()
                && let ColumnViewWithNulls {
                    values: ColumnView::UInt8(flags),
                    nulls: None,
                } = buffer.view()
                && let Some(flags) = selection.contiguous(flags)
            {
                for (slot, &flag) in indices.iter_mut().zip(flags) {
                    if flag != 0 {
                        *slot = index;
                    }
                }
            } else {
                for (row, slot) in indices.iter_mut().enumerate() {
                    if condition.truth(row) == Some(true) {
                        *slot = index;
                    }
                }
            }
        }
        return Ok(Column::new(Arc::new(labels)).selected(RowSelection::indices(indices)));
    }
    // A searched CASE that masks one plain numeric column needs only a null map.
    // No branch expression runs on rows that the condition excludes.
    if operand.is_none()
        && ty.is_nullable()
        && let [arm] = whens
        && arm.cmp.is_none()
    {
        fn register(expr: &EvalExpr) -> Option<usize> {
            match expr {
                EvalExpr::Column(r) => Some(*r),
                EvalExpr::Cast { caster, operand } if caster.is_identity() => register(operand),
                _ => None,
            }
        }
        let source = match (&arm.then, else_expr) {
            (EvalExpr::Literal(Value::Null), Some(otherwise)) => {
                register(otherwise).map(|r| (r, true))
            }
            (then, None | Some(EvalExpr::Literal(Value::Null))) => {
                register(then).map(|r| (r, false))
            }
            _ => None,
        };
        if let Some((r, null_when_true)) = source
            && let Some(column) = block.columns().get(r).and_then(Option::as_ref)
            && column.data_type() == ty.remove_nullable()
            && matches!(
                column.data_type(),
                DataType::Float64 | DataType::UInt64 | DataType::Int64
            )
            && column.buffer().is_some_and(|(b, _)| {
                matches!(
                    b.view().values,
                    ColumnView::Float64(_) | ColumnView::UInt64(_) | ColumnView::Int64(_)
                )
            })
        {
            let condition = eval_block(&arm.when, &expression_type(&arm.when, block)?, block, ctx)?;
            if let Some(masked) = masked_numeric(column, &condition, ty, null_when_true)? {
                return Ok(masked);
            }
        }
    }
    let mut remaining = (0..rows as u32).collect::<Vec<_>>();
    let mut branch_for_row = vec![usize::MAX; rows];
    let mut position_for_row = vec![0usize; rows];
    let mut branches = Vec::new();
    let operand = operand
        .map(|operand| {
            let operand_type = match whens.first().and_then(|arm| arm.cmp.as_ref()) {
                Some(cmp) => cmp.arg_types()[0].clone(),
                None => expression_type(operand, block)?,
            };
            eval_block(operand, &operand_type, block, ctx)
        })
        .transpose()?;

    for arm in whens {
        if remaining.is_empty() {
            break;
        }
        let selected = block.selected(RowSelection::indices(remaining.clone()))?;
        let condition = if let Some(cmp) = &arm.cmp {
            let operand = operand
                .as_ref()
                .ok_or_else(|| Error::internal("simple CASE arm without a CASE operand"))?;
            let operand = operand.selected(RowSelection::indices(remaining.clone()));
            let when_type = cmp.arg_types()[1].clone();
            let when = eval_block(&arm.when, &when_type, &selected, ctx)?;
            let result_type = comparison_bool_type(cmp.result_type());
            comparison(
                ComparisonOp::Equals,
                false,
                cmp,
                &operand,
                &when,
                &result_type,
                selected.rows(),
            )?
        } else {
            let Ok(condition_type) = expression_type(&arm.when, &selected) else {
                return eval_fallback(
                    &EvalExpr::Case {
                        operand: operand_expr.cloned().map(Box::new),
                        whens: whens.to_vec(),
                        else_expr: else_expr.cloned().map(Box::new),
                        return_type: ty.clone(),
                    },
                    ty,
                    block,
                    ctx,
                );
            };
            eval_block(&arm.when, &condition_type, &selected, ctx)?
        };
        let mut matched = Vec::new();
        let mut next = Vec::with_capacity(remaining.len());
        let mut select = |row, matches| {
            if matches {
                matched.push(row);
            } else {
                next.push(row);
            }
        };
        if let Some((buffer, selection)) = condition.buffer()
            && let ColumnViewWithNulls {
                values: ColumnView::UInt8(flags),
                nulls: None,
            } = buffer.view()
            && let Some(flags) = selection.contiguous(flags)
        {
            for (&row, &flag) in remaining.iter().zip(flags) {
                select(row, flag != 0);
            }
        } else {
            for (position, &row) in remaining.iter().enumerate() {
                select(row, condition.truth(position) == Some(true));
            }
        }
        if !matched.is_empty() {
            let branch = branches.len();
            let input = block.selected(RowSelection::indices(matched.clone()))?;
            let value = eval_block(&arm.then, ty, &input, ctx)?;
            for (position, &row) in matched.iter().enumerate() {
                branch_for_row[row as usize] = branch;
                position_for_row[row as usize] = position;
            }
            branches.push(value);
        }
        remaining = next;
    }

    if !remaining.is_empty()
        && let Some(otherwise) = else_expr
    {
        let branch = branches.len();
        let input = block.selected(RowSelection::indices(remaining.clone()))?;
        let value = eval_block(otherwise, ty, &input, ctx)?;
        for (position, &row) in remaining.iter().enumerate() {
            branch_for_row[row as usize] = branch;
            position_for_row[row as usize] = position;
        }
        branches.push(value);
    }

    if matches!(ty, DataType::String | DataType::FixedString(_))
        && rows >= 4 * (branches.len() + 1)
        && branches
            .iter()
            .all(|column| column.constant_value().is_some())
    {
        // Keep one copy of each chosen label. Grouping and string operations
        // can reuse labels by index without rebuilding the same bytes per row.
        let mut labels = ColumnBuffer::new(ty);
        for branch in &branches {
            labels.push(
                branch
                    .constant_value()
                    .expect("constant CASE branch")
                    .clone(),
            )?;
        }
        labels.push_default();
        let indices: Vec<u32> = branch_for_row
            .into_iter()
            .map(|index| index.min(branches.len()) as u32)
            .collect();
        return Ok(Column::new(Arc::new(labels)).selected(RowSelection::indices(indices)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let branch = branch_for_row[row];
        if branch == usize::MAX {
            output.push_default();
        } else {
            output.push_column_row(&branches[branch], position_for_row[row])?;
        }
    }
    Ok(Column::new(Arc::new(output)))
}
