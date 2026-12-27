/*!
 * Conservative partition-level predicate extraction for `PARTITION BY` pruning.
 *
 * Derives [`PartitionPredicate`]s from `WHERE` conjuncts against both:
 * 1. Exact `PARTITION BY` key expressions (matched structurally via `same_expression`),
 *    evaluated directly against each part's `partition_values`.
 * 2. Stored columns referenced by `PARTITION BY` (`partition_key.columns`),
 *    evaluated against each part's observed `[min, max]` column bounds. Under `FINAL`,
 *    per-part `[min, max]` predicates (`ColumnMinMax` / `ColumnIn`) are restricted to bare
 *    identity `PARTITION BY` columns so non-identity expressions (e.g. `to_yyyymm(ts)`)
 *    never prune parts holding newer superseding, deleting, or summed rows in the same
 *    partition.
 *
 * Every emitted predicate is a necessary condition for a row to pass `WHERE` (zero false
 * negatives).
 */

use coordinator_catalog::TableDef;
use coordinator_expr::{EvalExpr, same_expression};
use coordinator_storage::PartitionPredicate;
use coordinator_types::{Collation, CompareCollation, ComparisonOp, DataType, Result, Value};

use crate::access_path::{
    exact_key, flip, is_identity_partition_column, safe_to_defer, stored_inputs,
};
use crate::compile::skipping::bind_index_key;
use crate::plan_ctx::PlanCtx;

/** Extract conservative partition predicates for `table` (columns starting at register `base`). */
pub(crate) fn filters<'a>(
    ctx: &mut PlanCtx,
    table: &TableDef,
    base: usize,
    final_merge: bool,
    predicates: impl IntoIterator<Item = &'a EvalExpr>,
) -> Result<Vec<PartitionPredicate>> {
    let Some(pkey) = &table.storage.partition_key else {
        return Ok(Vec::new());
    };
    if pkey.exprs.is_empty() {
        return Ok(Vec::new());
    }
    let raw: Vec<&EvalExpr> = predicates.into_iter().collect();
    if raw.is_empty() {
        return Ok(Vec::new());
    }

    // Bind each PARTITION BY expression once and shift its column registers by `base`.
    let mut bound_items: Vec<(EvalExpr, DataType)> = Vec::with_capacity(pkey.exprs.len());
    for (expr, ty) in pkey.exprs.iter().zip(pkey.data_types.iter()) {
        let mut bound = bind_index_key(ctx, table, expr)?.expr;
        if base > 0 {
            coordinator_expr::shift_columns(&mut bound, &pkey.columns, base);
        }
        bound_items.push((bound, ty.clone()));
    }

    let allow_or = raw
        .iter()
        .all(|term| safe_to_defer(term) && stored_inputs(table, term, base));
    let mut out = Vec::new();
    for predicate in raw {
        collect_expr(
            table,
            &pkey.columns,
            &bound_items,
            base,
            final_merge,
            allow_or,
            predicate,
            &mut out,
        );
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn collect_expr(
    table: &TableDef,
    key_cols: &[usize],
    bound_items: &[(EvalExpr, DataType)],
    base: usize,
    final_merge: bool,
    allow_or: bool,
    expr: &EvalExpr,
    out: &mut Vec<PartitionPredicate>,
) {
    match expr {
        EvalExpr::And(left, right) => {
            collect_expr(
                table,
                key_cols,
                bound_items,
                base,
                final_merge,
                allow_or,
                left,
                out,
            );
            collect_expr(
                table,
                key_cols,
                bound_items,
                base,
                final_merge,
                allow_or,
                right,
                out,
            );
        }
        EvalExpr::Or(left, right) if allow_or => {
            let mut l_preds = Vec::new();
            collect_expr(
                table,
                key_cols,
                bound_items,
                base,
                final_merge,
                allow_or,
                left,
                &mut l_preds,
            );
            let mut r_preds = Vec::new();
            collect_expr(
                table,
                key_cols,
                bound_items,
                base,
                final_merge,
                allow_or,
                right,
                &mut r_preds,
            );
            if !l_preds.is_empty() && !r_preds.is_empty() {
                out.push(PartitionPredicate::Or(vec![l_preds, r_preds]));
            }
        }
        EvalExpr::IsNull(inner) => {
            if let Some(item) = match_key_item(inner, bound_items) {
                out.push(PartitionPredicate::KeyItemNull {
                    item,
                    is_null: true,
                });
            }
        }
        EvalExpr::NotNull(inner) => {
            if let Some(item) = match_key_item(inner, bound_items) {
                out.push(PartitionPredicate::KeyItemNull {
                    item,
                    is_null: false,
                });
            }
        }
        EvalExpr::Between {
            negated: false,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            if ge.source().collation == CompareCollation::from(Collation::Binary)
                && let EvalExpr::Literal(val) = low.as_ref()
            {
                let types = ge.arg_types();
                extract_compare(
                    table,
                    key_cols,
                    bound_items,
                    base,
                    final_merge,
                    subject,
                    ComparisonOp::GreaterOrEquals,
                    val,
                    &types[1],
                    out,
                );
            }
            if le.source().collation == CompareCollation::from(Collation::Binary)
                && let EvalExpr::Literal(val) = high.as_ref()
            {
                let types = le.arg_types();
                extract_compare(
                    table,
                    key_cols,
                    bound_items,
                    base,
                    final_merge,
                    subject,
                    ComparisonOp::LessOrEquals,
                    val,
                    &types[1],
                    out,
                );
            }
        }
        EvalExpr::Compare {
            op,
            null_safe: false,
            call,
            left,
            right,
        } => {
            if call.source().collation != CompareCollation::from(Collation::Binary) {
                return;
            }
            let types = call.arg_types();
            let left_ty = &types[0];
            let right_ty = &types[1];
            if let EvalExpr::Literal(val) = right.as_ref() {
                extract_compare(
                    table,
                    key_cols,
                    bound_items,
                    base,
                    final_merge,
                    left,
                    *op,
                    val,
                    right_ty,
                    out,
                );
            } else if let EvalExpr::Literal(val) = left.as_ref() {
                extract_compare(
                    table,
                    key_cols,
                    bound_items,
                    base,
                    final_merge,
                    right,
                    flip(*op),
                    val,
                    left_ty,
                    out,
                );
            }
        }
        EvalExpr::InList {
            negated: false,
            subject,
            set,
            items,
            ..
        } => {
            if set.collation != Collation::Binary {
                return;
            }
            let mut lits = Vec::new();
            for v in set.values.iter() {
                lits.push(v.clone());
            }
            for item in items {
                match item {
                    EvalExpr::Literal(v) => lits.push(v.clone()),
                    _ => return,
                }
            }
            if lits.is_empty() {
                return;
            }
            if let Some(item) = match_key_item(subject, bound_items) {
                let target_ty = &bound_items[item].1;
                if let Some(converted) = convert_all(&lits, &set.ty, target_ty) {
                    out.push(PartitionPredicate::KeyItemIn {
                        item,
                        values: converted,
                    });
                    return;
                }
            }
            if let Some((col_slot, col_ty)) =
                match_key_column(subject, table, key_cols, base, final_merge)
                && let Some(converted) = convert_all(&lits, &set.ty, col_ty)
            {
                out.push(PartitionPredicate::ColumnIn {
                    col_slot,
                    values: converted,
                });
            }
        }
        _ => {}
    }
}

fn is_composite_type(ty: &DataType) -> bool {
    matches!(
        ty.base(),
        DataType::Tuple(_)
            | DataType::Array(_)
            | DataType::Map(_)
            | DataType::Variant(_)
            | DataType::Dynamic { .. }
    )
}

fn safe_partition_key(value: &Value, from: &DataType, to: &DataType) -> Option<Value> {
    let (from, to) = (from.base(), to.base());
    if let (DataType::Tuple(a), DataType::Tuple(b), Value::Tuple(items)) = (from, to, value) {
        if a.elements.len() != b.elements.len() || items.len() != a.elements.len() {
            return None;
        }
        let values = items
            .iter()
            .zip(a.elements.iter().zip(b.elements.iter()))
            .map(|(v, (a, b))| safe_partition_key(v, a, b))
            .collect::<Option<_>>()?;
        return Some(Value::Tuple(values));
    }
    // Comparing Decimal/DateTime64/Time64 with Float widens both sides to Float64 in SQL, so
    // narrowing the Float literal to Decimal/DateTime64 can falsely prune matching partitions.
    if from != to && !(from.is_number() && to.is_number()) {
        return None;
    }
    exact_key(value, from, to)
}

#[allow(clippy::too_many_arguments)]
fn extract_compare(
    table: &TableDef,
    key_cols: &[usize],
    bound_items: &[(EvalExpr, DataType)],
    base: usize,
    final_merge: bool,
    subject: &EvalExpr,
    op: ComparisonOp,
    val: &Value,
    val_ty: &DataType,
    out: &mut Vec<PartitionPredicate>,
) {
    if val.is_null() {
        return;
    }
    if let Some(item) = match_key_item(subject, bound_items) {
        let target_ty = &bound_items[item].1;
        if op == ComparisonOp::NotEquals && is_composite_type(target_ty) {
            return;
        }
        if let Some(converted) = safe_partition_key(val, val_ty, target_ty) {
            out.push(PartitionPredicate::KeyItem {
                item,
                op,
                value: converted,
            });
            return;
        }
    }
    if let Some((col_slot, col_ty)) = match_key_column(subject, table, key_cols, base, final_merge)
        && !(op == ComparisonOp::NotEquals && is_composite_type(col_ty))
        && let Some(converted) = safe_partition_key(val, val_ty, col_ty)
    {
        out.push(PartitionPredicate::ColumnMinMax {
            col_slot,
            op,
            value: converted,
        });
    }
}

fn match_key_item(expr: &EvalExpr, bound_items: &[(EvalExpr, DataType)]) -> Option<usize> {
    bound_items
        .iter()
        .position(|(item_expr, _)| same_expression(expr, item_expr))
}

fn match_key_column<'a>(
    expr: &EvalExpr,
    table: &'a TableDef,
    key_cols: &[usize],
    base: usize,
    final_merge: bool,
) -> Option<(usize, &'a DataType)> {
    let EvalExpr::Column(reg) = *expr else {
        return None;
    };
    let pos = reg.checked_sub(base)?;
    if final_merge && !is_identity_partition_column(table, pos) {
        return None;
    }
    let col_slot = key_cols.iter().position(|&c| c == pos)?;
    Some((col_slot, &table.columns[pos].data_type))
}

fn convert_all(values: &[Value], from: &DataType, to: &DataType) -> Option<Vec<Value>> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        if v.is_null() {
            continue;
        }
        out.push(safe_partition_key(v, from, to)?);
    }
    Some(out)
}
