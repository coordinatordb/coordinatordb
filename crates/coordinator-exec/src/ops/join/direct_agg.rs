/*! Direct join-aggregate planning, shared index structures, and cursor entry point. */

use hashbrown::HashMap;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use coordinator_columns::{Block, BlockSchema, Column};
use coordinator_expr::{EvalContext, EvalExpr, eval_block};
use coordinator_plan::{Join, JoinStrategy, JoinType, PlanNode};
use coordinator_types::{Collation, DataType, Result, Row, Value};

use crate::BlockCursor;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::runtime::Runtime;

use super::cross_agg::projected_join_aggregate;
use super::{
    estimated_join_rows, has_scan_filter, is_direct_parallel_scan, is_join_subtree,
    is_parallel_pipeline_breaker, scan_table_rows, should_swap_join,
};

/** Swap register references between the left (`0..left_width`) and right (`left_width..`) sides. */
fn swap_join_expr(expr: &mut EvalExpr, left_width: usize, right_width: usize) {
    let refs = coordinator_expr::column_refs(expr);
    let left_refs: Vec<usize> = refs.iter().copied().filter(|&r| r < left_width).collect();
    let right_refs: Vec<usize> = refs.iter().copied().filter(|&r| r >= left_width).collect();
    let total = left_width + right_width;
    if !left_refs.is_empty() {
        coordinator_expr::shift_columns(expr, &left_refs, total);
    }
    if !right_refs.is_empty() {
        coordinator_expr::shift_columns(expr, &right_refs, left_width.wrapping_neg());
    }
    if !left_refs.is_empty() {
        let temp_refs: Vec<usize> = left_refs.into_iter().map(|r| r + total).collect();
        coordinator_expr::shift_columns(expr, &temp_refs, left_width.wrapping_neg());
    }
}

/** Whether a grouping expression can be safely evaluated per block before join matching. */
fn safe_direct_group_expr(expr: &EvalExpr) -> bool {
    coordinator_plan::runs_anywhere(expr)
        && (coordinator_plan::safe_to_defer(expr)
            || matches!(
                expr,
                EvalExpr::Func { kernel, args, .. }
                    if matches!(kernel.signature(), Some(("to_date", [DataType::DateTime(_)], _)))
                        && args.iter().all(coordinator_plan::safe_to_defer)
            ))
}

/** Feed integer join matches to dense aggregate states using selections on both inputs. */
pub(super) fn direct_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    j: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if !matches!(
        j.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right
    ) || j.on.is_some()
    {
        return Ok(None);
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        key_collations,
    } = &j.strategy
    else {
        return Ok(None);
    };
    let is_int_type = |ty: &DataType| {
        matches!(
            ty,
            DataType::Bool
                | DataType::Date
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
        )
    };
    let is_str_type = |ty: &DataType| matches!(ty, DataType::String | DataType::FixedString(_));
    let is_float_type = |ty: &DataType| matches!(ty, DataType::Float32 | DataType::Float64);
    let is_string_key = key_types.len() == 1
        && is_str_type(&key_types[0])
        && key_collations.first().copied() == Some(Collation::Binary);
    let is_int_key = key_types.len() == 1 && is_int_type(&key_types[0]);
    let text_int_order: Option<(usize, usize)> =
        if key_types.len() == 2 && key_collations.iter().all(|c| *c == Collation::Binary) {
            if is_int_type(&key_types[0]) && is_str_type(&key_types[1]) {
                Some((0, 1))
            } else if is_str_type(&key_types[0]) && is_int_type(&key_types[1]) {
                Some((1, 0))
            } else {
                None
            }
        } else {
            None
        };
    let float_int_order: Option<(usize, usize)> = if key_types.len() == 2
        && key_collations.iter().all(|c| *c == Collation::Binary)
        && matches!(j.join_type, JoinType::Inner)
    {
        if is_int_type(&key_types[0]) && is_float_type(&key_types[1]) {
            Some((0, 1))
        } else if is_float_type(&key_types[0]) && is_int_type(&key_types[1]) {
            Some((1, 0))
        } else {
            None
        }
    } else {
        None
    };
    let is_ungrouped = a.group_by.is_empty();
    let supports_dense_distinct = |call: &coordinator_expr::AggregateCall| {
        !call.distinct
            || (call.arg_collations.iter().all(|c| *c == Collation::Binary)
                && call
                    .bound
                    .kernel
                    .dense_distinct_groups(&call.arg_types)
                    .is_some())
    };
    let valid_grouping = if is_ungrouped {
        a.phase == coordinator_plan::AggregatePhase::Single
            && a.grouping_sets.is_empty()
            && a.aggregates
                .iter()
                .all(|call| call.order_by.is_empty() && supports_dense_distinct(call))
    } else {
        a.group_collations.iter().all(|c| *c == Collation::Binary)
            && crate::ops::aggregate::dense_grouping(a)
    };
    if (!is_int_key && !is_string_key && text_int_order.is_none() && float_int_order.is_none())
        || !valid_grouping
    {
        return Ok(None);
    }
    let mut swap = should_swap_join(j, env)?;
    // When an INNER JOIN combines a join subtree on the left with a large direct table
    // scan on the right, swapping lets `DirectJoinAggregate` stream the large table in
    // parallel via `run_scan_workers` instead of hashing it on a single thread.
    if !swap
        && matches!(j.join_type, JoinType::Inner)
        && is_join_subtree(&j.left)
        && is_direct_parallel_scan(&j.right)
        && scan_table_rows(&j.right, env)?.is_some_and(|rows| rows >= 262_144)
    {
        swap = true;
    } else if matches!(j.join_type, JoinType::Inner)
        && is_int_key
        && a.aggregates.iter().all(|c| c.filter.is_none())
        && is_direct_parallel_scan(&j.left)
        && is_direct_parallel_scan(&j.right)
        && matches!(left_keys.as_slice(), [EvalExpr::Column(_)])
        && matches!(right_keys.as_slice(), [EvalExpr::Column(_)])
        && let (Some(left_rows), Some(right_rows)) = (
            scan_table_rows(&j.left, env)?,
            scan_table_rows(&j.right, env)?,
        )
        && left_rows >= 65_536
        && right_rows >= 65_536
        && left_rows <= right_rows.saturating_mul(2)
        && right_rows <= left_rows.saturating_mul(2)
    {
        // For comparable-size fact-to-fact INNER JOINs, `join_cost` returns `None` whenever a
        // side has a filter/PREWHERE, and raw row counts ignore both filters and build payload
        // width. Prefer building the filtered or narrower side when it stays on the parallel
        // `try_build_parallel_scan` path (and especially when zero build args unlock `DenseU8`).
        let mut left_arg_cols = BTreeSet::new();
        let mut right_arg_cols = BTreeSet::new();
        for call in &a.aggregates {
            for arg in &call.args {
                for r in coordinator_expr::column_refs(arg) {
                    if r < j.left_width {
                        left_arg_cols.insert(r);
                    } else {
                        right_arg_cols.insert(r - j.left_width);
                    }
                }
            }
        }
        let mut left_group_exprs: Vec<(&EvalExpr, &DataType)> = Vec::new();
        let mut right_group_exprs: Vec<(&EvalExpr, &DataType)> = Vec::new();
        let mut mixed_group_expr = false;
        for (expr, ty) in a.group_by.iter().zip(&a.group_types) {
            let refs = coordinator_expr::column_refs(expr);
            let has_l = refs.iter().any(|&r| r < j.left_width);
            let has_r = refs.iter().any(|&r| r >= j.left_width);
            if has_l && has_r {
                mixed_group_expr = true;
                break;
            }
            if has_l {
                left_group_exprs.push((expr, ty));
            } else if has_r {
                right_group_exprs.push((expr, ty));
            }
        }
        if !mixed_group_expr {
            let parallel_build_ok = |groups: &[(&EvalExpr, &DataType)]| match groups {
                [] => true,
                [(EvalExpr::Column(_), ty)] => {
                    !ty.holds_null()
                        && matches!(
                            ty.remove_low_cardinality(),
                            DataType::String | DataType::FixedString(_)
                        )
                }
                _ => false,
            };
            let left_filtered = has_scan_filter(&j.left);
            let right_filtered = has_scan_filter(&j.right);
            let la = left_arg_cols.len();
            let ra = right_arg_cols.len();
            let lg = left_group_exprs.len();
            let rg = right_group_exprs.len();
            if !swap && parallel_build_ok(&left_group_exprs) {
                if (left_filtered && !right_filtered)
                    || (left_filtered == right_filtered && la == 0 && ra > 0)
                    || (left_filtered == right_filtered && la < ra && la + lg < ra + rg)
                {
                    swap = true;
                }
            } else if swap
                && parallel_build_ok(&right_group_exprs)
                && ((right_filtered && !left_filtered)
                    || (left_filtered == right_filtered && ra == 0 && la > 0)
                    || (left_filtered == right_filtered && ra < la && ra + rg < la + lg))
            {
                swap = false;
            }
        }
    }
    let (probe_node, build_node, probe_width, build_width, probe_keys, build_keys) = if swap {
        (
            j.right.as_ref(),
            j.left.as_ref(),
            j.right_width,
            j.left_width,
            right_keys,
            left_keys,
        )
    } else {
        (
            j.left.as_ref(),
            j.right.as_ref(),
            j.left_width,
            j.right_width,
            left_keys,
            right_keys,
        )
    };
    // Invert string join keys shaped like `concat(prefix, to_string(uint_col), suffix)` (or
    // `prefix || to_string(uint_col) || suffix`, or plain `to_string(uint_col)`) against a plain
    // `String` build column into an exact integer key join by parsing canonical decimal strings on
    // the smaller build side once instead of formatting and hashing millions of probe rows.
    let formatted_uint_key: Option<FormattedUintKey> = if is_string_key
        && let EvalExpr::Column(build_col) = &build_keys[0]
        && let Some(probe_schema) = crate::ops::block::plan_schema(probe_node, env)?
        && let Some(build_schema) = crate::ops::block::plan_schema(build_node, env)?
        && build_schema.types().get(*build_col).is_some_and(|ty| {
            matches!(
                ty.remove_low_cardinality_recursive().remove_nullable(),
                DataType::String
            )
        }) {
        extract_formatted_uint_key(&probe_keys[0], probe_schema.types())
    } else {
        None
    };
    let effective_int_key = is_int_key || formatted_uint_key.is_some();
    // Outer joins are handled when either the small build side is preserved (`LEFT JOIN`
    // swapped or `RIGHT JOIN` unswapped) or the large probe side is preserved (`LEFT JOIN`
    // unswapped or `RIGHT JOIN` swapped, integer key without build-side aggregate measures).
    let (preserve_build, preserve_probe) = match j.join_type {
        JoinType::Inner => (false, false),
        JoinType::Left if swap => (true, false),
        JoinType::Right if !swap => (true, false),
        JoinType::Left if !swap && effective_int_key => (false, true),
        JoinType::Right if swap && effective_int_key => (false, true),
        _ => return Ok(None),
    };
    let (mut left_key, right_key, mut key_type, text_int_keys, float_int_keys) =
        if let Some((int_idx, text_idx)) = text_int_order {
            let (EvalExpr::Column(build_int_col), EvalExpr::Column(build_text_col)) =
                (&build_keys[int_idx], &build_keys[text_idx])
            else {
                return Ok(None);
            };
            let probe_int = &probe_keys[int_idx];
            let probe_text = &probe_keys[text_idx];
            if !coordinator_plan::runs_anywhere(probe_int)
                || !coordinator_plan::runs_anywhere(probe_text)
                || coordinator_expr::column_refs(probe_int)
                    .into_iter()
                    .any(|r| r >= probe_width)
                || coordinator_expr::column_refs(probe_text)
                    .into_iter()
                    .any(|r| r >= probe_width)
            {
                return Ok(None);
            }
            (
                probe_int.clone(),
                *build_int_col,
                key_types[int_idx].clone(),
                Some((
                    probe_text.clone(),
                    *build_text_col,
                    key_types[text_idx].clone(),
                )),
                None,
            )
        } else if let Some((int_idx, float_idx)) = float_int_order {
            let (EvalExpr::Column(build_int_col), EvalExpr::Column(build_float_col)) =
                (&build_keys[int_idx], &build_keys[float_idx])
            else {
                return Ok(None);
            };
            let probe_int = &probe_keys[int_idx];
            let probe_float = &probe_keys[float_idx];
            if !coordinator_plan::runs_anywhere(probe_int)
                || !coordinator_plan::runs_anywhere(probe_float)
                || coordinator_expr::column_refs(probe_int)
                    .into_iter()
                    .any(|r| r >= probe_width)
                || coordinator_expr::column_refs(probe_float)
                    .into_iter()
                    .any(|r| r >= probe_width)
            {
                return Ok(None);
            }
            (
                probe_int.clone(),
                *build_int_col,
                key_types[int_idx].clone(),
                None,
                Some((
                    probe_float.clone(),
                    *build_float_col,
                    key_types[float_idx].clone(),
                )),
            )
        } else {
            let EvalExpr::Column(right_key) = &build_keys[0] else {
                return Ok(None);
            };
            let left_key = &probe_keys[0];
            if is_string_key {
                if !coordinator_plan::runs_anywhere(left_key)
                    || coordinator_expr::column_refs(left_key)
                        .into_iter()
                        .any(|r| r >= probe_width)
                {
                    return Ok(None);
                }
            } else if !matches!(left_key, EvalExpr::Column(_))
                && !matches!(left_key, EvalExpr::Func { kernel, args, .. }
                    if matches!(kernel.signature(), Some(("to_date", [DataType::DateTime(_)], _)))
                        && matches!(args.as_slice(), [EvalExpr::Column(_)]))
            {
                return Ok(None);
            }
            (
                left_key.clone(),
                *right_key,
                key_types[0].clone(),
                None,
                None,
            )
        };
    let mut probe_group_by = a.group_by.clone();
    let mut probe_aggregates = a.aggregates.clone();
    if swap {
        for expr in &mut probe_group_by {
            swap_join_expr(expr, j.left_width, j.right_width);
        }
        for call in &mut probe_aggregates {
            for arg in &mut call.args {
                swap_join_expr(arg, j.left_width, j.right_width);
            }
            if let Some(filter) = &mut call.filter {
                swap_join_expr(filter, j.left_width, j.right_width);
            }
        }
    }
    // For INNER JOIN against a compact build table (<= 65,536 rows), a probe-side GROUP BY key
    // that equals the equi-join key is identical to the build-side key column. Rewriting it to
    // the build column promotes `SplitMixed` / `LeftOnly` into zero-hash `RightOnly` dictionary
    // aggregation and eliminates per-worker key interning and hash merges, provided the build
    // column has the exact same `DataType` (matching nullability, signedness, and encoding).
    if matches!(j.join_type, JoinType::Inner)
        && estimated_join_rows(build_node, env)?.is_some_and(|rows| rows <= 65_536)
        && let Some(build_schema) = crate::ops::block::plan_schema(build_node, env)?
    {
        let build_key_ty = build_schema.types().get(right_key);
        let build_text_ty = text_int_keys
            .as_ref()
            .and_then(|&(_, col, _)| build_schema.types().get(col));
        for ((expr, ty), &collation) in probe_group_by
            .iter_mut()
            .zip(&a.group_types)
            .zip(&a.group_collations)
        {
            if collation != Collation::Binary {
                continue;
            }
            if coordinator_expr::same_expression(expr, &left_key)
                && ty == &key_type
                && build_key_ty == Some(ty)
            {
                *expr = EvalExpr::Column(probe_width + right_key);
            } else if let Some((ref probe_text, build_text_col, ref text_ty)) = text_int_keys
                && coordinator_expr::same_expression(expr, probe_text)
                && ty == text_ty
                && build_text_ty == Some(ty)
            {
                *expr = EvalExpr::Column(probe_width + build_text_col);
            }
        }
    }
    if let Some(ref fmt) = formatted_uint_key {
        left_key = EvalExpr::Column(fmt.col);
        key_type = fmt.col_ty.clone();
    }
    let total_width = probe_width + build_width;
    let mut left_group_exprs = Vec::new();
    let mut left_positions = Vec::new();
    let mut left_types = Vec::new();
    let mut left_collations = Vec::new();
    let mut right_group_exprs = Vec::new();
    let mut right_positions = Vec::new();
    let mut right_types = Vec::new();
    let mut right_collations = Vec::new();
    for (pos, ((expr, ty), &collation)) in probe_group_by
        .iter()
        .zip(&a.group_types)
        .zip(&a.group_collations)
        .enumerate()
    {
        if !safe_direct_group_expr(expr) {
            return Ok(None);
        }
        let refs = coordinator_expr::column_refs(expr);
        if refs.iter().any(|&r| r >= total_width) {
            return Ok(None);
        }
        let has_left = refs.iter().any(|&r| r < probe_width);
        let has_right = refs.iter().any(|&r| r >= probe_width);
        if has_left && has_right {
            return Ok(None);
        }
        if has_right {
            let mut shifted = expr.clone();
            coordinator_expr::shift_columns(&mut shifted, &refs, probe_width.wrapping_neg());
            right_group_exprs.push((shifted, ty.clone()));
            right_positions.push(pos);
            right_types.push(ty.clone());
            right_collations.push(collation);
        } else {
            left_group_exprs.push((expr.clone(), ty.clone()));
            left_positions.push(pos);
            left_types.push(ty.clone());
            left_collations.push(collation);
        }
    }
    let group_mode = if is_ungrouped {
        DirectGroupMode::Ungrouped
    } else {
        match (left_group_exprs.is_empty(), right_group_exprs.is_empty()) {
            (true, false) => DirectGroupMode::RightOnly,
            (false, true) => DirectGroupMode::LeftOnly {
                exprs: left_group_exprs,
            },
            (false, false) => {
                if crate::hash_table::GroupTable::new(&left_types, &left_collations).is_none()
                    || crate::hash_table::GroupTable::new(&right_types, &right_collations).is_none()
                {
                    return Ok(None);
                }
                DirectGroupMode::SplitMixed {
                    left_exprs: left_group_exprs,
                    left_positions,
                    right_positions,
                    left_types,
                    left_collations,
                }
            }
            (true, true) => return Ok(None),
        }
    };
    fn safe_direct_argument(arg: &EvalExpr) -> bool {
        if coordinator_plan::safe_to_defer(arg) {
            return true;
        }
        match arg {
            EvalExpr::Func { kernel, args, .. } => {
                let safe_func = match kernel.signature() {
                    Some((
                        "abs" | "floor" | "ceil" | "ceiling" | "trunc" | "truncate" | "round"
                        | "round_even" | "roundbankers",
                        [DataType::Float64 | DataType::Float32],
                        _,
                    ))
                    | Some((
                        "to_date" | "day_of_week" | "hour" | "minute" | "second",
                        [DataType::DateTime(_)],
                        _,
                    ))
                    | Some((
                        "length" | "char_length" | "length_utf8" | "octet_length" | "byte_size"
                        | "lower" | "upper",
                        [DataType::String | DataType::FixedString(_)],
                        _,
                    )) => true,
                    Some((
                        "to_uint8" | "to_uint16" | "to_uint32" | "to_uint64" | "to_int8"
                        | "to_int16" | "to_int32" | "to_int64",
                        [ty],
                        _,
                    )) => {
                        ty.number_size().is_some()
                            || *ty == DataType::Date
                            || matches!(ty, DataType::DateTime(_))
                    }
                    Some(("to_string", [ty], _)) => {
                        ty.number_size().is_some()
                            || matches!(
                                ty,
                                DataType::Date
                                    | DataType::Date32
                                    | DataType::DateTime(_)
                                    | DataType::String
                                    | DataType::FixedString(_)
                                    | DataType::Uuid
                                    | DataType::IPv4
                                    | DataType::IPv6
                            )
                    }
                    Some(("concat", arg_tys, _)) => arg_tys
                        .iter()
                        .all(|t| matches!(t, DataType::String | DataType::FixedString(_))),
                    Some(("left_pad" | "right_pad", arg_tys, _)) => {
                        (2..=3).contains(&args.len())
                            && arg_tys.first().is_some_and(|t| {
                                matches!(t, DataType::String | DataType::FixedString(_))
                            })
                            && matches!(
                                &args[1],
                                EvalExpr::Literal(Value::UInt64(w)) if *w <= 4096
                            )
                            .then_some(true)
                            .unwrap_or_else(|| {
                                matches!(
                                    &args[1],
                                    EvalExpr::Literal(Value::Int64(w)) if (0..=4096).contains(w)
                                )
                            })
                            && args
                                .get(2)
                                .is_none_or(|p| matches!(p, EvalExpr::Literal(Value::String(_))))
                    }
                    _ => false,
                };
                safe_func && args.iter().all(safe_direct_argument)
            }
            EvalExpr::Concat { left, right } => {
                safe_direct_argument(left) && safe_direct_argument(right)
            }
            EvalExpr::Cast { caster, operand }
                if matches!(caster.result_type(), DataType::String) =>
            {
                safe_direct_argument(operand)
            }
            EvalExpr::Arith {
                op:
                    coordinator_types::ArithmeticOp::Plus
                    | coordinator_types::ArithmeticOp::Minus
                    | coordinator_types::ArithmeticOp::Multiply,
                left,
                right,
                call,
            } => {
                call.arg_types()
                    .iter()
                    .chain(std::iter::once(call.result_type()))
                    .all(|t| t.remove_nullable().number_size().is_some())
                    && safe_direct_argument(left)
                    && safe_direct_argument(right)
            }
            EvalExpr::Tuple(items) | EvalExpr::Coalesce(items) => {
                items.iter().all(safe_direct_argument)
            }
            _ => false,
        }
    }
    if probe_aggregates.iter().any(|call| {
        !call.func.merges_in_order_with_params(
            &call.params,
            &call.arg_types,
            call.arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary),
        ) || !supports_dense_distinct(call)
            || call.filter.as_ref().is_some_and(|expr| {
                !coordinator_plan::safe_to_defer(expr)
                    || coordinator_expr::column_refs(expr)
                        .iter()
                        .any(|&r| r >= probe_width)
            })
            || call.args.iter().any(|arg| {
                !safe_direct_argument(arg)
                    || !coordinator_plan::runs_anywhere(arg)
                    || coordinator_expr::column_refs(arg)
                        .into_iter()
                        .any(|r| r >= total_width)
            })
    }) {
        return Ok(None);
    }
    let ordered = probe_aggregates.iter().any(|call| {
        !call.func.merges_in_any_order_with_params(
            &call.params,
            &call.arg_types,
            call.arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary),
        )
    });
    if estimated_join_rows(probe_node, env)?.is_some_and(|rows| rows < 65_536) {
        return Ok(None);
    }
    let dictionary_index = if right_group_exprs.is_empty() {
        None
    } else {
        Some(
            crate::hash_table::GroupTable::new(&right_types, &right_collations)
                .expect("validated right group table"),
        )
    };
    let build_input = |node: &'e PlanNode| {
        let node = if is_parallel_pipeline_breaker(node) {
            node
        } else {
            match node {
                PlanNode::Parallel { input } => &**input,
                node => node,
            }
        };
        crate::ops::block::build(node, env, &[])
    };
    let left_mark = env.profiler.as_ref().map(|p| p.checkpoint());
    let Some(left) = crate::ops::block::build(probe_node, env, &[])? else {
        return Ok(None);
    };
    let left_profile_range =
        left_mark.and_then(|start| env.profiler.as_ref().map(|p| (start, p.checkpoint())));
    let Some(right) = build_input(build_node)? else {
        return Ok(None);
    };
    let right_args = probe_aggregates
        .iter()
        .flat_map(|call| &call.args)
        .flat_map(coordinator_expr::column_refs)
        .filter_map(|i| i.checked_sub(probe_width))
        .collect::<BTreeSet<_>>();
    if preserve_build
        && (!matches!(group_mode, DirectGroupMode::RightOnly)
            || ordered
            || !right_args.is_empty()
            || left.schema().is_none()
            || estimated_join_rows(build_node, env)?.is_none_or(|rows| rows > 2_097_152))
    {
        return Ok(None);
    }
    if !right_args.is_empty() {
        let mut source = build_node;
        let mut grouped = false;
        loop {
            source = match source {
                PlanNode::Parallel { input }
                | PlanNode::Project { input, .. }
                | PlanNode::Filter { input, .. } => input,
                // A non-empty grouping key produces at most one group per input row.
                PlanNode::Aggregate(a) if !a.group_by.is_empty() && a.grouping_sets.is_empty() => {
                    grouped = true;
                    &a.input
                }
                // A star-join build subtree (`scan_L INNER JOIN small_R`) bounded by a small
                // dimension table can be built directly by `try_build_star_join` or `build`.
                PlanNode::Join(inner)
                    if matches!(inner.join_type, JoinType::Inner)
                        && inner.on.is_none()
                        && is_direct_parallel_scan(&inner.left)
                        && scan_table_rows(&inner.right, env)?
                            .is_some_and(|rows| rows <= 1_048_576) =>
                {
                    &inner.left
                }
                _ => break,
            };
        }
        let source_rows = estimated_join_rows(source, env)?;
        let small_build = source_rows.is_some_and(|rows| rows <= 262_144);
        let right_args_compact = right.schema().is_some_and(|schema| {
            right_args.iter().all(|&col| {
                schema.types().get(col).is_some_and(|ty| {
                    matches!(
                        ty.remove_nullable(),
                        DataType::Bool
                            | DataType::Date
                            | DataType::Date32
                            | DataType::DateTime(_)
                            | DataType::DateTime64(..)
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Float32
                            | DataType::Float64
                    ) || (small_build
                        && matches!(
                            ty.remove_nullable(),
                            DataType::String | DataType::FixedString(_)
                        ))
                })
            })
        });
        // Build-side measures can share a compact grouped, fixed-width, or small string payload.
        if (matches!(
            group_mode,
            DirectGroupMode::RightOnly | DirectGroupMode::Ungrouped
        ) && !grouped
            && !right_args_compact)
            || right.schema().is_none()
            || source_rows.is_none_or(|rows| rows >= u32::MAX as u64)
        {
            return Ok(None);
        }
    }
    if preserve_probe && !right_args.is_empty() {
        return Ok(None);
    }
    let (left_text_key, right_text_key, text_key_type) = match text_int_keys {
        Some((probe_text, build_text_col, text_ty)) => {
            (Some(probe_text), Some(build_text_col), Some(text_ty))
        }
        None => (None, None, None),
    };
    let (left_float_key, right_float_key, float_key_type) = match float_int_keys {
        Some((probe_float, build_float_col, float_ty)) => {
            (Some(probe_float), Some(build_float_col), Some(float_ty))
        }
        None => (None, None, None),
    };
    let initial_dict = if matches!(group_mode, DirectGroupMode::Ungrouped) {
        vec![Row::new()]
    } else {
        Vec::new()
    };
    let probe_agg = Arc::new(coordinator_plan::Aggregate {
        phase: coordinator_plan::AggregatePhase::Single,
        key_limit: None,
        input: Box::new(PlanNode::SingleRow),
        group_by: probe_group_by,
        group_types: a.group_types.clone(),
        group_collations: a.group_collations.clone(),
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates: probe_aggregates,
        having: None,
    });
    Ok(Some(Box::new(DirectJoinAggregate {
        a,
        probe_agg,
        join: j,
        probe_node,
        build_node,
        env,
        left,
        left_profile_range,
        right: Some(right),
        right_key,
        right_text_key,
        right_float_key,
        formatted_uint_key,
        right_groups: right_group_exprs,
        right_args,
        ordered,
        preserve_build,
        preserve_probe,
        swapped: swap,
        table: Some(DirectJoinTable {
            left_key,
            key_type,
            left_text_key,
            text_key_type,
            left_float_key,
            float_key_type,
            group_mode,
            preserve_build,
            preserve_probe,
            unmatched_right_gid: None,
            index: DirectIndex::Consecutive,
            next_rows: Vec::new(),
            row_groups: Vec::new(),
            always_unmatched_groups: Vec::new(),
            right_positions: Vec::new(),
            right_payload: None,
            dictionary: initial_dict,
            range: None,
            cancel: Arc::new(AtomicBool::new(false)),
            deadline: None,
        }),
        dictionary_index,
        held: None,
        fallback: None,
        output: None,
        done: false,
    })))
}

/** Explicit grouping ownership for a direct join aggregate. */
pub(super) enum DirectGroupMode {
    /** Ungrouped aggregate (`GROUP BY` empty); all rows fold into dictionary slot `0`. */
    Ungrouped,
    /** Every GROUP BY expression comes solely from the right (build) side. */
    RightOnly,
    /** Every GROUP BY expression comes solely from the left (probe) side. */
    LeftOnly { exprs: Vec<(EvalExpr, DataType)> },
    /** Left-only and right-only GROUP BY expressions are dictionary-encoded independently
     * and joined via compact `(left_gid, right_gid)` pair IDs without materializing right keys. */
    SplitMixed {
        left_exprs: Vec<(EvalExpr, DataType)>,
        left_positions: Vec<usize>,
        right_positions: Vec<usize>,
        left_types: Vec<DataType>,
        left_collations: Vec<Collation>,
    },
}

/** Maximum dense `(left_gid, right_gid)` table entries before switching to a sparse map. */
const MAX_SPLIT_FLAT_PAIRS: usize = 65_536;

/** Per-worker state mapping `(left_gid, right_gid)` pairs into `DenseGroups`. */
pub(super) struct SplitState {
    left_index: crate::hash_table::GroupTable,
    left_keys: Vec<Row>,
    left_held: Reservation,
    pub(super) flat: Vec<u32>,
    sparse: HashMap<u64, u32>,
    pub(super) use_sparse: bool,
    pub(super) right_len: usize,
    row_buf: Vec<Value>,
    pub(super) cnt_buf: Vec<u64>,
    pub(super) sum_buf: Vec<f64>,
}

impl SplitState {
    pub(super) fn new(
        left_types: &[DataType],
        left_collations: &[Collation],
        right_len: usize,
        total_groups_width: usize,
        memory: &MemoryTracker,
    ) -> Self {
        Self {
            left_index: crate::hash_table::GroupTable::new(left_types, left_collations)
                .expect("validated left group table"),
            left_keys: Vec::new(),
            left_held: Reservation::batched(memory),
            flat: Vec::new(),
            sparse: HashMap::new(),
            use_sparse: right_len == 0,
            right_len,
            row_buf: vec![Value::Null; total_groups_width],
            cnt_buf: Vec::new(),
            sum_buf: Vec::new(),
        }
    }

    pub(super) fn intern_left<C: EvalContext>(
        &mut self,
        exprs: &[(EvalExpr, DataType)],
        block: &Block,
        ctx: &mut C,
    ) -> Result<Vec<u32>> {
        let cols = eval_group_columns(exprs, block, ctx)?;
        let batch =
            self.left_index
                .intern_block(&cols, self.left_keys.len(), &mut self.left_held)?;
        for row in batch.created {
            let values = cols.iter().map(|c| c.value(row)).collect::<Result<Row>>()?;
            self.left_held.grow(row_bytes(&values))?;
            self.left_keys.push(values);
        }
        if !self.use_sparse {
            let needed = self.left_keys.len().saturating_mul(self.right_len);
            if needed <= MAX_SPLIT_FLAT_PAIRS {
                if needed > self.flat.len() {
                    let grow = (needed - self.flat.len()) * size_of::<u32>();
                    self.left_held.grow(grow as u64)?;
                    self.flat.resize(needed, u32::MAX);
                }
            } else {
                let right_len = self.right_len;
                for (slot, &gid) in self.flat.iter().enumerate() {
                    if gid != u32::MAX {
                        let lg = (slot / right_len) as u64;
                        let rg = (slot % right_len) as u64;
                        self.sparse.insert((lg << 32) | rg, gid);
                    }
                }
                self.flat = Vec::new();
                self.use_sparse = true;
            }
        }
        Ok(batch.ids)
    }

    #[inline]
    pub(super) fn resolve_pair(
        &mut self,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut crate::ops::aggregate::DenseGroups,
        a: &coordinator_plan::Aggregate,
    ) -> Result<u32> {
        if !self.use_sparse {
            let slot = lg as usize * self.right_len + rg as usize;
            let gid = self.flat[slot];
            if gid != u32::MAX {
                return Ok(gid);
            }
            return self.insert_pair_flat(slot, lg, rg, first, table, groups, a);
        }
        let key = ((lg as u64) << 32) | (rg as u64);
        if let Some(&gid) = self.sparse.get(&key) {
            return Ok(gid);
        }
        self.insert_pair_sparse(key, lg, rg, first, table, groups, a)
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn insert_pair_flat(
        &mut self,
        slot: usize,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut crate::ops::aggregate::DenseGroups,
        a: &coordinator_plan::Aggregate,
    ) -> Result<u32> {
        let gid = self.create_combined_group(lg, rg, first, table, groups, a)?;
        self.flat[slot] = gid;
        Ok(gid)
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn insert_pair_sparse(
        &mut self,
        key: u64,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut crate::ops::aggregate::DenseGroups,
        a: &coordinator_plan::Aggregate,
    ) -> Result<u32> {
        let gid = self.create_combined_group(lg, rg, first, table, groups, a)?;
        self.left_held.grow(size_of::<(u64, u32)>() as u64)?;
        self.sparse.insert(key, gid);
        Ok(gid)
    }

    fn create_combined_group(
        &mut self,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut crate::ops::aggregate::DenseGroups,
        a: &coordinator_plan::Aggregate,
    ) -> Result<u32> {
        let DirectGroupMode::SplitMixed {
            left_positions,
            right_positions,
            ..
        } = &table.group_mode
        else {
            unreachable!("split state requires SplitMixed mode");
        };
        let left_vals = &self.left_keys[lg as usize];
        let right_vals = &table.dictionary[rg as usize];
        for (&pos, val) in left_positions.iter().zip(left_vals) {
            self.row_buf[pos] = val.clone();
        }
        for (&pos, val) in right_positions.iter().zip(right_vals) {
            self.row_buf[pos] = val.clone();
        }
        groups.push_group_row(&a.group_types, &self.row_buf, first)
    }
}

pub(super) fn eval_group_columns<C: EvalContext>(
    exprs: &[(EvalExpr, DataType)],
    block: &Block,
    ctx: &mut C,
) -> Result<Vec<Column>> {
    exprs
        .iter()
        .map(|(expr, ty)| match expr {
            EvalExpr::Column(i) => block.column(*i).cloned(),
            _ => eval_block(expr, ty, block, ctx),
        })
        .collect()
}

/** Build the duplicate chains backwards so each index entry needs only its first row.
 * A consecutive prefix is implicit until the first missing or repeated key. */
pub(super) enum DirectIndex {
    Consecutive,
    Strided {
        first: u64,
        last: u64,
        mask: u64,
        shift: u32,
    },
    Dense {
        base: u64,
        heads: Vec<u32>,
    },
    /** Direct 1-byte group lookup (`u8::MAX` = unmatched) for unique integer keys
     * with `<= 254` build-side groups and no build payload (`RightOnly` / `Ungrouped`). */
    DenseU8 {
        base: u64,
        groups: Vec<u8>,
    },
    Sparse(HashMap<u64, usize>),
    StringTable {
        short: HashMap<u128, usize>,
        long: HashMap<Box<[u8]>, usize>,
    },
    TextInt {
        short_labels: HashMap<u128, u32>,
        long_labels: HashMap<Box<[u8]>, u32>,
        /** Packed `(label_id << 48) | int_key` table when `labels < 65536` and `int_key < 2^48`. */
        heads_packed: HashMap<u64, usize>,
        /** Fallback `(label_id, int_key)` table for wider label or integer ranges. */
        heads_wide: HashMap<(u32, u64), usize>,
    },
    FloatInt {
        /** Direct table for unique dense integer keys: `(canon_f64_bits, position)`,
         * with `u64::MAX` (a quiet NaN bit pattern) marking empty slots. */
        dense_base: u64,
        dense_unique: Vec<(u64, usize)>,
        /** Fallback `(int_key, canon_f64_bits) -> head position` for wide ranges or duplicates. */
        heads: HashMap<(u64, u64), usize>,
    },
}

/** Bitwise IEEE-754 key matching CoordinatorDB hash-join float equality (`pack_join_key`). */
#[inline]
pub(super) fn canon_f64_bits(v: f64) -> Option<u64> {
    Some(v.to_bits())
}

#[inline]
pub(super) fn column_f64_bits(column: &Column, row: usize) -> Result<Option<u64>> {
    if column.is_null(row) {
        return Ok(None);
    }
    let Some(v) = column.as_f64(row) else {
        return Ok(None);
    };
    Ok(canon_f64_bits(v))
}

#[inline]
pub(super) fn direct_short_string_key(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut buf = [0u8; 16];
    buf[0] = bytes.len() as u8;
    buf[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_ne_bytes(buf))
}

pub(super) enum DirectStringKey {
    Short(u128),
    Long(Box<[u8]>),
}

pub(super) struct DirectJoinTable {
    pub(super) left_key: EvalExpr,
    pub(super) key_type: DataType,
    pub(super) left_text_key: Option<EvalExpr>,
    pub(super) text_key_type: Option<DataType>,
    pub(super) left_float_key: Option<EvalExpr>,
    pub(super) float_key_type: Option<DataType>,
    pub(super) group_mode: DirectGroupMode,
    pub(super) preserve_build: bool,
    /** Preserve unmatched probe rows (`LEFT JOIN` unswapped or `RIGHT JOIN` swapped). */
    pub(super) preserve_probe: bool,
    /** Dictionary group ID for a NULL-padded right row when `preserve_probe` is true. */
    pub(super) unmatched_right_gid: Option<u32>,
    pub(super) index: DirectIndex,
    pub(super) next_rows: Vec<usize>,
    pub(super) row_groups: Vec<u32>,
    /** Build-side group IDs whose join key was NULL and therefore always emit an unmatched outer row. */
    pub(super) always_unmatched_groups: Vec<u32>,
    pub(super) right_positions: Vec<u32>,
    pub(super) right_payload: Option<Block>,
    pub(super) dictionary: Vec<Row>,
    pub(super) range: Option<(u64, u64)>,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) deadline: Option<std::time::Instant>,
}

impl DirectJoinTable {
    /** Unique keys have no links. Allocate the chain only on finding an actual duplicate. */
    pub(super) fn link_duplicate(
        &mut self,
        position: usize,
        next: usize,
        rows: usize,
        held: &mut Reservation,
    ) -> Result<()> {
        if self.next_rows.is_empty() {
            held.grow((rows * size_of::<usize>()) as u64)?;
            self.next_rows.resize(rows, usize::MAX);
        }
        self.next_rows[position] = next;
        Ok(())
    }
}

/**
 * Inverted form of a probe-side string join key shaped like
 * `concat(prefix, to_string(uint_col), suffix)` (or `prefix || to_string(uint_col) || suffix`, or
 * plain `to_string(uint_col)`).
 *
 * Base-10 formatting of unsigned integers is injective onto canonical decimal strings (no leading
 * zeros except `"0"`, no sign), so parsing the build-side `String` column once turns the join into
 * an exact integer key index without allocating or hashing strings on the probe side.
 */
pub(super) struct FormattedUintKey {
    pub(super) prefix: Box<[u8]>,
    pub(super) suffix: Box<[u8]>,
    pub(super) col: usize,
    pub(super) col_ty: DataType,
    pub(super) max_val: u64,
}

fn extract_formatted_uint_key(
    expr: &EvalExpr,
    probe_types: &[DataType],
) -> Option<FormattedUintKey> {
    fn flatten<'a>(e: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
        match e {
            EvalExpr::Concat { left, right } => {
                flatten(left, out);
                flatten(right, out);
            }
            EvalExpr::Func { kernel, args, .. }
                if kernel
                    .signature()
                    .is_some_and(|(name, ..)| name == "concat") =>
            {
                for arg in args {
                    flatten(arg, out);
                }
            }
            other => out.push(other),
        }
    }
    fn uint_col_of(e: &EvalExpr, probe_types: &[DataType]) -> Option<(usize, DataType, u64)> {
        let reg = match e {
            EvalExpr::Func { kernel, args, .. }
                if kernel
                    .signature()
                    .is_some_and(|(name, ..)| name == "to_string") =>
            {
                match args.as_slice() {
                    [EvalExpr::Column(reg)] => *reg,
                    _ => return None,
                }
            }
            EvalExpr::Cast { caster, operand }
                if matches!(caster.result_type().remove_nullable(), DataType::String) =>
            {
                match operand.as_ref() {
                    EvalExpr::Column(reg) => *reg,
                    _ => return None,
                }
            }
            _ => return None,
        };
        let ty = probe_types.get(reg)?.clone();
        let max_val = match ty.remove_nullable() {
            DataType::UInt8 => u64::from(u8::MAX),
            DataType::UInt16 => u64::from(u16::MAX),
            DataType::UInt32 => u64::from(u32::MAX),
            DataType::UInt64 => u64::MAX,
            _ => return None,
        };
        Some((reg, ty, max_val))
    }

    let mut parts = Vec::new();
    flatten(expr, &mut parts);
    let mut prefix = Vec::new();
    let mut suffix = Vec::new();
    let mut target: Option<(usize, DataType, u64)> = None;
    for part in parts {
        if let EvalExpr::Literal(Value::String(s)) = part {
            if target.is_none() {
                prefix.extend_from_slice(s);
            } else {
                suffix.extend_from_slice(s);
            }
        } else if target.is_none()
            && let Some(found) = uint_col_of(part, probe_types)
        {
            target = Some(found);
        } else {
            return None;
        }
    }
    let (col, col_ty, max_val) = target?;
    Some(FormattedUintKey {
        prefix: prefix.into_boxed_slice(),
        suffix: suffix.into_boxed_slice(),
        col,
        col_ty,
        max_val,
    })
}

#[inline]
pub(super) fn parse_canonical_uint(
    bytes: &[u8],
    prefix: &[u8],
    suffix: &[u8],
    max_val: u64,
) -> Option<u64> {
    let rest = bytes.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if rest.is_empty() || (rest.len() > 1 && rest[0] == b'0') {
        return None;
    }
    let mut acc = 0u64;
    for &b in rest {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    (acc <= max_val).then_some(acc)
}

pub(super) struct DirectJoinAggregate<'e> {
    pub(super) a: &'e coordinator_plan::Aggregate,
    pub(super) probe_agg: Arc<coordinator_plan::Aggregate>,
    pub(super) join: &'e Join,
    pub(super) probe_node: &'e PlanNode,
    pub(super) build_node: &'e PlanNode,
    pub(super) env: Env<'e>,
    pub(super) left: Box<dyn BlockCursor + 'e>,
    pub(super) left_profile_range: Option<(usize, usize)>,
    pub(super) right: Option<Box<dyn BlockCursor + 'e>>,
    pub(super) right_key: usize,
    pub(super) right_text_key: Option<usize>,
    pub(super) right_float_key: Option<usize>,
    pub(super) formatted_uint_key: Option<FormattedUintKey>,
    pub(super) right_groups: Vec<(EvalExpr, DataType)>,
    pub(super) right_args: BTreeSet<usize>,
    pub(super) ordered: bool,
    pub(super) preserve_build: bool,
    pub(super) preserve_probe: bool,
    pub(super) swapped: bool,
    pub(super) table: Option<DirectJoinTable>,
    pub(super) dictionary_index: Option<crate::hash_table::GroupTable>,
    pub(super) held: Option<Reservation>,
    pub(super) fallback: Option<Box<dyn BlockCursor + 'e>>,
    pub(super) output: Option<crate::ops::aggregate::GroupRows<'e>>,
    pub(super) done: bool,
}

impl<'e> DirectJoinAggregate<'e> {
    fn output_schema(&self) -> Arc<BlockSchema> {
        Arc::new(BlockSchema::new(
            self.a
                .group_types
                .iter()
                .cloned()
                .chain(
                    self.a
                        .aggregates
                        .iter()
                        .map(|call| call.bound.return_type.clone()),
                )
                .collect::<Vec<_>>(),
        ))
    }
}

impl BlockCursor for DirectJoinAggregate<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.output_schema())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if let Some(fallback) = &mut self.fallback {
            return fallback.next_block(rt);
        }
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            let has_budget = rt.query_settings().max_group_by_memory > 0
                || rt.query_settings().max_query_memory > 0;
            if has_budget
                && (!self.right_args.is_empty()
                    || self.table.as_ref().is_some_and(|table| {
                        !matches!(
                            table.group_mode,
                            DirectGroupMode::RightOnly | DirectGroupMode::Ungrouped
                        )
                    }))
                && let Some(mut fallback) = projected_join_aggregate(self.a, self.join, self.env)?
            {
                self.right.take();
                self.table.take();
                let block = fallback.next_block(rt)?;
                self.fallback = Some(fallback);
                return Ok(block);
            }
            let shared = self.build(rt)?;
            self.output = Some(self.probe(rt, shared)?);
            self.held.take();
        }
        let schema = self.output_schema();
        let next = self
            .output
            .as_mut()
            .ok_or_else(|| coordinator_types::Error::internal("direct aggregate output missing"))?
            .next_block(rt, schema)?;
        self.done = next.is_none();
        Ok(next)
    }
}
