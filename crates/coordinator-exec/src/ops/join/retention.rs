/*!
 * Direct bitmask retention counting for distinct-CTE date-shifted self-joins of the form:
 *
 * ```sql
 * WITH active_days AS (SELECT DISTINCT user_id, to_date(ts) AS day FROM src)
 * SELECT a.day, countIf(b.user_id > 0)
 * FROM active_days AS a
 * LEFT JOIN active_days AS b
 *   ON a.user_id = b.user_id AND add_days(a.day, 1) = b.day
 * GROUP BY a.day
 * ```
 *
 * Instead of materializing the deduplicated CTE twice and building a composite hash join
 * over every `(entity_id, day)` pair, scans `src` once in parallel into compact per-entity
 * active-day bitmasks and counts retained entities with a single bit-shift intersection
 * (`mask & (mask >> delta)`).
 */

use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{AggregateCall, EvalExpr};
use coordinator_functions::TableFunctionContext;
use coordinator_plan::{Aggregate, CtePlan, Join, JoinStrategy, JoinType, PlanNode};
use coordinator_types::{
    ArithmeticOp, Collation, ComparisonOp, DataType, Error, IntervalKind, Result, Value,
};

use crate::env::Env;
use crate::executor::BlockCursor;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::run_scan_workers;
use crate::runtime::Runtime;

/** Dense entity-table span limit (262,144 entities × 8 bytes = 2 MiB per worker). */
const DENSE_ID_SPAN_LIMIT: u64 = 262_144;

/** Which count each output aggregate computes for a grouped retention day. */
#[derive(Clone, Copy)]
enum RetentionMetric {
    /** Distinct entities active on the grouped day (`LEFT JOIN` `count()`). */
    ActiveOnDay,
    /** Distinct entities active on both `day` and `day + delta`. */
    RetainedAll,
    /** Distinct entities with `entity_id > 0` active on both `day` and `day + delta`. */
    RetainedPositive,
}

struct OutputMetric {
    metric: RetentionMetric,
    signed: bool,
}

/**
 * Detect and build a direct retention-counting cursor when `a` groups by a `Date` column
 * over a `DISTINCT` CTE self-join matching `(entity_id, day + delta)`.
 *
 * # Errors
 *
 * Propagates block schema or memory reservation errors during execution.
 *
 * # Returns
 *
 * `Ok(Some(cursor))` when the plan matches the exact retention self-join contract, or
 * `Ok(None)` to fall back to the general join-aggregate path.
 */
pub(super) fn build<'e>(
    a: &'e Aggregate,
    join: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let is_left = match join.join_type {
        JoinType::Left => true,
        JoinType::Inner => false,
        _ => return Ok(None),
    };
    if a.phase != coordinator_plan::AggregatePhase::Single
        || join.on.is_some()
        || a.having.is_some()
        || !a.grouping_sets.is_empty()
        || a.totals_set_id.is_some()
        || a.group_by.len() != 1
        || a.group_types != [DataType::Date]
        || a.group_collations != [Collation::Binary]
        || a.aggregates.is_empty()
    {
        return Ok(None);
    }
    let (PlanNode::CteScan { id: left_cte, .. }, PlanNode::CteScan { id: right_cte, .. }) =
        (join.left.as_ref(), join.right.as_ref())
    else {
        return Ok(None);
    };
    if left_cte != right_cte {
        return Ok(None);
    }
    let Some(CtePlan::Materialized { body, .. }) = env.plan.ctes.get(*left_cte) else {
        return Ok(None);
    };
    let distinct_node = match body {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::Distinct {
        input: source_plan,
        column_types,
        column_collations,
    } = distinct_node
    else {
        return Ok(None);
    };
    if column_types.len() != 2 || !column_collations.iter().all(|c| c.is_binary()) {
        return Ok(None);
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        key_collations,
    } = &join.strategy
    else {
        return Ok(None);
    };
    if left_keys.len() != 2
        || right_keys.len() != 2
        || key_types.len() != 2
        || !key_collations.iter().all(|c| c.is_binary())
    {
        return Ok(None);
    }
    // Identify which of the two CTE columns is the unsigned entity ID and which is the Date.
    let (id_col, day_col) = match (&column_types[0], &column_types[1]) {
        (id_ty, DataType::Date) if is_nonnull_unsigned(id_ty) => (0usize, 1usize),
        (DataType::Date, id_ty) if is_nonnull_unsigned(id_ty) => (1usize, 0usize),
        _ => return Ok(None),
    };
    // Match one key pair as `a.id = b.id` and the other as `a.day + left_off = b.day + right_off`.
    let mut id_matched = false;
    let mut day_delta: Option<i64> = None;
    for ((lk, rk), ty) in left_keys.iter().zip(right_keys).zip(key_types) {
        if !id_matched
            && matches!((lk, rk), (EvalExpr::Column(l), EvalExpr::Column(r)) if *l == id_col && *r == id_col)
            && is_nonnull_unsigned(ty)
        {
            id_matched = true;
            continue;
        }
        if day_delta.is_none()
            && *ty == DataType::Date
            && let (Some(l_off), Some(r_off)) = (
                extract_date_offset(lk, day_col),
                extract_date_offset(rk, day_col),
            )
        {
            let delta = l_off.checked_sub(r_off);
            if let Some(delta) = delta
                && delta != 0
                && delta.abs() <= 3650
            {
                day_delta = Some(delta);
                continue;
            }
        }
        return Ok(None);
    }
    let (true, Some(mut delta)) = (id_matched, day_delta) else {
        return Ok(None);
    };
    // Check GROUP BY is `a.day` (or `b.day` for symmetric INNER JOIN).
    let EvalExpr::Column(group_reg) = a.group_by[0] else {
        return Ok(None);
    };
    if group_reg == day_col {
        // Grouped on left day `a.day`; match exists iff `a.day + delta` is also active.
    } else if !is_left && group_reg == join.left_width + day_col {
        // Grouped on right day `b.day` in an inner join; match exists iff `b.day - delta` is active.
        delta = -delta;
    } else {
        return Ok(None);
    }
    let right_id_reg = join.left_width + id_col;
    let mut metrics = Vec::with_capacity(a.aggregates.len());
    for call in &a.aggregates {
        let Some(metric) = classify_aggregate(call, is_left, join.left_width, right_id_reg) else {
            return Ok(None);
        };
        metrics.push(metric);
    }
    let mut out_types = Vec::with_capacity(1 + a.aggregates.len());
    out_types.push(DataType::Date);
    for call in &a.aggregates {
        out_types.push(call.bound.return_type.clone());
    }
    Ok(Some(Box::new(RetentionCursor {
        source: source_plan,
        env,
        id_col,
        day_col,
        delta,
        is_left,
        metrics,
        schema: Arc::new(BlockSchema::new(out_types)),
        done: false,
    })))
}

fn is_nonnull_unsigned(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    )
}

fn eval_const_value(expr: &EvalExpr) -> Option<Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v.clone()),
        EvalExpr::Cast { caster, operand } => caster.cast(eval_const_value(operand)?).ok(),
        _ => None,
    }
}

fn literal_i64(expr: &EvalExpr) -> Option<i64> {
    match eval_const_value(expr)? {
        Value::Int64(v) => Some(v),
        Value::UInt64(v) => i64::try_from(v).ok(),
        _ => None,
    }
}

fn extract_date_offset(expr: &EvalExpr, expected_col: usize) -> Option<i64> {
    match expr {
        EvalExpr::Column(c) if *c == expected_col => Some(0),
        EvalExpr::Func { kernel, args, .. } => {
            let (name, types, _) = kernel.signature()?;
            if types.len() != 2 || types[0] != DataType::Date || !types[1].is_integer() {
                return None;
            }
            let [EvalExpr::Column(c), step_expr] = args.as_slice() else {
                return None;
            };
            if *c != expected_col {
                return None;
            }
            let raw = literal_i64(step_expr)?;
            match name {
                "add_days" => Some(raw),
                "subtract_days" => raw.checked_neg(),
                "add_weeks" => raw.checked_mul(7),
                "subtract_weeks" => raw.checked_mul(-7),
                _ => None,
            }
        }
        EvalExpr::Arith {
            op: op @ (ArithmeticOp::Plus | ArithmeticOp::Minus),
            call,
            left,
            right,
        } => {
            let EvalExpr::Column(c) = left.as_ref() else {
                return None;
            };
            if *c != expected_col || call.result_type() != &DataType::Date {
                return None;
            }
            let [left_ty, right_ty] = call.arg_types() else {
                return None;
            };
            if *left_ty != DataType::Date {
                return None;
            }
            let raw = literal_i64(right)?;
            let days = match right_ty {
                DataType::Interval(IntervalKind::Day) => raw,
                DataType::Interval(IntervalKind::Week) => raw.checked_mul(7)?,
                ty if ty.is_integer() => raw,
                _ => return None,
            };
            if *op == ArithmeticOp::Plus {
                Some(days)
            } else {
                days.checked_neg()
            }
        }
        _ => None,
    }
}

fn unwrap_column_ref(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(r) => Some(*r),
        EvalExpr::Cast { caster, operand } if caster.is_identity() => unwrap_column_ref(operand),
        _ => None,
    }
}

fn classify_right_match_predicate(
    expr: &EvalExpr,
    left_width: usize,
    right_id_reg: usize,
) -> Option<RetentionMetric> {
    match expr {
        EvalExpr::NotNull(inner) => match unwrap_column_ref(inner) {
            Some(r) if r >= left_width => Some(RetentionMetric::RetainedAll),
            _ => None,
        },
        EvalExpr::Compare {
            op,
            null_safe: false,
            left,
            right,
            ..
        } => match (op, unwrap_column_ref(left), unwrap_column_ref(right)) {
            (ComparisonOp::Greater | ComparisonOp::NotEquals, Some(r), _)
                if r == right_id_reg && literal_i64(right) == Some(0) =>
            {
                Some(RetentionMetric::RetainedPositive)
            }
            (ComparisonOp::Less | ComparisonOp::NotEquals, _, Some(r))
                if r == right_id_reg && literal_i64(left) == Some(0) =>
            {
                Some(RetentionMetric::RetainedPositive)
            }
            _ => None,
        },
        _ => None,
    }
}

fn classify_aggregate(
    call: &AggregateCall,
    is_left: bool,
    left_width: usize,
    right_id_reg: usize,
) -> Option<OutputMetric> {
    if call.distinct || !call.order_by.is_empty() {
        return None;
    }
    let signed = match call.bound.return_type {
        DataType::UInt64 => false,
        DataType::Int64 => true,
        _ => return None,
    };
    if call.func.is_row_count() {
        if call.args.is_empty() {
            let metric = match &call.filter {
                None => {
                    if is_left {
                        RetentionMetric::ActiveOnDay
                    } else {
                        RetentionMetric::RetainedAll
                    }
                }
                Some(filter) => classify_right_match_predicate(filter, left_width, right_id_reg)?,
            };
            return Some(OutputMetric { metric, signed });
        }
        if call.filter.is_none()
            && let [EvalExpr::Column(r)] = call.args.as_slice()
        {
            if *r >= left_width {
                if !is_left || call.arg_types.first().is_some_and(DataType::holds_null) {
                    return Some(OutputMetric {
                        metric: RetentionMetric::RetainedAll,
                        signed,
                    });
                }
                return Some(OutputMetric {
                    metric: RetentionMetric::ActiveOnDay,
                    signed,
                });
            }
            return Some(OutputMetric {
                metric: if is_left {
                    RetentionMetric::ActiveOnDay
                } else {
                    RetentionMetric::RetainedAll
                },
                signed,
            });
        }
        return None;
    }
    // Support standard SQL `sum(CASE WHEN b.user_id IS NOT NULL / > 0 THEN 1 ELSE 0 END)`.
    if call.filter.is_none()
        && call.bound.kernel.is_unsigned_sum()
        && let [
            EvalExpr::Case {
                operand: None,
                whens,
                else_expr: Some(else_expr),
                ..
            },
        ] = call.args.as_slice()
        && whens.len() == 1
        && whens[0].cmp.is_none()
        && literal_i64(&whens[0].then) == Some(1)
        && literal_i64(else_expr) == Some(0)
    {
        let metric = classify_right_match_predicate(&whens[0].when, left_width, right_id_reg)?;
        return Some(OutputMetric { metric, signed });
    }
    None
}

struct RetentionCursor<'e> {
    source: &'e PlanNode,
    env: Env<'e>,
    id_col: usize,
    day_col: usize,
    delta: i64,
    is_left: bool,
    metrics: Vec<OutputMetric>,
    schema: Arc<BlockSchema>,
    done: bool,
}

struct WorkerState {
    base_day: Option<u16>,
    min_day: u16,
    max_day: u16,
    dense: Option<(u64, Vec<u64>)>,
    sparse: hashbrown::HashMap<u64, u64>,
    overflow: Vec<(u64, u16)>,
    held: Reservation,
}

impl WorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            base_day: None,
            min_day: u16::MAX,
            max_day: 0,
            dense: None,
            sparse: hashbrown::HashMap::new(),
            overflow: Vec::new(),
            held: Reservation::batched(memory),
        }
    }

    fn init_bounds(&mut self, ids: &Column, days: &Column) -> Result<()> {
        if self.base_day.is_some() || ids.is_empty() {
            return Ok(());
        }
        let mut lo_day = u16::MAX;
        for_each_date(days, |_, d| {
            lo_day = lo_day.min(d);
            Ok(())
        })?;
        // Leave a small negative margin so slightly out-of-order timestamps still fit in 64 days.
        self.base_day = Some(lo_day.saturating_sub(8));

        if ids.len() >= 32 {
            let mut lo = u64::MAX;
            let mut hi = 0u64;
            super::super::aggregate::for_each_u64(ids, |_, v| {
                lo = lo.min(v);
                hi = hi.max(v);
                Ok(())
            })?;
            if lo <= hi && hi - lo < DENSE_ID_SPAN_LIMIT {
                let len = (hi - lo) as usize + 1;
                self.held.grow((len * size_of::<u64>()) as u64)?;
                self.dense = Some((lo, vec![0u64; len]));
            }
        }
        Ok(())
    }

    #[inline]
    fn record_mask(&mut self, id: u64, bit: u64) -> Result<()> {
        if let Some((base, ref mut masks)) = self.dense {
            if let Some(off) = id.checked_sub(base) {
                let idx = off as usize;
                if idx < masks.len() {
                    masks[idx] |= bit;
                    return Ok(());
                }
                if off < DENSE_ID_SPAN_LIMIT {
                    let new_len = (idx + 1)
                        .next_power_of_two()
                        .min(DENSE_ID_SPAN_LIMIT as usize);
                    self.held
                        .grow(((new_len - masks.len()) * size_of::<u64>()) as u64)?;
                    masks.resize(new_len, 0);
                    masks[idx] |= bit;
                    return Ok(());
                }
            } else if let Some(grow_lo) = base.checked_sub(id)
                && (masks.len() as u64).saturating_add(grow_lo) <= DENSE_ID_SPAN_LIMIT
            {
                let shift = grow_lo as usize;
                let old_len = masks.len();
                self.held.grow((shift * size_of::<u64>()) as u64)?;
                masks.resize(old_len + shift, 0);
                masks.copy_within(0..old_len, shift);
                masks[..shift].fill(0);
                masks[0] |= bit;
                if let Some((base_slot, _)) = self.dense.as_mut() {
                    *base_slot = id;
                }
                return Ok(());
            }
            // Demote dense table into sparse map when entity IDs exceed the dense span.
            if let Some((base, old_masks)) = self.dense.take() {
                for (i, mask) in old_masks.into_iter().enumerate() {
                    if mask != 0 {
                        self.held.grow(size_of::<(u64, u64)>() as u64)?;
                        *self.sparse.entry(base + i as u64).or_insert(0) |= mask;
                    }
                }
            }
        }
        match self.sparse.entry(id) {
            hashbrown::hash_map::Entry::Occupied(mut e) => *e.get_mut() |= bit,
            hashbrown::hash_map::Entry::Vacant(e) => {
                self.held.grow(size_of::<(u64, u64)>() as u64)?;
                e.insert(bit);
            }
        }
        Ok(())
    }

    #[cold]
    fn record_slow(&mut self, id: u64, day: u16) -> Result<()> {
        self.min_day = self.min_day.min(day);
        self.max_day = self.max_day.max(day);
        let base_day = *self.base_day.get_or_insert_with(|| day.saturating_sub(8));
        if day >= base_day && (day - base_day) < 64 {
            let bit = 1u64 << (day - base_day);
            self.record_mask(id, bit)
        } else {
            self.held.grow(size_of::<(u64, u16)>() as u64)?;
            self.overflow.push((id, day));
            Ok(())
        }
    }

    fn ingest_block(&mut self, block: &Block, id_col: usize, day_col: usize) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let ids = block.column(id_col)?;
        let days = block.column(day_col)?;
        self.init_bounds(ids, days)?;
        let base_day = self.base_day.expect("base_day initialized");
        if let (Some((id_buf, id_sel)), Some((day_buf, day_sel))) = (ids.buffer(), days.buffer()) {
            let id_view = id_buf.view();
            let day_view = day_buf.view();
            if id_view.nulls.is_none()
                && day_view.nulls.is_none()
                && let (ColumnView::UInt64(id_vals), ColumnView::UInt16(day_vals)) =
                    (id_view.values, day_view.values)
                && let (Some(id_slice), Some(day_slice)) =
                    (id_sel.contiguous(id_vals), day_sel.contiguous(day_vals))
                && let Some((base_id, ref mut masks)) = self.dense
            {
                let mut lo_day = self.min_day;
                let mut hi_day = self.max_day;
                let masks_len = masks.len() as u64;
                let mut fast_end = 0usize;
                for (i, (&id, &day)) in id_slice.iter().zip(day_slice).enumerate() {
                    let id_off = id.wrapping_sub(base_id);
                    let day_off = day.wrapping_sub(base_day);
                    if id_off < masks_len && day_off < 64 {
                        masks[id_off as usize] |= 1u64 << day_off;
                        lo_day = lo_day.min(day);
                        hi_day = hi_day.max(day);
                        fast_end = i + 1;
                    } else {
                        break;
                    }
                }
                self.min_day = lo_day;
                self.max_day = hi_day;
                for (&id, &day) in id_slice[fast_end..].iter().zip(&day_slice[fast_end..]) {
                    self.record_slow(id, day)?;
                }
                return Ok(());
            }
        }
        let mut day_vec = Vec::with_capacity(block.rows());
        for_each_date(days, |_, d| {
            day_vec.push(d);
            Ok(())
        })?;
        super::super::aggregate::for_each_u64(ids, |row, id| self.record_slow(id, day_vec[row]))
    }
}

fn for_each_date(column: &Column, mut visit: impl FnMut(usize, u16) -> Result<()>) -> Result<()> {
    if let Some((buffer, selection)) = column.buffer() {
        let view = buffer.view();
        if view.nulls.is_none()
            && let ColumnView::UInt16(values) = view.values
        {
            if let Some(dense) = selection.contiguous(values) {
                for (row, &day) in dense.iter().enumerate() {
                    visit(row, day)?;
                }
                return Ok(());
            }
            if let coordinator_columns::RowSelection::Indices(indices) = selection {
                for (row, &src) in indices.iter().enumerate() {
                    visit(row, values[src as usize])?;
                }
                return Ok(());
            }
        }
    }
    for row in 0..column.len() {
        let day = column
            .as_u64(row)
            .ok_or_else(|| Error::internal("retention cursor expected non-null Date column"))?
            as u16;
        visit(row, day)?;
    }
    Ok(())
}

impl BlockCursor for RetentionCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        rt.check_deadline()?;
        let id_col = self.id_col;
        let day_col = self.day_col;
        let memory = rt.memory().clone();
        let workers = if let Some(states) = run_scan_workers(
            self.source,
            self.env,
            rt,
            move || Ok(WorkerState::new(&memory)),
            move |state, block, _, ctx| {
                ctx.check_deadline()?;
                state.ingest_block(&block, id_col, day_col)
            },
        )? {
            states
        } else {
            let Some(mut cursor) = super::super::block::build(self.source, self.env, &[])? else {
                return Err(Error::internal(
                    "retention cursor could not build block source",
                ));
            };
            let mut state = WorkerState::new(rt.memory());
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                state.ingest_block(&block, id_col, day_col)?;
            }
            vec![state]
        };

        let non_empty: Vec<WorkerState> = workers
            .into_iter()
            .filter(|w| w.base_day.is_some())
            .collect();
        if non_empty.is_empty() {
            return Ok(None);
        }

        let need_active = self
            .metrics
            .iter()
            .any(|m| matches!(m.metric, RetentionMetric::ActiveOnDay));
        let need_ret_all = !self.is_left
            || self
                .metrics
                .iter()
                .any(|m| matches!(m.metric, RetentionMetric::RetainedAll));
        let need_ret_pos = self
            .metrics
            .iter()
            .any(|m| matches!(m.metric, RetentionMetric::RetainedPositive));

        let (Some(global_min_day), Some(global_max_day)) = (
            non_empty.iter().map(|w| w.min_day).min(),
            non_empty.iter().map(|w| w.max_day).max(),
        ) else {
            return Ok(None);
        };
        let no_overflow = non_empty.iter().all(|w| w.overflow.is_empty());
        let fits_u64_days = no_overflow
            && (global_max_day as u32 - global_min_day as u32) < 64
            && self.delta.abs() < 64
            && (global_min_day as i64 + self.delta) >= 0
            && (global_max_day as i64 + self.delta) <= u16::MAX as i64;

        let (out_days, out_active, out_ret_all, out_ret_pos) = if fits_u64_days
            && non_empty
                .iter()
                .all(|w| w.sparse.is_empty() && w.dense.is_some())
            && let Some((min_id, max_id)) =
                non_empty
                    .iter()
                    .try_fold((u64::MAX, 0u64), |(lo, hi), w| -> Option<(u64, u64)> {
                        let (base, masks) = w.dense.as_ref()?;
                        let end = base.checked_add(masks.len() as u64)?;
                        Some((lo.min(*base), hi.max(end)))
                    })
            && max_id.saturating_sub(min_id) <= DENSE_ID_SPAN_LIMIT
        {
            // Fast path: merge worker masks by shift-and-OR into one L2-resident dense array.
            let span = (max_id - min_id) as usize;
            let mut merged_held = Reservation::batched(rt.memory());
            merged_held.grow((span * size_of::<u64>()) as u64)?;
            let mut merged = vec![0u64; span];
            for w in non_empty {
                rt.check_deadline()?;
                let (Some(w_base_day), Some((base_id, masks))) = (w.base_day, w.dense) else {
                    continue;
                };
                let id_shift = (base_id - min_id) as usize;
                let dst = &mut merged[id_shift..id_shift + masks.len()];
                if w_base_day >= global_min_day {
                    let d_shift = (w_base_day - global_min_day) as u32;
                    if d_shift == 0 {
                        for (d, s) in dst.iter_mut().zip(masks) {
                            *d |= s;
                        }
                    } else {
                        for (d, s) in dst.iter_mut().zip(masks) {
                            *d |= s << d_shift;
                        }
                    }
                } else {
                    let d_shift = (global_min_day - w_base_day) as u32;
                    for (d, s) in dst.iter_mut().zip(masks) {
                        *d |= s >> d_shift;
                    }
                }
            }
            let mut day_present = 0u64;
            let mut active = [0u64; 64];
            let mut ret_all = [0u64; 64];
            let mut ret_pos = [0u64; 64];
            let shift = self.delta.unsigned_abs() as u32;
            let positive_delta = self.delta > 0;
            for (off, &mask) in merged.iter().enumerate() {
                if mask == 0 {
                    continue;
                }
                let id = min_id + off as u64;
                day_present |= mask;
                if need_active {
                    let mut m = mask;
                    while m != 0 {
                        active[m.trailing_zeros() as usize] += 1;
                        m &= m - 1;
                    }
                }
                let ret = if positive_delta {
                    mask & (mask >> shift)
                } else {
                    mask & (mask << shift)
                };
                if ret != 0 {
                    if need_ret_all {
                        let mut m = ret;
                        while m != 0 {
                            ret_all[m.trailing_zeros() as usize] += 1;
                            m &= m - 1;
                        }
                    }
                    if need_ret_pos && id > 0 {
                        let mut m = ret;
                        while m != 0 {
                            ret_pos[m.trailing_zeros() as usize] += 1;
                            m &= m - 1;
                        }
                    }
                }
            }
            let mut days = Vec::new();
            let mut act = Vec::new();
            let mut ra = Vec::new();
            let mut rp = Vec::new();
            let mut m = day_present;
            while m != 0 {
                let d = m.trailing_zeros() as usize;
                m &= m - 1;
                if !self.is_left && ret_all[d] == 0 {
                    continue;
                }
                days.push(global_min_day + d as u16);
                act.push(active[d]);
                ra.push(ret_all[d]);
                rp.push(ret_pos[d]);
            }
            (days, act, ra, rp)
        } else {
            // Exact general merge for wide date spans (> 64 days) or sparse entity IDs.
            let mut merge_held = Reservation::batched(rt.memory());
            let mut per_entity: hashbrown::HashMap<u64, Vec<u16>> = hashbrown::HashMap::new();
            let push_mask = |per_entity: &mut hashbrown::HashMap<u64, Vec<u16>>,
                             id: u64,
                             base_day: u16,
                             mut mask: u64,
                             held: &mut Reservation|
             -> Result<()> {
                let entry = per_entity.entry(id).or_default();
                let before = entry.capacity();
                while mask != 0 {
                    let bit = mask.trailing_zeros() as u16;
                    mask &= mask - 1;
                    entry.push(base_day + bit);
                }
                if entry.capacity() > before {
                    held.grow(((entry.capacity() - before) * size_of::<u16>()) as u64)?;
                }
                Ok(())
            };
            for w in non_empty {
                rt.check_deadline()?;
                let Some(base_day) = w.base_day else {
                    continue;
                };
                if let Some((base_id, masks)) = w.dense {
                    for (i, mask) in masks.into_iter().enumerate() {
                        if mask != 0 {
                            push_mask(
                                &mut per_entity,
                                base_id + i as u64,
                                base_day,
                                mask,
                                &mut merge_held,
                            )?;
                        }
                    }
                }
                for (id, mask) in w.sparse {
                    if mask != 0 {
                        push_mask(&mut per_entity, id, base_day, mask, &mut merge_held)?;
                    }
                }
                for (id, day) in w.overflow {
                    let entry = per_entity.entry(id).or_default();
                    let before = entry.capacity();
                    entry.push(day);
                    if entry.capacity() > before {
                        merge_held.grow(((entry.capacity() - before) * size_of::<u16>()) as u64)?;
                    }
                }
            }
            let mut by_day: BTreeMap<u16, (u64, u64, u64)> = BTreeMap::new();
            let shift_u16 = self.delta as u16;
            for (id, mut days) in per_entity {
                days.sort_unstable();
                days.dedup();
                for &day in &days {
                    let target = day.wrapping_add(shift_u16);
                    let matched = days.binary_search(&target).is_ok();
                    if !self.is_left && !matched {
                        continue;
                    }
                    let counts = by_day.entry(day).or_insert((0, 0, 0));
                    counts.0 += 1;
                    if matched {
                        counts.1 += 1;
                        if id > 0 {
                            counts.2 += 1;
                        }
                    }
                }
            }
            let mut days = Vec::with_capacity(by_day.len());
            let mut act = Vec::with_capacity(by_day.len());
            let mut ra = Vec::with_capacity(by_day.len());
            let mut rp = Vec::with_capacity(by_day.len());
            for (day, (a, r_all, r_pos)) in by_day {
                days.push(day);
                act.push(a);
                ra.push(r_all);
                rp.push(r_pos);
            }
            (days, act, ra, rp)
        };

        if out_days.is_empty() {
            return Ok(None);
        }
        let rows = out_days.len();
        let mut columns = Vec::with_capacity(1 + self.metrics.len());
        columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_dates(
            out_days,
        )))));
        for spec in &self.metrics {
            let src = match spec.metric {
                RetentionMetric::ActiveOnDay => &out_active,
                RetentionMetric::RetainedAll => &out_ret_all,
                RetentionMetric::RetainedPositive => &out_ret_pos,
            };
            let buf = if spec.signed {
                ColumnBuffer::from_i64(src.iter().map(|&v| v as i64).collect())
            } else {
                ColumnBuffer::from_u64(src.clone())
            };
            columns.push(Some(Column::new(Arc::new(buf))));
        }
        Ok(Some(Block::new(Arc::clone(&self.schema), columns, rows)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{ArgType, ArithSource, CastMode, Caster, CompareSource};

    fn date_arith(op: ArithmeticOp, rhs_ty: DataType, rhs_val: Value) -> EvalExpr {
        let call = ArithSource::dispatch(
            op,
            ArgType::column(&DataType::Date),
            ArgType::constant(&rhs_ty),
        )
        .unwrap();
        EvalExpr::Arith {
            op,
            call: Arc::new(call),
            left: Box::new(EvalExpr::Column(1)),
            right: Box::new(EvalExpr::Literal(rhs_val)),
        }
    }

    #[test]
    fn extract_date_offset_respects_interval_units() {
        assert_eq!(
            extract_date_offset(
                &date_arith(
                    ArithmeticOp::Plus,
                    DataType::Interval(IntervalKind::Day),
                    Value::Int64(3)
                ),
                1
            ),
            Some(3)
        );
        assert_eq!(
            extract_date_offset(
                &date_arith(
                    ArithmeticOp::Minus,
                    DataType::Interval(IntervalKind::Day),
                    Value::Int64(2)
                ),
                1
            ),
            Some(-2)
        );
        assert_eq!(
            extract_date_offset(
                &date_arith(
                    ArithmeticOp::Plus,
                    DataType::Interval(IntervalKind::Week),
                    Value::Int64(1)
                ),
                1
            ),
            Some(7)
        );
        assert_eq!(
            extract_date_offset(
                &date_arith(
                    ArithmeticOp::Minus,
                    DataType::Interval(IntervalKind::Week),
                    Value::Int64(2)
                ),
                1
            ),
            Some(-14)
        );
        assert_eq!(
            extract_date_offset(
                &date_arith(ArithmeticOp::Plus, DataType::Int32, Value::Int64(5)),
                1
            ),
            Some(5)
        );
        for unit in [
            IntervalKind::Month,
            IntervalKind::Quarter,
            IntervalKind::Year,
        ] {
            assert_eq!(
                extract_date_offset(
                    &date_arith(
                        ArithmeticOp::Plus,
                        DataType::Interval(unit),
                        Value::Int64(1)
                    ),
                    1
                ),
                None,
                "variable-length interval {unit:?} must not use a fixed day shift"
            );
        }
    }

    #[test]
    fn literal_i64_and_predicate_classifier_respect_non_identity_casts() {
        let narrow = Caster::new(&DataType::Int64, &DataType::UInt8, CastMode::Cast).unwrap();
        let wrapped = EvalExpr::Cast {
            caster: Arc::new(narrow),
            operand: Box::new(EvalExpr::Literal(Value::Int64(256))),
        };
        assert_eq!(literal_i64(&wrapped), Some(0));

        let nullable_u64 = DataType::UInt64.make_nullable();
        let lossy_col = EvalExpr::Cast {
            caster: Arc::new(
                Caster::new(
                    &nullable_u64,
                    &DataType::UInt8.make_nullable(),
                    CastMode::Cast,
                )
                .unwrap(),
            ),
            operand: Box::new(EvalExpr::Column(2)),
        };
        let cmp = EvalExpr::Compare {
            op: ComparisonOp::Greater,
            null_safe: false,
            call: Arc::new(
                CompareSource::dispatch(
                    ComparisonOp::Greater,
                    Collation::Binary,
                    ArgType::column(&DataType::UInt8.make_nullable()),
                    ArgType::constant(&DataType::UInt8),
                )
                .unwrap(),
            ),
            left: Box::new(lossy_col),
            right: Box::new(EvalExpr::Literal(Value::UInt64(0))),
        };
        assert!(classify_right_match_predicate(&cmp, 2, 2).is_none());

        let fallible_not_null = EvalExpr::NotNull(Box::new(EvalExpr::Cast {
            caster: Arc::new(
                Caster::new(&nullable_u64, &DataType::UInt8, CastMode::AccurateOrNull).unwrap(),
            ),
            operand: Box::new(EvalExpr::Column(2)),
        }));
        assert!(classify_right_match_predicate(&fallible_not_null, 2, 2).is_none());

        let id_cast = EvalExpr::Cast {
            caster: Arc::new(Caster::new(&nullable_u64, &nullable_u64, CastMode::Cast).unwrap()),
            operand: Box::new(EvalExpr::Column(2)),
        };
        assert!(matches!(
            classify_right_match_predicate(&EvalExpr::NotNull(Box::new(id_cast)), 2, 2),
            Some(RetentionMetric::RetainedAll)
        ));
    }
}
