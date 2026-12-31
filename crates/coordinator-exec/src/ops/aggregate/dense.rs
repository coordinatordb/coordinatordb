/*! Dense multi-group aggregation states and shared exact-quantile coordination. */
use std::borrow::Cow;
use std::mem::size_of;

use coordinator_columns::{Block, Column, ColumnView, RowSelection};
use coordinator_expr::{EvalContext, EvalExpr, new_group_aggregate};
use coordinator_plan::{Aggregate, AggregatePhase};
use coordinator_types::{DataType, Error, Result, Row, Value};

use crate::hash_table::{GroupTable, KeyBatch};
use crate::memory::{Reservation, row_bytes};

use super::block_cursor::{
    byte_group_keys, count_frequencies, count_key_frequencies, date_label_frequencies,
    frequency_heads, run_boundaries, step_dense_call,
};

/** Keys and dense aggregate states produced independently by one aggregation worker. */
pub(in crate::ops) struct DenseGroups {
    pub(super) keys: Vec<Row>,
    pub(super) numeric: Option<Vec<Option<u64>>>,
    pub(super) first: Vec<u128>,
    pub(super) track_first: bool,
    pub(super) seen_groups: usize,
    pub(super) states: Vec<Box<dyn coordinator_expr::GroupAggregate>>,
    pub(super) index: Option<GroupTable>,
    pub(super) held: Reservation,
}

impl DenseGroups {
    pub(in crate::ops) fn new(a: &Aggregate, memory: &crate::memory::MemoryTracker) -> Self {
        Self::with_index(
            a,
            memory,
            GroupTable::new(&a.group_types, &a.group_collations),
        )
    }

    /** Partitioned integer hashes are sparse even when the original keys are consecutive. */
    pub(in crate::ops) fn partitioned(
        a: &Aggregate,
        memory: &crate::memory::MemoryTracker,
    ) -> Self {
        let mut groups = Self::new(a, memory);
        if let Some(GroupTable::U64 { direct, .. }) = &mut groups.index {
            *direct = None;
        }
        groups
    }
}

/** Zero-byte placeholder state for exact `Float64` quantile calls satisfied by a shared leader. */
struct SharedQuantileFollower {
    groups: usize,
}

impl coordinator_expr::GroupAggregate for SharedQuantileFollower {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn is_noop_follower(&self) -> bool {
        true
    }

    fn groups(&self) -> usize {
        self.groups
    }

    fn add_groups(&mut self, count: usize) {
        self.groups += count;
    }

    fn step_groups_block(
        &mut self,
        _: &[u32],
        _: &[Column],
        _: &mut dyn coordinator_expr::FnContext,
    ) -> Result<()> {
        Ok(())
    }

    fn merge_from(
        &mut self,
        _: &dyn coordinator_expr::GroupAggregate,
        _: &[(u32, u32)],
    ) -> Result<()> {
        Ok(())
    }

    fn finalize(&mut self, _: usize, _: &mut dyn coordinator_expr::FnContext) -> Result<Value> {
        Err(Error::internal(
            "shared exact quantile follower finalized without leader",
        ))
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/** Coordinates multiple exact `Float64` quantile calls over the exact same argument and filter. */
pub(super) struct SharedQuantilePlan {
    is_follower: Vec<bool>,
    shared_member: Vec<bool>,
    leaders: Vec<(usize, Vec<(usize, f64)>)>,
}

pub(super) fn shared_quantile_plan(a: &Aggregate) -> Option<SharedQuantilePlan> {
    if a.phase != AggregatePhase::Single || a.aggregates.len() < 2 {
        return None;
    }
    let n = a.aggregates.len();
    let mut is_follower = vec![false; n];
    let mut shared_member = vec![false; n];
    let mut leaders: Vec<(usize, Vec<(usize, f64)>)> = Vec::new();
    let mut visited = vec![false; n];
    for i in 0..n {
        if visited[i] {
            continue;
        }
        let call_i = &a.aggregates[i];
        if call_i.distinct || !call_i.order_by.is_empty() {
            continue;
        }
        let Some(level_i) = call_i.bound.kernel.exact_float_quantile_level() else {
            continue;
        };
        // Only deterministic, side-effect-free arguments and filters may share one evaluation;
        // skipping a follower over e.g. `randCanonical()` or `nextval()` would drop calls and
        // correlate independent samples.
        if !call_i.args.iter().all(coordinator_plan::runs_anywhere)
            || call_i
                .filter
                .as_ref()
                .is_some_and(|filter| !coordinator_plan::runs_anywhere(filter))
        {
            continue;
        }
        let mut members = vec![(i, level_i)];
        for j in (i + 1)..n {
            if visited[j] {
                continue;
            }
            let call_j = &a.aggregates[j];
            if call_j.distinct || !call_j.order_by.is_empty() {
                continue;
            }
            let Some(level_j) = call_j.bound.kernel.exact_float_quantile_level() else {
                continue;
            };
            let same_args = call_i.args.len() == call_j.args.len()
                && call_i
                    .args
                    .iter()
                    .zip(&call_j.args)
                    .all(|(x, y)| coordinator_expr::same_expression(x, y));
            let same_filter = match (&call_i.filter, &call_j.filter) {
                (None, None) => true,
                (Some(x), Some(y)) => coordinator_expr::same_expression(x, y),
                _ => false,
            };
            if same_args && same_filter {
                visited[j] = true;
                is_follower[j] = true;
                members.push((j, level_j));
            }
        }
        if members.len() > 1 {
            visited[i] = true;
            for &(idx, _) in &members {
                shared_member[idx] = true;
            }
            leaders.push((i, members));
        }
    }
    (!leaders.is_empty()).then_some(SharedQuantilePlan {
        is_follower,
        shared_member,
        leaders,
    })
}

pub(super) fn finalize_dense_states(
    states: &mut [Box<dyn coordinator_expr::GroupAggregate>],
    group: usize,
    shared: Option<&SharedQuantilePlan>,
    ctx: &mut dyn coordinator_expr::FnContext,
    out: &mut Vec<Value>,
) -> Result<()> {
    out.clear();
    if let Some(plan) = shared {
        out.resize(states.len(), Value::Null);
        for (leader_idx, members) in &plan.leaders {
            let levels: Vec<f64> = members.iter().map(|&(_, level)| level).collect();
            let values = states[*leader_idx]
                .finalize_exact_float_quantiles(group, &levels)
                .ok_or_else(|| {
                    Error::internal("expected exact float quantile leader state during finalize")
                })?;
            for (&(agg_idx, _), value) in members.iter().zip(values) {
                out[agg_idx] = value;
            }
        }
        for (idx, state) in states.iter_mut().enumerate() {
            if !plan.shared_member[idx] {
                out[idx] = state.finalize(group, ctx)?;
            }
        }
    } else {
        out.reserve(states.len());
        for state in states.iter_mut() {
            out.push(state.finalize(group, ctx)?);
        }
    }
    Ok(())
}

impl DenseGroups {
    pub(super) fn with_index(
        a: &Aggregate,
        memory: &crate::memory::MemoryTracker,
        index: Option<GroupTable>,
    ) -> Self {
        let shared = shared_quantile_plan(a);
        // Exact binary/integer key tables (`U64`, `NumericPair`, `TextIntPair`) store canonical
        // equal keys bit-for-bit, so `first: Vec<u128>` (16 B/group) is only needed when
        // `key_limit` pruning or `from_dictionary`/`allocate_first` masks unseen slots.
        let track_first = a.key_limit.is_some()
            || !(matches!(
                index.as_ref(),
                Some(
                    GroupTable::NumericPair(_)
                        | GroupTable::U64 { .. }
                        | GroupTable::TextIntPair(_)
                )
            ) || matches!(
                index.as_ref(),
                Some(GroupTable::Direct { values, .. }) if !values.is_empty()
            ));
        Self {
            keys: Vec::new(),
            numeric: None,
            first: Vec::new(),
            track_first,
            seen_groups: 0,
            states: a
                .aggregates
                .iter()
                .enumerate()
                .map(|(idx, call)| {
                    if shared.as_ref().is_some_and(|plan| plan.is_follower[idx]) {
                        Box::new(SharedQuantileFollower { groups: 0 })
                            as Box<dyn coordinator_expr::GroupAggregate>
                    } else if call.distinct {
                        call.bound
                            .kernel
                            .dense_distinct_groups(&call.arg_types)
                            .expect("dense grouping requires a distinct-aware kernel")
                    } else {
                        new_group_aggregate(call.bound.kernel.clone())
                    }
                })
                .collect(),
            index,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.index
            .as_ref()
            .and_then(|index| {
                index
                    .packed_pair_count()
                    .or_else(|| index.u64_count())
                    .or_else(|| index.direct_count())
            })
            .unwrap_or_else(|| {
                self.numeric
                    .as_ref()
                    .map_or_else(|| self.keys.len().max(self.first.len()), Vec::len)
            })
    }

    /** Read the single numeric key for `group` from `numeric`, `GroupTable::U64`, or 1-column `GroupTable::Direct`. */
    #[inline]
    pub(super) fn u64_key_at(&self, group: usize) -> Option<Option<u64>> {
        if let Some(keys) = &self.numeric {
            return Some(keys[group]);
        }
        let index = self.index.as_ref()?;
        if let Some((keys, null)) = index.u64_keys() {
            return Some((null != Some(group as u32)).then_some(keys[group]));
        }
        let (keys, null) = index.direct_keys()?;
        Some((null != Some(group as u32)).then_some(u64::from(keys[group])))
    }

    /** Each live slot represents a distinct unsigned key. Its k-th occupied slot
     * bounds every key that can survive the final ascending sort, even in another partial. */
    pub(super) fn key_ceiling(&self, limit: usize) -> Option<u64> {
        if limit == 0 {
            return None;
        }
        if let Some(bound) = self.index.as_ref().and_then(GroupTable::bound_u64) {
            return Some(bound);
        }
        if self.len() <= limit {
            return None;
        }
        let Some(GroupTable::U64 {
            direct: Some(slots),
            ..
        }) = &self.index
        else {
            return None;
        };
        slots
            .iter()
            .enumerate()
            .filter(|&(_, &group)| {
                group != u32::MAX
                    && self
                        .first
                        .get(group as usize)
                        .is_some_and(|&pos| pos != u128::MAX)
            })
            .nth(limit - 1)
            .map(|(key, _)| key as u64)
    }

    pub(in crate::ops) fn ingest_block<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        scratch: &mut Vec<Value>,
    ) -> Result<Vec<usize>> {
        self.ingest(a, ctx, block, scratch, false)
    }

    pub(in crate::ops) fn ingest<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        scratch: &mut Vec<Value>,
        ordered: bool,
    ) -> Result<Vec<usize>> {
        let mut keys = Vec::with_capacity(a.group_by.len());
        for (expr, ty) in a.group_by.iter().zip(&a.group_types) {
            keys.push(crate::ops::block::eval_typed_with(
                expr, ty, block, ctx, scratch,
            )?);
        }
        // When every group key is constant across the block (e.g. `UNION ALL` literal
        // bucket tags or `Step::TupleGroups` arms), intern the single key once and feed
        // whole-block runs directly into run-capable aggregates without hashing or building
        // a per-row `group_ids` vector.
        if block.rows() > 0
            && !keys.is_empty()
            && keys.iter().all(|k| k.constant_value().is_some())
            && a.key_limit.is_none()
        {
            let bounds = [0u32, block.rows() as u32];
            let batch = self.prepare_group_batch(&keys, Some(&bounds))?;
            let gid = batch.ids[0];
            let mut expanded_ids: Option<Vec<u32>> = None;
            for (position, call) in a.aggregates.iter().enumerate() {
                if self.states[position].is_noop_follower() {
                    continue;
                }
                let before = self.states[position].heap_bytes();
                if !call.distinct
                    && call.filter.is_none()
                    && call.bound.kernel.supports_ordered_runs()
                {
                    let args = call
                        .args
                        .iter()
                        .zip(&call.arg_types)
                        .map(|(expr, ty)| {
                            crate::ops::block::eval_typed_with(expr, ty, block, ctx, scratch)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    self.states[position].step_runs(&batch.ids, &bounds, &args, ctx)?;
                } else {
                    let ids = expanded_ids.get_or_insert_with(|| vec![gid; block.rows()]);
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        ids,
                        block,
                        ctx,
                        scratch,
                    )?;
                }
                let after = self.states[position].heap_bytes();
                if after > before {
                    self.held.grow((after - before) as u64)?;
                }
            }
            return Ok(batch.created);
        }
        if !ordered
            && self.index.is_some()
            && (1024..=u32::MAX as usize).contains(&block.rows())
            && (1..=2).contains(&keys.len())
            && let Some(created) = self.reduce_frequencies(a, ctx, block, &keys)?
        {
            return Ok(created);
        }
        // For a hash table each run is interned independently, including a key
        // recurring later in the block. Sampling avoids building runs for scattered keys.
        let narrow_runs = a.key_limit.is_none()
            && matches!(
                &self.index,
                Some(GroupTable::Direct { .. } | GroupTable::U64 { .. })
            )
            && a.aggregates.iter().all(|call| {
                !call.distinct && call.filter.is_none() && call.bound.kernel.supports_ordered_runs()
            });
        if !ordered
            && let Some(limit) = a.key_limit
            && matches!(
                a.group_types.as_slice(),
                [ty] if !ty.holds_null()
                    && matches!(
                        ty.remove_low_cardinality(),
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date
                            | DataType::DateTime(_)
                    )
            )
            && let Some(index) = self.index.as_mut()
            && matches!(index, GroupTable::U64 { .. })
        {
            let next_group = index.u64_count().unwrap_or(0);
            if let Some((batch, kept_rows)) =
                index.batch_limited_u64(&keys[0], next_group, limit, &mut self.held)?
            {
                for state in &mut self.states {
                    let before = state.heap_bytes();
                    state.add_groups(batch.created.len());
                    let after = state.heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
                if let Some(kept) = kept_rows {
                    if kept.is_empty() {
                        return Ok(batch.created);
                    }
                    let step_block = block.selected(RowSelection::indices(kept))?;
                    for (position, call) in a.aggregates.iter().enumerate() {
                        let before = self.states[position].heap_bytes();
                        step_dense_call(
                            call,
                            self.states[position].as_mut(),
                            &batch.ids,
                            &step_block,
                            ctx,
                            scratch,
                        )?;
                        let after = self.states[position].heap_bytes();
                        if after > before {
                            self.held.grow((after - before) as u64)?;
                        }
                    }
                } else {
                    for (position, call) in a.aggregates.iter().enumerate() {
                        let before = self.states[position].heap_bytes();
                        step_dense_call(
                            call,
                            self.states[position].as_mut(),
                            &batch.ids,
                            block,
                            ctx,
                            scratch,
                        )?;
                        let after = self.states[position].heap_bytes();
                        if after > before {
                            self.held.grow((after - before) as u64)?;
                        }
                    }
                }
                return Ok(batch.created);
            }
        }
        if !ordered
            && let Some(limit) = a.key_limit
            && let Some(GroupTable::TextIntPair(table)) = self.index.as_mut()
        {
            let next_group = table.keys().len();
            let (batch, kept_rows) =
                table.batch_limited(&keys, next_group, limit, &mut self.held)?;
            for state in &mut self.states {
                let before = state.heap_bytes();
                state.add_groups(batch.created.len());
                let after = state.heap_bytes();
                if after > before {
                    self.held.grow((after - before) as u64)?;
                }
            }
            if let Some(kept) = kept_rows {
                if kept.is_empty() {
                    return Ok(batch.created);
                }
                let step_block = block.selected(RowSelection::indices(kept))?;
                for (position, call) in a.aggregates.iter().enumerate() {
                    let before = self.states[position].heap_bytes();
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        &batch.ids,
                        &step_block,
                        ctx,
                        scratch,
                    )?;
                    let after = self.states[position].heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
            } else {
                for (position, call) in a.aggregates.iter().enumerate() {
                    let before = self.states[position].heap_bytes();
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        &batch.ids,
                        block,
                        ctx,
                        scratch,
                    )?;
                    let after = self.states[position].heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
            }
            return Ok(batch.created);
        }
        let runs = if ordered || narrow_runs {
            run_boundaries(&keys, block.rows(), self.index.is_some())
        } else {
            None
        };
        let scratch_bytes = runs.as_ref().map_or(0, |bounds| {
            (bounds.capacity() * size_of::<u32>()
                + bounds.len() * (size_of::<u32>() * 2 + size_of::<usize>())) as u64
        });
        if scratch_bytes != 0 {
            self.held.grow(scratch_bytes)?;
        }
        let batch = self.prepare_group_batch(&keys, runs.as_deref())?;
        for (position, call) in a.aggregates.iter().enumerate() {
            if self.states[position].is_noop_follower() {
                continue;
            }
            let before = self.states[position].heap_bytes();
            if let Some(bounds) = &runs {
                let args = call
                    .args
                    .iter()
                    .zip(&call.arg_types)
                    .map(|(expr, ty)| {
                        crate::ops::block::eval_typed_with(expr, ty, block, ctx, scratch)
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.states[position].step_runs(&batch.ids, bounds, &args, ctx)?;
            } else {
                step_dense_call(
                    call,
                    self.states[position].as_mut(),
                    &batch.ids,
                    block,
                    ctx,
                    scratch,
                )?;
            }
            let after = self.states[position].heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        if scratch_bytes != 0 {
            self.held.shrink(scratch_bytes);
        }
        Ok(batch.created)
    }

    /** Count short unsigned keys locally. For a byte key, float sums can update a
     * small local table in input order, starting with the exact previous totals. */
    fn reduce_frequencies<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        keys: &[Column],
    ) -> Result<Option<Vec<usize>>> {
        if a.aggregates.is_empty() {
            return Ok(None);
        }
        let mut inputs = Vec::with_capacity(a.aggregates.len());
        for (call, state) in a.aggregates.iter().zip(&mut self.states) {
            if call.distinct || call.filter.is_some() {
                return Ok(None);
            }
            if call.func.is_row_count()
                && call.args.is_empty()
                && call.bound.kernel.supports_ordered_runs()
            {
                inputs.push(None);
                continue;
            }
            let [EvalExpr::Column(register)] = call.args.as_slice() else {
                return Ok(None);
            };
            if call.arg_types != [DataType::Float64] || state.float_totals().is_none() {
                return Ok(None);
            }
            let Some((buffer, selection)) = block.column(*register)?.buffer() else {
                return Ok(None);
            };
            let view = buffer.view();
            let ColumnView::Float64(values) = view.values else {
                return Ok(None);
            };
            let Some(values) = selection.contiguous(values) else {
                return Ok(None);
            };
            if view.nulls.is_some() {
                return Ok(None);
            }
            inputs.push(Some(values));
        }
        let byte_keys = byte_group_keys(keys);
        let mut combined = None;
        let frequencies = match (&byte_keys, keys) {
            (Some(bytes), [_])
                if matches!(&self.index, Some(GroupTable::Direct { .. }))
                    && inputs.iter().filter(|v| v.is_some()).count() == 1 =>
            {
                let Some((position, values)) = inputs
                    .iter()
                    .enumerate()
                    .find_map(|(i, v)| v.map(|values| (i, values)))
                else {
                    unreachable!("checked single Some input")
                };
                let Some(GroupTable::Direct {
                    keys: known, null, ..
                }) = &self.index
                else {
                    unreachable!()
                };
                let (sums, _, _) = self.states[position]
                    .float_totals()
                    .expect("validated float group state");
                // Seed each bin with its prior running total, so floating-point
                // addition keeps the original per-group order across blocks.
                let mut totals = [0.0; 256];
                for (id, &key) in known.iter().enumerate() {
                    if *null != Some(id as u32) {
                        totals[key as usize] = sums[id];
                    }
                }
                let mut counts = [0u32; 256];
                for (&key, &value) in bytes.iter().zip(values) {
                    totals[key as usize] += value;
                    counts[key as usize] += 1;
                }
                combined = Some(totals);
                Some(frequency_heads(bytes.as_ref(), counts))
            }
            (Some(bytes), _) => count_frequencies(bytes.as_ref()),
            (None, [key]) if inputs.iter().all(Option::is_none) => count_key_frequencies(key),
            (None, [left, right]) if inputs.iter().all(Option::is_none) => {
                date_label_frequencies(left, right, &mut self.held)?
            }
            _ => None,
        };
        let Some((first, bounds)) = frequencies else {
            return Ok(None);
        };
        let packed_bytes = match &byte_keys {
            Some(Cow::Owned(v)) => v.capacity(),
            _ => 0,
        };
        let bytes = (bounds.capacity() * size_of::<u32>()
            + packed_bytes
            + (bounds.len() - 1) * (2 * size_of::<u32>() + size_of::<usize>()))
            as u64;
        if self.held.grow(bytes).is_err() {
            return Ok(None);
        }
        let heads = keys
            .iter()
            .map(|key| key.selected(first.clone()))
            .collect::<Vec<_>>();
        let mut batch = self.prepare_group_batch(&heads, None)?;
        for (state, values) in self.states.iter_mut().zip(inputs) {
            let Some(values) = values else {
                state.step_runs(&batch.ids, &bounds, &[], ctx)?;
                continue;
            };
            let keys = byte_keys.as_deref().expect("validated byte group keys");
            let (sums, mut counts, mut seen) =
                state.float_totals().expect("validated float group state");
            let totals = combined.take().unwrap_or_else(|| {
                let mut totals = [0.0; 256];
                for (i, &id) in batch.ids.iter().enumerate() {
                    totals[keys[first.source_row(i)] as usize] = sums[id as usize];
                }
                for (&key, &value) in keys.iter().zip(values) {
                    totals[key as usize] += value;
                }
                totals
            });
            for (i, &id) in batch.ids.iter().enumerate() {
                sums[id as usize] = totals[keys[first.source_row(i)] as usize];
                let run_len = u64::from(bounds[i + 1] - bounds[i]);
                if let Some(counts) = &mut counts {
                    counts[id as usize] = counts[id as usize].wrapping_add(run_len);
                }
                if let Some(seen) = &mut seen
                    && run_len > 0
                {
                    seen[id as usize] = true;
                }
            }
        }
        for row in &mut batch.created {
            *row = first.source_row(*row);
        }
        self.held.shrink(bytes);
        Ok(Some(batch.created))
    }

    /** Intern keys and allocate the aggregate states before feeding matched rows. */
    pub(in crate::ops) fn prepare_group_batch(
        &mut self,
        keys: &[Column],
        runs: Option<&[u32]>,
    ) -> Result<KeyBatch> {
        let batch = self.group_batch(keys, runs)?;
        let mut key_bytes = 0u64;
        if let Some(numeric) = &mut self.numeric {
            key_bytes += (batch.created.len() * size_of::<Option<u64>>()) as u64;
            for &row in &batch.created {
                let key = if keys[0].is_null(row) {
                    None
                } else {
                    Some(crate::hash_table::u64_key(&keys[0], row)?)
                };
                numeric.push(key);
            }
        } else if self.index.as_ref().is_none_or(|index| {
            index.packed_pair_count().is_none()
                && index.u64_count().is_none()
                && index.direct_count().is_none()
        }) {
            for &row in &batch.created {
                let values = keys
                    .iter()
                    .map(|column| column.value(row))
                    .collect::<Result<Vec<_>>>()?;
                key_bytes += row_bytes(&values);
                self.keys.push(values);
            }
        }
        self.held.grow(key_bytes)?;
        for state in &mut self.states {
            let before = state.heap_bytes();
            state.add_groups(batch.created.len());
            let after = state.heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        Ok(batch)
    }

    /** Assign a destination to each run, or to each row when the hash path is cheaper. */
    fn group_batch(&mut self, keys: &[Column], runs: Option<&[u32]>) -> Result<KeyBatch> {
        let next_group = self.len();
        Ok(match (self.index.as_mut(), runs) {
            (None, Some(bounds)) => {
                // The previous block can only share the first group of this block.
                let continues = if let Some(last) = self.numeric.as_ref().and_then(|n| n.last()) {
                    let first = if keys[0].is_null(0) {
                        None
                    } else {
                        Some(crate::hash_table::u64_key(&keys[0], 0)?)
                    };
                    *last == first
                } else if let Some(last) = self.keys.last() {
                    keys.iter().zip(last).try_fold(true, |same, (key, value)| {
                        Ok::<_, Error>(same && &key.value(0)? == value)
                    })?
                } else {
                    false
                };
                let first_id = next_group - usize::from(continues);
                let starts = &bounds[..bounds.len() - 1];
                KeyBatch {
                    ids: (first_id..first_id + starts.len())
                        .map(|i| i as u32)
                        .collect(),
                    created: starts[usize::from(continues)..]
                        .iter()
                        .map(|&r| r as usize)
                        .collect(),
                }
            }
            (Some(index), Some(bounds)) => {
                let selection = RowSelection::indices(bounds[..bounds.len() - 1].to_vec());
                let heads = keys
                    .iter()
                    .map(|key| key.selected(selection.clone()))
                    .collect::<Vec<_>>();
                let mut batch = index.intern_block(&heads, next_group, &mut self.held)?;
                for row in &mut batch.created {
                    *row = bounds[*row] as usize;
                }
                batch
            }
            (Some(index), None) => index.intern_block(keys, next_group, &mut self.held)?,
            (None, None) => unreachable!("an ordered stream supplies group boundaries"),
        })
    }

    pub(in crate::ops) fn extend_first(&mut self, first: impl IntoIterator<Item = u128>) {
        if self.track_first {
            self.first.extend(first);
        }
    }

    pub(in crate::ops) fn allocate_first(&mut self) {
        self.track_first = true;
        self.first.resize(self.len(), u128::MAX);
    }

    /** Number of materialized groups currently stored in this worker state. */
    pub(in crate::ops) fn group_count(&self) -> usize {
        self.len()
    }

    /**
     * Intern a single materialized group key row and grow every aggregate state when new.
     *
     * Used by split-mixed join aggregation on rare `(left_group, right_group)` misses so
     * the underlying `GroupTable` remains consistent for parallel merging.
     */
    pub(in crate::ops) fn push_group_row(
        &mut self,
        types: &[DataType],
        row: &[Value],
        first: u128,
    ) -> Result<u32> {
        let keys = row
            .iter()
            .zip(types)
            .map(|(value, ty)| Column::constant(ty.clone(), value.clone(), 1))
            .collect::<Vec<_>>();
        let batch = self.prepare_group_batch(&keys, None)?;
        let gid = batch.ids[0];
        if self.track_first {
            if !batch.created.is_empty() {
                self.first.push(first);
                self.seen_groups += 1;
            } else {
                let slot = &mut self.first[gid as usize];
                if first < *slot {
                    if *slot == u128::MAX {
                        self.seen_groups += 1;
                    }
                    *slot = first;
                }
            }
        }
        Ok(gid)
    }

    /**
     * Inspect whether every aggregate in `a` can be updated via fused per-group counts
     * and at most one shared non-null `Float64` column sum/avg.
     */
    pub(in crate::ops) fn fused_count_float_target(
        &mut self,
        a: &Aggregate,
    ) -> Option<(bool, Option<usize>)> {
        let mut float_reg: Option<usize> = None;
        let mut has_count = false;
        let mut has_float = false;
        for (pos, call) in a.aggregates.iter().enumerate() {
            if call.filter.is_some() || call.distinct {
                return None;
            }
            let col_reg = match call.args.as_slice() {
                [EvalExpr::Column(reg)] => Some(*reg),
                [EvalExpr::Cast { caster, operand }]
                    if matches!(caster.result_type().remove_nullable(), DataType::Float64) =>
                {
                    match operand.as_ref() {
                        EvalExpr::Column(reg) => Some(*reg),
                        _ => None,
                    }
                }
                _ => None,
            };
            if self.states[pos].row_counts().is_some() {
                has_count = true;
            } else if let Some(reg) = col_reg
                && self.states[pos].float_totals().is_some()
            {
                if let Some(prev) = float_reg
                    && prev != reg
                {
                    return None;
                }
                float_reg = Some(reg);
                has_float = true;
            } else {
                return None;
            }
        }
        if !has_count && !has_float {
            return None;
        }
        Some((has_count, float_reg))
    }

    /** Flush block-local fused counts and float totals into the dense group accumulators. */
    pub(in crate::ops) fn flush_fused_totals(&mut self, counts: &[u64], sums: &[f64]) {
        let groups_len = counts.len();
        for state in &mut self.states {
            if let Some(target) = state.row_counts() {
                for g in 0..groups_len {
                    target[g] = target[g].saturating_add(counts[g]);
                }
            } else if let Some((target_sums, denoms, seen)) = state.float_totals() {
                for g in 0..groups_len {
                    target_sums[g] += sums[g];
                }
                if let Some(denoms) = denoms {
                    for g in 0..groups_len {
                        denoms[g] = denoms[g].saturating_add(counts[g]);
                    }
                }
                if let Some(seen) = seen {
                    for g in 0..groups_len {
                        if counts[g] > 0 {
                            seen[g] = true;
                        }
                    }
                }
            }
        }
    }

    /**
     * Allocate aggregate states directly in the fused input's dictionary order without
     * cloning the dictionary `Row`s per worker. `merge_dense_dictionary` attaches the
     * shared dictionary keys once on the final merged output.
     */
    pub(in crate::ops) fn from_dictionary(
        a: &Aggregate,
        dictionary: &[Row],
        memory: &crate::memory::MemoryTracker,
    ) -> Result<Self> {
        let mut groups = Self::with_index(a, memory, None);
        groups.track_first = true;
        groups.first = vec![u128::MAX; dictionary.len()];
        for state in &mut groups.states {
            let before = state.heap_bytes();
            state.add_groups(dictionary.len());
            let after = state.heap_bytes();
            if after > before {
                groups.held.grow((after - before) as u64)?;
            }
        }
        Ok(groups)
    }

    pub(in crate::ops) fn note_group_first(&mut self, group: u32, first: u128) {
        let first_seen = &mut self.first[group as usize];
        if *first_seen == u128::MAX {
            *first_seen = first;
            self.seen_groups += 1;
        }
    }

    /** Return whether every dictionary group has already recorded its earliest row position. */
    pub(in crate::ops) fn all_groups_seen(&self) -> bool {
        self.seen_groups == self.first.len()
    }

    /**
     * Fuse a 1:1 consecutive/dense join probe with unfiltered `count()` and `Float64`
     * `sum`/`avg` aggregates over one shared non-null float column in a single pass.
     *
     * Returns `Ok(true)` when the block was fully ingested without allocating group IDs,
     * or `Ok(false)` when the caller should fall back to general group-ID ingestion.
     */
    #[allow(clippy::too_many_arguments)]
    pub(in crate::ops) fn try_ingest_fused_join_block(
        &mut self,
        a: &Aggregate,
        block: &Block,
        keys: &[u64],
        first_key: u64,
        last_key: u64,
        heads: Option<&[u32]>,
        row_groups: &[u32],
        base_first: u128,
        matched: Option<&mut [u64]>,
    ) -> Result<bool> {
        const STACK_GROUPS: usize = 128;
        let groups_len = self.first.len();
        if groups_len == 0 || keys.len() != block.rows() {
            return Ok(false);
        }
        let mut float_reg: Option<usize> = None;
        let mut has_count = false;
        let mut has_float = false;
        for (pos, call) in a.aggregates.iter().enumerate() {
            if call.filter.is_some() || call.distinct {
                return Ok(false);
            }
            if self.states[pos].row_counts().is_some() {
                has_count = true;
            } else if let [EvalExpr::Column(reg)] = call.args.as_slice()
                && self.states[pos].float_totals().is_some()
            {
                if let Some(prev) = float_reg
                    && prev != *reg
                {
                    return Ok(false);
                }
                float_reg = Some(*reg);
                has_float = true;
            } else {
                return Ok(false);
            }
        }
        if !has_count && !has_float {
            return Ok(false);
        }
        let span = last_key - first_key;
        let all_seen = self.all_groups_seen();
        // For larger dictionaries (> 128 groups, e.g. 10K user groups), update the
        // count/float slices directly in one pass without allocating stack buffers or ids_buf.
        if groups_len > STACK_GROUPS {
            if heads.is_some() || matched.is_some() || self.states.len() > 2 {
                return Ok(false);
            }
            let vals: Option<&[f64]> = if let Some(reg) = float_reg {
                let col = block.column(reg)?;
                let Some((buffer, selection)) = col.buffer() else {
                    return Ok(false);
                };
                let view = buffer.view();
                if view.nulls.is_some() {
                    return Ok(false);
                }
                let coordinator_columns::ColumnView::Float64(vals) = view.values else {
                    return Ok(false);
                };
                let Some(vals) = selection.contiguous(vals) else {
                    return Ok(false);
                };
                if vals.len() != keys.len() {
                    return Ok(false);
                }
                Some(vals)
            } else {
                None
            };
            let first = &mut self.first;
            let seen_groups = &mut self.seen_groups;
            macro_rules! note_first {
                ($row:expr, $g:expr) => {
                    if !all_seen && first[$g] == u128::MAX {
                        first[$g] = base_first + $row as u128;
                        *seen_groups += 1;
                    }
                };
            }
            match self.states.as_mut_slice() {
                [s0] => {
                    if let Some(counts) = s0.row_counts() {
                        for (row, &key) in keys.iter().enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                counts[g] = counts[g].saturating_add(1);
                            }
                        }
                    } else if let (Some(vals), Some((sums, mut denoms, mut seen))) =
                        (vals, s0.float_totals())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                            }
                        }
                    } else {
                        return Ok(false);
                    }
                }
                [s0, s1] => {
                    let vals = match vals {
                        Some(v) => v,
                        None => return Ok(false),
                    };
                    if let (Some(counts), Some((sums, mut denoms, mut seen))) =
                        (s0.row_counts(), s1.float_totals())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                counts[g] = counts[g].saturating_add(1);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                            }
                        }
                    } else if let (Some((sums, mut denoms, mut seen)), Some(counts)) =
                        (s0.float_totals(), s1.row_counts())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                                counts[g] = counts[g].saturating_add(1);
                            }
                        }
                    } else {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
            return Ok(true);
        }
        let mut local_cnt = [0u64; STACK_GROUPS];
        let mut local_sum = [0.0f64; STACK_GROUPS];
        if let Some(reg) = float_reg {
            let col = block.column(reg)?;
            let Some((buffer, selection)) = col.buffer() else {
                return Ok(false);
            };
            let view = buffer.view();
            if view.nulls.is_some() {
                return Ok(false);
            }
            let coordinator_columns::ColumnView::Float64(vals) = view.values else {
                return Ok(false);
            };
            let Some(vals) = selection.contiguous(vals) else {
                return Ok(false);
            };
            if vals.len() != keys.len() {
                return Ok(false);
            }
            match (heads, all_seen, matched) {
                (None, true, None) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let g = row_groups[off as usize] as usize;
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, true, Some(m)) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            m[pos >> 6] |= 1u64 << (pos & 63);
                            let g = row_groups[pos] as usize;
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, false, m) => {
                    for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            if let Some(m) = m.as_deref() {
                                let _ = m;
                            }
                            let g = row_groups[pos] as usize;
                            if self.first[g] == u128::MAX {
                                self.first[g] = base_first + row as u128;
                                self.seen_groups += 1;
                            }
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = off as usize;
                                m[pos >> 6] |= 1u64 << (pos & 63);
                            }
                        }
                    }
                }
                (Some(heads), true, None) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), true, Some(m)) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let p = pos as usize;
                                m[p >> 6] |= 1u64 << (p & 63);
                                let g = row_groups[p] as usize;
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), false, m) => {
                    for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                if self.first[g] == u128::MAX {
                                    self.first[g] = base_first + row as u128;
                                    self.seen_groups += 1;
                                }
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = heads[off as usize];
                                if pos != u32::MAX {
                                    let p = pos as usize;
                                    m[p >> 6] |= 1u64 << (p & 63);
                                }
                            }
                        }
                    }
                }
            }
        } else {
            match (heads, all_seen, matched) {
                (None, true, None) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let g = row_groups[off as usize] as usize;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, true, Some(m)) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            m[pos >> 6] |= 1u64 << (pos & 63);
                            let g = row_groups[pos] as usize;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, false, m) => {
                    for (row, &key) in keys.iter().enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            let g = row_groups[pos] as usize;
                            if self.first[g] == u128::MAX {
                                self.first[g] = base_first + row as u128;
                                self.seen_groups += 1;
                            }
                            local_cnt[g] += 1;
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = off as usize;
                                m[pos >> 6] |= 1u64 << (pos & 63);
                            }
                        }
                    }
                }
                (Some(heads), true, None) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), true, Some(m)) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let p = pos as usize;
                                m[p >> 6] |= 1u64 << (p & 63);
                                let g = row_groups[p] as usize;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), false, m) => {
                    for (row, &key) in keys.iter().enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                if self.first[g] == u128::MAX {
                                    self.first[g] = base_first + row as u128;
                                    self.seen_groups += 1;
                                }
                                local_cnt[g] += 1;
                            }
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = heads[off as usize];
                                if pos != u32::MAX {
                                    let p = pos as usize;
                                    m[p >> 6] |= 1u64 << (p & 63);
                                }
                            }
                        }
                    }
                }
            }
        }
        for state in &mut self.states {
            if let Some(counts) = state.row_counts() {
                for g in 0..groups_len {
                    counts[g] = counts[g].saturating_add(local_cnt[g]);
                }
            } else if let Some((sums, denoms, seen)) = state.float_totals() {
                for g in 0..groups_len {
                    sums[g] += local_sum[g];
                }
                if let Some(denoms) = denoms {
                    for g in 0..groups_len {
                        denoms[g] = denoms[g].saturating_add(local_cnt[g]);
                    }
                }
                if let Some(seen) = seen {
                    for g in 0..groups_len {
                        if local_cnt[g] > 0 {
                            seen[g] = true;
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /** Step dense states with group ids supplied by a fused input operator. */
    pub(in crate::ops) fn ingest_group_ids<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        group_ids: &[u32],
        scratch: &mut Vec<Value>,
    ) -> Result<()> {
        if group_ids.len() != block.rows() {
            return Err(Error::internal(
                "fused group ids do not match the input block",
            ));
        }
        for (position, call) in a.aggregates.iter().enumerate() {
            let before = self.states[position].heap_bytes();
            step_dense_call(
                call,
                self.states[position].as_mut(),
                group_ids,
                block,
                ctx,
                scratch,
            )?;
            let after = self.states[position].heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        Ok(())
    }

    pub(super) fn intern_merge(
        &mut self,
        key_vals: &[Value],
        numeric: Option<u64>,
        stored: &crate::hash_table::StoredGroupKey,
        first: u128,
        pending: &mut u64,
    ) -> Result<u32> {
        let next_group = self.len();
        let stored_in_index = self.index.as_ref().is_some_and(|index| {
            index.packed_pair_count().is_some()
                || index.u64_count().is_some()
                || index.direct_count().is_some()
        });
        let (target, created) = self
            .index
            .as_mut()
            .expect("dense merge has a group table")
            .intern_stored(stored, next_group, pending)?;
        let target = target as usize;
        if !created {
            if self.track_first && first < self.first[target] {
                self.first[target] = first;
                if let Some(keys) = &mut self.numeric {
                    keys[target] = numeric;
                } else if !stored_in_index {
                    self.keys[target] = key_vals.to_vec();
                }
            }
            return Ok(target as u32);
        }
        if let Some(keys) = &mut self.numeric {
            *pending += size_of::<Option<u64>>() as u64;
            keys.push(numeric);
        } else if !stored_in_index {
            *pending += row_bytes(key_vals);
            self.keys.push(key_vals.to_vec());
        }
        if self.track_first {
            self.first.push(first);
        }
        Ok(target as u32)
    }

    /** Grow and merge each aggregate once per batch; accounting can inspect every group. */
    pub(super) fn merge_states(
        &mut self,
        source: &[Box<dyn coordinator_expr::GroupAggregate>],
        pairs: &[(u32, u32)],
    ) -> Result<()> {
        let groups = self.len();
        for (target, source) in self.states.iter_mut().zip(source) {
            let before = target.heap_bytes();
            target.add_groups(groups - target.groups());
            target.merge_from(source.as_ref(), pairs)?;
            let after = target.heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            } else {
                self.held.shrink((before - after) as u64);
            }
        }
        Ok(())
    }

    /**
     * Merge owned partial states, transferring large buffers with zero copy when supported and
     * releasing the source reservation before growing the destination to avoid 2x memory spikes.
     */
    pub(super) fn merge_states_mut(
        &mut self,
        source: &mut [Box<dyn coordinator_expr::GroupAggregate>],
        pairs: &[(u32, u32)],
        source_held: &mut Reservation,
    ) -> Result<()> {
        let groups = self.len();
        for (target, source) in self.states.iter_mut().zip(source) {
            let src_before = source.heap_bytes();
            let dst_before = target.heap_bytes();
            target.add_groups(groups - target.groups());
            target.merge_from_mut(source.as_mut(), pairs)?;
            let src_after = source.heap_bytes();
            let dst_after = target.heap_bytes();
            if src_before > src_after {
                source_held.shrink((src_before - src_after) as u64);
            }
            if dst_after > dst_before {
                self.held.grow((dst_after - dst_before) as u64)?;
            } else {
                self.held.shrink((dst_before - dst_after) as u64);
            }
        }
        Ok(())
    }
}

#[inline]
pub(super) fn numeric_group_value(ty: &DataType, key: Option<u64>) -> Value {
    let Some(key) = key else {
        return Value::Null;
    };
    let without_dictionary = ty.remove_low_cardinality_recursive();
    match without_dictionary.remove_nullable() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Time
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_)
        | DataType::Enum8(_)
        | DataType::Enum16(_) => Value::Int64(key as i64),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Value::Float64(f64::from_bits(key))
        }
        _ => Value::UInt64(key),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_expr::{
        AggregateAccumulator, AggregateCall, AggregateFunction, AggregateKernel, BoundAggregate,
        BoundScalar, EvalExpr, FnContext, ScalarFunction, ScalarKernel,
    };
    use coordinator_plan::{Aggregate, AggregatePhase, PlanNode};
    use coordinator_types::{ArgType, Collation, DataType, Result, Value};

    use super::shared_quantile_plan;

    #[derive(Debug)]
    struct StubExactQuantile(f64);

    impl AggregateFunction for StubExactQuantile {
        fn bind(
            &self,
            _name: &str,
            _args: &[DataType],
            _collation: Collation,
        ) -> Result<BoundAggregate> {
            Ok(BoundAggregate {
                return_type: DataType::Float64,
                kernel: Arc::new(StubExactQuantile(self.0)),
            })
        }
    }

    impl AggregateKernel for StubExactQuantile {
        fn exact_float_quantile_level(&self) -> Option<f64> {
            Some(self.0)
        }

        fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
            unreachable!("not executed in plan-only unit test")
        }
    }

    #[derive(Debug)]
    struct NonDeterministicScalar;

    impl ScalarFunction for NonDeterministicScalar {
        fn bind(
            &self,
            _name: &str,
            _args: &[ArgType<'_>],
            _collation: Collation,
        ) -> Result<BoundScalar> {
            Ok(BoundScalar {
                return_type: DataType::Float64,
                kernel: Arc::new(NonDeterministicScalar),
            })
        }

        fn deterministic(&self) -> bool {
            false
        }
    }

    impl ScalarKernel for NonDeterministicScalar {
        fn signature(&self) -> Option<(&str, &[DataType], Collation)> {
            Some(("nondet", &[], Collation::Binary))
        }

        fn call(&self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::Float64(0.0))
        }
    }

    fn quantile_call(level: f64, arg: EvalExpr, filter: Option<EvalExpr>) -> AggregateCall {
        let func: Arc<dyn AggregateFunction> = Arc::new(StubExactQuantile(level));
        let bound = func
            .bind("quantile_exact", &[DataType::Float64], Collation::Binary)
            .expect("stub quantile binds");
        AggregateCall {
            func,
            bound,
            params: Vec::new(),
            distinct: false,
            args: vec![arg],
            arg_types: vec![DataType::Float64],
            filter,
            order_by: Vec::new(),
            arg_collations: vec![Collation::Binary],
        }
    }

    fn single_phase_agg(aggregates: Vec<AggregateCall>) -> Aggregate {
        Aggregate {
            phase: AggregatePhase::Single,
            key_limit: None,
            input: Box::new(PlanNode::SingleRow),
            group_by: vec![EvalExpr::Column(0)],
            group_types: vec![DataType::UInt64],
            group_collations: vec![Collation::Binary],
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates,
            having: None,
        }
    }

    #[test]
    fn shared_quantile_plan_skips_nondeterministic_args_and_filters() {
        let det = single_phase_agg(vec![
            quantile_call(0.5, EvalExpr::Column(1), None),
            quantile_call(0.9, EvalExpr::Column(1), None),
        ]);
        let plan = shared_quantile_plan(&det).expect("deterministic identical column is shared");
        assert!(!plan.is_follower[0]);
        assert!(plan.is_follower[1]);

        let nondet_fn: Arc<dyn ScalarFunction> = Arc::new(NonDeterministicScalar);
        let nondet_kernel: Arc<dyn ScalarKernel> = Arc::new(NonDeterministicScalar);
        let nondet_expr = EvalExpr::Func {
            func: nondet_fn,
            kernel: nondet_kernel,
            args: Vec::new(),
        };

        let nondet_arg = single_phase_agg(vec![
            quantile_call(0.5, nondet_expr.clone(), None),
            quantile_call(0.9, nondet_expr.clone(), None),
        ]);
        assert!(
            shared_quantile_plan(&nondet_arg).is_none(),
            "non-deterministic arguments must not share a quantile leader"
        );

        let nondet_filter = single_phase_agg(vec![
            quantile_call(0.5, EvalExpr::Column(1), Some(nondet_expr.clone())),
            quantile_call(0.9, EvalExpr::Column(1), Some(nondet_expr)),
        ]);
        assert!(
            shared_quantile_plan(&nondet_filter).is_none(),
            "non-deterministic filters must not share a quantile leader"
        );
    }
}
