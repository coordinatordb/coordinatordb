/*!
 * Direct co-occurrence counting for distinct self-joins of the form:
 *
 * ```sql
 * WITH cte AS (SELECT DISTINCT id, label FROM src)
 * SELECT a.label, b.label, count()
 * FROM cte AS a INNER JOIN cte AS b ON a.id = b.id
 * WHERE a.label < b.label
 * GROUP BY a.label, b.label
 * ```
 *
 * Instead of materializing the CTE and expanding `O(N * L^2)` joined pairs, scans `src`
 * once in parallel into compact per-entity label bitmasks (falling back to exact sparse
 * sets when labels exceed 64 or entity IDs span too widely) and counts shared entities
 * across ordered label pairs directly via bitset intersection (`AND` + `count_ones`).
 */

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::EvalExpr;
use coordinator_functions::TableFunctionContext;
use coordinator_plan::{Aggregate, CtePlan, Join, JoinStrategy, JoinType, PlanNode};
use coordinator_types::{Collation, ComparisonOp, DataType, Error, ErrorCode, Result};

use crate::env::Env;
use crate::executor::BlockCursor;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::run_scan_workers;
use crate::runtime::Runtime;

/** Dense direct-table span limit for entity IDs (262,144 IDs × 8 bytes = 2 MiB per worker). */
const DENSE_ID_SPAN_LIMIT: u64 = 262_144;

/** Maximum distinct labels handled by the 64-bit entity mask fast path. */
const MAX_BITMASK_LABELS: usize = 64;

/**
 * Detect and build a direct co-occurrence aggregate cursor when `a` counts ordered pairs
 * of binary string labels sharing an unsigned integer key in a `DISTINCT` CTE self-join.
 */
pub(super) fn build<'e>(
    a: &'e Aggregate,
    join: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !matches!(join.join_type, JoinType::Inner)
        || a.having.is_some()
        || !a.grouping_sets.is_empty()
        || a.totals_set_id.is_some()
        || a.group_by.len() != 2
        || !a.group_collations.iter().all(|c| c.is_binary())
        || a.aggregates.len() != 1
    {
        return Ok(None);
    }
    let call = &a.aggregates[0];
    if !call.func.is_row_count()
        || !call.args.is_empty()
        || call.filter.is_some()
        || !call.order_by.is_empty()
        || call.distinct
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
    // Require the CTE body to be DISTINCT so every (entity_id, label) pair has multiplicity 1.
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
    let ([EvalExpr::Column(l_key)], [EvalExpr::Column(r_key)], [key_ty], [Collation::Binary]) = (
        left_keys.as_slice(),
        right_keys.as_slice(),
        key_types.as_slice(),
        key_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if l_key != r_key
        || *l_key >= 2
        || !matches!(
            key_ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return Ok(None);
    }
    let id_col = *l_key;
    let label_col = 1 - id_col;
    if column_types[id_col].holds_null()
        || column_types[label_col].holds_null()
        || !matches!(
            column_types[label_col].remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        )
    {
        return Ok(None);
    }
    // Check residual ON predicate: `a.label < b.label` or `a.label > b.label` under binary collation.
    let Some(EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    }) = join.on.as_ref()
    else {
        return Ok(None);
    };
    if !call.source().collation.whole.is_binary() {
        return Ok(None);
    }
    let left_label_reg = label_col;
    let right_label_reg = join.left_width + label_col;
    let want_left_less = match (op, left.as_ref(), right.as_ref()) {
        (ComparisonOp::Less, EvalExpr::Column(l), EvalExpr::Column(r))
            if *l == left_label_reg && *r == right_label_reg =>
        {
            true
        }
        (ComparisonOp::Greater, EvalExpr::Column(l), EvalExpr::Column(r))
            if *l == right_label_reg && *r == left_label_reg =>
        {
            true
        }
        (ComparisonOp::Greater, EvalExpr::Column(l), EvalExpr::Column(r))
            if *l == left_label_reg && *r == right_label_reg =>
        {
            false
        }
        (ComparisonOp::Less, EvalExpr::Column(l), EvalExpr::Column(r))
            if *l == right_label_reg && *r == left_label_reg =>
        {
            false
        }
        _ => return Ok(None),
    };
    // Check GROUP BY columns are `(left_label, right_label)` or `(right_label, left_label)`.
    let swap_output = match a.group_by.as_slice() {
        [EvalExpr::Column(g0), EvalExpr::Column(g1)]
            if *g0 == left_label_reg && *g1 == right_label_reg =>
        {
            false
        }
        [EvalExpr::Column(g0), EvalExpr::Column(g1)]
            if *g0 == right_label_reg && *g1 == left_label_reg =>
        {
            true
        }
        _ => return Ok(None),
    };
    let first_less_second = want_left_less ^ swap_output;
    let schema = Arc::new(BlockSchema::new(vec![
        a.group_types[0].clone(),
        a.group_types[1].clone(),
        DataType::UInt64,
    ]));
    Ok(Some(Box::new(CooccurrenceCursor {
        source: source_plan,
        env,
        id_col,
        label_col,
        first_less_second,
        schema,
        done: false,
    })))
}

struct CooccurrenceCursor<'e> {
    source: &'e PlanNode,
    env: Env<'e>,
    id_col: usize,
    label_col: usize,
    first_less_second: bool,
    schema: Arc<BlockSchema>,
    done: bool,
}

struct WorkerState {
    short_labels: hashbrown::HashMap<u128, usize>,
    label_map: hashbrown::HashMap<Box<[u8]>, usize>,
    label_bytes: Vec<Box<[u8]>>,
    dense: Option<(u64, Vec<u64>)>,
    sparse: hashbrown::HashMap<u64, Vec<usize>>,
    held: Reservation,
}

impl WorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            short_labels: hashbrown::HashMap::new(),
            label_map: hashbrown::HashMap::new(),
            label_bytes: Vec::new(),
            dense: None,
            sparse: hashbrown::HashMap::new(),
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn short_key(bytes: &[u8]) -> Option<u128> {
        if bytes.len() > 15 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[0] = bytes.len() as u8;
        buf[1..1 + bytes.len()].copy_from_slice(bytes);
        Some(u128::from_ne_bytes(buf))
    }

    fn intern(&mut self, bytes: &[u8]) -> Result<usize> {
        if let Some(sk) = Self::short_key(bytes) {
            if let Some(&id) = self.short_labels.get(&sk) {
                return Ok(id);
            }
            let id = self.label_bytes.len();
            self.held.grow((bytes.len() + 32) as u64)?;
            self.label_bytes.push(Box::from(bytes));
            self.short_labels.insert(sk, id);
            return Ok(id);
        }
        if let Some(&id) = self.label_map.get(bytes) {
            return Ok(id);
        }
        let id = self.label_bytes.len();
        self.held.grow((bytes.len() * 2 + 32) as u64)?;
        let boxed: Box<[u8]> = Box::from(bytes);
        self.label_bytes.push(boxed.clone());
        self.label_map.insert(boxed, id);
        Ok(id)
    }

    fn prepare_dense(&mut self, ids: &Column) -> Result<()> {
        if self.dense.is_some() || !self.sparse.is_empty() || ids.len() < 32 {
            return Ok(());
        }
        let mut lo = u64::MAX;
        let mut hi = 0u64;
        super::super::aggregate::for_each_u64(ids, |_, v| {
            lo = lo.min(v);
            hi = hi.max(v);
            Ok(())
        })?;
        if lo > hi {
            return Ok(());
        }
        let span = hi - lo;
        if span < DENSE_ID_SPAN_LIMIT {
            self.held.grow((span + 1) * size_of::<u64>() as u64)?;
            self.dense = Some((lo, vec![0u64; span as usize + 1]));
        }
        Ok(())
    }

    #[inline]
    fn record(&mut self, id: u64, label: usize) -> Result<()> {
        if label < MAX_BITMASK_LABELS
            && let Some((base, words)) = &mut self.dense
            && let Some(idx) = id.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
            && let Some(word) = words.get_mut(idx)
        {
            *word |= 1u64 << label;
            return Ok(());
        }
        let list = self.sparse.entry(id).or_default();
        if !list.contains(&label) {
            self.held.grow(size_of::<usize>() as u64)?;
            list.push(label);
        }
        Ok(())
    }

    fn ingest(&mut self, block: &Block, id_col: usize, label_col: usize) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let ids = block.column(id_col)?;
        let labels = block.column(label_col)?;
        self.prepare_dense(ids)?;
        let mapped = labels.map_string_cycles(|_, bytes| self.intern(bytes))?;
        let read = labels.string_reader();
        if let Some(mapped) = mapped {
            super::super::aggregate::for_each_u64(ids, |row, id| self.record(id, mapped[row]))?;
        } else {
            super::super::aggregate::for_each_u64(ids, |row, id| {
                let bytes = read(row).ok_or_else(|| Error::internal("expected string label"))?;
                let lid = self.intern(bytes)?;
                self.record(id, lid)
            })?;
        }
        Ok(())
    }
}

impl BlockCursor for CooccurrenceCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;

        let id_col = self.id_col;
        let label_col = self.label_col;
        let worker_mem = rt.memory().clone();
        let states = if let Some(states) = run_scan_workers(
            self.source,
            self.env,
            rt,
            move || Ok(WorkerState::new(&worker_mem)),
            move |state, block, _base, ctx| {
                TableFunctionContext::check_deadline(ctx)?;
                state.ingest(&block, id_col, label_col)
            },
        )? {
            states
        } else {
            let Some(mut cursor) = super::super::block::build(self.source, self.env, &[])? else {
                return Err(Error::internal("co-occurrence source lost block cursor"));
            };
            let mut state = WorkerState::new(rt.memory());
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                state.ingest(&block, id_col, label_col)?;
            }
            vec![state]
        };

        // Build global sorted label dictionary so global label IDs preserve binary `<` order.
        let mut global_map: hashbrown::HashMap<Box<[u8]>, usize> = hashbrown::HashMap::new();
        for s in &states {
            for b in &s.label_bytes {
                global_map.entry(b.clone()).or_insert(0);
            }
        }
        if global_map.len() < 2 {
            return Ok(None);
        }
        let mut sorted_labels: Vec<Box<[u8]>> = global_map.into_keys().collect();
        sorted_labels.sort_unstable();
        let num_labels = sorted_labels.len();
        let label_to_global: hashbrown::HashMap<&[u8], usize> = sorted_labels
            .iter()
            .enumerate()
            .map(|(i, b)| (b.as_ref(), i))
            .collect();

        let mut held = Reservation::new(rt.memory());
        const MAX_DENSE_COUNT_LABELS: usize = 4_096;
        let mut dense_counts: Vec<u64> = Vec::new();
        let mut sparse_counts: hashbrown::HashMap<(usize, usize), u64> = hashbrown::HashMap::new();
        let use_dense_counts = num_labels <= MAX_DENSE_COUNT_LABELS;
        if use_dense_counts {
            let cells = num_labels.checked_mul(num_labels).ok_or_else(|| {
                Error::new(ErrorCode::QueryMemoryLimitExceeded, "label matrix overflow")
            })?;
            let bytes = cells.checked_mul(size_of::<u64>()).ok_or_else(|| {
                Error::new(ErrorCode::QueryMemoryLimitExceeded, "label matrix overflow")
            })?;
            held.grow(bytes as u64)?;
            dense_counts = vec![0u64; cells];
        }

        // Check whether all workers' dense ranges fit cleanly in one merged dense bitmask table.
        let all_sparse_empty = states.iter().all(|s| s.sparse.is_empty());
        if use_dense_counts
            && num_labels <= MAX_BITMASK_LABELS
            && all_sparse_empty
            && let Some((min_base, span)) = merged_dense_span(&states)
        {
            held.grow((span * size_of::<u64>()) as u64)?;
            let mut merged_masks = vec![0u64; span];
            for s in &states {
                rt.check_deadline()?;
                let Some((base, words)) = &s.dense else {
                    continue;
                };
                // Precompute 64-bit remap table from worker-local label bit -> global sorted label bit.
                let remap: Vec<u64> = s
                    .label_bytes
                    .iter()
                    .map(|b| 1u64 << label_to_global[b.as_ref()])
                    .collect();
                let is_identity = remap.iter().enumerate().all(|(i, &bit)| bit == (1u64 << i));
                let offset = (u128::from(*base) - u128::from(min_base)) as usize;
                if is_identity {
                    for (dst, &src) in merged_masks[offset..offset + words.len()]
                        .iter_mut()
                        .zip(words)
                    {
                        *dst |= src;
                    }
                } else {
                    for (dst, &src) in merged_masks[offset..offset + words.len()]
                        .iter_mut()
                        .zip(words)
                    {
                        let mut m = src;
                        let mut mapped = 0u64;
                        while m != 0 {
                            let bit = m.trailing_zeros() as usize;
                            mapped |= remap[bit];
                            m &= m - 1;
                        }
                        *dst |= mapped;
                    }
                }
            }
            // Transpose entity bitmasks into per-label bitsets (num_labels × ceil(span / 64) words)
            // so each label pair count is a tight SIMD-friendly AND + popcount loop.
            let word_count = span.div_ceil(64);
            let bit_words = num_labels.checked_mul(word_count).ok_or_else(|| {
                Error::new(ErrorCode::QueryMemoryLimitExceeded, "label bitset overflow")
            })?;
            held.grow((bit_words * size_of::<u64>()) as u64)?;
            let mut label_bits = vec![0u64; bit_words];
            for (entity_idx, &mask) in merged_masks.iter().enumerate() {
                let mut m = mask;
                let w = entity_idx >> 6;
                let bit = 1u64 << (entity_idx & 63);
                while m != 0 {
                    let l = m.trailing_zeros() as usize;
                    label_bits[l * word_count + w] |= bit;
                    m &= m - 1;
                }
            }
            for i in 0..num_labels {
                rt.check_deadline()?;
                let row_i = &label_bits[i * word_count..(i + 1) * word_count];
                for j in (i + 1)..num_labels {
                    let row_j = &label_bits[j * word_count..(j + 1) * word_count];
                    let mut shared = 0u64;
                    for (&a, &b) in row_i.iter().zip(row_j) {
                        shared += u64::from((a & b).count_ones());
                    }
                    dense_counts[i * num_labels + j] = shared;
                }
            }
        } else {
            // Exact general path: merge all entity -> global label sets and tally pairs.
            let base_held = held.bytes();
            let mut entity_labels: hashbrown::HashMap<u64, Vec<usize>> = hashbrown::HashMap::new();
            let mut tracked_entity_bytes = 0u64;
            for s in states {
                rt.check_deadline()?;
                let remap: Vec<usize> = s
                    .label_bytes
                    .iter()
                    .map(|b| label_to_global[b.as_ref()])
                    .collect();
                if let Some((base, words)) = s.dense {
                    for (idx, word) in words.into_iter().enumerate() {
                        if word == 0 {
                            continue;
                        }
                        let list = entity_labels.entry(base + idx as u64).or_default();
                        let before = list.capacity();
                        let mut m = word;
                        while m != 0 {
                            let bit = m.trailing_zeros() as usize;
                            list.push(remap[bit]);
                            m &= m - 1;
                        }
                        if list.capacity() > before {
                            tracked_entity_bytes = tracked_entity_bytes.saturating_add(
                                ((list.capacity() - before) * size_of::<usize>()) as u64,
                            );
                        }
                    }
                }
                for (id, locals) in s.sparse {
                    let list = entity_labels.entry(id).or_default();
                    let before = list.capacity();
                    for l in locals {
                        list.push(remap[l]);
                    }
                    if list.capacity() > before {
                        tracked_entity_bytes = tracked_entity_bytes.saturating_add(
                            ((list.capacity() - before) * size_of::<usize>()) as u64,
                        );
                    }
                }
                let map_bytes =
                    (entity_labels.capacity() * (size_of::<(u64, Vec<usize>)>() + 1)) as u64;
                let total = base_held
                    .saturating_add(tracked_entity_bytes)
                    .saturating_add(map_bytes);
                if total > held.bytes() {
                    held.grow(total - held.bytes())?;
                }
            }
            for (_, mut labels) in entity_labels {
                rt.check_deadline()?;
                if labels.len() < 2 {
                    continue;
                }
                labels.sort_unstable();
                labels.dedup();
                for a_idx in 0..labels.len() {
                    let i = labels[a_idx];
                    for &j in &labels[a_idx + 1..] {
                        if use_dense_counts {
                            dense_counts[i * num_labels + j] += 1;
                        } else {
                            let cap_before = sparse_counts.capacity();
                            *sparse_counts.entry((i, j)).or_insert(0) += 1;
                            if sparse_counts.capacity() > cap_before {
                                held.grow(
                                    ((sparse_counts.capacity() - cap_before)
                                        * (size_of::<((usize, usize), u64)>() + 1))
                                        as u64,
                                )?;
                            }
                        }
                    }
                }
            }
        }

        let mut col0 = ColumnBuffer::new(&self.schema.types()[0]);
        let mut col1 = ColumnBuffer::new(&self.schema.types()[1]);
        let mut col2 = ColumnBuffer::new(&DataType::UInt64);
        let mut rows = 0usize;
        if use_dense_counts {
            for i in 0..num_labels {
                for j in (i + 1)..num_labels {
                    let c = dense_counts[i * num_labels + j];
                    if c == 0 {
                        continue;
                    }
                    let (first, second) = if self.first_less_second {
                        (sorted_labels[i].as_ref(), sorted_labels[j].as_ref())
                    } else {
                        (sorted_labels[j].as_ref(), sorted_labels[i].as_ref())
                    };
                    col0.push_bytes(first)?;
                    col1.push_bytes(second)?;
                    col2.push_u64(c)?;
                    rows += 1;
                }
            }
        } else {
            for ((i, j), c) in sparse_counts {
                if c == 0 {
                    continue;
                }
                let (first, second) = if self.first_less_second {
                    (sorted_labels[i].as_ref(), sorted_labels[j].as_ref())
                } else {
                    (sorted_labels[j].as_ref(), sorted_labels[i].as_ref())
                };
                col0.push_bytes(first)?;
                col1.push_bytes(second)?;
                col2.push_u64(c)?;
                rows += 1;
            }
        }
        if rows == 0 {
            return Ok(None);
        }
        Block::new(
            Arc::clone(&self.schema),
            vec![
                Some(Column::new(Arc::new(col0))),
                Some(Column::new(Arc::new(col1))),
                Some(Column::new(Arc::new(col2))),
            ],
            rows,
        )
        .map(Some)
    }
}

/**
 * Compute the merged `(min_base, span)` covering every worker's dense bitmask range without
 * overflowing when entity IDs reach `u64::MAX` (`base + words.len() == 2^64`).
 *
 * Returns `None` if no worker has a non-empty dense range or if the combined span exceeds
 * [`DENSE_ID_SPAN_LIMIT`].
 */
fn merged_dense_span(states: &[WorkerState]) -> Option<(u64, usize)> {
    let mut min_base = u128::MAX;
    let mut max_end = 0u128;
    for s in states {
        if let Some((base, words)) = &s.dense
            && !words.is_empty()
        {
            let start = u128::from(*base);
            let end = start + words.len() as u128;
            min_base = min_base.min(start);
            max_end = max_end.max(end);
        }
    }
    if min_base >= max_end {
        return None;
    }
    let span = max_end - min_base;
    (span <= u128::from(DENSE_ID_SPAN_LIMIT)).then_some((min_base as u64, span as usize))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merged_dense_span_handles_u64_max_without_truncating_span() {
        let mem = MemoryTracker::new(0);
        let mut w1 = WorkerState::new(&mem);
        let base1 = u64::MAX - 39;
        w1.dense = Some((base1, vec![0u64; 40])); // covers [u64::MAX - 39 ..= u64::MAX]

        let mut w2 = WorkerState::new(&mem);
        let base2 = u64::MAX - 49;
        w2.dense = Some((base2, vec![0u64; 20])); // covers [u64::MAX - 49 ..= u64::MAX - 30]

        let (min_base, span) = merged_dense_span(&[w1, w2]).expect("fits dense limit");
        assert_eq!(min_base, base2);
        assert_eq!(span, 50);

        // Verify slicing both worker ranges into `merged_masks` stays strictly in bounds.
        let merged = vec![0u64; span];
        let off1 = (u128::from(base1) - u128::from(min_base)) as usize;
        let off2 = (u128::from(base2) - u128::from(min_base)) as usize;
        assert_eq!(merged[off1..off1 + 40].len(), 40);
        assert_eq!(merged[off2..off2 + 20].len(), 20);
    }

    #[test]
    fn merged_dense_span_rejects_span_exceeding_limit() {
        let mem = MemoryTracker::new(0);
        let mut w1 = WorkerState::new(&mem);
        w1.dense = Some((0, vec![0u64; 32]));
        let mut w2 = WorkerState::new(&mem);
        w2.dense = Some((DENSE_ID_SPAN_LIMIT, vec![0u64; 32]));

        assert!(merged_dense_span(&[w1, w2]).is_none());
    }
}
