/*! Membership-based semi/anti join execution and parallel bitset join aggregation. */

use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnView, RowSelection};
use coordinator_expr::EvalExpr;
use coordinator_plan::{Join, JoinStrategy, JoinType, PlanNode};
use coordinator_types::{Collation, DataType, Result, Row, Value};

use crate::BlockCursor;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::runtime::Runtime;

use super::runtime_filter::JoinRuntimeFilters;
use super::{is_direct_parallel_scan, is_parallel_pipeline_breaker};

/**
 * Compact per-worker unsigned key collector for semi/anti join build sides.
 * Uses a flat bitset for keys below `DIRECT_LIMIT` (128 KiB max; ~1.25 KiB for 10K keys)
 * and falls back to a hash set for larger keys.
 */
struct DenseKeyBits {
    words: Vec<u64>,
    overflow: hashbrown::HashSet<u64>,
    held: Reservation,
}

impl DenseKeyBits {
    const DIRECT_LIMIT: u64 = 1_048_576;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            words: Vec::new(),
            overflow: hashbrown::HashSet::new(),
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn insert(&mut self, key: u64) -> Result<()> {
        if key < Self::DIRECT_LIMIT {
            let word = (key >> 6) as usize;
            if word >= self.words.len() {
                let new_len = (word + 1).next_power_of_two();
                self.held
                    .grow(((new_len - self.words.len()) * size_of::<u64>()) as u64)?;
                self.words.resize(new_len, 0);
            }
            self.words[word] |= 1u64 << (key & 63);
            return Ok(());
        }
        let before = self.overflow.capacity();
        if self.overflow.insert(key) && self.overflow.capacity() > before {
            self.held
                .grow(((self.overflow.capacity() - before) * (size_of::<u64>() + 1)) as u64)?;
        }
        Ok(())
    }

    fn ingest_column(&mut self, column: &Column) -> Result<()> {
        if let Some((buffer, selection)) = column.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::UInt64(values) = view.values
        {
            if let Some(dense) = selection.contiguous(values) {
                for &key in dense {
                    self.insert(key)?;
                }
            } else {
                for row in 0..column.len() {
                    self.insert(values[selection.source_row(row)])?;
                }
            }
            return Ok(());
        }
        for row in 0..column.len() {
            if !column.is_null(row)
                && let Some(key) = column.as_u64(row)
            {
                self.insert(key)?;
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, mut other: Self) -> Result<()> {
        if other.words.len() > self.words.len() {
            self.held
                .grow(((other.words.len() - self.words.len()) * size_of::<u64>()) as u64)?;
            self.words.resize(other.words.len(), 0);
        }
        for (dst, &src) in self.words.iter_mut().zip(&other.words) {
            *dst |= src;
        }
        for key in other.overflow.drain() {
            let before = self.overflow.capacity();
            if self.overflow.insert(key) && self.overflow.capacity() > before {
                self.held
                    .grow(((self.overflow.capacity() - before) * (size_of::<u64>() + 1)) as u64)?;
            }
        }
        Ok(())
    }

    fn into_inset(self, held: &mut Reservation) -> Result<(crate::runtime::InSet, bool)> {
        let mut set = crate::runtime::InSet::u64();
        let crate::runtime::InSet::U64(ref mut keys, _) = set else {
            unreachable!()
        };
        let mut count = self.overflow.len();
        for &w in &self.words {
            count += w.count_ones() as usize;
        }
        if count == 0 {
            return Ok((set, true));
        }
        keys.reserve(count);
        held.grow((keys.capacity() * (size_of::<u64>() + 1)) as u64)?;
        for (wi, &word_val) in self.words.iter().enumerate() {
            let mut w = word_val;
            let base = (wi as u64) << 6;
            while w != 0 {
                let tz = w.trailing_zeros() as u64;
                keys.insert(base + tz);
                w &= w - 1;
            }
        }
        for k in self.overflow {
            keys.insert(k);
        }
        set.prepare_bitmap(held)?;
        Ok((set, false))
    }
}

/**
 * Parallel streaming aggregation over an unsigned-integer `SEMI`/`ANTI` join:
 * collects unique build keys into a compact bitset (in parallel when the build side is a
 * scan), then streams probe morsels directly into thread-local `DenseGroups` without
 * exchange-channel block buffering.
 */
pub(super) fn parallel_membership_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    j: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if !matches!(
        j.join_type,
        JoinType::Semi | JoinType::Anti | JoinType::RightSemi | JoinType::RightAnti
    ) || j.on.is_some()
        || a.phase != coordinator_plan::AggregatePhase::Single
        || !a.grouping_sets.is_empty()
        || a.totals_set_id.is_some()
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
    if key_types.len() != 1
        || key_collations[0] != Collation::Binary
        || !matches!(
            &key_types[0],
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return Ok(None);
    }
    let (EvalExpr::Column(left_col), EvalExpr::Column(right_col)) = (&left_keys[0], &right_keys[0])
    else {
        return Ok(None);
    };
    let all_merges_any_order = a.aggregates.iter().all(|call| {
        call.order_by.is_empty()
            && call.func.merges_in_any_order_with_params(
                &call.params,
                &call.arg_types,
                call.arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary),
            )
            && (!call.distinct
                || (call.arg_collations.iter().all(|c| *c == Collation::Binary)
                    && call
                        .bound
                        .kernel
                        .dense_distinct_groups(&call.arg_types)
                        .is_some()))
    });
    if !all_merges_any_order {
        return Ok(None);
    }
    let ungrouped = a.group_by.is_empty();
    if !ungrouped
        && (!a.group_collations.iter().all(|c| *c == Collation::Binary)
            || !crate::ops::aggregate::dense_grouping(a))
    {
        return Ok(None);
    }

    let right_side = matches!(j.join_type, JoinType::RightSemi | JoinType::RightAnti);
    let anti = matches!(j.join_type, JoinType::Anti | JoinType::RightAnti);
    let (probe_node, build_node, probe_col, build_col) = if right_side {
        (j.right.as_ref(), j.left.as_ref(), *right_col, *left_col)
    } else {
        (j.left.as_ref(), j.right.as_ref(), *left_col, *right_col)
    };

    // Every aggregate expression must stay strictly within the probe side and be thread-safe.
    let mut probe_agg = a.clone();
    let check_and_shift = |expr: &mut EvalExpr| -> bool {
        if !coordinator_plan::runs_anywhere(expr) {
            return false;
        }
        let refs = coordinator_expr::column_refs(expr);
        if right_side {
            if refs.iter().any(|&r| r < j.left_width) {
                return false;
            }
            if !refs.is_empty() {
                coordinator_expr::shift_columns(expr, &refs, j.left_width.wrapping_neg());
            }
        } else if refs.iter().any(|&r| r >= j.left_width) {
            return false;
        }
        true
    };
    for expr in &mut probe_agg.group_by {
        if !check_and_shift(expr) {
            return Ok(None);
        }
    }
    for call in &mut probe_agg.aggregates {
        for arg in &mut call.args {
            if !check_and_shift(arg) {
                return Ok(None);
            }
        }
        if let Some(filter) = &mut call.filter
            && !check_and_shift(filter)
        {
            return Ok(None);
        }
    }

    let unwrap_serial = |node: &'e PlanNode| {
        if is_parallel_pipeline_breaker(node) {
            node
        } else {
            match node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            }
        }
    };
    let build_cursor = if is_direct_parallel_scan(build_node) {
        None
    } else {
        let Some(cursor) = crate::ops::block::build(unwrap_serial(build_node), env, &[])? else {
            return Ok(None);
        };
        Some(cursor)
    };
    let probe_cursor = if is_direct_parallel_scan(probe_node) {
        None
    } else {
        let Some(cursor) = crate::ops::block::build(unwrap_serial(probe_node), env, &[])? else {
            return Ok(None);
        };
        Some(cursor)
    };

    Ok(Some(Box::new(ParallelMembershipJoinAggCursor {
        a,
        probe_agg: Arc::new(probe_agg),
        probe_node,
        build_node,
        build_cursor,
        probe_cursor,
        env,
        probe_col,
        build_col,
        anti,
        right_side,
        runtime_filters: &j.runtime_filters,
        output: None,
        done: false,
    })))
}

struct ParallelMembershipJoinAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    probe_agg: Arc<coordinator_plan::Aggregate>,
    probe_node: &'e PlanNode,
    build_node: &'e PlanNode,
    build_cursor: Option<Box<dyn BlockCursor + 'e>>,
    probe_cursor: Option<Box<dyn BlockCursor + 'e>>,
    env: Env<'e>,
    probe_col: usize,
    build_col: usize,
    anti: bool,
    right_side: bool,
    runtime_filters: &'e [coordinator_plan::RuntimeFilterProducer],
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelMembershipJoinAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let memory = rt.memory().clone();
        let build_col = self.build_col;
        let swapped = self.right_side || self.anti;
        if swapped {
            JoinRuntimeFilters::bypass_all(rt, self.runtime_filters);
        }

        // Stage 1: collect unique build keys into a compact bitset (in parallel when possible).
        let make_build_worker = {
            let memory = memory.clone();
            move || Ok(DenseKeyBits::new(&memory))
        };
        let build_workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.build_node,
            self.env,
            rt,
            make_build_worker.clone(),
            move |bits: &mut DenseKeyBits,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                bits.ingest_column(block.column(build_col)?)
            },
        )? {
            results
        } else {
            let mut bits = make_build_worker()?;
            let serial = if is_parallel_pipeline_breaker(self.build_node) {
                self.build_node
            } else {
                match self.build_node {
                    PlanNode::Parallel { input } => input.as_ref(),
                    other => other,
                }
            };
            let cursor = match self.build_cursor.take() {
                Some(cursor) => Some(cursor),
                None => crate::ops::block::build(serial, self.env, &[])?,
            };
            if let Some(mut cursor) = cursor {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    bits.ingest_column(block.column(build_col)?)?;
                }
            }
            vec![bits]
        };

        let mut build_iter = build_workers.into_iter();
        let mut merged_bits = build_iter
            .next()
            .unwrap_or_else(|| DenseKeyBits::new(&memory));
        for w in build_iter {
            rt.check_deadline()?;
            merged_bits.merge_from(w)?;
        }
        if !self.runtime_filters.is_empty() && !swapped {
            let mut key_count = merged_bits.overflow.len();
            for &w in &merged_bits.words {
                key_count += w.count_ones() as usize;
            }
            let mut rf_builders =
                JoinRuntimeFilters::start(self.runtime_filters, rt, false, Some(key_count));
            if rf_builders.is_active() {
                for (wi, &word_val) in merged_bits.words.iter().enumerate() {
                    let mut w = word_val;
                    let base = (wi as u64) << 6;
                    while w != 0 {
                        let tz = w.trailing_zeros() as u64;
                        rf_builders.insert_int_bits(0, base + tz);
                        w &= w - 1;
                    }
                }
                for &k in &merged_bits.overflow {
                    rf_builders.insert_int_bits(0, k);
                }
            }
            rf_builders.publish();
        }
        let mut set_held = Reservation::batched(&memory);
        let (inset, is_empty) = merged_bits.into_inset(&mut set_held)?;
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);

        if is_empty && !self.anti {
            drop(set_held);
            if ungrouped {
                let mut g = crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?;
                g.note_group_first(0, u128::MAX - 1);
                return crate::ops::aggregate::merge_dense_dictionary(
                    self.a,
                    &empty_dict,
                    vec![g],
                    self.env,
                    rt,
                );
            }
            return crate::ops::aggregate::merge_dense_groups(self.a, Vec::new(), self.env, rt);
        }

        // Stage 2: stream probe morsels in parallel, filter by membership, and aggregate directly.
        let inset = Arc::new(inset);
        let probe_col = self.probe_col;
        let anti = self.anti;
        let skip_filter = is_empty && anti;
        let agg = Arc::clone(&self.probe_agg);

        let process_block = move |groups: &mut crate::ops::aggregate::DenseGroups,
                                  scratch: &mut Vec<Value>,
                                  ids_buf: &mut Vec<u32>,
                                  kept: &mut Vec<u32>,
                                  block: Block,
                                  base_first: u128,
                                  ctx: &mut crate::ops::parallel::WorkerCtx<'_>|
              -> Result<()> {
            if block.is_empty() {
                return Ok(());
            }
            let matched = if skip_filter {
                block
            } else {
                let column = block.column(probe_col)?;
                kept.clear();
                if inset.stride_rows(column, anti, kept).is_none()
                    && inset
                        .visit_membership(column, anti, |row, keep| {
                            if keep {
                                kept.push(row as u32);
                            }
                        })
                        .is_none()
                {
                    kept.extend(
                        (0..block.rows())
                            .filter(|&row| {
                                (!column.is_null(row)
                                    && inset
                                        .contains_column(column, row)
                                        .expect("unsigned membership set"))
                                    != anti
                            })
                            .map(|row| row as u32),
                    );
                }
                if kept.is_empty() {
                    return Ok(());
                }
                if kept.len() == block.rows() {
                    block
                } else {
                    block.selected(RowSelection::indices(std::mem::take(kept)))?
                }
            };
            if ungrouped {
                ids_buf.clear();
                ids_buf.resize(matched.rows(), 0);
                groups.note_group_first(0, 0);
                groups.ingest_group_ids(&agg, ctx, &matched, ids_buf, scratch)?;
            } else {
                let created = groups.ingest(&agg, ctx, &matched, scratch, false)?;
                groups.extend_first(created.into_iter().map(|row| base_first + row as u128));
            }
            Ok(())
        };

        let make_probe_worker = {
            let agg = Arc::clone(&self.probe_agg);
            let memory = memory.clone();
            let empty_dict = Arc::clone(&empty_dict);
            move || {
                let groups = if ungrouped {
                    crate::ops::aggregate::DenseGroups::from_dictionary(&agg, &empty_dict, &memory)?
                } else {
                    crate::ops::aggregate::DenseGroups::new(&agg, &memory)
                };
                Ok((
                    groups,
                    Vec::<Value>::new(),
                    Vec::<u32>::new(),
                    Vec::<u32>::new(),
                ))
            }
        };

        let mut partials: Vec<crate::ops::aggregate::DenseGroups> = if let Some(results) =
            crate::ops::parallel::run_scan_workers(
                self.probe_node,
                self.env,
                rt,
                make_probe_worker,
                {
                    let process_block = process_block.clone();
                    move |(groups, scratch, ids_buf, kept): &mut (
                        crate::ops::aggregate::DenseGroups,
                        Vec<Value>,
                        Vec<u32>,
                        Vec<u32>,
                    ),
                          block: Block,
                          base_first: u128,
                          ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                        process_block(groups, scratch, ids_buf, kept, block, base_first, ctx)
                    }
                },
            )? {
            results.into_iter().map(|(g, _, _, _)| g).collect()
        } else {
            let mut groups = if ungrouped {
                crate::ops::aggregate::DenseGroups::from_dictionary(
                    &self.probe_agg,
                    &empty_dict,
                    &memory,
                )?
            } else {
                crate::ops::aggregate::DenseGroups::new(&self.probe_agg, &memory)
            };
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            let mut kept = Vec::new();
            let serial = match self.probe_node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            let cursor = match self.probe_cursor.take() {
                Some(cursor) => Some(cursor),
                None => crate::ops::block::build(serial, self.env, &[])?,
            };
            if let Some(mut cursor) = cursor {
                let session = rt.worker_session();
                let now_ns = rt.now_ns();
                let deadline = rt.deadline();
                let process = rt.query_status();
                let mut seen = 0u128;
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let rows = block.rows() as u128;
                    let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process.clone());
                    process_block(
                        &mut groups,
                        &mut scratch,
                        &mut ids_buf,
                        &mut kept,
                        block,
                        seen,
                        &mut ctx,
                    )?;
                    seen += rows;
                }
            }
            vec![groups]
        };
        drop(set_held);
        if ungrouped {
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            crate::ops::aggregate::merge_dense_dictionary(
                self.a,
                &empty_dict,
                partials,
                self.env,
                rt,
            )
        } else {
            crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for ParallelMembershipJoinAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::new(BlockSchema::new(
            self.a
                .group_types
                .iter()
                .cloned()
                .chain(
                    self.a
                        .aggregates
                        .iter()
                        .map(|c| c.bound.return_type.clone()),
                )
                .collect::<Vec<_>>(),
        )))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self.schema().ok_or_else(|| {
            coordinator_types::Error::internal("membership join aggregate schema missing")
        })?;
        let block = self
            .output
            .as_mut()
            .expect("membership join aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

/** A semi or anti join that only projects probe columns needs one bit per matching
 * key, regardless of how many build rows have that key. */
pub(super) struct MembershipJoin<'a> {
    pub(super) left: Box<dyn BlockCursor + 'a>,
    pub(super) right: Option<Box<dyn BlockCursor + 'a>>,
    pub(super) probe: usize,
    pub(super) build: usize,
    pub(super) anti: bool,
    pub(super) right_side: bool,
    pub(super) left_width: usize,
    pub(super) used: Vec<bool>,
    pub(super) schema: Arc<BlockSchema>,
    pub(super) set: crate::runtime::InSet,
    pub(super) held: Option<Reservation>,
    pub(super) runtime_filters: &'a [coordinator_plan::RuntimeFilterProducer],
}

impl BlockCursor for MembershipJoin<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if let Some(mut build) = self.right.take() {
            let mut rf_builders = JoinRuntimeFilters::start(
                self.runtime_filters,
                rt,
                self.right_side || self.anti,
                None,
            );
            let held = self.held.insert(Reservation::batched(rt.memory()));
            let crate::runtime::InSet::U64(keys, _) = &mut self.set else {
                unreachable!()
            };
            while let Some(block) = build.next_block(rt)? {
                rt.check_deadline()?;
                let column = block.column(self.build)?;
                if rf_builders.is_active() {
                    rf_builders.insert_single_column(0, column, false);
                }
                if let Some((buffer, selection)) = column.buffer()
                    && let view = buffer.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt64(values) = view.values
                {
                    let before = keys.len();
                    if let Some(dense) = selection.contiguous(values) {
                        for &key in dense {
                            keys.insert(key);
                        }
                    } else {
                        for row in 0..column.len() {
                            keys.insert(values[selection.source_row(row)]);
                        }
                    }
                    held.grow(((keys.len() - before) * (size_of::<u64>() + 1)) as u64)?;
                    continue;
                }
                for row in 0..block.rows() {
                    if !column.is_null(row)
                        && let Some(key) = column.as_u64(row)
                        && keys.insert(key)
                    {
                        held.grow((size_of::<u64>() + 1) as u64)?;
                    }
                }
            }
            if !self.anti && self.left.accepts_integer_probe(self.probe) {
                let exact = (keys.len() <= 1024).then(|| keys.iter().copied().collect());
                let bounds = keys
                    .iter()
                    .min()
                    .zip(keys.iter().max())
                    .map(|(&lo, &hi)| (lo, hi));
                self.left.set_integer_probe(self.probe, exact, bounds);
            }
            self.set.prepare_bitmap(held)?;
            rf_builders.publish();
        }
        while let Some(block) = self.left.next_block(rt)? {
            rt.check_deadline()?;
            let column = block.column(self.probe)?;
            let mut kept = Vec::new();
            if self.set.stride_rows(column, self.anti, &mut kept).is_none()
                && self
                    .set
                    .visit_membership(column, self.anti, |row, keep| {
                        if keep {
                            kept.push(row as u32);
                        }
                    })
                    .is_none()
            {
                kept.extend(
                    (0..block.rows())
                        .filter(|&row| {
                            (!column.is_null(row)
                                && self
                                    .set
                                    .contains_column(column, row)
                                    .expect("unsigned membership set"))
                                != self.anti
                        })
                        .map(|row| row as u32),
                );
            }
            if kept.is_empty() {
                continue;
            }
            let block = if kept.len() == block.rows() {
                block
            } else {
                block.selected(RowSelection::indices(kept))?
            };
            let columns = self
                .used
                .iter()
                .enumerate()
                .map(|(r, &used)| {
                    if used {
                        let src = if self.right_side {
                            r - self.left_width
                        } else {
                            r
                        };
                        block.columns()[src].clone()
                    } else {
                        None
                    }
                })
                .collect();
            return Ok(Some(block.project(self.schema.clone(), columns)?));
        }
        Ok(None)
    }
}
