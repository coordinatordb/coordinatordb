mod asof;
mod cooccurrence;
mod full_keys;
mod pair_membership;
mod range_agg;
mod retention;
mod totals;
mod weighted;

use hashbrown::HashMap;
use hashbrown::HashTable;
use hashbrown::hash_map::Entry;
use std::collections::{BTreeSet, VecDeque};
use std::hash::{BuildHasher, Hash};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalContext, EvalExpr, eval, eval_block};
use coordinator_plan::{Join, JoinStrategy, JoinType, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Result, Row, Value, truth};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, column_join_key, join_key};
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

/**
 * The empty `outer` a join builds its RIGHT child with: the outer prefix is
 * contributed ONCE by the left spine, so the right side emits only its own columns
 * (see the module-level "outer prefix" note). `'static` so it coerces to any cursor
 * lifetime. At the top level the incoming `outer` is already empty, so using this for
 * the right build is byte-for-byte identical there.
 */
const NO_OUTER: &[Value] = &[];

/**
 * Build a cursor for a `Join` node, dispatching on the planner-chosen strategy.
 *
 * The left child is built here with `outer`; the right child is built lazily (on the
 * first pull for NestedLoop / Hash, per left row for IndexNestedLoop).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - an `IndexNestedLoop` strategy on a `Right`/`Full` join.
 * * Propagates the left child's build error.
 */
pub(crate) fn join<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    match &j.strategy {
        JoinStrategy::NestedLoop => nested_loop(j, env, outer),
        // The planner converted both sides' keys to `key_types`, so equal keys are equal
        // values and the executor needs no type of its own.
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types: _,
            key_collations,
        } => hash_join(j, env, outer, left_keys, right_keys, key_collations),
        JoinStrategy::Asof { .. } => asof::asof_join(j, env, outer),
    }
}

/** Build an inner equijoin that joins column selections instead of cloned row values. */
pub(super) fn block_join<'e>(
    j: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    block_join_projected(j, env, None)
}

/**
 * Whether `node` is a `PlanNode::Parallel` wrapping a full pipeline breaker (`Aggregate` or
 * `Sort`). Pipeline breakers run all their workers to completion and release their worker
 * slots before emitting row 0, so keeping `Parallel` inside hash joins avoids serializing
 * multi-million-row subqueries without contending with join probe workers.
 */
fn is_parallel_pipeline_breaker(mut node: &PlanNode) -> bool {
    while let PlanNode::Project { input, .. } | PlanNode::Filter { input, .. } = node {
        node = input.as_ref();
    }
    matches!(
        node,
        PlanNode::Parallel { input }
            if matches!(input.as_ref(), PlanNode::Aggregate(_) | PlanNode::Sort { .. })
    )
}

/** Aggregate directly over a join whose unused output registers stay unmaterialized. */
pub(super) fn block_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let PlanNode::Join(join) = &*a.input else {
        return Ok(None);
    };
    if let Some(cursor) = cooccurrence::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = pair_membership::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = retention::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = range_agg::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = weighted::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = totals::build(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = direct_join_aggregate(a, join, env)? {
        return Ok(Some(cursor));
    }
    if let Some(cursor) = parallel_membership_join_aggregate(a, join, env)? {
        return Ok(Some(cursor));
    }
    projected_join_aggregate(a, join, env)
}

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
fn parallel_membership_join_aggregate<'e>(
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
            || !super::aggregate::dense_grouping(a))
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
        let Some(cursor) = super::block::build(unwrap_serial(build_node), env, &[])? else {
            return Ok(None);
        };
        Some(cursor)
    };
    let probe_cursor = if is_direct_parallel_scan(probe_node) {
        None
    } else {
        let Some(cursor) = super::block::build(unwrap_serial(probe_node), env, &[])? else {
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
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelMembershipJoinAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let memory = rt.memory().clone();
        let build_col = self.build_col;

        // Stage 1: collect unique build keys into a compact bitset (in parallel when possible).
        let make_build_worker = {
            let memory = memory.clone();
            move || Ok(DenseKeyBits::new(&memory))
        };
        let build_workers = if let Some(results) = super::parallel::run_scan_workers(
            self.build_node,
            self.env,
            rt,
            make_build_worker.clone(),
            move |bits: &mut DenseKeyBits,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut super::parallel::WorkerCtx<'_>| {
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
                None => super::block::build(serial, self.env, &[])?,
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
        let mut set_held = Reservation::batched(&memory);
        let (inset, is_empty) = merged_bits.into_inset(&mut set_held)?;
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);

        if is_empty && !self.anti {
            drop(set_held);
            if ungrouped {
                let mut g =
                    super::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?;
                g.note_group_first(0, u128::MAX - 1);
                return super::aggregate::merge_dense_dictionary(
                    self.a,
                    &empty_dict,
                    vec![g],
                    self.env,
                    rt,
                );
            }
            return super::aggregate::merge_dense_groups(self.a, Vec::new(), self.env, rt);
        }

        // Stage 2: stream probe morsels in parallel, filter by membership, and aggregate directly.
        let inset = Arc::new(inset);
        let probe_col = self.probe_col;
        let anti = self.anti;
        let skip_filter = is_empty && anti;
        let agg = Arc::clone(&self.probe_agg);

        let process_block = move |groups: &mut super::aggregate::DenseGroups,
                                  scratch: &mut Vec<Value>,
                                  ids_buf: &mut Vec<u32>,
                                  kept: &mut Vec<u32>,
                                  block: Block,
                                  base_first: u128,
                                  ctx: &mut super::parallel::WorkerCtx<'_>|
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
                    super::aggregate::DenseGroups::from_dictionary(&agg, &empty_dict, &memory)?
                } else {
                    super::aggregate::DenseGroups::new(&agg, &memory)
                };
                Ok((
                    groups,
                    Vec::<Value>::new(),
                    Vec::<u32>::new(),
                    Vec::<u32>::new(),
                ))
            }
        };

        let mut partials: Vec<super::aggregate::DenseGroups> = if let Some(results) =
            super::parallel::run_scan_workers(self.probe_node, self.env, rt, make_probe_worker, {
                let process_block = process_block.clone();
                move |(groups, scratch, ids_buf, kept): &mut (
                    super::aggregate::DenseGroups,
                    Vec<Value>,
                    Vec<u32>,
                    Vec<u32>,
                ),
                      block: Block,
                      base_first: u128,
                      ctx: &mut super::parallel::WorkerCtx<'_>| {
                    process_block(groups, scratch, ids_buf, kept, block, base_first, ctx)
                }
            })? {
            results.into_iter().map(|(g, _, _, _)| g).collect()
        } else {
            let mut groups = if ungrouped {
                super::aggregate::DenseGroups::from_dictionary(
                    &self.probe_agg,
                    &empty_dict,
                    &memory,
                )?
            } else {
                super::aggregate::DenseGroups::new(&self.probe_agg, &memory)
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
                None => super::block::build(serial, self.env, &[])?,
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
                    let mut ctx = super::parallel::WorkerCtx::new(0)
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
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(self.a, &empty_dict, partials, self.env, rt)
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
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
        let schema = self.schema().unwrap();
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

/**
 * Execute an inner or left single-integer-key hash join directly inside `run_scan_workers`
 * threads without buffering joined blocks across an exchange channel.
 *
 * Materializes the small build side once into a shared read-only `IntegerIndex` (merging
 * build blocks up to 262,144 rows into one block for zero-copy `RowSelection::Indices`
 * gathers), then probes each worker's scan morsels in 8192-row chunks and delivers only the
 * `required` columns straight into `step`.
 *
 * # Returns
 *
 * `Ok(Some(states))` when the join executed in parallel across probe scan workers, or
 * `Ok(None)` when the plan shape or worker settings fall back to a regular cursor.
 */
pub(crate) fn run_join_workers<S, Init, StepFn>(
    plan: &PlanNode,
    required: Option<&[bool]>,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn: for<'a> Fn(&mut S, Block, u128, &mut super::parallel::WorkerCtx<'a>) -> Result<()>
        + Send
        + Sync
        + 'static,
{
    let workers = rt
        .query_settings()
        .workers()
        .min(crate::worker::WorkerPool::capacity().max(1));
    if workers <= 1 {
        return Ok(None);
    }
    let inner = match plan {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::Join(j) = inner else {
        return Ok(None);
    };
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
    if key_types.len() != 1
        || key_collations[0] != Collation::Binary
        || !matches!(
            &key_types[0],
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date
                | DataType::DateTime(_)
        )
    {
        return Ok(None);
    }
    let (EvalExpr::Column(orig_lk), EvalExpr::Column(orig_rk)) = (&left_keys[0], &right_keys[0])
    else {
        return Ok(None);
    };
    let swap = match j.join_type {
        JoinType::Inner => should_swap_join(j, env)?,
        JoinType::Right => {
            if !should_swap_join(j, env)? {
                return Ok(None);
            }
            true
        }
        JoinType::Left => false,
        _ => return Ok(None),
    };
    let effective_join_type = match j.join_type {
        JoinType::Right => JoinType::Left,
        ref other => other.clone(),
    };
    let (
        probe_node,
        build_node,
        left_key,
        right_key,
        left_width,
        right_width,
        left_fill,
        right_fill,
    ) = if swap {
        (
            j.right.as_ref(),
            j.left.as_ref(),
            *orig_rk,
            *orig_lk,
            j.right_width,
            j.left_width,
            j.right_fill.as_slice(),
            j.left_fill.as_slice(),
        )
    } else {
        (
            j.left.as_ref(),
            j.right.as_ref(),
            *orig_lk,
            *orig_rk,
            j.left_width,
            j.right_width,
            j.left_fill.as_slice(),
            j.right_fill.as_slice(),
        )
    };
    let required_mapped: Option<Arc<[bool]>> = required.map(|req| {
        if swap {
            req[j.left_width..]
                .iter()
                .chain(&req[..j.left_width])
                .copied()
                .collect()
        } else {
            Arc::from(req)
        }
    });
    let build_plain = match build_node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let Some(mut right_cursor) = super::block::build(build_plain, env, &[])? else {
        return Ok(None);
    };
    let mut held = Reservation::batched(rt.memory());
    let mut right_blocks: Vec<Block> = Vec::new();
    let mut right_schema: Option<Arc<BlockSchema>> = right_cursor.schema();
    let mut all_right_rows: Vec<(u32, u32)> = Vec::new();
    let mut next_rows: Vec<usize> = Vec::new();
    let mut direct_map: HashMap<u64, (usize, usize)> = HashMap::new();
    let mut runtime_range: Option<(u64, u64)> = None;
    while let Some(block) = right_cursor.next_block(rt)? {
        rt.check_deadline()?;
        if block.is_empty() {
            continue;
        }
        held.grow(block.allocated_bytes())?;
        if right_schema.is_none() {
            right_schema = Some(Arc::clone(block.schema()));
        }
        let block_index = right_blocks.len() as u32;
        let keys = block.column(right_key)?;
        held.grow(block.rows() as u64 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u64)?;
        for row in 0..block.rows() {
            if row % 1024 == 0 {
                rt.check_deadline()?;
            }
            let right_index = all_right_rows.len();
            all_right_rows.push((block_index, row as u32));
            next_rows.push(usize::MAX);
            if let Some(key) = integer_value(keys, row)? {
                runtime_range = Some(match runtime_range {
                    Some((lo, hi)) => (lo.min(key), hi.max(key)),
                    None => (key, key),
                });
                match direct_map.entry(key) {
                    Entry::Occupied(mut entry) => {
                        next_rows[entry.get().1] = right_index;
                        entry.get_mut().1 = right_index;
                    }
                    Entry::Vacant(entry) => {
                        held.grow(size_of::<(u64, (usize, usize))>() as u64)?;
                        entry.insert((right_index, right_index));
                    }
                }
            }
        }
        right_blocks.push(block);
    }
    if all_right_rows.is_empty() {
        return if matches!(effective_join_type, JoinType::Inner) {
            Ok(Some(Vec::new()))
        } else {
            Ok(None)
        };
    }
    let Some(right_schema) = right_schema else {
        return Ok(None);
    };
    let table = Arc::new(IntegerIndex::build(direct_map, runtime_range, &mut held));
    let total_right_rows: usize = right_blocks.iter().map(Block::rows).sum();
    if right_blocks.len() > 1 && total_right_rows <= 262_144 {
        let bytes: u64 = right_blocks.iter().map(Block::allocated_bytes).sum();
        if rt.memory().limit() == 0
            || bytes <= rt.memory().limit().saturating_sub(rt.memory().used())
        {
            held.grow(bytes)?;
            let mut offsets = Vec::with_capacity(right_blocks.len());
            let mut offset = 0u32;
            for b in &right_blocks {
                offsets.push(offset);
                offset += b.rows() as u32;
            }
            let merged = super::block::concatenate_blocks(
                std::mem::take(&mut right_blocks),
                Arc::clone(&right_schema),
            )?;
            for (b, r) in &mut all_right_rows {
                *r += offsets[*b as usize];
                *b = 0;
            }
            right_blocks.push(merged);
            held.shrink(bytes);
        }
    }
    let mut right_schema = right_schema;
    // For `LEFT JOIN` against a compact single-block build table, pre-wrap required build
    // columns into `Nullable` once so every matched probe chunk reuses the build buffers
    // through zero-copy `RowSelection::Indices` instead of copying strings per row.
    if matches!(effective_join_type, JoinType::Left)
        && !right_fill.is_empty()
        && right_blocks.len() == 1
        && total_right_rows <= 262_144
    {
        let block = right_blocks.pop().expect("single build block");
        let block_rows = block.rows();
        let mut new_types = right_schema.types().to_vec();
        let mut new_cols = Vec::with_capacity(right_width);
        let mut extra_bytes = 0u64;
        for (reg, col_opt) in block.columns().iter().enumerate() {
            let needed = required_mapped
                .as_ref()
                .is_none_or(|req| req[left_width + reg]);
            let target_ty = new_types[reg].make_nullable();
            if needed
                && new_types[reg] != target_ty
                && let Some(col) = col_opt
            {
                let mut buf = ColumnBuffer::new(&target_ty);
                buf.reserve(block_rows);
                buf.extend_column(col)?;
                let promoted = Column::new(Arc::new(buf));
                extra_bytes += promoted.allocated_bytes();
                new_types[reg] = target_ty;
                new_cols.push(Some(promoted));
            } else {
                new_cols.push(col_opt.clone());
            }
        }
        held.grow(extra_bytes)?;
        right_schema = Arc::new(BlockSchema::new(new_types));
        right_blocks.push(Block::new(Arc::clone(&right_schema), new_cols, block_rows)?);
    }
    let right_blocks: Arc<[Block]> = Arc::from(right_blocks);
    let next_rows: Arc<[usize]> = Arc::from(next_rows);
    let all_right_rows: Arc<[(u32, u32)]> = Arc::from(all_right_rows);
    let left_fill: Arc<[Value]> = Arc::from(left_fill);
    let right_fill: Arc<[Value]> = Arc::from(right_fill);
    let join_type = effective_join_type;
    let step = Arc::new(step);

    let result = super::parallel::run_scan_workers(
        probe_node,
        env,
        rt,
        move || Ok((init()?, Vec::<u32>::new(), Vec::<Option<(u32, u32)>>::new())),
        move |(state, left_rows, right_rows), left, base, ctx| {
            const CHUNK: usize = 8192;
            if left.is_empty() {
                return Ok(());
            }
            left_rows.clear();
            right_rows.clear();
            let mut emitted: u64 = 0;
            let flush = |state: &mut S,
                         left: &Block,
                         left_rows: &mut Vec<u32>,
                         right_rows: &mut Vec<Option<(u32, u32)>>,
                         emitted: &mut u64,
                         ctx: &mut super::parallel::WorkerCtx<'_>|
             -> Result<()> {
                if left_rows.is_empty() {
                    return Ok(());
                }
                let block = assemble_output(
                    &right_blocks,
                    &right_schema,
                    left_width,
                    right_width,
                    left,
                    left_rows,
                    right_rows,
                    &left_fill,
                    &right_fill,
                    required_mapped.as_deref(),
                )?;
                let block = reorder_output(block, left_width, swap)?;
                let chunk_base = base + (*emitted as u128);
                *emitted += block.rows() as u64;
                step(state, block, chunk_base, ctx)?;
                left_rows.clear();
                right_rows.clear();
                Ok(())
            };

            let direct = left.column(left_key)?;
            let unsigned_keys = direct.buffer().and_then(|(buffer, positions)| {
                let view = buffer.view();
                if let ColumnView::UInt64(values) = view.values
                    && view.nulls.is_none()
                {
                    Some((values, positions))
                } else {
                    None
                }
            });
            if matches!(join_type, JoinType::Inner)
                && let Some((keys, positions)) = unsigned_keys
                && let IntegerIndex::Dense {
                    base: idx_base,
                    heads,
                    unique: true,
                } = table.as_ref()
            {
                if let Some(dense) = positions.contiguous(keys) {
                    for (row, &key) in dense.iter().enumerate() {
                        let head = IntegerIndex::dense_head(*idx_base, heads, key);
                        if head == usize::MAX {
                            continue;
                        }
                        left_rows.push(row as u32);
                        right_rows.push(Some(all_right_rows[head]));
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                } else {
                    for row in 0..left.rows() {
                        let key = keys[positions.source_row(row)];
                        let head = IntegerIndex::dense_head(*idx_base, heads, key);
                        if head == usize::MAX {
                            continue;
                        }
                        left_rows.push(row as u32);
                        right_rows.push(Some(all_right_rows[head]));
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                }
                flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                return Ok(());
            }

            let dense_keys =
                unsigned_keys.and_then(|(values, positions)| positions.contiguous(values));
            for row in 0..left.rows() {
                let mut current = if let Some(keys) = dense_keys {
                    table.first(keys[row])
                } else {
                    match integer_value(direct, row)? {
                        Some(key)
                            if runtime_range.is_none_or(|(lo, hi)| key >= lo && key <= hi) =>
                        {
                            table.first(key)
                        }
                        _ => usize::MAX,
                    }
                };
                if current == usize::MAX {
                    if matches!(join_type, JoinType::Left) {
                        left_rows.push(row as u32);
                        right_rows.push(None);
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                    continue;
                }
                while current != usize::MAX {
                    left_rows.push(row as u32);
                    right_rows.push(Some(all_right_rows[current]));
                    if left_rows.len() == CHUNK {
                        flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                    }
                    current = next_rows[current];
                }
            }
            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
            Ok(())
        },
    )?;
    drop(held);
    Ok(result.map(|states| states.into_iter().map(|(s, _, _)| s).collect()))
}

fn projected_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    join: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let mut required = vec![false; join.left_width + join.right_width];
    for register in a
        .group_by
        .iter()
        .chain(
            a.aggregates
                .iter()
                .flat_map(|call| call.args.iter().chain(call.filter.iter())),
        )
        .flat_map(coordinator_expr::column_refs)
    {
        if let Some(slot) = required.get_mut(register) {
            *slot = true;
        }
    }
    if matches!(join.join_type, JoinType::Cross)
        && join.on.is_none()
        && a.group_by
            .iter()
            .all(|expr| matches!(expr, EvalExpr::Column(r) if *r >= join.left_width))
        && a.aggregates.iter().all(|call| {
            call.func.merges_in_any_order_with_params(
                &call.params,
                &call.arg_types,
                call.arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary),
            ) && call
                .args
                .iter()
                .chain(&call.filter)
                .all(coordinator_plan::safe_to_defer)
        })
        && let Some(left) = super::block::build(&join.left, env, &[])?
        && let Some(right) = super::block::build(&join.right, env, &[])?
        && let (Some(left_schema), Some(right_schema)) = (left.schema(), right.schema())
    {
        let schema = Arc::new(BlockSchema::new(
            left_schema
                .types()
                .iter()
                .chain(right_schema.types())
                .cloned()
                .collect::<Vec<_>>(),
        ));
        if a.phase == coordinator_plan::AggregatePhase::Single
            && a.grouping_sets.is_empty()
            && super::aggregate::dense_grouping(a)
            && is_direct_parallel_scan(&join.left)
            && a.group_by.iter().all(coordinator_plan::runs_anywhere)
            && a.aggregates.iter().all(|call| {
                !call.distinct
                    && call.order_by.is_empty()
                    && call
                        .args
                        .iter()
                        .chain(&call.filter)
                        .all(coordinator_plan::runs_anywhere)
            })
        {
            return Ok(Some(Box::new(ParallelCrossAggregateCursor {
                a,
                left_node: &join.left,
                right: Some(right),
                left_width: join.left_width,
                schema,
                required,
                env,
                output: None,
                done: false,
            })));
        }
        let input = CrossAggregateInput {
            left,
            right: Some(right),
            schema,
            required,
            build: Vec::new(),
            current: None,
            build_index: 0,
            build_row: 0,
            held: None,
        };
        return Ok(Some(super::aggregate::block_aggregate(
            a,
            env,
            Box::new(input),
        )));
    }
    let Some(input) = block_join_projected(join, env, Some(required))? else {
        return Ok(None);
    };
    Ok(Some(super::aggregate::block_aggregate(a, env, input)))
}

/**
 * Parallel block aggregation for `CROSS JOIN` grouped solely on a small build side.
 *
 * Materializes the small right side once, then runs `run_scan_workers` directly over the
 * left scan in 8192-row slices, pairing each slice with constant build columns into
 * thread-local `DenseGroups` without a single-threaded `Top::Rows` read-ahead exchange.
 */
struct ParallelCrossAggregateCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    left_node: &'e PlanNode,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_width: usize,
    schema: Arc<BlockSchema>,
    required: Vec<bool>,
    env: Env<'e>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelCrossAggregateCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let mut right_cursor = self.right.take().expect("right input present");
        let right_types: Vec<DataType> = self.schema.types()[self.left_width..].to_vec();
        let right_required: Vec<bool> = self.required[self.left_width..].to_vec();
        let mut right_rows: Vec<Vec<Option<Value>>> = Vec::new();
        let mut right_held = Reservation::new(rt.memory());
        while let Some(block) = right_cursor.next_block(rt)? {
            rt.check_deadline()?;
            for row in 0..block.rows() {
                let mut vals = Vec::with_capacity(right_types.len());
                for (col_idx, &used) in right_required.iter().enumerate() {
                    if used {
                        let v = block.column(col_idx)?.value(row)?;
                        right_held.grow(row_bytes(std::slice::from_ref(&v)))?;
                        vals.push(Some(v));
                    } else {
                        vals.push(None);
                    }
                }
                right_rows.push(vals);
            }
        }
        if right_rows.is_empty() {
            return Ok(super::aggregate::GroupRows::dense(
                self.a,
                self.env,
                vec![super::aggregate::DenseGroups::new(self.a, rt.memory())],
            ));
        }
        let a_owned = Arc::new(self.a.clone());
        let schema = Arc::clone(&self.schema);
        let left_required: Arc<[bool]> = Arc::from(&self.required[..self.left_width]);
        let right_types: Arc<[DataType]> = Arc::from(right_types);
        let right_rows: Arc<[Vec<Option<Value>>]> = Arc::from(right_rows);
        let memory = rt.memory().clone();
        let make_state = {
            let a = Arc::clone(&a_owned);
            let memory = memory.clone();
            move || {
                Ok((
                    super::aggregate::DenseGroups::new(&a, &memory),
                    Vec::<Value>::new(),
                ))
            }
        };
        #[allow(clippy::too_many_arguments)]
        fn step_cross_block<C: coordinator_expr::EvalContext>(
            groups: &mut super::aggregate::DenseGroups,
            scratch: &mut Vec<Value>,
            block: &Block,
            base_first: u128,
            ctx: &mut C,
            a: &coordinator_plan::Aggregate,
            schema: &Arc<BlockSchema>,
            left_required: &[bool],
            right_types: &[DataType],
            right_rows: &[Vec<Option<Value>>],
        ) -> Result<()> {
            let total_rows = block.rows();
            let mut start = 0;
            while start < total_rows {
                let end = (start + 8192).min(total_rows);
                let slice = if start == 0 && end == total_rows {
                    block.clone()
                } else {
                    block.slice(start..end)?
                };
                let rows = slice.rows();
                for (r_idx, r_vals) in right_rows.iter().enumerate() {
                    let mut cols: Vec<Option<Column>> = Vec::with_capacity(schema.len());
                    for (col, &used) in slice.columns().iter().zip(left_required) {
                        cols.push(if used { col.clone() } else { None });
                    }
                    for (val_opt, ty) in r_vals.iter().zip(right_types) {
                        cols.push(
                            val_opt
                                .as_ref()
                                .map(|v| Column::constant(ty.clone(), v.clone(), rows)),
                        );
                    }
                    let combined = slice.project(Arc::clone(schema), cols)?;
                    let created = groups.ingest_block(a, ctx, &combined, scratch)?;
                    let arm_first = base_first
                        .saturating_mul(right_rows.len() as u128)
                        .saturating_add((start as u128) * (right_rows.len() as u128))
                        .saturating_add(r_idx as u128);
                    groups.extend_first(
                        created
                            .into_iter()
                            .map(|row| arm_first + (row as u128) * (right_rows.len() as u128)),
                    );
                }
                start = end;
            }
            Ok(())
        }
        let partials: Vec<super::aggregate::DenseGroups> = if let Some(worker_states) =
            super::parallel::run_scan_workers(self.left_node, self.env, rt, make_state.clone(), {
                let a = Arc::clone(&a_owned);
                let schema = Arc::clone(&schema);
                let left_required = Arc::clone(&left_required);
                let right_types = Arc::clone(&right_types);
                let right_rows = Arc::clone(&right_rows);
                move |(groups, scratch): &mut (super::aggregate::DenseGroups, Vec<Value>),
                      block: Block,
                      base_first: u128,
                      ctx: &mut super::parallel::WorkerCtx<'_>| {
                    step_cross_block(
                        groups,
                        scratch,
                        &block,
                        base_first,
                        ctx,
                        &a,
                        &schema,
                        &left_required,
                        &right_types,
                        &right_rows,
                    )
                }
            })? {
            worker_states.into_iter().map(|(g, _)| g).collect()
        } else {
            let (mut groups, mut scratch) = make_state()?;
            let serial_left = match self.left_node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial_left, self.env, &[])? {
                let mut seq = 0u128;
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let rows = block.rows() as u128;
                    let mut ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    step_cross_block(
                        &mut groups,
                        &mut scratch,
                        &block,
                        seq,
                        &mut ctx,
                        &a_owned,
                        &schema,
                        &left_required,
                        &right_types,
                        &right_rows,
                    )?;
                    seq += rows;
                }
            }
            vec![groups]
        };
        drop(right_held);
        super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
    }
}

impl BlockCursor for ParallelCrossAggregateCursor<'_> {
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
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("cross aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

/** For order-independent aggregates grouped on the build side, a build value
is constant across one probe block. Each consumer sees the natural group order. */
struct CrossAggregateInput<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    schema: Arc<BlockSchema>,
    required: Vec<bool>,
    build: Vec<Block>,
    current: Option<Block>,
    build_index: usize,
    build_row: usize,
    held: Option<Reservation>,
}

impl BlockCursor for CrossAggregateInput<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if let Some(mut right) = self.right.take() {
            let mut held = Reservation::new(rt.memory());
            while let Some(block) = right.next_block(rt)? {
                rt.check_deadline()?;
                if !block.is_empty() {
                    held.grow(block.allocated_bytes())?;
                    self.build.push(block);
                }
            }
            self.held = Some(held);
        }
        loop {
            rt.check_deadline()?;
            if self.current.is_none() {
                self.current = self.left.next_block(rt)?;
            }
            let Some(left) = &self.current else {
                return Ok(None);
            };
            if self.build.is_empty() || left.is_empty() {
                self.current = None;
                continue;
            }
            let right = &self.build[self.build_index];
            let mut columns = left
                .columns()
                .iter()
                .zip(&self.required)
                .map(|(col, used)| if *used { col.clone() } else { None })
                .collect::<Vec<_>>();
            for (col, used) in right.columns().iter().zip(&self.required[columns.len()..]) {
                let value = col
                    .as_ref()
                    .filter(|_| *used)
                    .map(|col| -> Result<_> {
                        Ok(Column::constant(
                            col.data_type().clone(),
                            col.value(self.build_row)?,
                            left.rows(),
                        ))
                    })
                    .transpose()?;
                columns.push(value);
            }
            let block = left.project(self.schema.clone(), columns)?;
            self.build_row += 1;
            if self.build_row == right.rows() {
                self.build_row = 0;
                self.build_index += 1;
                if self.build_index == self.build.len() {
                    self.build_index = 0;
                    self.current = None;
                }
            }
            return Ok(Some(block));
        }
    }
}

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
fn direct_join_aggregate<'e>(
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
            && super::aggregate::dense_grouping(a)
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
        && let Some(probe_schema) = super::block::plan_schema(probe_node, env)?
        && let Some(build_schema) = super::block::plan_schema(build_node, env)?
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
    // aggregation and eliminates per-worker key interning and hash merges.
    if matches!(j.join_type, JoinType::Inner)
        && estimated_join_rows(build_node, env)?.is_some_and(|rows| rows <= 65_536)
    {
        for ((expr, ty), &collation) in probe_group_by
            .iter_mut()
            .zip(&a.group_types)
            .zip(&a.group_collations)
        {
            if collation != Collation::Binary {
                continue;
            }
            if coordinator_expr::same_expression(expr, &left_key) && ty == &key_type {
                *expr = EvalExpr::Column(probe_width + right_key);
            } else if let Some((ref probe_text, build_text_col, ref text_ty)) = text_int_keys
                && coordinator_expr::same_expression(expr, probe_text)
                && ty == text_ty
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
        super::block::build(node, env, &[])
    };
    let Some(left) = super::block::build(probe_node, env, &[])? else {
        return Ok(None);
    };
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
enum DirectGroupMode {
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
struct SplitState {
    left_index: crate::hash_table::GroupTable,
    left_keys: Vec<Row>,
    left_held: Reservation,
    flat: Vec<u32>,
    sparse: HashMap<u64, u32>,
    use_sparse: bool,
    right_len: usize,
    row_buf: Vec<Value>,
    cnt_buf: Vec<u64>,
    sum_buf: Vec<f64>,
}

impl SplitState {
    fn new(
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

    fn intern_left<C: EvalContext>(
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
    fn resolve_pair(
        &mut self,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut super::aggregate::DenseGroups,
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
    fn insert_pair_flat(
        &mut self,
        slot: usize,
        lg: u32,
        rg: u32,
        first: u128,
        table: &DirectJoinTable,
        groups: &mut super::aggregate::DenseGroups,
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
        groups: &mut super::aggregate::DenseGroups,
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
        groups: &mut super::aggregate::DenseGroups,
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

fn eval_group_columns<C: EvalContext>(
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
enum DirectIndex {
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

/** Canonical IEEE-754 bit key for SQL float equality: `NaN` never matches (`None`),
 * and `-0.0` normalizes to `+0.0`. Never returns `u64::MAX` (a quiet NaN). */
#[inline]
fn canon_f64_bits(v: f64) -> Option<u64> {
    if v.is_nan() {
        None
    } else if v == 0.0 {
        Some(0.0f64.to_bits())
    } else {
        Some(v.to_bits())
    }
}

#[inline]
fn column_f64_bits(column: &Column, row: usize) -> Result<Option<u64>> {
    if column.is_null(row) {
        return Ok(None);
    }
    let Some(v) = column.as_f64(row) else {
        return Ok(None);
    };
    Ok(canon_f64_bits(v))
}

#[inline]
fn direct_short_string_key(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut buf = [0u8; 16];
    buf[0] = bytes.len() as u8;
    buf[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_ne_bytes(buf))
}

enum DirectStringKey {
    Short(u128),
    Long(Box<[u8]>),
}

struct DirectJoinTable {
    left_key: EvalExpr,
    key_type: DataType,
    left_text_key: Option<EvalExpr>,
    text_key_type: Option<DataType>,
    left_float_key: Option<EvalExpr>,
    float_key_type: Option<DataType>,
    group_mode: DirectGroupMode,
    preserve_build: bool,
    /** Preserve unmatched probe rows (`LEFT JOIN` unswapped or `RIGHT JOIN` swapped). */
    preserve_probe: bool,
    /** Dictionary group ID for a NULL-padded right row when `preserve_probe` is true. */
    unmatched_right_gid: Option<u32>,
    index: DirectIndex,
    next_rows: Vec<usize>,
    row_groups: Vec<u32>,
    /** Build-side group IDs whose join key was NULL and therefore always emit an unmatched outer row. */
    always_unmatched_groups: Vec<u32>,
    right_positions: Vec<u32>,
    right_payload: Option<Block>,
    dictionary: Vec<Row>,
    range: Option<(u64, u64)>,
    cancel: Arc<AtomicBool>,
    deadline: Option<std::time::Instant>,
}

impl DirectJoinTable {
    /** Unique keys have no links. Allocate the chain only on finding an actual duplicate. */
    fn link_duplicate(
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
struct FormattedUintKey {
    prefix: Box<[u8]>,
    suffix: Box<[u8]>,
    col: usize,
    col_ty: DataType,
    max_val: u64,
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
fn parse_canonical_uint(bytes: &[u8], prefix: &[u8], suffix: &[u8], max_val: u64) -> Option<u64> {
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

struct DirectJoinAggregate<'e> {
    a: &'e coordinator_plan::Aggregate,
    probe_agg: Arc<coordinator_plan::Aggregate>,
    join: &'e Join,
    probe_node: &'e PlanNode,
    build_node: &'e PlanNode,
    env: Env<'e>,
    left: Box<dyn BlockCursor + 'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    right_key: usize,
    right_text_key: Option<usize>,
    right_float_key: Option<usize>,
    formatted_uint_key: Option<FormattedUintKey>,
    right_groups: Vec<(EvalExpr, DataType)>,
    right_args: BTreeSet<usize>,
    ordered: bool,
    preserve_build: bool,
    preserve_probe: bool,
    table: Option<DirectJoinTable>,
    dictionary_index: Option<crate::hash_table::GroupTable>,
    held: Option<Reservation>,
    fallback: Option<Box<dyn BlockCursor + 'e>>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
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

    fn build(&mut self, rt: &mut Runtime) -> Result<Arc<DirectJoinTable>> {
        if let Some(built) = self.try_build_star_join(rt)? {
            self.right = None;
            return Ok(built);
        }
        if let Some(built) = self.try_build_parallel_scan(rt)? {
            self.right = None;
            return Ok(built);
        }
        let mut right = self.right.take().expect("right input present");
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();
        let mut held = Reservation::batched(rt.memory());
        let payload_schema = right.schema();
        let mut payload = Vec::new();
        let mut payload_bytes = 0;
        let mut rows_read = 0usize;
        let mut indexed_rows = 0usize;
        let mut first_key = 0u64;
        let mut tail = Vec::new();
        let is_text_int_key = self.right_text_key.is_some();
        let is_float_int_key = self.right_float_key.is_some();
        let is_string_key = !is_text_int_key
            && !is_float_int_key
            && matches!(table.key_type, DataType::String | DataType::FixedString(_));
        let mut string_keys: Vec<DirectStringKey> = Vec::new();
        let mut string_key_bytes: u64 = 0;
        let mut ti_short_labels: HashMap<u128, u32> = HashMap::new();
        let mut ti_long_labels: HashMap<Box<[u8]>, u32> = HashMap::new();
        let mut ti_next_label: u32 = 0;
        let mut ti_keys: Vec<(u32, u64)> = Vec::new();
        let mut ti_max_int: u64 = 0;
        let mut fi_keys: Vec<(u64, u64)> = Vec::new();
        let mut fi_min_int: u64 = u64::MAX;
        let mut fi_max_int: u64 = 0;
        let right_group_refs: Vec<usize> = if table.preserve_probe && !self.right_groups.is_empty()
        {
            let mut refs = BTreeSet::new();
            for (expr, _) in &self.right_groups {
                for r in coordinator_expr::column_refs(expr) {
                    refs.insert(r);
                }
            }
            refs.into_iter().collect()
        } else {
            Vec::new()
        };
        let mut observed_build_schema = payload_schema.clone();
        while let Some(block) = right.next_block(rt)? {
            rt.check_deadline()?;
            if observed_build_schema.is_none() {
                observed_build_schema = Some(Arc::clone(block.schema()));
            }
            let keys = block.column(self.right_key)?;
            let group_ids = if self.right_groups.is_empty() {
                Vec::new()
            } else {
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let promoted = if table.preserve_probe && !right_group_refs.is_empty() {
                    promote_nullable_columns(&block, &right_group_refs)?
                } else {
                    None
                };
                let group_input = promoted.as_ref().unwrap_or(&block);
                let groups = eval_group_columns(&self.right_groups, group_input, &mut eval_ctx)?;
                let batch = self
                    .dictionary_index
                    .as_mut()
                    .expect("right group dictionary index present")
                    .intern_block(&groups, table.dictionary.len(), &mut held)?;
                for row in batch.created {
                    let values = groups
                        .iter()
                        .map(|c| c.value(row))
                        .collect::<Result<Row>>()?;
                    held.grow(row_bytes(&values))?;
                    table.dictionary.push(values);
                }
                batch.ids
            };
            let text_col_opt = self.right_text_key.map(|c| block.column(c)).transpose()?;
            let float_col_opt = self.right_float_key.map(|c| block.column(c)).transpose()?;
            let valid = if keys.data_type().holds_null()
                || text_col_opt.is_some_and(|c| c.data_type().holds_null())
                || float_col_opt.is_some_and(|c| c.data_type().holds_null())
            {
                (0..block.rows())
                    .filter(|&r| {
                        !keys.is_null(r)
                            && text_col_opt.is_none_or(|c| !c.is_null(r))
                            && float_col_opt.is_none_or(|c| !c.is_null(r))
                    })
                    .count()
            } else {
                block.rows()
            };
            // Non-null keys retain their input row number in the payload.
            let map_positions = !self.right_args.is_empty()
                && (self.formatted_uint_key.is_some()
                    || self.right_float_key.is_some()
                    || keys.data_type().holds_null()
                    || text_col_opt.is_some_and(|c| c.data_type().holds_null()));
            if !self.right_args.is_empty() && !map_positions && block.rows() != 0 {
                u32::try_from(rows_read + block.rows() - 1).map_err(|_| {
                    coordinator_types::Error::internal("join build row exceeds block address space")
                })?;
            }
            let row_bytes = (usize::from(!group_ids.is_empty()) + usize::from(map_positions))
                * size_of::<u32>();
            held.grow((valid * row_bytes) as u64)?;
            if let Some(float_col) = float_col_opt {
                let int_native = keys.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::UInt64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                let float_native = float_col.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::Float64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                fi_keys.reserve(valid);
                held.grow((valid * size_of::<(u64, u64)>()) as u64)?;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let int_val = match int_native {
                        Some((values, selection)) => Some(values[selection.source_row(row)]),
                        None => integer_value(keys, row)?,
                    };
                    let float_bits = match float_native {
                        Some((values, selection)) => {
                            canon_f64_bits(values[selection.source_row(row)])
                        }
                        None => column_f64_bits(float_col, row)?,
                    };
                    let (Some(int_key), Some(fbits)) = (int_val, float_bits) else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    fi_min_int = fi_min_int.min(int_key);
                    fi_max_int = fi_max_int.max(int_key);
                    fi_keys.push((int_key, fbits));
                    table.range = Some((fi_min_int, fi_max_int));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else if let Some(text_col) = text_col_opt {
                let read_text = text_col.string_reader();
                let text_nullable = text_col.data_type().holds_null();
                let int_native = keys.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::UInt64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                ti_keys.reserve(valid);
                held.grow((valid * size_of::<(u32, u64)>()) as u64)?;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let int_val = match int_native {
                        Some((values, selection)) => Some(values[selection.source_row(row)]),
                        None => integer_value(keys, row)?,
                    };
                    let text_val = if text_nullable && text_col.is_null(row) {
                        None
                    } else {
                        read_text(row)
                    };
                    let (Some(int_key), Some(bytes)) = (int_val, text_val) else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    let label_id = if let Some(k) = direct_short_string_key(bytes) {
                        if let Some(&id) = ti_short_labels.get(&k) {
                            id
                        } else {
                            let id = ti_next_label;
                            ti_next_label += 1;
                            held.grow((size_of::<(u128, u32)>() + 1) as u64)?;
                            ti_short_labels.insert(k, id);
                            id
                        }
                    } else if let Some(&id) = ti_long_labels.get(bytes) {
                        id
                    } else {
                        let id = ti_next_label;
                        ti_next_label += 1;
                        held.grow((bytes.len() + size_of::<(Box<[u8]>, u32)>() + 1) as u64)?;
                        ti_long_labels.insert(Box::from(bytes), id);
                        id
                    };
                    ti_max_int = ti_max_int.max(int_key);
                    ti_keys.push((label_id, int_key));
                    table.range = Some((0, 0));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else if is_string_key {
                let read = keys.string_reader();
                let nullable = keys.data_type().holds_null();
                string_keys.reserve(valid);
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let slice = if nullable && keys.is_null(row) {
                        None
                    } else {
                        read(row)
                    };
                    let Some(bytes) = slice else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    let key_entry = match direct_short_string_key(bytes) {
                        Some(k) => {
                            let b = size_of::<DirectStringKey>() as u64;
                            held.grow(b)?;
                            string_key_bytes += b;
                            DirectStringKey::Short(k)
                        }
                        None => {
                            let b = (size_of::<DirectStringKey>() + bytes.len()) as u64;
                            held.grow(b)?;
                            string_key_bytes += b;
                            DirectStringKey::Long(Box::from(bytes))
                        }
                    };
                    string_keys.push(key_entry);
                    table.range = Some((0, 0));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else {
                let formatted_read = self
                    .formatted_uint_key
                    .as_ref()
                    .map(|fmt| (fmt, keys.string_reader(), keys.data_type().holds_null()));
                let native = formatted_read
                    .is_none()
                    .then(|| {
                        keys.buffer().and_then(|(buffer, selection)| {
                            let view = buffer.view();
                            match view.values {
                                ColumnView::UInt64(values) if view.nulls.is_none() => {
                                    Some((values, selection))
                                }
                                _ => None,
                            }
                        })
                    })
                    .flatten();
                let mut tail_charged = false;
                let mut remaining = valid;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let key = if let Some((fmt, ref read, nullable)) = formatted_read {
                        let slice = if nullable && keys.is_null(row) {
                            None
                        } else {
                            read(row)
                        };
                        match slice.and_then(|b| {
                            parse_canonical_uint(b, &fmt.prefix, &fmt.suffix, fmt.max_val)
                        }) {
                            Some(key) => key,
                            None => {
                                remaining = remaining.saturating_sub(1);
                                if table.preserve_build && !group_ids.is_empty() {
                                    table.always_unmatched_groups.push(group_ids[row]);
                                }
                                continue;
                            }
                        }
                    } else {
                        match native {
                            Some((values, selection)) => values[selection.source_row(row)],
                            None => match integer_value(keys, row)? {
                                Some(key) => key,
                                None => {
                                    if table.preserve_build && !group_ids.is_empty() {
                                        table.always_unmatched_groups.push(group_ids[row]);
                                    }
                                    continue;
                                }
                            },
                        }
                    };
                    let position = indexed_rows;
                    if position == 0 {
                        first_key = key;
                    }
                    if !tail.is_empty() || first_key.checked_add(position as u64) != Some(key) {
                        if !tail_charged {
                            held.grow((remaining * size_of::<u64>()) as u64)?;
                            tail_charged = true;
                        }
                        tail.push(key);
                    }
                    remaining -= 1;
                    table.range = Some(match table.range {
                        Some((min, max)) => (min.min(key), max.max(key)),
                        None => (key, key),
                    });
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            }
            if !self.right_args.is_empty() {
                rows_read += block.rows();
                let columns = block
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, column)| {
                        if self.right_args.contains(&i) {
                            column.clone()
                        } else {
                            None
                        }
                    })
                    .collect();
                let block = block.project(Arc::clone(block.schema()), columns)?;
                let bytes = block.allocated_bytes();
                held.grow(bytes)?;
                payload_bytes += bytes;
                payload.push(block);
            }
        }
        if let Some(schema) = payload_schema
            && !payload.is_empty()
        {
            let block = super::block::concatenate_blocks(payload, schema)?;
            held.shrink(payload_bytes);
            held.grow(block.allocated_bytes())?;
            table.right_payload = Some(block);
        }
        if is_float_int_key {
            let rows = indexed_rows;
            let fi_bytes = (fi_keys.len() * size_of::<(u64, u64)>()) as u64;
            let mut dense_base = 0u64;
            let mut dense_unique: Vec<(u64, usize)> = Vec::new();
            let mut heads: HashMap<(u64, u64), usize> = HashMap::new();
            let try_dense = rows > 0 && fi_max_int >= fi_min_int && {
                let span = fi_max_int - fi_min_int;
                span < 262_144 && span <= (rows as u64).saturating_mul(8) + 1024
            };
            let mut all_unique = false;
            if try_dense {
                let len = (fi_max_int - fi_min_int) as usize + 1;
                dense_base = fi_min_int;
                let bytes = (len * size_of::<(u64, usize)>()) as u64;
                held.grow(bytes)?;
                dense_unique = vec![(u64::MAX, usize::MAX); len];
                all_unique = true;
                for (position, &(int_key, fbits)) in fi_keys.iter().enumerate() {
                    let slot = &mut dense_unique[(int_key - dense_base) as usize];
                    if slot.0 != u64::MAX {
                        all_unique = false;
                        break;
                    }
                    *slot = (fbits, position);
                }
                if !all_unique {
                    dense_unique = Vec::new();
                    held.shrink(bytes);
                }
            }
            if !all_unique {
                heads.reserve(rows);
                for (position, key) in fi_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads.entry(key) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<((u64, u64), usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            }
            held.shrink(fi_bytes);
            table.index = DirectIndex::FloatInt {
                dense_base,
                dense_unique,
                heads,
            };
        } else if is_text_int_key {
            let rows = indexed_rows;
            let use_packed = ti_next_label <= u16::MAX as u32 && ti_max_int < (1u64 << 48);
            let mut heads_packed = HashMap::new();
            let mut heads_wide = HashMap::new();
            let ti_bytes = (ti_keys.len() * size_of::<(u32, u64)>()) as u64;
            if use_packed {
                heads_packed.reserve(rows);
                for (position, (label_id, int_key)) in ti_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    let packed = (u64::from(label_id) << 48) | int_key;
                    match heads_packed.entry(packed) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<(u64, usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            } else {
                heads_wide.reserve(rows);
                for (position, key) in ti_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads_wide.entry(key) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<((u32, u64), usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            }
            held.shrink(ti_bytes);
            table.index = DirectIndex::TextInt {
                short_labels: ti_short_labels,
                long_labels: ti_long_labels,
                heads_packed,
                heads_wide,
            };
        } else if is_string_key {
            let rows = indexed_rows;
            let mut short = HashMap::new();
            let mut long = HashMap::new();
            for (position, key) in string_keys.into_iter().enumerate().rev() {
                if position % 8192 == 0 {
                    rt.check_deadline()?;
                }
                match key {
                    DirectStringKey::Short(k) => match short.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<(u128, usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    },
                    DirectStringKey::Long(k) => {
                        let klen = k.len();
                        match long.entry(k) {
                            Entry::Vacant(entry) => {
                                held.grow((size_of::<(Box<[u8]>, usize)>() + klen + 1) as u64)?;
                                entry.insert(position);
                            }
                            Entry::Occupied(mut entry) => {
                                table.link_duplicate(
                                    position,
                                    entry.insert(position),
                                    rows,
                                    &mut held,
                                )?;
                            }
                        }
                    }
                }
            }
            held.shrink(string_key_bytes);
            table.index = DirectIndex::StringTable { short, long };
        } else if !tail.is_empty() {
            let (min, max) = table.range.expect("nonempty join keys");
            let rows = indexed_rows;
            let prefix = rows - tail.len();
            let key_at = |row: usize| {
                if row < prefix {
                    first_key + row as u64
                } else {
                    tail[row - prefix]
                }
            };
            let span = max.checked_sub(min).and_then(|n| n.checked_add(1));
            // A regularly spaced unique key can address the build payload directly.
            // Checking the last key bounds every intermediate product and rules out wraparound.
            let stride = tail[0]
                .checked_sub(first_key)
                .filter(|s| s.is_power_of_two());
            if prefix == 1
                && let Some(step) = stride
                && (rows as u64 - 1)
                    .checked_mul(step)
                    .and_then(|n| first_key.checked_add(n))
                    == Some(max)
                && tail
                    .iter()
                    .enumerate()
                    .all(|(i, &key)| key == first_key + (i as u64 + 1) * step)
            {
                table.index = DirectIndex::Strided {
                    first: first_key,
                    last: max,
                    mask: step - 1,
                    shift: step.trailing_zeros(),
                };
            } else if let Some(span) = span
                && rows < u32::MAX as usize
                && span <= (rows as u64).saturating_mul(4).min(1 << 24)
                && held.grow(span * size_of::<u32>() as u64).is_ok()
            {
                let mut heads = vec![u32::MAX; span as usize];
                for position in (0..rows).rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    let slot = (key_at(position) - min) as usize;
                    let next = std::mem::replace(&mut heads[slot], position as u32);
                    if next != u32::MAX {
                        table.link_duplicate(position, next as usize, rows, &mut held)?;
                    }
                }
                table.index = DirectIndex::Dense { base: min, heads };
            } else {
                let mut heads = HashMap::new();
                for position in (0..rows).rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads.entry(key_at(position)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
                table.index = DirectIndex::Sparse(heads);
            }
            held.shrink((tail.len() * size_of::<u64>()) as u64);
            drop(tail);
        }
        if table.preserve_probe && !self.right_groups.is_empty() {
            let build_schema = match observed_build_schema {
                Some(schema) => schema,
                None => super::block::plan_schema(self.build_node, self.env)?.ok_or_else(|| {
                    coordinator_types::Error::internal(
                        "missing build schema for outer direct join aggregate",
                    )
                })?,
            };
            let null_types: Vec<DataType> = build_schema
                .types()
                .iter()
                .map(DataType::make_nullable)
                .collect();
            let mut null_cols: Vec<Option<Column>> = vec![None; null_types.len()];
            for &reg in &right_group_refs {
                if let Some(ty) = null_types.get(reg) {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.push(Value::Null)?;
                    null_cols[reg] = Some(Column::new(Arc::new(buf)));
                }
            }
            let null_block = Block::new(Arc::new(BlockSchema::new(null_types)), null_cols, 1)?;
            let mut eval_ctx = EvalCtx {
                rt,
                env: self.env,
                outer: NO_OUTER,
            };
            let groups = eval_group_columns(&self.right_groups, &null_block, &mut eval_ctx)?;
            let batch = self
                .dictionary_index
                .as_mut()
                .expect("right group dictionary index present")
                .intern_block(&groups, table.dictionary.len(), &mut held)?;
            for row in batch.created {
                let values = groups
                    .iter()
                    .map(|c| c.value(row))
                    .collect::<Result<Row>>()?;
                held.grow(row_bytes(&values))?;
                table.dictionary.push(values);
            }
            table.unmatched_right_gid = Some(batch.ids[0]);
        }
        held.settle();
        self.held = Some(held);
        Ok(Arc::new(self.table.take().expect("join table present")))
    }

    /**
     * Parallel 2-stage build when `build_node` is an inner equi-join `scan_L INNER JOIN small_R`
     * whose outer join key comes from `scan_L` and outer `GROUP BY` keys come solely from `small_R`
     * (e.g. star-join `(events INNER JOIN users) INNER JOIN wide_events GROUP BY users.region`).
     *
     * Stage 1 interns `small_R` into a compact `dim_key -> group_id` table (bailing out cleanly
     * if `small_R` has duplicate keys or exceeds 1M rows). Stage 2 streams `scan_L` in parallel
     * via `run_scan_workers`, producing `(outer_key, group_id)` pairs. Stage 3 populates a
     * cache-resident 1-byte `DirectIndex::DenseU8` (or falls back to `DirectIndex::Sparse` on
     * duplicate keys / wide spans / >254 groups).
     */
    fn try_build_star_join(&mut self, rt: &mut Runtime) -> Result<Option<Arc<DirectJoinTable>>> {
        enum SmallDim {
            Dense(Vec<u32>),
            Sparse(HashMap<u64, u32>),
        }
        impl SmallDim {
            #[inline]
            fn get(&self, key: u64) -> Option<u32> {
                match self {
                    Self::Dense(slots) => {
                        slots.get(key as usize).copied().filter(|&g| g != u32::MAX)
                    }
                    Self::Sparse(map) => map.get(&key).copied(),
                }
            }
        }
        let table_ref = self.table.as_ref().expect("join table present");
        if self.preserve_build
            || self.preserve_probe
            || self.right_text_key.is_some()
            || self.right_float_key.is_some()
            || self.formatted_uint_key.is_some()
            || !matches!(
                table_ref.group_mode,
                DirectGroupMode::RightOnly | DirectGroupMode::Ungrouped
            )
            || !matches!(
                table_ref.key_type,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Bool
            )
        {
            return Ok(None);
        }
        let inner_node = match self.build_node {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let PlanNode::Join(inner) = inner_node else {
            return Ok(None);
        };
        if !matches!(inner.join_type, JoinType::Inner) || inner.on.is_some() {
            return Ok(None);
        }
        let right_schema = if self.right_args.is_empty() {
            None
        } else {
            if self.right_args.iter().any(|&col| col >= inner.left_width) {
                return Ok(None);
            }
            let Some(schema) = self.right.as_ref().and_then(|c| c.schema()) else {
                return Ok(None);
            };
            Some(schema)
        };
        let payload_cols: Vec<(usize, DataType)> = match &right_schema {
            Some(schema) => self
                .right_args
                .iter()
                .map(|&col| (col, schema.types()[col].clone()))
                .collect(),
            None => Vec::new(),
        };
        let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            ..
        } = &inner.strategy
        else {
            return Ok(None);
        };
        let ([EvalExpr::Column(l_join_col)], [EvalExpr::Column(r_join_col)], [inner_kty]) = (
            left_keys.as_slice(),
            right_keys.as_slice(),
            key_types.as_slice(),
        ) else {
            return Ok(None);
        };
        if !matches!(
            inner_kty,
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date
                | DataType::Bool
        ) || !is_direct_parallel_scan(&inner.left)
            || self.right_key >= inner.left_width
        {
            return Ok(None);
        }
        let mut shifted_groups = Vec::with_capacity(self.right_groups.len());
        for (expr, ty) in &self.right_groups {
            let refs = coordinator_expr::column_refs(expr);
            if refs.iter().any(|&r| r < inner.left_width) {
                return Ok(None);
            }
            let mut shifted = expr.clone();
            if !refs.is_empty() {
                coordinator_expr::shift_columns(
                    &mut shifted,
                    &refs,
                    inner.left_width.wrapping_neg(),
                );
            }
            shifted_groups.push((shifted, ty.clone()));
        }
        if scan_table_rows(&inner.right, self.env)?.is_some_and(|rows| rows > 1_048_576) {
            return Ok(None);
        }
        let dim_node = match inner.right.as_ref() {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let Some(mut dim_cursor) = super::block::build(dim_node, self.env, &[])? else {
            return Ok(None);
        };
        // Stage 1: Drain small dimension side and verify unique integer join keys.
        let mut held = Reservation::batched(rt.memory());
        let mut dim_entries: Vec<(u64, u32)> = Vec::new();
        let mut dim_dict: Vec<Row> = if shifted_groups.is_empty() {
            vec![Row::new()]
        } else {
            Vec::new()
        };
        let mut dim_dict_index = if shifted_groups.is_empty() {
            None
        } else {
            let types: Vec<DataType> = shifted_groups.iter().map(|(_, t)| t.clone()).collect();
            let collations = vec![Collation::Binary; types.len()];
            crate::hash_table::GroupTable::new(&types, &collations)
        };
        let mut dim_max = 0u64;
        let mut dim_rows = 0usize;
        while let Some(block) = dim_cursor.next_block(rt)? {
            rt.check_deadline()?;
            if block.is_empty() {
                continue;
            }
            dim_rows += block.rows();
            if dim_rows > 1_048_576 {
                return Ok(None);
            }
            let key_col = block.column(*r_join_col)?;
            let group_ids = if shifted_groups.is_empty() {
                Vec::new()
            } else {
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let groups = eval_group_columns(&shifted_groups, &block, &mut eval_ctx)?;
                let batch = dim_dict_index
                    .as_mut()
                    .expect("dim dict index")
                    .intern_block(&groups, dim_dict.len(), &mut held)?;
                for row in batch.created {
                    let values = groups
                        .iter()
                        .map(|c| c.value(row))
                        .collect::<Result<Row>>()?;
                    held.grow(row_bytes(&values))?;
                    dim_dict.push(values);
                }
                batch.ids
            };
            let nullable = key_col.data_type().holds_null();
            dim_entries.reserve(block.rows());
            held.grow((block.rows() * size_of::<(u64, u32)>()) as u64)?;
            for row in 0..block.rows() {
                if nullable && key_col.is_null(row) {
                    continue;
                }
                let Some(k) = integer_value(key_col, row)? else {
                    continue;
                };
                dim_max = dim_max.max(k);
                let gid = if group_ids.is_empty() {
                    0
                } else {
                    group_ids[row]
                };
                dim_entries.push((k, gid));
            }
        }
        let dim = if dim_entries.is_empty() {
            SmallDim::Dense(Vec::new())
        } else if dim_max <= 2_097_152 {
            let len = dim_max as usize + 1;
            let mut slots = vec![u32::MAX; len];
            for &(k, gid) in &dim_entries {
                let slot = &mut slots[k as usize];
                if *slot != u32::MAX {
                    return Ok(None);
                }
                *slot = gid;
            }
            SmallDim::Dense(slots)
        } else {
            let mut map = HashMap::with_capacity(dim_entries.len());
            for &(k, gid) in &dim_entries {
                if map.insert(k, gid).is_some() {
                    return Ok(None);
                }
            }
            SmallDim::Sparse(map)
        };
        held.shrink((dim_entries.len() * size_of::<(u64, u32)>()) as u64);
        drop(dim_entries);

        // Stage 2: Probe `inner.left` in parallel via `run_scan_workers` into `(outer_key, gid)`
        // (plus optional `inner.left` measure columns when `payload_cols` is non-empty).
        let dim = Arc::new(dim);
        let outer_key_col = self.right_key;
        let inner_key_col = *l_join_col;
        let payload_cols = Arc::new(payload_cols);
        let has_payload = !payload_cols.is_empty();
        let memory = rt.memory().clone();
        struct StarWorker {
            keys32: Vec<u32>,
            gids8: Vec<u8>,
            overflow: Vec<(u64, u32)>,
            payload: Vec<ColumnBuffer>,
            matched_rows: Vec<u32>,
            min_key: u64,
            max_key: u64,
            held: Reservation,
        }
        impl StarWorker {
            #[inline]
            fn len(&self) -> usize {
                self.keys32.len() + self.overflow.len()
            }

            #[inline]
            fn push(&mut self, ok: u64, gid: u32, keep_order: bool) {
                self.min_key = self.min_key.min(ok);
                self.max_key = self.max_key.max(ok);
                if (!keep_order || self.overflow.is_empty())
                    && ok <= u64::from(u32::MAX)
                    && gid < u32::from(u8::MAX)
                {
                    self.keys32.push(ok as u32);
                    self.gids8.push(gid as u8);
                } else {
                    // When preserving 1:1 row order with `payload`, promote any earlier compact
                    // entries once so `overflow` holds every row in exact append order.
                    if keep_order && !self.keys32.is_empty() {
                        self.overflow.reserve(self.keys32.len() + 1);
                        for (k, g) in self.keys32.drain(..).zip(self.gids8.drain(..)) {
                            self.overflow.push((u64::from(k), u32::from(g)));
                        }
                    }
                    self.overflow.push((ok, gid));
                }
            }
        }
        let step_star_block = {
            let payload_cols = Arc::clone(&payload_cols);
            move |state: &mut StarWorker, block: &Block, dim: &SmallDim| -> Result<()> {
                let rows = block.rows();
                if rows == 0 {
                    return Ok(());
                }
                let outer_col = block.column(outer_key_col)?;
                let inner_col = block.column(inner_key_col)?;
                let before_compact = state.keys32.len();
                let before_overflow = state.overflow.len();
                state.matched_rows.clear();
                let mut fast_handled = false;
                if let (Some((ob, os)), Some((ib, is))) = (outer_col.buffer(), inner_col.buffer()) {
                    let ov = ob.view();
                    let iv = ib.view();
                    if ov.nulls.is_none()
                        && iv.nulls.is_none()
                        && let (ColumnView::UInt64(ovals), ColumnView::UInt64(ivals)) =
                            (ov.values, iv.values)
                    {
                        fast_handled = true;
                        match (os, is) {
                            (RowSelection::All, RowSelection::All) => {
                                for (row, (&ok, &ik)) in ovals.iter().zip(ivals).enumerate() {
                                    if let Some(gid) = dim.get(ik) {
                                        state.push(ok, gid, has_payload);
                                        if has_payload {
                                            state.matched_rows.push(row as u32);
                                        }
                                    }
                                }
                            }
                            _ => {
                                for row in 0..rows {
                                    let ik = ivals[is.source_row(row)];
                                    if let Some(gid) = dim.get(ik) {
                                        let ok = ovals[os.source_row(row)];
                                        state.push(ok, gid, has_payload);
                                        if has_payload {
                                            state.matched_rows.push(row as u32);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                if !fast_handled {
                    let o_null = outer_col.data_type().holds_null();
                    let i_null = inner_col.data_type().holds_null();
                    for row in 0..rows {
                        if (i_null && inner_col.is_null(row)) || (o_null && outer_col.is_null(row))
                        {
                            continue;
                        }
                        let Some(ik) = integer_value(inner_col, row)? else {
                            continue;
                        };
                        if let Some(gid) = dim.get(ik)
                            && let Some(ok) = integer_value(outer_col, row)?
                        {
                            state.push(ok, gid, has_payload);
                            if has_payload {
                                state.matched_rows.push(row as u32);
                            }
                        }
                    }
                }
                let added_bytes = (state.keys32.len().saturating_sub(before_compact)) * 5
                    + (state.overflow.len().saturating_sub(before_overflow))
                        * size_of::<(u64, u32)>();
                if added_bytes != 0 {
                    state.held.grow(added_bytes as u64)?;
                }
                if has_payload && !state.matched_rows.is_empty() {
                    let sel = if state.matched_rows.len() == rows {
                        RowSelection::All
                    } else {
                        RowSelection::indices(std::mem::take(&mut state.matched_rows))
                    };
                    for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter()) {
                        let before = buf.allocated_bytes();
                        let selected = block.column(*col_idx)?.selected(sel.clone());
                        buf.extend_column(&selected)?;
                        let delta = buf.allocated_bytes().saturating_sub(before);
                        if delta != 0 {
                            state.held.grow(delta)?;
                        }
                    }
                }
                Ok(())
            }
        };
        let make_worker = {
            let memory = memory.clone();
            let payload_cols = Arc::clone(&payload_cols);
            move || {
                let payload = payload_cols
                    .iter()
                    .map(|(_, ty)| ColumnBuffer::new(ty))
                    .collect();
                Ok(StarWorker {
                    keys32: Vec::new(),
                    gids8: Vec::new(),
                    overflow: Vec::new(),
                    payload,
                    matched_rows: Vec::new(),
                    min_key: u64::MAX,
                    max_key: 0,
                    held: Reservation::batched(&memory),
                })
            }
        };
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
            inner.left.as_ref(),
            self.env,
            rt,
            make_worker.clone(),
            {
                let dim = Arc::clone(&dim);
                let step_star_block = step_star_block.clone();
                move |state: &mut StarWorker,
                      block: Block,
                      _base_first: u128,
                      _ctx: &mut super::parallel::WorkerCtx<'_>| {
                    step_star_block(state, &block, &dim)
                }
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial_left = match inner.left.as_ref() {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial_left, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    step_star_block(&mut state, &block, &dim)?;
                }
            }
            vec![state]
        };
        drop(dim);

        // Stage 3: Build compact `DirectIndex` (`DenseU8` when payload-free, `Dense` when dense
        // with payload, or `Sparse` fallback) plus merged `right_payload` when measures are needed.
        let total_pairs: usize = workers.iter().map(StarWorker::len).sum();
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        for w in &workers {
            if w.len() != 0 {
                min_key = min_key.min(w.min_key);
                max_key = max_key.max(w.max_key);
            }
        }
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();
        table.dictionary = dim_dict;
        if total_pairs == 0 {
            table.index = DirectIndex::DenseU8 {
                base: 0,
                groups: Vec::new(),
            };
            held.settle();
            self.held = Some(held);
            return Ok(Some(Arc::new(
                self.table.take().expect("join table present"),
            )));
        }
        table.range = Some((min_key, max_key));
        let span = max_key.checked_sub(min_key).and_then(|n| n.checked_add(1));
        let mut built_dense = false;
        if !has_payload
            && matches!(
                table.group_mode,
                DirectGroupMode::RightOnly
                    | DirectGroupMode::Ungrouped
                    | DirectGroupMode::LeftOnly { .. }
            )
            && table.dictionary.len() < u8::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_pairs as u64).saturating_mul(24).max(65_536)
            && held.grow(span).is_ok()
        {
            let mut slots = vec![u8::MAX; span as usize];
            let mut duplicate = false;
            'fill: for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    let slot = &mut slots[(u64::from(k) - min_key) as usize];
                    if *slot != u8::MAX {
                        duplicate = true;
                        break 'fill;
                    }
                    *slot = gid;
                }
                for &(k, gid) in &w.overflow {
                    let slot = &mut slots[(k - min_key) as usize];
                    if *slot != u8::MAX {
                        duplicate = true;
                        break 'fill;
                    }
                    *slot = gid as u8;
                }
            }
            if !duplicate {
                table.index = DirectIndex::DenseU8 {
                    base: min_key,
                    groups: slots,
                };
                built_dense = true;
            } else {
                held.shrink(span);
            }
        } else if has_payload
            && total_pairs < u32::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_pairs as u64).saturating_mul(24).max(65_536)
            && held
                .grow(
                    span.saturating_mul(size_of::<u32>() as u64)
                        .saturating_add((total_pairs * size_of::<u32>()) as u64),
                )
                .is_ok()
        {
            let mut heads = vec![u32::MAX; span as usize];
            table.row_groups.reserve(total_pairs);
            let mut pos = 0usize;
            for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(u32::from(gid));
                    let slot = &mut heads[(u64::from(k) - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_pairs, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                for &(k, gid) in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(gid);
                    let slot = &mut heads[(k - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_pairs, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
            }
            table.index = DirectIndex::Dense {
                base: min_key,
                heads,
            };
            built_dense = true;
        }
        if !built_dense {
            held.grow((total_pairs * size_of::<u32>()) as u64)?;
            table.row_groups.reserve(total_pairs);
            let mut heads = HashMap::with_capacity(total_pairs);
            let mut pos = 0usize;
            for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(u32::from(gid));
                    match heads.entry(u64::from(k)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_pairs, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                for &(k, gid) in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(gid);
                    match heads.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_pairs, &mut held)?;
                        }
                    }
                    pos += 1;
                }
            }
            table.index = DirectIndex::Sparse(heads);
        }
        if let Some(schema) = right_schema {
            // Release worker key/group vectors before allocating the merged payload buffers so
            // transient Stage-2 key memory does not overlap with the merged payload reservation.
            for w in &mut workers {
                let freed =
                    (w.keys32.len() * 5 + w.overflow.len() * size_of::<(u64, u32)>()) as u64;
                w.keys32 = Vec::new();
                w.gids8 = Vec::new();
                w.overflow = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            let mut merged: Vec<ColumnBuffer> = payload_cols
                .iter()
                .map(|(_, ty)| {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.reserve(total_pairs);
                    buf
                })
                .collect();
            for w in workers.drain(..) {
                for (dst, src) in merged.iter_mut().zip(w.payload) {
                    if src.is_empty() {
                        continue;
                    }
                    let before = dst.allocated_bytes();
                    dst.extend_column(&Column::new(Arc::new(src)))?;
                    let delta = dst.allocated_bytes().saturating_sub(before);
                    if delta != 0 {
                        held.grow(delta)?;
                    }
                }
                drop(w.held);
            }
            let mut columns: Vec<Option<Column>> = vec![None; schema.len()];
            for ((col_idx, _), buf) in payload_cols.iter().zip(merged) {
                columns[*col_idx] = Some(Column::new(Arc::new(buf)));
            }
            table.right_payload = Some(Block::new(schema, columns, total_pairs)?);
        } else {
            drop(workers);
        }
        held.settle();
        self.held = Some(held);
        Ok(Some(Arc::new(
            self.table.take().expect("join table present"),
        )))
    }

    /**
     * Parallel build for large single-scan build inputs (`scan_table_rows >= 65_536`) with
     * an integer join key (`events INNER JOIN wide_events ON e.id = w.id`, etc.).
     *
     * Replaces the single-threaded build loop when scanning millions of build rows:
     * 1. Streams `build_node` in parallel via `run_scan_workers`, compacting only surviving
     *    keys (4 B/row in `keys32` when `<= u32::MAX`) and only the needed `right_args`
     *    payload columns (plus optional single-column binary-string `right_groups`).
     * 2. Constructs `DirectIndex::Dense` (or `Sparse` fallback), drops worker key buffers
     *    before allocating the merged `right_payload` so peak memory stays minimal, and
     *    populates `table.right_payload`.
     */
    fn try_build_parallel_scan(
        &mut self,
        rt: &mut Runtime,
    ) -> Result<Option<Arc<DirectJoinTable>>> {
        let table_ref = self.table.as_ref().expect("join table present");
        if self.preserve_build
            || self.preserve_probe
            || self.right_text_key.is_some()
            || self.right_float_key.is_some()
            || self.formatted_uint_key.is_some()
            || !matches!(
                table_ref.key_type,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Bool
            )
            || !is_direct_parallel_scan(self.build_node)
        {
            return Ok(None);
        }
        // Only engage parallel build for large tables; small dimension tables (e.g. 10K `users`)
        // are faster on the zero-overhead serial path.
        if !scan_table_rows(self.build_node, self.env)?.is_some_and(|rows| rows >= 65_536) {
            return Ok(None);
        }
        let workers_cfg = rt.query_settings().workers();
        if workers_cfg <= 1 || !crate::worker::WorkerPool::available() {
            return Ok(None);
        }
        // Support both `right_groups.is_empty()` (`LeftOnly` / `Ungrouped`) and a single
        // non-null binary `String` group key (`RightOnly` / `SplitMixed`, e.g. swapped
        // `wide_events INNER JOIN events GROUP BY e.event_type`).
        let right_str_group_col = match self.right_groups.as_slice() {
            [] => None,
            [(EvalExpr::Column(col), ty)]
                if !ty.holds_null()
                    && matches!(
                        ty.remove_low_cardinality(),
                        DataType::String | DataType::FixedString(_)
                    ) =>
            {
                Some((*col, ty.clone()))
            }
            _ => return Ok(None),
        };
        let Some(build_schema) = super::block::plan_schema(self.build_node, self.env)? else {
            return Ok(None);
        };
        let payload_cols: Vec<(usize, DataType)> = self
            .right_args
            .iter()
            .map(|&col| (col, build_schema.types()[col].clone()))
            .collect();
        let has_payload = !payload_cols.is_empty();
        let has_group = right_str_group_col.is_some();
        let key_col_idx = self.right_key;
        let group_col_idx = right_str_group_col.as_ref().map(|(c, _)| *c);
        let payload_cols_arc = Arc::new(payload_cols);
        let memory = rt.memory().clone();

        struct ScanBuildWorker {
            keys32: Vec<u32>,
            overflow: Vec<u64>,
            gids: Vec<u32>,
            short_labels: HashMap<u128, u32>,
            long_labels: HashMap<Box<[u8]>, u32>,
            labels: Vec<Box<[u8]>>,
            payload: Vec<ColumnBuffer>,
            valid_rows: Vec<u32>,
            min_key: u64,
            max_key: u64,
            held: Reservation,
        }
        impl ScanBuildWorker {
            #[inline]
            fn len(&self) -> usize {
                self.keys32.len() + self.overflow.len()
            }

            #[inline]
            fn push_key(&mut self, k: u64) {
                self.min_key = self.min_key.min(k);
                self.max_key = self.max_key.max(k);
                if self.overflow.is_empty() && k <= u64::from(u32::MAX) {
                    self.keys32.push(k as u32);
                } else {
                    if !self.keys32.is_empty() {
                        self.overflow.reserve(self.keys32.len() + 1);
                        self.overflow.extend(self.keys32.drain(..).map(u64::from));
                        self.keys32.shrink_to_fit();
                    }
                    self.overflow.push(k);
                }
            }

            #[inline]
            fn intern_label(&mut self, bytes: &[u8]) -> u32 {
                if let Some(sk) = direct_short_string_key(bytes) {
                    if let Some(&id) = self.short_labels.get(&sk) {
                        return id;
                    }
                    let id = self.labels.len() as u32;
                    self.labels.push(Box::from(bytes));
                    self.short_labels.insert(sk, id);
                    return id;
                }
                if let Some(&id) = self.long_labels.get(bytes) {
                    return id;
                }
                let id = self.labels.len() as u32;
                let boxed: Box<[u8]> = Box::from(bytes);
                self.labels.push(boxed.clone());
                self.long_labels.insert(boxed, id);
                id
            }
        }

        let make_worker = {
            let memory = memory.clone();
            let payload_cols = Arc::clone(&payload_cols_arc);
            move || {
                let payload = payload_cols
                    .iter()
                    .map(|(_, ty)| ColumnBuffer::new(ty))
                    .collect();
                Ok(ScanBuildWorker {
                    keys32: Vec::new(),
                    overflow: Vec::new(),
                    gids: Vec::new(),
                    short_labels: HashMap::new(),
                    long_labels: HashMap::new(),
                    labels: Vec::new(),
                    payload,
                    valid_rows: Vec::new(),
                    min_key: u64::MAX,
                    max_key: 0,
                    held: Reservation::batched(&memory),
                })
            }
        };

        let step_block = {
            let payload_cols = Arc::clone(&payload_cols_arc);
            move |state: &mut ScanBuildWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut super::parallel::WorkerCtx<'_>|
                  -> Result<()> {
                let rows = block.rows();
                if rows == 0 {
                    return Ok(());
                }
                let key_col = block.column(key_col_idx)?;
                let before_k32 = state.keys32.len();
                let before_ovf = state.overflow.len();
                let before_gids = state.gids.len();
                let mut all_valid = true;
                state.valid_rows.clear();

                if let Some((kb, ksel)) = key_col.buffer()
                    && let view = kb.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt64(kvals) = view.values
                {
                    if let Some(dense) = ksel.contiguous(kvals) {
                        for &k in dense {
                            state.push_key(k);
                        }
                    } else {
                        for row in 0..rows {
                            state.push_key(kvals[ksel.source_row(row)]);
                        }
                    }
                } else {
                    let nullable = key_col.data_type().holds_null();
                    if !nullable {
                        for row in 0..rows {
                            let k = integer_value(key_col, row)?.ok_or_else(|| {
                                coordinator_types::Error::internal(
                                    "expected integer join build key",
                                )
                            })?;
                            state.push_key(k);
                        }
                    } else {
                        for row in 0..rows {
                            if !key_col.is_null(row)
                                && let Some(k) = integer_value(key_col, row)?
                            {
                                state.push_key(k);
                                state.valid_rows.push(row as u32);
                            } else {
                                all_valid = false;
                            }
                        }
                    }
                }

                if let Some(gcol_idx) = group_col_idx {
                    let gcol = block.column(gcol_idx)?;
                    if all_valid {
                        if let Some(codes) =
                            gcol.map_string_cycles(|_, bytes| Ok(state.intern_label(bytes)))?
                        {
                            state.gids.extend_from_slice(&codes);
                        } else {
                            let reader = gcol.string_reader();
                            state.gids.reserve(rows);
                            for row in 0..rows {
                                let bytes = reader(row).unwrap_or(&[]);
                                let id = state.intern_label(bytes);
                                state.gids.push(id);
                            }
                        }
                    } else if !state.valid_rows.is_empty() {
                        let reader = gcol.string_reader();
                        let valid_len = state.valid_rows.len();
                        state.gids.reserve(valid_len);
                        for i in 0..valid_len {
                            let row = state.valid_rows[i] as usize;
                            let bytes = reader(row).unwrap_or(&[]);
                            let id = state.intern_label(bytes);
                            state.gids.push(id);
                        }
                    }
                }

                let added_bytes = state.keys32.len().saturating_sub(before_k32) * size_of::<u32>()
                    + state.overflow.len().saturating_sub(before_ovf) * size_of::<u64>()
                    + state.gids.len().saturating_sub(before_gids) * size_of::<u32>();
                if added_bytes != 0 {
                    state.held.grow(added_bytes as u64)?;
                }

                if has_payload {
                    if all_valid {
                        for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter())
                        {
                            let before = buf.allocated_bytes();
                            buf.extend_column(block.column(*col_idx)?)?;
                            let delta = buf.allocated_bytes().saturating_sub(before);
                            if delta != 0 {
                                state.held.grow(delta)?;
                            }
                        }
                    } else if !state.valid_rows.is_empty() {
                        let sel = RowSelection::indices(std::mem::take(&mut state.valid_rows));
                        for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter())
                        {
                            let before = buf.allocated_bytes();
                            let selected = block.column(*col_idx)?.selected(sel.clone());
                            buf.extend_column(&selected)?;
                            let delta = buf.allocated_bytes().saturating_sub(before);
                            if delta != 0 {
                                state.held.grow(delta)?;
                            }
                        }
                    }
                }
                Ok(())
            }
        };

        let Some(mut workers) = super::parallel::run_scan_workers(
            self.build_node,
            self.env,
            rt,
            make_worker,
            step_block,
        )?
        else {
            return Ok(None);
        };

        let total_rows: usize = workers.iter().map(ScanBuildWorker::len).sum();
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        for w in &workers {
            if w.len() != 0 {
                min_key = min_key.min(w.min_key);
                max_key = max_key.max(w.max_key);
            }
        }
        let mut held = Reservation::batched(rt.memory());
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();

        if total_rows == 0 {
            table.index = DirectIndex::Dense {
                base: 0,
                heads: Vec::new(),
            };
            held.settle();
            self.held = Some(held);
            return Ok(Some(Arc::new(
                self.table.take().expect("join table present"),
            )));
        }

        // Unify worker string group dictionaries if `right_groups` is present.
        let mut remaps: Vec<Vec<u32>> = Vec::new();
        if has_group {
            let mut global_map: HashMap<Box<[u8]>, u32> = HashMap::new();
            remaps.reserve(workers.len());
            for w in &workers {
                let mut remap = Vec::with_capacity(w.labels.len());
                for label in &w.labels {
                    if let Some(&gid) = global_map.get(label.as_ref()) {
                        remap.push(gid);
                    } else {
                        let gid = table.dictionary.len() as u32;
                        let val = Value::String(label.clone());
                        held.grow(row_bytes(std::slice::from_ref(&val)))?;
                        table.dictionary.push(vec![val]);
                        global_map.insert(label.clone(), gid);
                        remap.push(gid);
                    }
                }
                remaps.push(remap);
            }
        }

        table.range = Some((min_key, max_key));
        let span = max_key.checked_sub(min_key).and_then(|n| n.checked_add(1));
        let mut built_dense = false;
        if !has_payload
            && matches!(
                table.group_mode,
                DirectGroupMode::RightOnly
                    | DirectGroupMode::Ungrouped
                    | DirectGroupMode::LeftOnly { .. }
            )
            && table.dictionary.len() < u8::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_rows as u64).saturating_mul(32).max(65_536)
            && held.grow(span).is_ok()
        {
            let mut slots = vec![u8::MAX; span as usize];
            let mut duplicate = false;
            if has_group {
                'fill_grouped: for (w, remap) in workers.iter().zip(&remaps) {
                    for (&k, &lgid) in w.keys32.iter().zip(&w.gids) {
                        let slot = &mut slots[(u64::from(k) - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_grouped;
                        }
                        *slot = remap[lgid as usize] as u8;
                    }
                    for (&k, &lgid) in w.overflow.iter().zip(&w.gids) {
                        let slot = &mut slots[(k - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_grouped;
                        }
                        *slot = remap[lgid as usize] as u8;
                    }
                }
            } else {
                'fill_ungrouped: for w in &workers {
                    for &k in &w.keys32 {
                        let slot = &mut slots[(u64::from(k) - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_ungrouped;
                        }
                        *slot = 0;
                    }
                    for &k in &w.overflow {
                        let slot = &mut slots[(k - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_ungrouped;
                        }
                        *slot = 0;
                    }
                }
            }
            if !duplicate {
                table.index = DirectIndex::DenseU8 {
                    base: min_key,
                    groups: slots,
                };
                built_dense = true;
            } else {
                held.shrink(span);
            }
        } else if total_rows < u32::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_rows as u64).saturating_mul(24).max(65_536)
            && held
                .grow(
                    span.saturating_mul(size_of::<u32>() as u64)
                        .saturating_add(if has_group {
                            (total_rows * size_of::<u32>()) as u64
                        } else {
                            0
                        }),
                )
                .is_ok()
        {
            let mut heads = vec![u32::MAX; span as usize];
            if has_group {
                table.row_groups.reserve(total_rows);
            }
            let mut pos = 0usize;
            for (wi, w) in workers.iter_mut().enumerate() {
                if has_group {
                    let remap = &remaps[wi];
                    for &lgid in &w.gids {
                        table.row_groups.push(remap[lgid as usize]);
                    }
                }
                for &k in &w.keys32 {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    let slot = &mut heads[(u64::from(k) - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_rows, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                for &k in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    let slot = &mut heads[(k - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_rows, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                let freed = (w.keys32.len() * size_of::<u32>()
                    + w.overflow.len() * size_of::<u64>()
                    + w.gids.len() * size_of::<u32>()) as u64;
                w.keys32 = Vec::new();
                w.overflow = Vec::new();
                w.gids = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            table.index = DirectIndex::Dense {
                base: min_key,
                heads,
            };
            built_dense = true;
        }
        if !built_dense {
            if has_group {
                held.grow((total_rows * size_of::<u32>()) as u64)?;
                table.row_groups.reserve(total_rows);
            }
            let mut heads = HashMap::with_capacity(total_rows);
            let mut pos = 0usize;
            for (wi, w) in workers.iter_mut().enumerate() {
                if has_group {
                    let remap = &remaps[wi];
                    for &lgid in &w.gids {
                        table.row_groups.push(remap[lgid as usize]);
                    }
                }
                for &k in &w.keys32 {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    match heads.entry(u64::from(k)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_rows, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                for &k in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    match heads.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_rows, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                let freed = (w.keys32.len() * size_of::<u32>()
                    + w.overflow.len() * size_of::<u64>()
                    + w.gids.len() * size_of::<u32>()) as u64;
                w.keys32 = Vec::new();
                w.overflow = Vec::new();
                w.gids = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            table.index = DirectIndex::Sparse(heads);
        }

        if has_payload {
            let mut merged: Vec<ColumnBuffer> = payload_cols_arc
                .iter()
                .map(|(_, ty)| {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.reserve(total_rows);
                    buf
                })
                .collect();
            for w in workers.drain(..) {
                for (dst, src) in merged.iter_mut().zip(w.payload) {
                    if src.is_empty() {
                        continue;
                    }
                    let before = dst.allocated_bytes();
                    dst.extend_column(&Column::new(Arc::new(src)))?;
                    let delta = dst.allocated_bytes().saturating_sub(before);
                    if delta != 0 {
                        held.grow(delta)?;
                    }
                }
                drop(w.held);
            }
            let mut columns: Vec<Option<Column>> = vec![None; build_schema.len()];
            for ((col_idx, _), buf) in payload_cols_arc.iter().zip(merged) {
                columns[*col_idx] = Some(Column::new(Arc::new(buf)));
            }
            table.right_payload = Some(Block::new(build_schema, columns, total_rows)?);
        } else {
            drop(workers);
        }
        held.settle();
        self.held = Some(held);
        Ok(Some(Arc::new(
            self.table.take().expect("join table present"),
        )))
    }

    fn probe(
        &mut self,
        rt: &mut Runtime,
        shared: Arc<DirectJoinTable>,
    ) -> Result<super::aggregate::GroupRows<'e>> {
        let memory = rt.memory().clone();
        let a = Arc::clone(&self.probe_agg);
        type DirectProbeWorkerState = (
            super::aggregate::DenseGroups,
            Vec<Value>,
            Vec<u32>,
            Option<SplitState>,
            Vec<u64>,
        );
        let make_worker_state = |shared: &DirectJoinTable,
                                 a: &coordinator_plan::Aggregate,
                                 memory: &MemoryTracker|
         -> Result<DirectProbeWorkerState> {
            let matched = if shared.preserve_build {
                vec![0u64; shared.row_groups.len().div_ceil(64)]
            } else {
                Vec::new()
            };
            match &shared.group_mode {
                DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Ok((
                    super::aggregate::DenseGroups::from_dictionary(a, &shared.dictionary, memory)?,
                    Vec::new(),
                    Vec::new(),
                    None,
                    matched,
                )),
                DirectGroupMode::LeftOnly { .. } => Ok((
                    super::aggregate::DenseGroups::new(a, memory),
                    Vec::new(),
                    Vec::new(),
                    None,
                    matched,
                )),
                DirectGroupMode::SplitMixed {
                    left_types,
                    left_collations,
                    ..
                } => Ok((
                    super::aggregate::DenseGroups::new(a, memory),
                    Vec::new(),
                    Vec::new(),
                    Some(SplitState::new(
                        left_types,
                        left_collations,
                        shared.dictionary.len(),
                        a.group_by.len(),
                        memory,
                    )),
                    matched,
                )),
            }
        };
        let init_groups = {
            let shared = Arc::clone(&shared);
            let a = Arc::clone(&a);
            let memory = memory.clone();
            move || make_worker_state(&shared, &a, &memory)
        };
        let step_block = {
            let shared = Arc::clone(&shared);
            let a = Arc::clone(&a);
            move |(groups, scratch, ids_buf, split, matched): &mut (
                super::aggregate::DenseGroups,
                Vec<Value>,
                Vec<u32>,
                Option<SplitState>,
                Vec<u64>,
            ),
                  block: Block,
                  base_first: u128,
                  ctx: &mut super::parallel::WorkerCtx<'_>| {
                probe_direct_block(
                    &a, &shared, block, base_first, groups, scratch, ids_buf, split, matched, ctx,
                )
            }
        };
        let worker_states = if self.ordered {
            super::parallel::run_scan_workers_ordered(
                self.probe_node,
                self.env,
                rt,
                init_groups,
                step_block,
            )?
        } else {
            super::parallel::run_scan_workers(
                self.probe_node,
                self.env,
                rt,
                init_groups,
                step_block,
            )?
        };
        let mut combined_matched = if self.preserve_build {
            vec![0u64; shared.row_groups.len().div_ceil(64)]
        } else {
            Vec::new()
        };
        let mut partials = if let Some(states) = worker_states {
            let mut out = Vec::with_capacity(states.len());
            for (groups, _, _, _, matched) in states {
                if self.preserve_build {
                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                        *dst |= src;
                    }
                }
                out.push(groups);
            }
            out
        } else {
            let workers = rt
                .query_settings()
                .workers()
                .min(crate::worker::WorkerPool::capacity())
                .max(1);
            let process = rt.query_status();
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            if workers <= 1 {
                let mut ctx = super::parallel::WorkerCtx::new(0)
                    .with_session(&session)
                    .with_now_ns(now_ns)
                    .with_resources(memory.clone(), shared.deadline, process);
                let (mut groups, mut scratch, mut ids_buf, mut split, mut matched) =
                    make_worker_state(&shared, &a, &memory)?;
                let mut block_sequence = 0u64;
                while let Some(block) = self.left.next_block(rt)? {
                    rt.check_deadline()?;
                    probe_direct_block(
                        &a,
                        &shared,
                        block,
                        (block_sequence as u128) << 48,
                        &mut groups,
                        &mut scratch,
                        &mut ids_buf,
                        &mut split,
                        &mut matched,
                        &mut ctx,
                    )?;
                    block_sequence += 1;
                }
                if self.preserve_build {
                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                        *dst |= src;
                    }
                }
                vec![groups]
            } else {
                let cancel = Arc::clone(&shared.cancel);
                let mut partials = Vec::new();
                let mut block_sequence = 0u64;
                const BLOCKS_PER_TASK: usize = 4;
                loop {
                    rt.check_deadline()?;
                    let mut blocks = Vec::with_capacity(workers * BLOCKS_PER_TASK);
                    for _ in 0..workers * BLOCKS_PER_TASK {
                        match self.left.next_block(rt)? {
                            Some(block) => blocks.push(block),
                            None => break,
                        }
                    }
                    if blocks.is_empty() {
                        break;
                    }
                    let batch_size = blocks.len().div_ceil(workers).min(BLOCKS_PER_TASK);
                    let mut results = Vec::with_capacity(blocks.len().div_ceil(batch_size));
                    while !blocks.is_empty() {
                        let count = blocks.len().min(batch_size);
                        let batch = blocks.drain(..count).collect::<Vec<_>>();
                        let sequence = block_sequence;
                        block_sequence += count as u64;
                        let shared = Arc::clone(&shared);
                        let a = Arc::clone(&a);
                        let memory = memory.clone();
                        let process = process.clone();
                        let session = session.clone();
                        let (send, receive) = mpsc::channel();
                        crate::worker::WorkerPool::spawn_cooperative(move || {
                            let _thread = process.as_ref().map(QueryStatus::enter_thread);
                            let mut ctx = super::parallel::WorkerCtx::new(0)
                                .with_session(&session)
                                .with_now_ns(now_ns)
                                .with_resources(memory.clone(), shared.deadline, process);
                            let result = (|| {
                                let (mut groups, mut scratch, mut ids_buf, mut split, mut matched) =
                                    make_worker_state(&shared, &a, &memory)?;
                                for (offset, block) in batch.into_iter().enumerate() {
                                    probe_direct_block(
                                        &a,
                                        &shared,
                                        block,
                                        ((sequence + offset as u64) as u128) << 48,
                                        &mut groups,
                                        &mut scratch,
                                        &mut ids_buf,
                                        &mut split,
                                        &mut matched,
                                        &mut ctx,
                                    )?;
                                }
                                Ok::<_, coordinator_types::Error>((groups, matched))
                            })();
                            let _ = send.send(result);
                        });
                        results.push(receive);
                    }
                    let mut failure = None;
                    for result in results {
                        match crate::worker::WorkerPool::receive(&result) {
                            Ok(Ok((groups, matched))) if failure.is_none() => {
                                if self.preserve_build {
                                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                                        *dst |= src;
                                    }
                                }
                                partials.push(groups);
                            }
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) => {
                                cancel.store(true, Ordering::Relaxed);
                                if failure.is_none() {
                                    failure = Some(error);
                                }
                            }
                            Err(_) => {
                                cancel.store(true, Ordering::Relaxed);
                                if failure.is_none() {
                                    failure = Some(coordinator_types::Error::internal(
                                        "fused join aggregation worker stopped without a result",
                                    ));
                                }
                            }
                        }
                    }
                    if let Some(error) = failure {
                        return Err(error);
                    }
                }
                partials
            }
        };
        if self.preserve_build {
            let mut unmatched_ids = Vec::new();
            for (pos, &gid) in shared.row_groups.iter().enumerate() {
                if (combined_matched[pos >> 6] & (1u64 << (pos & 63))) == 0 {
                    unmatched_ids.push(gid);
                }
            }
            unmatched_ids.extend_from_slice(&shared.always_unmatched_groups);
            if !unmatched_ids.is_empty() {
                let probe_schema = self
                    .left
                    .schema()
                    .expect("validated probe schema for outer direct join");
                let n = unmatched_ids.len();
                let null_types: Vec<DataType> = probe_schema
                    .types()
                    .iter()
                    .map(DataType::make_nullable)
                    .collect();
                let null_cols: Vec<Option<Column>> = null_types
                    .iter()
                    .map(|ty| Some(Column::constant(ty.clone(), Value::Null, n)))
                    .collect();
                let null_block = Block::new(Arc::new(BlockSchema::new(null_types)), null_cols, n)?;
                let mut groups = super::aggregate::DenseGroups::from_dictionary(
                    &a,
                    &shared.dictionary,
                    &memory,
                )?;
                for (row, &gid) in unmatched_ids.iter().enumerate() {
                    groups.note_group_first(gid, (u128::MAX - n as u128) + row as u128);
                }
                let mut scratch = Vec::new();
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                groups.ingest_group_ids(
                    &a,
                    &mut eval_ctx,
                    &null_block,
                    &unmatched_ids,
                    &mut scratch,
                )?;
                partials.push(groups);
            }
        }
        if matches!(shared.group_mode, DirectGroupMode::Ungrouped) {
            if partials.is_empty() {
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    &a,
                    &shared.dictionary,
                    &memory,
                )?);
            }
            // SQL ungrouped aggregates always emit one row even when zero join rows match.
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(
                self.a,
                &shared.dictionary,
                partials,
                self.env,
                rt,
            )
        } else if matches!(shared.group_mode, DirectGroupMode::RightOnly) {
            super::aggregate::merge_dense_dictionary(
                self.a,
                &shared.dictionary,
                partials,
                self.env,
                rt,
            )
        } else if self.ordered {
            let merged = super::aggregate::merge_dense_flat(self.a, partials, rt)?;
            Ok(super::aggregate::GroupRows::dense(self.a, self.env, merged))
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

fn check_direct_control(table: &DirectJoinTable) -> Result<()> {
    if table.cancel.load(Ordering::Relaxed) {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::QueryWasCancelled,
            "Query was cancelled",
        ));
    }
    if table
        .deadline
        .is_some_and(|deadline| std::time::Instant::now() >= deadline)
    {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::TimeoutExceeded,
            "Timeout exceeded: elapsed query execution time",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn try_ingest_fused_split_block(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    keys: &[u64],
    left_ids: &[u32],
    first_key: u64,
    last_key: u64,
    heads: Option<&[u32]>,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    split: &mut SplitState,
) -> Result<bool> {
    if split.use_sparse || keys.len() != block.rows() || left_ids.len() != keys.len() {
        return Ok(false);
    }
    let Some((_has_count, float_reg)) = groups.fused_count_float_target(a) else {
        return Ok(false);
    };
    let float_vals: Option<&[f64]> = if let Some(reg) = float_reg {
        let col = block.column(reg)?;
        let Some((buffer, selection)) = col.buffer() else {
            return Ok(false);
        };
        let view = buffer.view();
        if view.nulls.is_some() {
            return Ok(false);
        }
        let ColumnView::Float64(vals) = view.values else {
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
    let initial_groups = groups.group_count();
    split.cnt_buf.clear();
    split.cnt_buf.resize(initial_groups, 0);
    if float_vals.is_some() {
        split.sum_buf.clear();
        split.sum_buf.resize(initial_groups, 0.0);
    }
    let span = last_key - first_key;
    let right_len = split.right_len;
    let row_groups = table.row_groups.as_slice();
    match (heads, float_vals) {
        (None, None) => {
            for (row, &key) in keys.iter().enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let rg = row_groups[off as usize];
                    let lg = left_ids[row];
                    let slot = lg as usize * right_len + rg as usize;
                    let mut gid = split.flat[slot];
                    if gid == u32::MAX {
                        gid = split.insert_pair_flat(
                            slot,
                            lg,
                            rg,
                            base_first + row as u128,
                            table,
                            groups,
                            a,
                        )?;
                        let g = gid as usize;
                        if g >= split.cnt_buf.len() {
                            split.cnt_buf.resize(g + 1, 0);
                        }
                    }
                    split.cnt_buf[gid as usize] += 1;
                }
            }
        }
        (None, Some(vals)) => {
            for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let rg = row_groups[off as usize];
                    let lg = left_ids[row];
                    let slot = lg as usize * right_len + rg as usize;
                    let mut gid = split.flat[slot];
                    if gid == u32::MAX {
                        gid = split.insert_pair_flat(
                            slot,
                            lg,
                            rg,
                            base_first + row as u128,
                            table,
                            groups,
                            a,
                        )?;
                        let g = gid as usize;
                        if g >= split.cnt_buf.len() {
                            split.cnt_buf.resize(g + 1, 0);
                            split.sum_buf.resize(g + 1, 0.0);
                        }
                    }
                    let g = gid as usize;
                    split.cnt_buf[g] += 1;
                    split.sum_buf[g] += val;
                }
            }
        }
        (Some(heads), None) => {
            for (row, &key) in keys.iter().enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let pos = heads[off as usize];
                    if pos != u32::MAX {
                        let rg = row_groups[pos as usize];
                        let lg = left_ids[row];
                        let slot = lg as usize * right_len + rg as usize;
                        let mut gid = split.flat[slot];
                        if gid == u32::MAX {
                            gid = split.insert_pair_flat(
                                slot,
                                lg,
                                rg,
                                base_first + row as u128,
                                table,
                                groups,
                                a,
                            )?;
                            let g = gid as usize;
                            if g >= split.cnt_buf.len() {
                                split.cnt_buf.resize(g + 1, 0);
                            }
                        }
                        split.cnt_buf[gid as usize] += 1;
                    }
                }
            }
        }
        (Some(heads), Some(vals)) => {
            for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let pos = heads[off as usize];
                    if pos != u32::MAX {
                        let rg = row_groups[pos as usize];
                        let lg = left_ids[row];
                        let slot = lg as usize * right_len + rg as usize;
                        let mut gid = split.flat[slot];
                        if gid == u32::MAX {
                            gid = split.insert_pair_flat(
                                slot,
                                lg,
                                rg,
                                base_first + row as u128,
                                table,
                                groups,
                                a,
                            )?;
                            let g = gid as usize;
                            if g >= split.cnt_buf.len() {
                                split.cnt_buf.resize(g + 1, 0);
                                split.sum_buf.resize(g + 1, 0.0);
                            }
                        }
                        let g = gid as usize;
                        split.cnt_buf[g] += 1;
                        split.sum_buf[g] += val;
                    }
                }
            }
        }
    }
    groups.flush_fused_totals(&split.cnt_buf, &split.sum_buf);
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: Block,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    ids_buf: &mut Vec<u32>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    if (!table.preserve_probe && table.range.is_none()) || block.is_empty() {
        return Ok(());
    }
    let computed;
    let keys = if let EvalExpr::Column(register) = &table.left_key {
        block.column(*register)?
    } else {
        computed = eval_block(&table.left_key, &table.key_type, &block, ctx)?;
        &computed
    };
    if let DirectIndex::FloatInt {
        dense_base,
        dense_unique,
        heads,
    } = &table.index
    {
        return probe_direct_float_int_block(
            a,
            table,
            &block,
            keys,
            *dense_base,
            dense_unique,
            heads,
            base_first,
            groups,
            scratch,
            split,
            matched,
            ctx,
        );
    }
    if let DirectIndex::TextInt {
        short_labels,
        long_labels,
        heads_packed,
        heads_wide,
    } = &table.index
    {
        return probe_direct_text_int_block(
            a,
            table,
            &block,
            keys,
            short_labels,
            long_labels,
            heads_packed,
            heads_wide,
            base_first,
            groups,
            scratch,
            split,
            matched,
            ctx,
        );
    }
    if let DirectIndex::StringTable { short, long } = &table.index {
        return probe_direct_string_block(
            a, table, &block, keys, short, long, base_first, groups, scratch, split, matched, ctx,
        );
    }
    if let Some((buffer, selection)) = keys.buffer() {
        let view = buffer.view();
        if view.nulls.is_none()
            && let ColumnView::UInt64(values) = view.values
        {
            if let DirectIndex::DenseU8 {
                base,
                groups: slots,
            } = &table.index
            {
                let mut matched_rows = Vec::new();
                ids_buf.clear();
                match selection {
                    RowSelection::All => {
                        for (row, &k) in values.iter().enumerate() {
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                    RowSelection::Range { start, end } => {
                        for (row, &k) in values[*start as usize..*end as usize].iter().enumerate() {
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                    RowSelection::Indices(indices) => {
                        for (row, &src) in indices.iter().enumerate() {
                            let k = values[src as usize];
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                }
                if matched_rows.is_empty() {
                    return Ok(());
                }
                if matches!(table.group_mode, DirectGroupMode::LeftOnly { .. }) {
                    let sel = RowSelection::indices(matched_rows);
                    let selected = block.selected(sel.clone())?;
                    let created = groups.ingest_block(a, ctx, &selected, scratch)?;
                    groups.extend_first(
                        created
                            .into_iter()
                            .map(|i| base_first + sel.source_row(i) as u128),
                    );
                    return Ok(());
                }
                if !groups.all_groups_seen() {
                    for (&row, &gid) in matched_rows.iter().zip(ids_buf.iter()) {
                        groups.note_group_first(gid, base_first + row as u128);
                    }
                }
                let selected = block.selected(RowSelection::indices(matched_rows))?;
                return groups.ingest_group_ids(a, ctx, &selected, ids_buf, scratch);
            }
            // When both key sequences are consecutive, a whole probe block joins
            // to a single payload slice. Its row positions and group ids stay aligned.
            if matches!(table.index, DirectIndex::Consecutive)
                && table.right_positions.is_empty()
                && let (Some(payload), Some((first, last))) = (&table.right_payload, table.range)
                && let Some(keys) = contiguous(values, selection)
                && let (Some(&start), Some(&end)) = (keys.first(), keys.last())
                && start >= first
                && end <= last
                && start.checked_add((keys.len() - 1) as u64) == Some(end)
            {
                let mut consecutive = true;
                for (i, chunk) in keys.chunks(4096).enumerate() {
                    check_direct_control(table)?;
                    let base = start + (i * 4096) as u64;
                    if !chunk
                        .iter()
                        .enumerate()
                        .all(|(j, &key)| key == base + j as u64)
                    {
                        consecutive = false;
                        break;
                    }
                }
                if consecutive {
                    let offset = (start - first) as usize;
                    let right = payload.slice(offset..offset + keys.len())?;
                    let joined = with_join_payload(&block, &right)?;
                    match &table.group_mode {
                        DirectGroupMode::Ungrouped => {
                            groups.note_group_first(0, base_first);
                            ids_buf.clear();
                            ids_buf.resize(keys.len(), 0);
                            return groups.ingest_group_ids(a, ctx, &joined, ids_buf, scratch);
                        }
                        DirectGroupMode::RightOnly => {
                            let ids = &table.row_groups[offset..offset + keys.len()];
                            if !groups.all_groups_seen() {
                                for (row, &id) in ids.iter().enumerate() {
                                    groups.note_group_first(id, base_first + row as u128);
                                }
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, ids, scratch);
                        }
                        DirectGroupMode::LeftOnly { exprs } => {
                            let ids = prepare_left_groups(exprs, &block, groups, ctx)?;
                            for (row, &id) in ids.iter().enumerate() {
                                groups.note_group_first(id, base_first + row as u128);
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, &ids, scratch);
                        }
                        DirectGroupMode::SplitMixed { left_exprs, .. } => {
                            let split = split.as_mut().expect("split state present");
                            let left_ids = split.intern_left(left_exprs, &block, ctx)?;
                            ids_buf.clear();
                            ids_buf.reserve(keys.len());
                            for (row, &lg) in left_ids.iter().enumerate() {
                                let rg = table.row_groups[offset + row];
                                let gid = split.resolve_pair(
                                    lg,
                                    rg,
                                    base_first + row as u128,
                                    table,
                                    groups,
                                    a,
                                )?;
                                ids_buf.push(gid);
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, ids_buf, scratch);
                        }
                    }
                }
            }
            // A strided build has exactly one row per matching key. Collect the
            // selected positions directly, without walking duplicate chains.
            if let DirectIndex::Strided {
                first,
                last,
                mask,
                shift,
            } = &table.index
                && !table.preserve_probe
                && !matches!(table.group_mode, DirectGroupMode::LeftOnly { .. })
                && let Some(keys) = contiguous(values, selection)
            {
                let left_ids = match &table.group_mode {
                    DirectGroupMode::SplitMixed { left_exprs, .. } => Some(
                        split
                            .as_mut()
                            .expect("split state present")
                            .intern_left(left_exprs, &block, ctx)?,
                    ),
                    _ => None,
                };
                let mut rows = Vec::new();
                let mut build_rows = Vec::new();
                let mut ids = Vec::new();
                let base = base_first;
                for (chunk, keys) in keys.chunks(4096).enumerate() {
                    check_direct_control(table)?;
                    for (offset, &key) in keys.iter().enumerate() {
                        let delta = key.wrapping_sub(*first);
                        if delta > last - first || delta & mask != 0 {
                            continue;
                        }
                        let row = chunk * 4096 + offset;
                        let slot = (delta >> shift) as usize;
                        if !matched.is_empty() {
                            matched[slot >> 6] |= 1u64 << (slot & 63);
                        }
                        let rg = if matches!(table.group_mode, DirectGroupMode::Ungrouped) {
                            0
                        } else {
                            table.row_groups[slot]
                        };
                        let gid = match &left_ids {
                            None => {
                                groups.note_group_first(rg, base + rows.len() as u128);
                                rg
                            }
                            Some(left_ids) => {
                                split.as_mut().expect("split state present").resolve_pair(
                                    left_ids[row],
                                    rg,
                                    base + rows.len() as u128,
                                    table,
                                    groups,
                                    a,
                                )?
                            }
                        };
                        ids.push(gid);
                        if table.right_payload.is_some() {
                            build_rows.push(if table.right_positions.is_empty() {
                                slot as u32
                            } else {
                                table.right_positions[slot]
                            });
                        }
                        rows.push(row as u32);
                    }
                }
                if rows.is_empty() {
                    return Ok(());
                }
                let selected = select_join_matches(&block, table, rows, build_rows)?;
                return groups.ingest_group_ids(a, ctx, &selected, &ids, scratch);
            }
            // Zero-allocation L1 fused path for compact `RightOnly` dictionaries (<= 128 groups)
            // with unfiltered `count()` and/or `Float64` `sum`/`avg`, supporting both contiguous
            // and `PREWHERE`-filtered (`RowSelection::Indices`) blocks and both `INNER` and
            // `preserve_probe` (`LEFT`/`RIGHT`) outer joins.
            const STACK_GROUPS: usize = 128;
            if matches!(table.group_mode, DirectGroupMode::RightOnly)
                && table.right_payload.is_none()
                && table.next_rows.is_empty()
                && groups.group_count() > 0
                && groups.group_count() <= STACK_GROUPS
                && matches!(
                    table.index,
                    DirectIndex::Consecutive | DirectIndex::Dense { .. }
                )
                && let Some((_has_count, float_reg)) = groups.fused_count_float_target(a)
            {
                let float_col: Option<(&[f64], &RowSelection)> = if let Some(reg) = float_reg {
                    let col = block.column(reg)?;
                    if let Some((fbuf, fsel)) = col.buffer()
                        && fbuf.view().nulls.is_none()
                        && let ColumnView::Float64(fvals) = fbuf.view().values
                    {
                        Some((fvals, fsel))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if float_reg.is_none() || float_col.is_some() {
                    let groups_len = groups.group_count();
                    let mut local_cnt = [0u64; STACK_GROUPS];
                    let mut local_sum = [0.0f64; STACK_GROUPS];
                    let all_seen = groups.all_groups_seen();
                    let row_groups = table.row_groups.as_slice();
                    let track_matched = !matched.is_empty();
                    let unmatched_g = table
                        .preserve_probe
                        .then(|| table.unmatched_right_gid.expect("unmatched right gid") as usize);
                    let heads_opt = match &table.index {
                        DirectIndex::Consecutive => None,
                        DirectIndex::Dense { heads, .. } => Some(heads.as_slice()),
                        _ => unreachable!(),
                    };
                    let range_opt = table.range;
                    for row in 0..block.rows() {
                        let k = values[selection.source_row(row)];
                        let g = if let Some((first, last)) = range_opt {
                            let off = k.wrapping_sub(first);
                            if off <= last - first {
                                let pos = match heads_opt {
                                    None => off as usize,
                                    Some(heads) => {
                                        let h = heads[off as usize];
                                        if h == u32::MAX {
                                            usize::MAX
                                        } else {
                                            h as usize
                                        }
                                    }
                                };
                                if pos != usize::MAX {
                                    if track_matched {
                                        matched[pos >> 6] |= 1u64 << (pos & 63);
                                    }
                                    row_groups[pos] as usize
                                } else if let Some(ug) = unmatched_g {
                                    ug
                                } else {
                                    continue;
                                }
                            } else if let Some(ug) = unmatched_g {
                                ug
                            } else {
                                continue;
                            }
                        } else if let Some(ug) = unmatched_g {
                            ug
                        } else {
                            continue;
                        };
                        if !all_seen {
                            groups.note_group_first(g as u32, base_first + row as u128);
                        }
                        local_cnt[g] += 1;
                        if let Some((fvals, fsel)) = float_col {
                            local_sum[g] += fvals[fsel.source_row(row)];
                        }
                    }
                    groups.flush_fused_totals(&local_cnt[..groups_len], &local_sum[..groups_len]);
                    return Ok(());
                }
            }
            // A unique consecutive or dense build range maps each matching probe directly
            // to its aggregate group. No joined row addresses or payload are needed.
            if table.right_payload.is_none()
                && table.next_rows.is_empty()
                && !table.preserve_probe
                && let Some((first, last)) = table.range
                && let Some(keys) = contiguous(values, selection)
            {
                let heads = match &table.index {
                    DirectIndex::Consecutive => Some(None),
                    DirectIndex::Dense { base, heads } if *base == first => {
                        Some(Some(heads.as_slice()))
                    }
                    _ => None,
                };
                if let Some(heads) = heads {
                    match &table.group_mode {
                        DirectGroupMode::Ungrouped => {
                            ids_buf.clear();
                            ids_buf.reserve(keys.len());
                            for &key in keys {
                                if key < first || key > last {
                                    break;
                                }
                                if let Some(h) = heads
                                    && h[(key - first) as usize] == u32::MAX
                                {
                                    break;
                                }
                                ids_buf.push(0);
                            }
                            if ids_buf.len() == keys.len() {
                                groups.note_group_first(0, base_first);
                                return groups.ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                            }
                        }
                        DirectGroupMode::RightOnly => {
                            let matched_opt = if matched.is_empty() {
                                None
                            } else {
                                Some(&mut *matched)
                            };
                            if groups.try_ingest_fused_join_block(
                                a,
                                &block,
                                keys,
                                first,
                                last,
                                heads,
                                &table.row_groups,
                                base_first,
                                matched_opt,
                            )? {
                                return Ok(());
                            }
                            if heads.is_none() {
                                ids_buf.clear();
                                ids_buf.reserve(keys.len());
                                for &key in keys {
                                    if key < first || key > last {
                                        break;
                                    }
                                    ids_buf.push(table.row_groups[(key - first) as usize]);
                                }
                                if ids_buf.len() == keys.len() {
                                    if !matched.is_empty() {
                                        for &key in keys {
                                            let pos = (key - first) as usize;
                                            matched[pos >> 6] |= 1u64 << (pos & 63);
                                        }
                                    }
                                    if !groups.all_groups_seen() {
                                        for (row, &group) in ids_buf.iter().enumerate() {
                                            groups
                                                .note_group_first(group, base_first + row as u128);
                                        }
                                    }
                                    return groups
                                        .ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                                }
                            }
                        }
                        DirectGroupMode::SplitMixed { left_exprs, .. } => {
                            let split = split.as_mut().expect("split state present");
                            let left_ids = split.intern_left(left_exprs, &block, ctx)?;
                            if try_ingest_fused_split_block(
                                a, table, &block, keys, &left_ids, first, last, heads, base_first,
                                groups, split,
                            )? {
                                return Ok(());
                            }
                            if heads.is_none() {
                                ids_buf.clear();
                                ids_buf.reserve(keys.len());
                                let mut all_matched = true;
                                for (row, &key) in keys.iter().enumerate() {
                                    if key < first || key > last {
                                        all_matched = false;
                                        break;
                                    }
                                    let rg = table.row_groups[(key - first) as usize];
                                    let gid = split.resolve_pair(
                                        left_ids[row],
                                        rg,
                                        base_first + row as u128,
                                        table,
                                        groups,
                                        a,
                                    )?;
                                    ids_buf.push(gid);
                                }
                                if all_matched {
                                    return groups
                                        .ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                                }
                            }
                        }
                        DirectGroupMode::LeftOnly { .. } => {}
                    }
                }
            }
            return probe_direct_rows(
                a,
                table,
                &block,
                base_first,
                groups,
                scratch,
                split,
                matched,
                ctx,
                |row| Ok(Some(values[selection.source_row(row)])),
            );
        }
    }
    probe_direct_rows(
        a,
        table,
        &block,
        base_first,
        groups,
        scratch,
        split,
        matched,
        ctx,
        |row| integer_value(keys, row),
    )
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_string_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    keys: &Column,
    short: &HashMap<u128, usize>,
    long: &HashMap<Box<[u8]>, usize>,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    #[inline]
    fn lookup_string(
        bytes: &[u8],
        short: &HashMap<u128, usize>,
        long: &HashMap<Box<[u8]>, usize>,
    ) -> Option<usize> {
        if let Some(k) = direct_short_string_key(bytes) {
            short.get(&k).copied()
        } else {
            long.get(bytes).copied()
        }
    }

    // Fused zero-allocation fast path for unique string keys grouped on the build side.
    const STACK_GROUPS: usize = 128;
    if matches!(table.group_mode, DirectGroupMode::RightOnly)
        && table.right_payload.is_none()
        && table.next_rows.is_empty()
        && groups.group_count() > 0
        && groups.group_count() <= STACK_GROUPS
        && let Some((str_buf, str_sel)) = keys.buffer()
        && str_buf.view().nulls.is_none()
        && let ColumnView::Strings {
            ends: str_ends,
            bytes: str_bytes,
        } = str_buf.view().values
        && let Some((_has_count, float_reg)) = groups.fused_count_float_target(a)
    {
        let float_col: Option<(&[f64], &RowSelection)> = if let Some(reg) = float_reg {
            let col = block.column(reg)?;
            if let Some((buf, sel)) = col.buffer()
                && buf.view().nulls.is_none()
                && let ColumnView::Float64(vals) = buf.view().values
            {
                Some((vals, sel))
            } else {
                None
            }
        } else {
            None
        };
        if float_reg.is_none() || float_col.is_some() {
            let groups_len = groups.group_count();
            let mut local_cnt = [0u64; STACK_GROUPS];
            let mut local_sum = [0.0f64; STACK_GROUPS];
            let all_seen = groups.all_groups_seen();
            let row_groups = table.row_groups.as_slice();
            let track_matched = !matched.is_empty();
            for row in 0..block.rows() {
                if row % 1024 == 0 {
                    check_direct_control(table)?;
                }
                let s_row = str_sel.source_row(row);
                let start = if s_row == 0 {
                    0
                } else {
                    str_ends.end(s_row - 1)
                };
                let slice = &str_bytes[start..str_ends.end(s_row)];
                let Some(pos) = lookup_string(slice, short, long) else {
                    continue;
                };
                if track_matched {
                    matched[pos >> 6] |= 1u64 << (pos & 63);
                }
                let g = row_groups[pos] as usize;
                if !all_seen {
                    groups.note_group_first(g as u32, base_first + row as u128);
                }
                local_cnt[g] += 1;
                if let Some((vals, sel)) = float_col {
                    local_sum[g] += vals[sel.source_row(row)];
                }
            }
            groups.flush_fused_totals(&local_cnt[..groups_len], &local_sum[..groups_len]);
            return Ok(());
        }
    }

    // General path supporting SplitMixed, LeftOnly, build-side payloads, and duplicate keys.
    const MATCH_BATCH: usize = 65_536;
    let capacity = if table.next_rows.is_empty() {
        block.rows()
    } else {
        block.rows().min(MATCH_BATCH)
    };
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let read = keys.string_reader();
    let nullable = keys.data_type().holds_null();
    let mut sequence = 0u128;
    #[allow(clippy::needless_range_loop)]
    for row in 0..block.rows() {
        if row % 256 == 0 {
            check_direct_control(table)?;
        }
        if nullable && keys.is_null(row) {
            continue;
        }
        let Some(slice) = read(row) else {
            continue;
        };
        let Some(mut current) = lookup_string(slice, short, long) else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_float_int_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    int_keys: &Column,
    dense_base: u64,
    dense_unique: &[(u64, usize)],
    heads: &HashMap<(u64, u64), usize>,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    let float_expr = table
        .left_float_key
        .as_ref()
        .expect("float key expr for FloatInt join");
    let float_ty = table
        .float_key_type
        .as_ref()
        .expect("float key type for FloatInt join");
    let computed_float;
    let float_keys = if let EvalExpr::Column(register) = float_expr {
        block.column(*register)?
    } else {
        computed_float = eval_block(float_expr, float_ty, block, ctx)?;
        &computed_float
    };
    let int_native = int_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::UInt64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let float_native = float_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::Float64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let use_dense = !dense_unique.is_empty();

    // Fast selective path: for `LeftOnly` grouping with no build payload, probe `(int, float)`
    // first and intern left group keys ONLY on the matching rows (often < 1% of the block).
    if matches!(table.group_mode, DirectGroupMode::LeftOnly { .. })
        && table.right_payload.is_none()
        && matched.is_empty()
    {
        let mut matched_rows = Vec::new();
        if use_dense {
            let dense_len = dense_unique.len();
            if let (Some((ivs, isel)), Some((fvs, fsel))) = (int_native, float_native)
                && let (Some(ikeys), Some(fvals)) = (isel.contiguous(ivs), fsel.contiguous(fvs))
            {
                for (row, (&ik, &fv)) in ikeys.iter().zip(fvals).enumerate() {
                    let idx = ik.wrapping_sub(dense_base) as usize;
                    if idx < dense_len {
                        let (target_bits, _) = dense_unique[idx];
                        if let Some(fbits) = canon_f64_bits(fv)
                            && fbits == target_bits
                        {
                            matched_rows.push(row as u32);
                        }
                    }
                }
            } else {
                for row in 0..block.rows() {
                    if row % 1024 == 0 {
                        check_direct_control(table)?;
                    }
                    let Some(ik) = (match int_native {
                        Some((v, s)) => Some(v[s.source_row(row)]),
                        None => integer_value(int_keys, row)?,
                    }) else {
                        continue;
                    };
                    let idx = ik.wrapping_sub(dense_base) as usize;
                    if idx >= dense_len {
                        continue;
                    }
                    let (target_bits, _) = dense_unique[idx];
                    if target_bits == u64::MAX {
                        continue;
                    }
                    let Some(fbits) = (match float_native {
                        Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
                        None => column_f64_bits(float_keys, row)?,
                    }) else {
                        continue;
                    };
                    if fbits == target_bits {
                        matched_rows.push(row as u32);
                    }
                }
            }
        } else {
            for row in 0..block.rows() {
                if row % 1024 == 0 {
                    check_direct_control(table)?;
                }
                let Some(ik) = (match int_native {
                    Some((v, s)) => Some(v[s.source_row(row)]),
                    None => integer_value(int_keys, row)?,
                }) else {
                    continue;
                };
                let Some(fbits) = (match float_native {
                    Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
                    None => column_f64_bits(float_keys, row)?,
                }) else {
                    continue;
                };
                let Some(&head) = heads.get(&(ik, fbits)) else {
                    continue;
                };
                let mut current = head;
                loop {
                    matched_rows.push(row as u32);
                    if table.next_rows.is_empty() {
                        break;
                    }
                    current = table.next_rows[current];
                    if current == usize::MAX {
                        break;
                    }
                }
            }
        }
        if matched_rows.is_empty() {
            return Ok(());
        }
        let selected = block.selected(RowSelection::indices(matched_rows))?;
        let created = groups.ingest(a, ctx, &selected, scratch, false)?;
        groups.extend_first(created.into_iter().map(|r| base_first + r as u128));
        return Ok(());
    }

    const MATCH_BATCH: usize = 65_536;
    let capacity = block.rows().min(MATCH_BATCH);
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    let dense_len = dense_unique.len();
    for row in 0..block.rows() {
        if row % 1024 == 0 {
            check_direct_control(table)?;
        }
        let Some(ik) = (match int_native {
            Some((v, s)) => Some(v[s.source_row(row)]),
            None => integer_value(int_keys, row)?,
        }) else {
            continue;
        };
        let Some(fbits) = (match float_native {
            Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
            None => column_f64_bits(float_keys, row)?,
        }) else {
            continue;
        };
        let head = if use_dense {
            let idx = ik.wrapping_sub(dense_base) as usize;
            if idx < dense_len {
                let (target_bits, pos) = dense_unique[idx];
                (fbits == target_bits).then_some(pos)
            } else {
                None
            }
        } else {
            heads.get(&(ik, fbits)).copied()
        };
        let Some(mut current) = head else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_text_int_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    int_keys: &Column,
    short_labels: &HashMap<u128, u32>,
    long_labels: &HashMap<Box<[u8]>, u32>,
    heads_packed: &HashMap<u64, usize>,
    heads_wide: &HashMap<(u32, u64), usize>,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    let text_expr = table
        .left_text_key
        .as_ref()
        .expect("text key expr for TextInt join");
    let text_ty = table
        .text_key_type
        .as_ref()
        .expect("text key type for TextInt join");
    let computed_text;
    let text_keys = if let EvalExpr::Column(register) = text_expr {
        block.column(*register)?
    } else {
        computed_text = eval_block(text_expr, text_ty, block, ctx)?;
        &computed_text
    };
    let lookup_label = |bytes: &[u8]| -> u32 {
        if let Some(k) = direct_short_string_key(bytes) {
            short_labels.get(&k).copied().unwrap_or(u32::MAX)
        } else {
            long_labels.get(bytes).copied().unwrap_or(u32::MAX)
        }
    };
    let mapped_labels = text_keys.map_string_cycles(|_, bytes| Ok(lookup_label(bytes)))?;
    let text_read = mapped_labels.is_none().then(|| text_keys.string_reader());
    let text_nullable = text_keys.data_type().holds_null();
    let int_native = int_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::UInt64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let use_packed = !heads_packed.is_empty();

    const MATCH_BATCH: usize = 65_536;
    let capacity = block.rows().min(MATCH_BATCH);
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    for row in 0..block.rows() {
        if row % 1024 == 0 {
            check_direct_control(table)?;
        }
        let label_id = if let Some(ids) = &mapped_labels {
            ids[row]
        } else {
            if text_nullable && text_keys.is_null(row) {
                continue;
            }
            let Some(slice) = text_read.as_ref().unwrap()(row) else {
                continue;
            };
            lookup_label(slice)
        };
        if label_id == u32::MAX {
            continue;
        }
        let int_key = match int_native {
            Some((values, selection)) => values[selection.source_row(row)],
            None => match integer_value(int_keys, row)? {
                Some(k) => k,
                None => continue,
            },
        };
        let head = if use_packed {
            if int_key >= (1u64 << 48) {
                continue;
            }
            heads_packed
                .get(&((u64::from(label_id) << 48) | int_key))
                .copied()
        } else {
            heads_wide.get(&(label_id, int_key)).copied()
        };
        let Some(mut current) = head else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_rows<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    base_first: u128,
    groups: &mut super::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
    mut key: impl FnMut(usize) -> Result<Option<u64>>,
) -> Result<()> {
    const MATCH_BATCH: usize = 65_536;
    let capacity = if table.next_rows.is_empty() {
        block.rows()
    } else {
        block.rows().min(MATCH_BATCH)
    };
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    macro_rules! emit_unmatched {
        ($row:expr) => {{
            if table.preserve_probe {
                let gid = match &table.group_mode {
                    DirectGroupMode::Ungrouped => {
                        groups.note_group_first(0, base_first + sequence);
                        0
                    }
                    DirectGroupMode::RightOnly => {
                        let ug = table.unmatched_right_gid.expect("unmatched right gid");
                        groups.note_group_first(ug, base_first + sequence);
                        ug
                    }
                    DirectGroupMode::LeftOnly { .. } => {
                        let lg = left_group_ids[$row];
                        groups.note_group_first(lg, base_first + sequence);
                        lg
                    }
                    DirectGroupMode::SplitMixed { .. } => {
                        let ug = table.unmatched_right_gid.expect("unmatched right gid");
                        split.as_mut().expect("split state present").resolve_pair(
                            left_group_ids[$row],
                            ug,
                            base_first + sequence,
                            table,
                            groups,
                            a,
                        )?
                    }
                };
                group_ids.push(gid);
                rows.push($row as u32);
                sequence += 1;
                if rows.len() == MATCH_BATCH {
                    check_direct_control(table)?;
                    let selected = select_join_matches(
                        block,
                        table,
                        std::mem::take(&mut rows),
                        std::mem::take(&mut right_rows),
                    )?;
                    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                    group_ids.clear();
                }
            }
            continue;
        }};
    }
    #[allow(clippy::needless_range_loop)]
    for row in 0..block.rows() {
        if row % 256 == 0 {
            check_direct_control(table)?;
        }
        let Some(key) = key(row)? else {
            emit_unmatched!(row);
        };
        let mut current = match &table.index {
            DirectIndex::Consecutive => {
                let Some((first, last)) = table.range else {
                    emit_unmatched!(row);
                };
                if !(first..=last).contains(&key) {
                    emit_unmatched!(row);
                }
                (key - first) as usize
            }
            DirectIndex::Strided {
                first,
                last,
                mask,
                shift,
            } => {
                if key < *first || key > *last {
                    emit_unmatched!(row);
                }
                let offset = key - first;
                if offset & mask != 0 {
                    emit_unmatched!(row);
                }
                (offset >> shift) as usize
            }
            DirectIndex::Dense { base, heads } => {
                let Some(offset) = key.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                else {
                    emit_unmatched!(row);
                };
                let Some(&head) = heads.get(offset) else {
                    emit_unmatched!(row);
                };
                if head == u32::MAX {
                    emit_unmatched!(row);
                }
                head as usize
            }
            DirectIndex::DenseU8 {
                base,
                groups: slots,
            } => {
                let Some(offset) = key.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                else {
                    emit_unmatched!(row);
                };
                let Some(&g) = slots.get(offset) else {
                    emit_unmatched!(row);
                };
                if g == u8::MAX {
                    emit_unmatched!(row);
                }
                let gid = match &table.group_mode {
                    DirectGroupMode::LeftOnly { .. } => left_group_ids[row],
                    _ => u32::from(g),
                };
                groups.note_group_first(gid, base_first + sequence);
                rows.push(row as u32);
                group_ids.push(gid);
                sequence += 1;
                continue;
            }
            DirectIndex::Sparse(heads) => {
                let Some(&head) = heads.get(&key) else {
                    emit_unmatched!(row);
                };
                head
            }
            DirectIndex::StringTable { .. }
            | DirectIndex::TextInt { .. }
            | DirectIndex::FloatInt { .. } => {
                unreachable!(
                    "string/text-int/float-int index is probed via its specialized handler"
                )
            }
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    let selected = if table.right_payload.is_none()
        && table.next_rows.is_empty()
        && rows.len() == block.rows()
    {
        block.clone()
    } else {
        select_join_matches(block, table, rows, right_rows)?
    };
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

/** Assemble the input registers the aggregate reads, sharing buffers from both sides. */
fn select_join_matches(
    left: &Block,
    table: &DirectJoinTable,
    left_rows: Vec<u32>,
    right_rows: Vec<u32>,
) -> Result<Block> {
    let left = left.selected(RowSelection::indices(left_rows))?;
    let Some(right) = &table.right_payload else {
        return Ok(left);
    };
    let right = right.selected(RowSelection::indices(right_rows))?;
    with_join_payload(&left, &right)
}

/**
 * Wrap any non-nullable columns referenced in `refs` into `Nullable` so build-side `GROUP BY`
 * expressions compiled against an outer join's null-extended schema evaluate with exact types.
 */
fn promote_nullable_columns(block: &Block, refs: &[usize]) -> Result<Option<Block>> {
    let types = block.schema().types();
    let needs_promotion = refs
        .iter()
        .any(|&r| types.get(r).is_some_and(|ty| ty != &ty.make_nullable()));
    if !needs_promotion {
        return Ok(None);
    }
    let mut new_types = types.to_vec();
    let mut new_cols = block.columns().to_vec();
    for &r in refs {
        let Some(ty) = new_types.get(r).cloned() else {
            continue;
        };
        let target = ty.make_nullable();
        if ty != target
            && let Some(col) = &new_cols[r]
        {
            let mut buf = ColumnBuffer::new(&target);
            buf.reserve(block.rows());
            buf.extend_column(col)?;
            new_cols[r] = Some(Column::new(Arc::new(buf)));
            new_types[r] = target;
        }
    }
    Ok(Some(Block::new(
        Arc::new(BlockSchema::new(new_types)),
        new_cols,
        block.rows(),
    )?))
}

fn prepare_left_groups<C: EvalContext>(
    exprs: &[(EvalExpr, DataType)],
    block: &Block,
    groups: &mut super::aggregate::DenseGroups,
    ctx: &mut C,
) -> Result<Vec<u32>> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let keys = eval_group_columns(exprs, block, ctx)?;
    let batch = groups.prepare_group_batch(&keys, None)?;
    groups.allocate_first();
    Ok(batch.ids)
}

fn with_join_payload(left: &Block, right: &Block) -> Result<Block> {
    let schema = Arc::new(BlockSchema::new(
        left.schema()
            .types()
            .iter()
            .chain(right.schema().types())
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let columns = left
        .columns()
        .iter()
        .chain(right.columns())
        .cloned()
        .collect();
    Block::new(schema, columns, left.rows())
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
        let next = self.output.as_mut().unwrap().next_block(rt, schema)?;
        self.done = next.is_none();
        Ok(next)
    }
}

fn block_join_projected<'e>(
    j: &'e Join,
    env: Env<'e>,
    required: Option<Vec<bool>>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if matches!(j.strategy, JoinStrategy::Asof { .. }) {
        return asof::build_block(j, env, required);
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
    if !matches!(
        j.join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::Semi
            | JoinType::Anti
            | JoinType::RightSemi
            | JoinType::RightAnti
    ) || j
        .on
        .as_ref()
        .is_some_and(|expr| !coordinator_plan::safe_to_defer(expr))
    {
        return Ok(None);
    }
    if j.on.is_some()
        && !left_keys
            .iter()
            .chain(right_keys)
            .all(coordinator_plan::safe_to_defer)
    {
        return Ok(None);
    }
    let direct = if key_types.len() == 1
        && matches!(
            &key_types[0],
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
        ) {
        match (&left_keys[0], &right_keys[0]) {
            (EvalExpr::Column(left), EvalExpr::Column(right)) => Some((*left, *right)),
            _ => None,
        }
    } else {
        None
    };
    if matches!(j.join_type, JoinType::Full)
        && j.on.is_none()
        && key_types == &[DataType::UInt64]
        && let (Some((probe, build)), Some(used)) = (direct, required.as_deref())
        && used
            .iter()
            .enumerate()
            .all(|(i, &read)| !read || i == probe || i == j.left_width + build)
        && let Some(cursor) = full_keys::build(j, env, probe, build, used)?
    {
        return Ok(Some(cursor));
    }
    if matches!(
        j.join_type,
        JoinType::Semi | JoinType::Anti | JoinType::RightSemi | JoinType::RightAnti
    ) && j.on.is_none()
        && matches!(
            &key_types[..],
            [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64]
        )
        && let Some((probe, build)) = direct
        && let Some(used) = &required
    {
        let right_side = matches!(j.join_type, JoinType::RightSemi | JoinType::RightAnti);
        let other_unused = if right_side {
            used[..j.left_width].iter().all(|u| !*u)
        } else {
            used[j.left_width..].iter().all(|u| !*u)
        };
        if other_unused
            && let Some(left) = super::block::build(&j.left, env, &[])?
            && let Some(right) = super::block::build(&j.right, env, &[])?
            && let (Some(ls), Some(rs)) = (left.schema(), right.schema())
        {
            let mut types = ls
                .types()
                .iter()
                .map(|t| {
                    if j.left_fill.is_empty() {
                        t.clone()
                    } else {
                        t.make_nullable()
                    }
                })
                .collect::<Vec<_>>();
            types.extend(rs.types().iter().map(|t| {
                if j.right_fill.is_empty() {
                    t.clone()
                } else {
                    t.make_nullable()
                }
            }));
            let (probe_cursor, build_cursor, probe_col, build_col) = if right_side {
                (right, left, build, probe)
            } else {
                (left, right, probe, build)
            };
            return Ok(Some(Box::new(MembershipJoin {
                left: probe_cursor,
                right: Some(build_cursor),
                probe: probe_col,
                build: build_col,
                anti: matches!(j.join_type, JoinType::Anti | JoinType::RightAnti),
                right_side,
                left_width: j.left_width,
                used: used.clone(),
                schema: Arc::new(BlockSchema::new(types)),
                set: crate::runtime::InSet::u64(),
                held: None,
            })));
        }
    }
    let is_right_membership = matches!(j.join_type, JoinType::RightSemi | JoinType::RightAnti);
    let swap = j.on.is_none()
        && left_keys
            .iter()
            .chain(right_keys)
            .all(coordinator_plan::safe_to_defer)
        && (is_right_membership || should_swap_join(j, env)?);
    if is_right_membership && !swap {
        // Right semi/anti with residual ON falls back to row-mode HashJoinCursor.
        return Ok(None);
    }
    let build_input = |node: &'e PlanNode| {
        let node = if is_parallel_pipeline_breaker(node) {
            node
        } else {
            match node {
                PlanNode::Parallel { input } => &**input,
                node => node,
            }
        };
        super::block::build(node, env, &[])
    };
    let (probe_node, build_node) = if swap {
        (&j.right, &j.left)
    } else {
        (&j.left, &j.right)
    };
    let probe_breaker = is_parallel_pipeline_breaker(probe_node);
    let parallel_input = !probe_breaker
        && matches!(
            j.join_type,
            JoinType::Left | JoinType::Right | JoinType::Full
        )
        && matches!(&**probe_node, PlanNode::Parallel { .. });
    let left = if parallel_input || probe_breaker {
        super::block::build(probe_node, env, &[])?
    } else {
        build_input(probe_node)?
    };
    let Some(left) = left else { return Ok(None) };
    let Some(right) = build_input(build_node)? else {
        return Ok(None);
    };
    let left_schema = left.schema();
    let right_schema = right.schema();
    if (j.on.is_some() || !matches!(j.join_type, JoinType::Inner | JoinType::Semi))
        && (left_schema.is_none() || right_schema.is_none())
    {
        // An empty child cannot supply a missing schema for an outer row.
        return Ok(None);
    }
    let (left_width, right_width) = if swap {
        (j.right_width, j.left_width)
    } else {
        (j.left_width, j.right_width)
    };
    let left_template = left_schema
        .map(|schema| Block::new(schema, (0..left_width).map(|_| None).collect(), 0))
        .transpose()?;
    let required = required.map(|required| {
        if swap {
            required[j.left_width..]
                .iter()
                .chain(&required[..j.left_width])
                .copied()
                .collect()
        } else {
            required
        }
    });
    let (left_keys, right_keys) = if swap {
        (right_keys, left_keys)
    } else {
        (left_keys, right_keys)
    };
    let (left_fill, right_fill) = if swap {
        (&j.right_fill, &j.left_fill)
    } else {
        (&j.left_fill, &j.right_fill)
    };
    let join_type = if swap {
        match &j.join_type {
            JoinType::Left => JoinType::Right,
            JoinType::Right => JoinType::Left,
            JoinType::Inner => JoinType::Inner,
            JoinType::RightSemi => JoinType::Semi,
            JoinType::RightAnti => JoinType::Anti,
            _ => unreachable!(
                "build-side swap is restricted to inner, outer, and right semi/anti hash joins"
            ),
        }
    } else {
        j.join_type.clone()
    };
    let direct = if swap {
        direct.map(|(left, right)| (right, left))
    } else {
        direct
    };
    Ok(Some(Box::new(BlockHashJoin {
        env,
        left,
        right: Some(right),
        left_keys,
        right_keys,
        key_types,
        key_collations,
        join_type,
        left_fill,
        right_fill,
        left_width,
        right_width,
        direct,
        required,
        residual: j.on.as_ref(),
        residual_columns: j.on.as_ref().map(|expr| {
            let mut used = vec![false; j.left_width + j.right_width];
            for register in coordinator_expr::column_refs(expr) {
                used[register] = true;
            }
            used
        }),
        residual_matched: false,
        swap_output: swap,
        build_rows: if direct.is_some() {
            estimated_join_rows(build_node, env)?
        } else {
            None
        },
        direct_table: IntegerIndex::default(),
        parallel_probe: None,
        parallel_input,
        probe_breaker,
        prefetched_probe: None,
        runtime_range: None,
        right_blocks: Vec::new(),
        right_schema,
        left_template,
        all_right_rows: Vec::new(),
        matched_right: Vec::new(),
        right_unmatched_done: false,
        unmatched_position: 0,
        table: JoinIndex::default(),
        packed_table: None,
        packed_key: Vec::new(),
        packed_sampled: 0,
        packed_sample_blocks: 0,
        packed_rejected: 0,
        packed_filter: false,
        next_rows: Vec::new(),
        probe_key: Vec::new(),
        probe: None,
        tasks: VecDeque::new(),
        cancel: Arc::new(AtomicBool::new(false)),
        built: false,
        done: false,
        held: None,
    })))
}

fn should_swap_join(j: &Join, env: Env<'_>) -> Result<bool> {
    if !matches!(
        j.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right
    ) {
        return Ok(false);
    }
    if let Some((left_rows, left_bytes)) = join_cost(&j.left, env)?
        && let Some((right_rows, right_bytes)) = join_cost(&j.right, env)?
    {
        // Each retained row also contributes an address and a chain link.
        let cost = |rows: u64, bytes: u64| {
            bytes as u128 + rows as u128 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u128
        };
        if matches!(j.join_type, JoinType::Inner)
            && let JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_collations,
                ..
            } = &j.strategy
            && key_collations
                .iter()
                .all(|&collation| collation == Collation::Binary)
            && let (Some(left), Some(right)) = (
                join_key_stats(&j.left, left_keys, env)?,
                join_key_stats(&j.right, right_keys, env)?,
            )
        {
            let index_cost = |stats: coordinator_storage::JoinKeyStats| {
                // Distinct keys occupy hash entries; a long chain also concentrates work
                // in one hash partition.
                u128::from(stats.distinct) * 32 + u128::from(stats.busiest_rows) * 2
            };
            return Ok(cost(left_rows, left_bytes) + index_cost(left)
                < cost(right_rows, right_bytes) + index_cost(right));
        }
        return Ok(cost(left_rows, left_bytes) < cost(right_rows, right_bytes));
    }
    let Some(left) = estimated_join_rows(&j.left, env)? else {
        return Ok(false);
    };
    let Some(right) = estimated_join_rows(&j.right, env)? else {
        return Ok(false);
    };
    Ok(left < right)
}

fn join_key_stats(
    node: &PlanNode,
    keys: &[EvalExpr],
    env: Env<'_>,
) -> Result<Option<coordinator_storage::JoinKeyStats>> {
    let (db, name) = match node {
        PlanNode::Parallel { input } => return join_key_stats(input, keys, env),
        PlanNode::SeqScan(scan) => (scan.db, &scan.table),
        PlanNode::SortingKeyScan(scan)
            if scan.key.is_empty()
                && scan.prewhere.is_none()
                && scan.indexes.is_empty()
                && scan.projection_keys.is_empty()
                && scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none() =>
        {
            (scan.db, &scan.table)
        }
        _ => return Ok(None),
    };
    let Some(columns) = keys
        .iter()
        .map(|expr| match expr {
            EvalExpr::Column(column) => Some(*column),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let def = crate::row::resolve_base_table(env.catalog, db, name)?;
    env.storage
        .table(env.catalog, db, def)?
        .join_key_stats(env.storage.read(db)?, &columns)
}

fn join_cost(node: &PlanNode, env: Env<'_>) -> Result<Option<(u64, u64)>> {
    use coordinator_plan::KeyTerm;
    use coordinator_storage::{KeyRange, ScanRequest};
    let (db, name, columns, ends, partition_filter) = match node {
        PlanNode::Parallel { input } => return join_cost(input, env),
        PlanNode::SeqScan(s) => (s.db, &s.table, &s.columns, Vec::new(), [].as_slice()),
        PlanNode::SortingKeyScan(s) => {
            if s.vector.is_some()
                || s.text.is_some()
                || s.qbit.is_some()
                || !s.indexes.is_empty()
                || (s.prewhere.is_some() && s.key.is_empty())
            {
                return Ok(None);
            }
            let literal = |e: &EvalExpr| matches!(e, EvalExpr::Literal(_));
            if !s.key.iter().all(|t| match t {
                KeyTerm::Union(_) => false,
                KeyTerm::Values(items) => items.iter().all(literal),
                KeyTerm::Range { low, high } => low.iter().chain(high).all(|b| literal(&b.value)),
            }) {
                return Ok(None);
            }
            let Some(ends) =
                super::scan::key_ranges(s, &mut super::parallel::WorkerCtx::new(0), &[])?
            else {
                return Ok(Some((0, 0)));
            };
            (
                s.db,
                &s.table,
                &s.columns,
                ends,
                s.partition_filter.as_slice(),
            )
        }
        _ => return Ok(None),
    };
    let ranges: Vec<_> = ends
        .iter()
        .map(|(low, high)| KeyRange {
            low: super::scan::key_prefix(low),
            high: super::scan::key_prefix(high),
        })
        .collect();
    let def = crate::row::resolve_base_table(env.catalog, db, name)?;
    env.storage.table(env.catalog, db, def)?.scan_cost(
        env.storage.read(db)?,
        &ScanRequest {
            columns: columns.as_deref(),
            key_ranges: &ranges,
            partition_filter,
            ..Default::default()
        },
    )
}

/** Whether `node` is a direct scan chain (optionally under `Parallel`/`Filter`/`Project`)
 * that `run_scan_workers` can execute in parallel without an intermediate exchange. */
fn is_direct_parallel_scan(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => return true,
            _ => return false,
        }
    }
}

/** Whether a direct scan chain applies a row-reducing filter (`Filter`, `PREWHERE`,
 * primary-key bounds, secondary indexes, or partition pruning). */
fn has_scan_filter(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input } | PlanNode::Project { input, .. } => node = input,
            PlanNode::Filter { .. } => return true,
            PlanNode::SortingKeyScan(s) => {
                return s.prewhere.is_some()
                    || !s.key.is_empty()
                    || !s.indexes.is_empty()
                    || !s.partition_filter.is_empty();
            }
            PlanNode::SeqScan(_) => return false,
            _ => return false,
        }
    }
}

/** Whether `node` wraps an inner `PlanNode::Join` (possibly under `Parallel`/`Filter`/`Project`). */
fn is_join_subtree(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::Join(_) => return true,
            _ => return false,
        }
    }
}

/** Underlying base table row count for a direct scan chain (`Parallel`/`Filter`/`Project`/`Scan`). */
fn scan_table_rows(mut node: &PlanNode, env: Env<'_>) -> Result<Option<u64>> {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_) => {
                return estimated_join_rows(node, env);
            }
            _ => return Ok(None),
        }
    }
}

fn estimated_join_rows(node: &PlanNode, env: Env<'_>) -> Result<Option<u64>> {
    match node {
        PlanNode::Parallel { input }
        | PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. } => estimated_join_rows(input, env),
        PlanNode::SeqScan(scan) => {
            let def = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)?;
            let table = env.storage.table(env.catalog, scan.db, def)?;
            table.total_rows(env.storage.read(scan.db)?)
        }
        PlanNode::SortingKeyScan(scan) => {
            let def = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)?;
            let table = env.storage.table(env.catalog, scan.db, def)?;
            table.total_rows(env.storage.read(scan.db)?)
        }
        _ => Ok(None),
    }
}

/** A semi or anti join that only projects probe columns needs one bit per matching
 * key, regardless of how many build rows have that key. */
struct MembershipJoin<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    probe: usize,
    build: usize,
    anti: bool,
    right_side: bool,
    left_width: usize,
    used: Vec<bool>,
    schema: Arc<BlockSchema>,
    set: crate::runtime::InSet,
    held: Option<Reservation>,
}

impl BlockCursor for MembershipJoin<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if let Some(mut build) = self.right.take() {
            let held = self.held.insert(Reservation::batched(rt.memory()));
            let crate::runtime::InSet::U64(keys, _) = &mut self.set else {
                unreachable!()
            };
            while let Some(block) = build.next_block(rt)? {
                rt.check_deadline()?;
                let column = block.column(self.build)?;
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

struct BlockProbe {
    block: Block,
    keys: Vec<Column>,
    next_row: usize,
    next_match: usize,
}

fn integer_value(column: &Column, row: usize) -> Result<Option<u64>> {
    if column.buffer().is_some() {
        return Ok(if column.is_null(row) {
            None
        } else {
            column.as_u64(row)
        });
    }
    Ok(match column.value(row)? {
        Value::Null => None,
        Value::UInt64(value) => Some(value),
        Value::Int64(value) => Some(value as u64),
        _ => None,
    })
}

fn eval_join_columns(
    rt: &mut Runtime,
    env: Env<'_>,
    keys: &[EvalExpr],
    types: &[DataType],
    block: &Block,
) -> Result<Vec<Column>> {
    keys.iter()
        .zip(types)
        .map(|(expr, ty)| {
            eval_block(
                expr,
                &ty.make_nullable_safe(),
                block,
                &mut EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                },
            )
        })
        .collect()
}

fn block_join_key(
    columns: &[Column],
    row: usize,
    collations: &[Collation],
    out: &mut Vec<BlockKey>,
) -> bool {
    out.clear();
    for (position, column) in columns.iter().enumerate() {
        let Some(key) = column_join_key(
            column,
            row,
            collations
                .get(position)
                .copied()
                .unwrap_or(Collation::Binary),
        ) else {
            return false;
        };
        out.push(key);
    }
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinField {
    Bytes,
    Integer,
    Float,
}

/** Pack a tuple using lengths for strings and fixed-width integers for numeric keys. */
fn pack_join_key<'a>(
    keys: impl IntoIterator<Item = &'a Column>,
    fields: &[JoinField],
    row: usize,
    bytes: &mut Vec<u8>,
) -> Result<Option<u64>> {
    bytes.clear();
    for (column, &field) in keys.into_iter().zip(fields) {
        if column.is_null(row) {
            return Ok(None);
        }
        if field == JoinField::Bytes {
            let value = column.as_bytes(row).unwrap_or_default();
            bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
            bytes.extend_from_slice(value);
        } else if field == JoinField::Float {
            // Float joins use the same bitwise identity as column_join_key.
            let value = column.as_f64(row).expect("floating join key");
            bytes.extend_from_slice(&value.to_bits().to_le_bytes());
        } else {
            let value = crate::hash_table::u64_key(column, row)?;
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    Ok(Some(crate::hash_table::hash_value(bytes.as_slice())))
}

struct PackedJoinEntry {
    key: Box<[u8]>,
    hash: u64,
    first: usize,
    last: usize,
}

#[derive(Default)]
struct PackedJoinBin {
    bytes: Vec<u8>,
    rows: Vec<(usize, usize, u64)>,
}

impl PackedJoinBin {
    fn push(&mut self, hash: u64, row: usize, key: &[u8]) {
        self.bytes.extend_from_slice(key);
        self.rows.push((self.bytes.len(), row, hash));
    }

    fn bytes(&self) -> usize {
        self.bytes.capacity() + self.rows.capacity() * size_of::<(usize, usize, u64)>()
    }
}

/** A blocked Bloom filter uses two bits in a single cache line word per key. */
struct JoinKeyFilter {
    words: Vec<u64>,
    _held: Reservation,
}

impl JoinKeyFilter {
    fn position(&self, hash: u64) -> (usize, u64) {
        let word = (hash >> 24) as usize & (self.words.len() - 1);
        let bits = (1u64 << (hash & 63)) | (1u64 << ((hash >> 12) & 63));
        (word, bits)
    }

    fn may_contain(&self, hash: u64) -> bool {
        let (word, bits) = self.position(hash);
        self.words[word] & bits == bits
    }
}

struct PackedJoinIndex {
    fields: Arc<[JoinField]>,
    integer_bounds: Option<(usize, u64, u64)>,
    pair: Option<DenseJoinPair>,
    grid: Option<DenseJoinGrid>,
    flat_pairs: Vec<HashTable<FlatPairEntry>>,
    shards: Vec<HashTable<PackedJoinEntry>>,
    filter: OnceLock<JoinKeyFilter>,
    _held: Vec<Reservation>,
}

struct FlatPairEntry {
    keys: [u64; 2],
    hash: u64,
    first: usize,
    last: usize,
}

/**
 * Direct 2D index for dense `(integer, integer)` composite keys.
 *
 * Keeps duplicate build rows chained through `links` in build order while avoiding
 * per-key hashing and heap allocations during both build and probe.
 */
struct DenseJoinGrid {
    low0: u64,
    span0: u64,
    low1: u64,
    span1: u64,
    slots: Vec<usize>,
}

impl DenseJoinGrid {
    fn build(
        bins: &[PackedJoinBin],
        links: &mut [usize],
        rt: &Runtime,
    ) -> Result<Option<(Self, Reservation)>> {
        const MAX_SLOTS: u64 = 1 << 23;
        let count: usize = bins.iter().map(|bin| bin.rows.len()).sum();
        if count == 0 {
            return Ok(None);
        }
        let decode = |key: &[u8]| u64::from_le_bytes(key[..8].try_into().unwrap());
        let mut low0 = u64::MAX;
        let mut high0 = 0u64;
        let mut low1 = u64::MAX;
        let mut high1 = 0u64;
        for bin in bins {
            rt.check_deadline()?;
            for pair in bin.bytes.as_chunks::<16>().0 {
                let k0 = decode(pair);
                let k1 = decode(&pair[8..]);
                low0 = low0.min(k0);
                high0 = high0.max(k0);
                low1 = low1.min(k1);
                high1 = high1.max(k1);
            }
        }
        let Some(span0) = high0.checked_sub(low0).and_then(|d| d.checked_add(1)) else {
            return Ok(None);
        };
        let Some(span1) = high1.checked_sub(low1).and_then(|d| d.checked_add(1)) else {
            return Ok(None);
        };
        let Some(area) = span0.checked_mul(span1) else {
            return Ok(None);
        };
        let budget = (count.saturating_mul(2).max(256) as u64).min(MAX_SLOTS);
        if area > budget {
            return Ok(None);
        }
        let len = area as usize;
        let mut held = Reservation::new(rt.memory());
        if held.grow((len * size_of::<usize>()) as u64).is_err() {
            return Ok(None);
        }
        let mut slots = vec![usize::MAX; len];
        let mut tails: HashMap<usize, usize> = HashMap::new();
        for bin in bins {
            rt.check_deadline()?;
            for (pair, &(_, row, _)) in bin.bytes.as_chunks::<16>().0.iter().zip(&bin.rows) {
                let index = ((decode(pair) - low0) * span1 + (decode(&pair[8..]) - low1)) as usize;
                let head = slots[index];
                if head == usize::MAX {
                    slots[index] = row;
                } else {
                    // All rows with identical keys share one hash bin in original build order.
                    let prev = tails.insert(index, row).unwrap_or(head);
                    links[prev] = row;
                }
            }
        }
        Ok(Some((
            Self {
                low0,
                span0,
                low1,
                span1,
                slots,
            },
            held,
        )))
    }

    #[inline]
    fn first(&self, k0: u64, k1: u64) -> usize {
        let i0 = k0.wrapping_sub(self.low0);
        let i1 = k1.wrapping_sub(self.low1);
        if i0 < self.span0 && i1 < self.span1 {
            self.slots[(i0 * self.span1 + i1) as usize]
        } else {
            usize::MAX
        }
    }
}

/** A dense unique integer component identifies at most one build row. Compare
 * the second component at that slot, retaining the packed key's exact bit identity. */
struct DenseJoinPair {
    low: u64,
    slots: Vec<(u64, usize)>,
}

impl DenseJoinPair {
    fn build(bins: &[PackedJoinBin], rt: &Runtime) -> Result<Option<(Self, Reservation)>> {
        let count: usize = bins.iter().map(|bin| bin.rows.len()).sum();
        if count == 0 {
            return Ok(None);
        }
        let decode = |key: &[u8]| u64::from_le_bytes(key[..8].try_into().unwrap());
        let mut low = u64::MAX;
        let mut high = 0;
        for bin in bins {
            rt.check_deadline()?;
            for pair in bin.bytes.as_chunks::<16>().0 {
                let first = decode(pair);
                low = low.min(first);
                high = high.max(first);
            }
        }
        if high - low >= count.saturating_mul(2) as u64 {
            return Ok(None);
        }
        let len = (high - low) as usize + 1;
        let mut held = Reservation::new(rt.memory());
        if held.grow((len * size_of::<(u64, usize)>()) as u64).is_err() {
            return Ok(None);
        }
        let mut slots = vec![(0, usize::MAX); len];
        for bin in bins {
            rt.check_deadline()?;
            for (pair, &(_, row, _)) in bin.bytes.as_chunks::<16>().0.iter().zip(&bin.rows) {
                let slot = &mut slots[(decode(pair) - low) as usize];
                if slot.1 != usize::MAX {
                    return Ok(None);
                }
                *slot = (decode(&pair[8..]), row);
            }
        }
        Ok(Some((Self { low, slots }, held)))
    }

    #[inline]
    fn first(&self, key: u64, other: u64) -> usize {
        self.slots
            .get(key.wrapping_sub(self.low) as usize)
            .filter(|(bits, _)| *bits == other)
            .map_or(usize::MAX, |entry| entry.1)
    }
}

impl PackedJoinIndex {
    fn build(
        bins: Vec<PackedJoinBin>,
        fields: Arc<[JoinField]>,
        integer_bounds: Option<(usize, u64, u64)>,
        links: &mut [usize],
        rt: &Runtime,
    ) -> Result<Self> {
        if fields.as_ref() == [JoinField::Integer, JoinField::Integer]
            && let Some((grid, held)) = DenseJoinGrid::build(&bins, links, rt)?
        {
            return Ok(Self {
                fields,
                integer_bounds,
                pair: None,
                grid: Some(grid),
                flat_pairs: Vec::new(),
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: vec![held],
            });
        }
        if matches!(
            fields.as_ref(),
            [JoinField::Integer, JoinField::Float | JoinField::Integer]
        ) && let Some((pair, held)) = DenseJoinPair::build(&bins, rt)?
        {
            return Ok(Self {
                fields,
                integer_bounds,
                pair: Some(pair),
                grid: None,
                flat_pairs: Vec::new(),
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: vec![held],
            });
        }
        let workers = bins.len();
        if matches!(
            fields.as_ref(),
            [
                JoinField::Integer | JoinField::Float,
                JoinField::Integer | JoinField::Float
            ]
        ) {
            let jobs = bins
                .into_iter()
                .map(|bin| {
                    let check = rt.statement_check();
                    let memory = rt.memory().clone();
                    crate::pipeline::Processor::new(Vec::new(), move || {
                        let mut table: HashTable<FlatPairEntry> =
                            HashTable::with_capacity(bin.rows.len());
                        let mut duplicates = Vec::new();
                        let mut held = Reservation::batched(&memory);
                        for (index, (pair, &(_, row, hash))) in bin
                            .bytes
                            .as_chunks::<16>()
                            .0
                            .iter()
                            .zip(&bin.rows)
                            .enumerate()
                        {
                            if index % 1024 == 0 {
                                check.check()?;
                            }
                            let keys = [
                                u64::from_le_bytes(pair[..8].try_into().unwrap()),
                                u64::from_le_bytes(pair[8..].try_into().unwrap()),
                            ];
                            if let Some(entry) = table.find_mut(hash, |entry| entry.keys == keys) {
                                duplicates.push((entry.last, row));
                                entry.last = row;
                            } else {
                                held.grow(size_of::<FlatPairEntry>() as u64)?;
                                table.insert_unique(
                                    hash,
                                    FlatPairEntry {
                                        keys,
                                        hash,
                                        first: row,
                                        last: row,
                                    },
                                    |entry| entry.hash,
                                );
                            }
                        }
                        held.settle();
                        Ok((table, duplicates, held))
                    })
                })
                .collect();
            let mut flat_pairs = Vec::with_capacity(workers);
            let mut held = Vec::with_capacity(workers);
            for (table, duplicates, reservation) in crate::pipeline::run(workers, jobs)? {
                for (previous, row) in duplicates {
                    links[previous] = row;
                }
                flat_pairs.push(table);
                held.push(reservation);
            }
            return Ok(Self {
                fields,
                integer_bounds,
                pair: None,
                grid: None,
                flat_pairs,
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: held,
            });
        }
        let jobs = bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table: HashTable<PackedJoinEntry> = HashTable::new();
                    let mut duplicates = Vec::new();
                    let mut held = Reservation::batched(&memory);
                    let mut start = 0;
                    for (index, (end, row, hash)) in bin.rows.into_iter().enumerate() {
                        if index % 1024 == 0 {
                            check.check()?;
                        }
                        let key = &bin.bytes[start..end];
                        start = end;
                        if let Some(entry) = table.find_mut(hash, |entry| entry.key.as_ref() == key)
                        {
                            duplicates.push((entry.last, row));
                            entry.last = row;
                        } else {
                            held.grow(
                                (size_of::<PackedJoinEntry>() + size_of::<usize>() + key.len())
                                    as u64,
                            )?;
                            table.insert_unique(
                                hash,
                                PackedJoinEntry {
                                    key: key.into(),
                                    hash,
                                    first: row,
                                    last: row,
                                },
                                |entry| entry.hash,
                            );
                        }
                    }
                    held.settle();
                    Ok((table, duplicates, held))
                })
            })
            .collect();
        let mut shards = Vec::with_capacity(workers);
        let mut held = Vec::with_capacity(workers);
        for (table, duplicates, reservation) in crate::pipeline::run(workers, jobs)? {
            for (previous, row) in duplicates {
                links[previous] = row;
            }
            shards.push(table);
            held.push(reservation);
        }
        Ok(Self {
            fields,
            integer_bounds,
            pair: None,
            grid: None,
            flat_pairs: Vec::new(),
            shards,
            filter: OnceLock::new(),
            _held: held,
        })
    }

    /** Reject composite keys by their integer component before packing any string. */
    fn probe<'a>(
        &self,
        columns: impl Iterator<Item = &'a Column> + Clone,
        row: usize,
        bytes: &mut Vec<u8>,
        filter: bool,
    ) -> Result<usize> {
        if self.grid.is_some() || self.pair.is_some() || !self.flat_pairs.is_empty() {
            let mut iter = columns;
            let c0 = iter.next().expect("first composite key");
            let c1 = iter.next().expect("second composite key");
            if c0.is_null(row) || c1.is_null(row) {
                return Ok(usize::MAX);
            }
            let read = |column: &Column, field: JoinField| -> Result<u64> {
                if field == JoinField::Float {
                    Ok(column.as_f64(row).expect("floating join key").to_bits())
                } else {
                    crate::hash_table::u64_key(column, row)
                }
            };
            let k0 = read(c0, self.fields[0])?;
            let k1 = read(c1, self.fields[1])?;
            if let Some(grid) = &self.grid {
                return Ok(grid.first(k0, k1));
            }
            if let Some(pair) = &self.pair {
                return Ok(pair.first(k0, k1));
            }
            let mut raw = [0u8; 16];
            raw[..8].copy_from_slice(&k0.to_le_bytes());
            raw[8..].copy_from_slice(&k1.to_le_bytes());
            let hash = crate::hash_table::hash_value(raw.as_slice());
            if filter
                && self
                    .filter
                    .get()
                    .is_some_and(|filter| !filter.may_contain(hash))
            {
                return Ok(usize::MAX);
            }
            return Ok(self.flat_pairs[hash as usize % self.flat_pairs.len()]
                .find(hash, |entry| entry.keys == [k0, k1])
                .map_or(usize::MAX, |entry| entry.first));
        }
        if let Some((position, low, high)) = self.integer_bounds {
            let column = columns.clone().nth(position).expect("integer join key");
            if integer_value(column, row)?.is_none_or(|value| value < low || value > high) {
                return Ok(usize::MAX);
            }
        }
        Ok(pack_join_key(columns, &self.fields, row, bytes)?
            .map_or(usize::MAX, |hash| self.first(hash, bytes, filter)))
    }

    /** Build the membership filter only after the probe sample finds enough misses. */
    fn enable_filter(&self, rt: &Runtime) -> Result<bool> {
        if self.grid.is_some() || self.pair.is_some() {
            return Ok(false);
        }
        if self.filter.get().is_some() {
            return Ok(true);
        }
        let count = if !self.flat_pairs.is_empty() {
            self.flat_pairs.iter().map(HashTable::len).sum::<usize>()
        } else {
            self.shards.iter().map(HashTable::len).sum::<usize>()
        };
        let words = count.div_ceil(8).clamp(1, 1 << 18).next_power_of_two();
        let mut held = Reservation::new(rt.memory());
        if held.grow((words * size_of::<u64>()) as u64).is_err() {
            return Ok(false);
        }
        let mut filter = JoinKeyFilter {
            words: vec![0; words],
            _held: held,
        };
        if !self.flat_pairs.is_empty() {
            for (i, entry) in self.flat_pairs.iter().flat_map(HashTable::iter).enumerate() {
                if i % 4096 == 0 {
                    rt.check_deadline()?;
                }
                let (word, bits) = filter.position(entry.hash);
                filter.words[word] |= bits;
            }
        } else {
            for (i, entry) in self.shards.iter().flat_map(HashTable::iter).enumerate() {
                if i % 4096 == 0 {
                    rt.check_deadline()?;
                }
                let (word, bits) = filter.position(entry.hash);
                filter.words[word] |= bits;
            }
        }
        let _ = self.filter.set(filter);
        Ok(true)
    }

    fn first(&self, hash: u64, key: &[u8], filter: bool) -> usize {
        if let Some(grid) = &self.grid {
            return grid.first(
                u64::from_le_bytes(key[..8].try_into().unwrap()),
                u64::from_le_bytes(key[8..].try_into().unwrap()),
            );
        }
        if let Some(pair) = &self.pair {
            return pair.first(
                u64::from_le_bytes(key[..8].try_into().unwrap()),
                u64::from_le_bytes(key[8..].try_into().unwrap()),
            );
        }
        if filter
            && self
                .filter
                .get()
                .is_some_and(|filter| !filter.may_contain(hash))
        {
            return usize::MAX;
        }
        if !self.flat_pairs.is_empty() {
            let keys = [
                u64::from_le_bytes(key[..8].try_into().unwrap()),
                u64::from_le_bytes(key[8..].try_into().unwrap()),
            ];
            return self.flat_pairs[hash as usize % self.flat_pairs.len()]
                .find(hash, |entry| entry.keys == keys)
                .map_or(usize::MAX, |entry| entry.first);
        }
        self.shards[hash as usize % self.shards.len()]
            .find(hash, |entry| entry.key.as_ref() == key)
            .map_or(usize::MAX, |entry| entry.first)
    }
}

struct ProbeTask {
    blocks: mpsc::Receiver<Result<Block>>,
    finished: mpsc::Receiver<Result<()>>,
}

/** Hash partitions retain the original build-row positions for stable duplicate chains. */
struct JoinIndex<K> {
    shards: Vec<HashMap<K, (usize, usize)>>,
    _held: Vec<Reservation>,
}

impl<K> Default for JoinIndex<K> {
    fn default() -> Self {
        Self {
            shards: Vec::new(),
            _held: Vec::new(),
        }
    }
}

fn shard_for<K: Hash + ?Sized>(key: &K, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    foldhash::fast::FixedState::default().hash_one(key) as usize % shards
}

impl<K: Eq + Hash> JoinIndex<K> {
    fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<&(usize, usize)>
    where
        K: std::borrow::Borrow<Q>,
    {
        self.shards.get(shard_for(key, self.shards.len()))?.get(key)
    }
}

fn integer_bin(key: u64, mask: usize) -> usize {
    foldhash::fast::FixedState::default().hash_one(key) as usize & mask
}

/** Use a direct row address when integer keys occupy a compact range. */
enum IntegerIndex {
    Hash(HashMap<u64, (usize, usize)>),
    Partitioned(JoinIndex<u64>),
    Dense {
        base: u64,
        heads: Vec<usize>,
        unique: bool,
    },
}

impl Default for IntegerIndex {
    fn default() -> Self {
        Self::Hash(HashMap::new())
    }
}

impl IntegerIndex {
    fn signed_bounds(&self) -> Option<(u64, u64)> {
        let bounds = |keys: &mut dyn Iterator<Item = &u64>| {
            let first = *keys.next()? as i64;
            let (lo, hi) = keys.fold((first, first), |(lo, hi), &key| {
                (lo.min(key as i64), hi.max(key as i64))
            });
            Some((lo as u64, hi as u64))
        };
        match self {
            Self::Hash(table) => bounds(&mut table.keys()),
            Self::Partitioned(index) => {
                bounds(&mut index.shards.iter().flat_map(|shard| shard.keys()))
            }
            // A dense index cannot span the raw unsigned gap between opposite signs.
            Self::Dense { .. } => None,
        }
    }

    fn probe_keys(&self) -> Option<Vec<u64>> {
        const MAX_PROBE_KEYS: usize = 1024;
        match self {
            Self::Hash(table) if table.len() <= MAX_PROBE_KEYS => {
                Some(table.keys().copied().collect())
            }
            Self::Partitioned(index)
                if index.shards.iter().map(HashMap::len).sum::<usize>() <= MAX_PROBE_KEYS =>
            {
                Some(
                    index
                        .shards
                        .iter()
                        .flat_map(|shard| shard.keys().copied())
                        .collect(),
                )
            }
            Self::Dense { base, heads, .. } if heads.len() <= 2 * MAX_PROBE_KEYS => {
                let keys: Vec<_> = heads
                    .iter()
                    .enumerate()
                    .filter(|(_, head)| **head != usize::MAX)
                    .take(MAX_PROBE_KEYS + 1)
                    .map(|(i, _)| base + i as u64)
                    .collect();
                (keys.len() <= MAX_PROBE_KEYS).then_some(keys)
            }
            _ => None,
        }
    }

    fn build(
        table: HashMap<u64, (usize, usize)>,
        range: Option<(u64, u64)>,
        held: &mut Reservation,
    ) -> Self {
        if let Some((min, max)) = range
            && let Some(span) = max.checked_sub(min).and_then(|n| n.checked_add(1))
            && span <= (table.len() as u64).saturating_mul(2)
            && held.grow(span * size_of::<usize>() as u64).is_ok()
        {
            let mut heads = vec![usize::MAX; span as usize];
            let bytes = table.len() * size_of::<(u64, (usize, usize))>();
            let mut unique = true;
            for (key, (first, last)) in table {
                unique &= first == last;
                heads[(key - min) as usize] = first;
            }
            held.shrink(bytes as u64);
            return Self::Dense {
                base: min,
                heads,
                unique,
            };
        }
        Self::Hash(table)
    }

    /** Each worker owns its hash table. Duplicate links are applied in input order
     * and compact domains keep the same direct addressing used by the serial build. */
    fn from_bins(
        bins: Vec<Vec<(u64, usize)>>,
        range: Option<(u64, u64)>,
        links: &mut [usize],
        held: &mut Reservation,
        staged: Reservation,
        workers: usize,
        rt: &Runtime,
    ) -> Result<Self> {
        let jobs = bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table = HashMap::<u64, (usize, usize)>::new();
                    let mut duplicates = Vec::new();
                    let mut table_memory = Reservation::new(&memory);
                    let mut link_memory = Reservation::new(&memory);
                    for chunk in bin.chunks(4096) {
                        check.check()?;
                        for &(key, row) in chunk {
                            match table.entry(key) {
                                Entry::Occupied(mut entry) => {
                                    duplicates.push((entry.get().1, row));
                                    entry.get_mut().1 = row;
                                }
                                Entry::Vacant(entry) => {
                                    entry.insert((row, row));
                                }
                            }
                        }
                        table_memory.grow(table.allocation_size() as u64 - table_memory.bytes())?;
                        let bytes = duplicates.capacity() * size_of::<(usize, usize)>();
                        link_memory.grow(bytes as u64 - link_memory.bytes())?;
                    }
                    Ok((table, duplicates, table_memory, link_memory))
                })
            })
            .collect();
        let mut index = JoinIndex::default();
        let mut entries = 0u64;
        let shards = crate::pipeline::run(workers, jobs)?;
        drop(staged);
        for (table, duplicates, memory, _link_memory) in shards {
            for chunk in duplicates.chunks(4096) {
                rt.check_deadline()?;
                for &(prev, next) in chunk {
                    links[prev] = next;
                }
            }
            entries += table.len() as u64;
            index.shards.push(table);
            index._held.push(memory);
        }
        if let Some((lo, hi)) = range
            && let Some(span) = hi.checked_sub(lo).and_then(|n| n.checked_add(1))
            && span <= entries.saturating_mul(2)
            && held.grow(span * size_of::<usize>() as u64).is_ok()
        {
            let mut heads = vec![usize::MAX; span as usize];
            let mut unique = true;
            for shard in index.shards {
                for (i, (key, (first, last))) in shard.into_iter().enumerate() {
                    if i % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    unique &= first == last;
                    heads[(key - lo) as usize] = first;
                }
            }
            return Ok(Self::Dense {
                base: lo,
                heads,
                unique,
            });
        }
        Ok(Self::Partitioned(index))
    }

    #[inline]
    fn dense_head(base: u64, heads: &[usize], key: u64) -> usize {
        usize::try_from(key.wrapping_sub(base))
            .ok()
            .and_then(|index| heads.get(index))
            .copied()
            .unwrap_or(usize::MAX)
    }

    fn first(&self, key: u64) -> usize {
        match self {
            Self::Partitioned(index) => index.get(&key).map_or(usize::MAX, |entry| entry.0),
            Self::Hash(table) => table.get(&key).map_or(usize::MAX, |entry| entry.0),
            Self::Dense { base, heads, .. } => Self::dense_head(*base, heads, key),
        }
    }
}

struct JoinIndexBuilder<K> {
    serial: HashMap<K, (usize, usize)>,
    bins: Vec<Vec<(K, usize, u64)>>,
    staged: Reservation,
}

impl<K: Eq + Hash + Send + 'static> JoinIndexBuilder<K> {
    fn new(workers: usize, memory: &MemoryTracker) -> Self {
        Self {
            serial: HashMap::new(),
            bins: (0..workers)
                .filter(|_| workers > 1)
                .map(|_| Vec::new())
                .collect(),
            staged: Reservation::batched(memory),
        }
    }

    fn insert(
        &mut self,
        key: K,
        row: usize,
        payload: u64,
        links: &mut [usize],
        held: &mut Reservation,
    ) -> Result<()> {
        if !self.bins.is_empty() {
            let shard = shard_for(&key, self.bins.len());
            self.staged.grow(
                (size_of::<(K, usize, u64)>() + size_of::<(usize, usize)>()) as u64 + payload,
            )?;
            self.bins[shard].push((key, row, payload));
            return Ok(());
        }
        match self.serial.entry(key) {
            Entry::Occupied(mut entry) => {
                links[entry.get().1] = row;
                entry.get_mut().1 = row;
            }
            Entry::Vacant(entry) => {
                held.grow(size_of::<(K, (usize, usize))>() as u64 + payload)?;
                entry.insert((row, row));
            }
        }
        Ok(())
    }

    fn finish(self, links: &mut [usize], rt: &Runtime) -> Result<JoinIndex<K>> {
        if self.bins.is_empty() {
            return Ok(JoinIndex {
                shards: vec![self.serial],
                _held: Vec::new(),
            });
        }
        let workers = self.bins.len();
        let jobs = self
            .bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table: HashMap<K, (usize, usize)> = HashMap::new();
                    let mut duplicates = Vec::new();
                    let mut held = Reservation::batched(&memory);
                    for (n, (key, row, payload)) in bin.into_iter().enumerate() {
                        if n % 1024 == 0 {
                            check.check()?;
                        }
                        match table.entry(key) {
                            Entry::Occupied(mut entry) => {
                                duplicates.push((entry.get().1, row));
                                entry.get_mut().1 = row;
                            }
                            Entry::Vacant(entry) => {
                                held.grow(size_of::<(K, (usize, usize))>() as u64 + payload)?;
                                entry.insert((row, row));
                            }
                        }
                    }
                    held.settle();
                    Ok((table, duplicates, held))
                })
            })
            .collect();
        let mut shards = Vec::new();
        let mut reservations = Vec::new();
        for (table, duplicates, held) in crate::pipeline::run(workers, jobs)? {
            for (from, to) in duplicates {
                links[from] = to;
            }
            shards.push(table);
            reservations.push(held);
        }
        Ok(JoinIndex {
            shards,
            _held: reservations,
        })
    }
}

struct BlockHashJoin<'e> {
    env: Env<'e>,
    left: Box<dyn BlockCursor + 'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_keys: &'e [EvalExpr],
    right_keys: &'e [EvalExpr],
    key_types: &'e [DataType],
    key_collations: &'e [Collation],
    join_type: JoinType,
    left_fill: &'e [Value],
    right_fill: &'e [Value],
    left_width: usize,
    right_width: usize,
    direct: Option<(usize, usize)>,
    required: Option<Vec<bool>>,
    residual: Option<&'e EvalExpr>,
    residual_columns: Option<Vec<bool>>,
    residual_matched: bool,
    swap_output: bool,
    build_rows: Option<u64>,
    direct_table: IntegerIndex,
    parallel_probe: Option<ParallelProbe>,
    parallel_input: bool,
    probe_breaker: bool,
    prefetched_probe: Option<Block>,
    runtime_range: Option<(u64, u64)>,
    right_blocks: Vec<Block>,
    right_schema: Option<Arc<BlockSchema>>,
    left_template: Option<Block>,
    all_right_rows: Vec<(u32, u32)>,
    matched_right: Vec<bool>,
    right_unmatched_done: bool,
    unmatched_position: usize,
    table: JoinIndex<Vec<BlockKey>>,
    packed_table: Option<Arc<PackedJoinIndex>>,
    packed_key: Vec<u8>,
    packed_sampled: usize,
    packed_sample_blocks: usize,
    packed_rejected: usize,
    packed_filter: bool,
    next_rows: Vec<usize>,
    probe_key: Vec<BlockKey>,
    probe: Option<BlockProbe>,
    tasks: VecDeque<ProbeTask>,
    cancel: Arc<AtomicBool>,
    built: bool,
    done: bool,
    held: Option<Reservation>,
}

impl BlockHashJoin<'_> {
    fn sample_packed_filter(&mut self, block: &Block, rt: &Runtime) -> Result<()> {
        if self.packed_sample_blocks >= 2 {
            return Ok(());
        }
        let Some(table) = &self.packed_table else {
            return Ok(());
        };
        if table.pair.is_some() {
            return Ok(());
        }
        if self
            .left_keys
            .iter()
            .any(|key| !matches!(key, EvalExpr::Column(_)))
        {
            return Ok(());
        }
        let keys = self
            .left_keys
            .iter()
            .map(|expr| {
                let EvalExpr::Column(register) = expr else {
                    unreachable!()
                };
                block.column(*register)
            })
            .collect::<Result<Vec<_>>>()?;
        for row in (0..block.rows()).step_by(block.rows().div_ceil(256).max(1)) {
            if let Some(hash) = pack_join_key(
                keys.iter().copied(),
                &table.fields,
                row,
                &mut self.packed_key,
            )? {
                self.packed_sampled += 1;
                self.packed_rejected +=
                    usize::from(table.first(hash, &self.packed_key, false) == usize::MAX);
            }
        }
        self.packed_sample_blocks += 1;
        self.packed_filter = self.packed_sampled >= 128
            && self.packed_rejected * 4 > self.packed_sampled
            && table.enable_filter(rt)?;
        Ok(())
    }

    /** Push a bounded set from the uncast, binary build keys into the probe's primary index. */
    fn push_key_probe(&mut self, rt: &Runtime) -> Result<()> {
        const MAX_KEYS: usize = 64;
        const MAX_BYTES: u64 = 64 * 1024;
        if self.all_right_rows.len() > 4096
            || self.key_types.len() > 8
            || self.key_collations.iter().any(|&c| c != Collation::Binary)
        {
            return Ok(());
        }
        let mut left = Vec::with_capacity(self.key_types.len());
        let mut right = Vec::with_capacity(self.key_types.len());
        for ((probe, build), ty) in self
            .left_keys
            .iter()
            .zip(self.right_keys)
            .zip(self.key_types)
        {
            let (EvalExpr::Column(probe), EvalExpr::Column(build)) = (probe, build) else {
                return Ok(());
            };
            if !coordinator_storage::supports_join_key_stats(ty)
                || self
                    .right_schema
                    .as_ref()
                    .is_some_and(|schema| schema.types().get(*build) != Some(ty))
            {
                return Ok(());
            }
            left.push((*probe, ty.clone()));
            right.push(*build);
        }
        let Some(order) = self.left.key_probe_order(&left) else {
            return Ok(());
        };
        let mut points = hashbrown::HashSet::new();
        let mut held = Reservation::new(rt.memory());
        for block in &self.right_blocks {
            let columns = order
                .iter()
                .map(|&i| block.column(right[i]))
                .collect::<Result<Vec<_>>>()?;
            for row in 0..block.rows() {
                if columns.iter().any(|column| column.is_null(row)) {
                    continue;
                }
                let bytes = 2
                    * (size_of::<Vec<Value>>()
                        + columns.len() * size_of::<Value>()
                        + columns
                            .iter()
                            .filter_map(|column| column.as_bytes(row))
                            .map(<[u8]>::len)
                            .sum::<usize>());
                if bytes as u64 > MAX_BYTES {
                    return Ok(());
                }
                let point = columns
                    .iter()
                    .map(|column| column.value(row))
                    .collect::<Result<Vec<_>>>()?;
                if !points.insert(point) {
                    continue;
                }
                if points.len() > MAX_KEYS
                    || held.bytes().saturating_add(bytes as u64) > MAX_BYTES
                    || held.grow(bytes as u64).is_err()
                {
                    return Ok(());
                }
            }
        }
        self.left.set_key_probe(points.into_iter().collect(), held);
        Ok(())
    }

    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = self.right.take().expect("right input present");
        let mut buffered = VecDeque::new();
        let mut buffered_rows = 0;
        let mut held = Reservation::batched(rt.memory());
        let workers = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .max(1);
        const MIN_INTEGER_ROWS: usize = 4 * 65_536;
        let large_integer = self.direct.is_some()
            && workers >= 4
            && rt.memory().limit() == 0
            && self
                .build_rows
                .is_some_and(|rows| rows >= MIN_INTEGER_ROWS as u64);
        let buffer_target = if large_integer {
            MIN_INTEGER_ROWS
        } else if self.direct.is_none() && workers > 1 {
            workers.saturating_mul(32_768)
        } else {
            0
        };
        while buffered_rows < buffer_target {
            rt.check_deadline()?;
            let Some(block) = right.next_block(rt)? else {
                break;
            };
            held.grow(block.allocated_bytes())?;
            buffered_rows += block.rows();
            buffered.push_back(block);
        }
        let lanes = if self.direct.is_none() {
            workers.min(buffered_rows / 32_768).max(1)
        } else {
            1
        };
        let packed_layout = (self.direct.is_none()
            && self.residual.is_none()
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Semi | JoinType::Anti
            )
            && self
                .left_keys
                .iter()
                .chain(self.right_keys)
                .all(coordinator_plan::runs_anywhere)
            && self.key_collations.iter().all(|&c| c == Collation::Binary))
        .then(|| {
            self.key_types
                .iter()
                .map(|ty| match ty.base() {
                    DataType::String | DataType::FixedString(_) => Some(JoinField::Bytes),
                    DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                        Some(JoinField::Float)
                    }
                    DataType::Bool
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Date32
                    | DataType::DateTime(_) => Some(JoinField::Integer),
                    _ => None,
                })
                .collect::<Option<Arc<[JoinField]>>>()
        })
        .flatten();
        let mut packed_bins = packed_layout.as_ref().map(|_| {
            (0..lanes)
                .map(|_| PackedJoinBin::default())
                .collect::<Vec<_>>()
        });
        let mut packed_key = Vec::new();
        let mut packed_staged = Reservation::batched(rt.memory());
        let mut table = JoinIndexBuilder::new(lanes, rt.memory());
        // A scan estimate includes rows that range pruning or PREWHERE may exclude.
        let mut partition = large_integer && buffered_rows >= MIN_INTEGER_ROWS;
        if partition {
            // A handful of heavily repeated keys gives the workers too little independent work.
            let register = self.direct.expect("integer build key").1;
            let stride = buffered_rows / 128;
            let mut sample = Vec::with_capacity(8);
            let mut offset = 0;
            for block in &buffered {
                let keys = block.column(register)?;
                while offset < block.rows() && sample.len() < 8 {
                    if let Some(key) = integer_value(keys, offset)?
                        && !sample.contains(&key)
                    {
                        sample.push(key);
                    }
                    offset += stride;
                }
                if sample.len() == 8 {
                    break;
                }
                offset -= block.rows();
            }
            partition = sample.len() == 8;
        }
        let mut integer_bins = partition.then(|| {
            let lanes = workers
                .min((self.build_rows.unwrap_or(0) / 65_536) as usize)
                .next_power_of_two();
            (0..lanes).map(|_| Vec::new()).collect::<Vec<_>>()
        });
        let mut staged = Reservation::batched(rt.memory());
        let mut direct_table: HashMap<u64, (usize, usize)> = HashMap::new();
        let mut next_rows = Vec::new();
        let mut runtime_range: Option<(u64, u64)> = None;
        loop {
            let block = if let Some(block) = buffered.pop_front() {
                block
            } else {
                let Some(block) = right.next_block(rt)? else {
                    break;
                };
                held.grow(block.allocated_bytes())?;
                block
            };
            rt.check_deadline()?;
            if self.right_schema.is_none() {
                self.right_schema = Some(Arc::clone(block.schema()));
            }
            let block_index = self.right_blocks.len() as u32;
            let keys = if self.direct.is_none() {
                eval_join_columns(rt, self.env, self.right_keys, self.key_types, &block)?
            } else {
                Vec::new()
            };
            let direct_keys = self.direct.map(|(_, i)| block.column(i)).transpose()?;
            held.grow(block.rows() as u64 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u64)?;
            if let (Some(strings), Some(bins)) = (&packed_layout, &mut packed_bins) {
                let base = self.all_right_rows.len();
                next_rows.resize(base + block.rows(), usize::MAX);
                self.all_right_rows
                    .extend((0..block.rows()).map(|row| (block_index, row as u32)));
                for row in 0..block.rows() {
                    if row % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    if let Some(hash) = pack_join_key(&keys, strings, row, &mut packed_key)? {
                        bins[hash as usize % lanes].push(hash, base + row, &packed_key);
                    }
                }
                let bytes =
                    bins.iter().map(PackedJoinBin::bytes).sum::<usize>() + packed_key.capacity();
                packed_staged.grow(bytes as u64 - packed_staged.bytes())?;
                self.right_blocks.push(block);
                continue;
            }
            if let (Some(keys), Some(bins)) = (direct_keys, integer_bins.as_mut()) {
                let mask = bins.len() - 1;
                let base = self.all_right_rows.len();

                next_rows.resize(base + block.rows(), usize::MAX);
                self.all_right_rows
                    .extend((0..block.rows()).map(|row| (block_index, row as u32)));
                for row in 0..block.rows() {
                    if row % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    if let Some(key) = integer_value(keys, row)? {
                        bins[integer_bin(key, mask)].push((key, base + row));
                        runtime_range = Some(
                            runtime_range.map_or((key, key), |(lo, hi)| (lo.min(key), hi.max(key))),
                        );
                    }
                }
                let bytes =
                    bins.iter().map(Vec::capacity).sum::<usize>() * size_of::<(u64, usize)>();
                staged.grow(bytes as u64 - staged.bytes())?;
                self.right_blocks.push(block);
                continue;
            }
            for row in 0..block.rows() {
                if row % 256 == 0 {
                    rt.check_deadline()?;
                }
                let right_index = self.all_right_rows.len();
                self.all_right_rows.push((block_index, row as u32));
                next_rows.push(usize::MAX);
                if let Some(keys) = direct_keys {
                    if let Some(key) = integer_value(keys, row)? {
                        runtime_range = Some(match runtime_range {
                            Some((min, max)) => (min.min(key), max.max(key)),
                            None => (key, key),
                        });
                        match direct_table.entry(key) {
                            Entry::Occupied(mut entry) => {
                                next_rows[entry.get().1] = right_index;
                                entry.get_mut().1 = right_index;
                            }
                            Entry::Vacant(entry) => {
                                held.grow(size_of::<(u64, (usize, usize))>() as u64)?;
                                entry.insert((right_index, right_index));
                            }
                        }
                    }
                    continue;
                }
                let mut key = Vec::with_capacity(keys.len());
                if block_join_key(&keys, row, self.key_collations, &mut key) {
                    let bytes = key.iter().map(BlockKey::bytes).sum();
                    table.insert(key, right_index, bytes, &mut next_rows, &mut held)?;
                }
            }
            self.right_blocks.push(block);
        }
        self.direct_table = match integer_bins {
            Some(bins) => IntegerIndex::from_bins(
                bins,
                runtime_range,
                &mut next_rows,
                &mut held,
                staged,
                workers,
                rt,
            )?,
            None => IntegerIndex::build(direct_table, runtime_range, &mut held),
        };
        self.runtime_range = runtime_range;
        if matches!(self.join_type, JoinType::Inner | JoinType::Semi)
            && self.residual.is_none()
            && let Some((probe, _)) = self.direct
            && self.left.accepts_integer_probe(probe)
        {
            let keys = self.direct_table.probe_keys();
            let bound = if keys.is_none()
                && !self.key_types[0].base().is_unsigned_integer()
                && runtime_range.is_some_and(|(lo, hi)| lo as i64 > hi as i64)
            {
                self.direct_table.signed_bounds()
            } else {
                runtime_range
            };
            self.left.set_integer_probe(probe, keys, bound);
        }
        if self.direct.is_none()
            && matches!(self.join_type, JoinType::Inner | JoinType::Semi)
            && self.residual.is_none()
        {
            self.push_key_probe(rt)?;
        }
        if let (Some(strings), Some(bins)) = (packed_layout, packed_bins) {
            let integer_bounds = if self.all_right_rows.len() <= 4096
                && let Some(position) = strings
                    .iter()
                    .position(|&field| field == JoinField::Integer)
                && let EvalExpr::Column(register) = self.right_keys[position]
            {
                let mut range: Option<(usize, u64, u64)> = None;
                for block in &self.right_blocks {
                    let column = block.column(register)?;
                    for row in 0..block.rows() {
                        if let Some(key) = integer_value(column, row)? {
                            range = Some(range.map_or((position, key, key), |(_, low, high)| {
                                (position, low.min(key), high.max(key))
                            }));
                        }
                    }
                }
                range
            } else {
                None
            };
            self.packed_table = Some(Arc::new(PackedJoinIndex::build(
                bins,
                strings,
                integer_bounds,
                &mut next_rows,
                rt,
            )?));
            drop(packed_staged);
        } else {
            self.table = table.finish(&mut next_rows, rt)?;
        }
        self.next_rows = next_rows;
        self.matched_right = vec![false; self.all_right_rows.len()];
        held.grow(self.all_right_rows.len() as u64)?;
        let packed_inputs = self.packed_table.as_ref().map(|table| {
            let inputs: Arc<[(EvalExpr, DataType)]> = self
                .left_keys
                .iter()
                .cloned()
                .zip(self.key_types.iter().map(DataType::make_nullable_safe))
                .collect();
            (table.clone(), inputs)
        });
        // When the probe side is a parallel pipeline breaker (e.g. `Parallel(Aggregate)`),
        // materialize its first block BEFORE reserving `ParallelProbe` slots so the inner
        // aggregation gets all CPU workers and releases them; small results (< 1 full block)
        // also skip spawning probe worker threads entirely.
        let skip_parallel_probe = if self.probe_breaker {
            self.prefetched_probe = self.left.next_block(rt)?;
            self.prefetched_probe
                .as_ref()
                .is_none_or(|b| b.rows() < 65_536)
        } else {
            false
        };
        if !skip_parallel_probe
            && (packed_inputs.is_some()
                || (self.direct.is_some()
                    && matches!(
                        self.join_type,
                        JoinType::Inner
                            | JoinType::Left
                            | JoinType::Right
                            | JoinType::Full
                            | JoinType::Semi
                            | JoinType::Anti
                    )))
            && (self.residual.is_none()
                || (matches!(self.join_type, JoinType::Inner)
                    && self.residual.is_some_and(coordinator_plan::runs_anywhere)))
            && (!matches!(self.join_type, JoinType::Right | JoinType::Full)
                || self.left_template.is_some())
            && rt.query_settings().workers() > 1
            && crate::worker::WorkerPool::available()
            && let Some(right_schema) = self.right_schema.as_ref()
            && let Some(slots) = crate::worker::WorkerPool::reserve(if self.parallel_input {
                rt.query_settings().workers().div_ceil(2)
            } else {
                rt.query_settings().workers()
            })
        {
            let mut required = self.required.clone();
            if let (Some(used), Some(residual)) = (&mut required, &self.residual_columns) {
                for (used, &predicate) in used.iter_mut().zip(residual) {
                    *used |= predicate;
                }
            }
            // Small build inputs are gathered many times. A single address space lets
            // each result block share its selection across all projected build columns.
            let rows: usize = self.right_blocks.iter().map(Block::rows).sum();
            if self.right_blocks.len() > 1 && rows <= 262144 {
                let bytes = self
                    .right_blocks
                    .iter()
                    .map(Block::allocated_bytes)
                    .sum::<u64>();
                if rt.memory().limit() == 0
                    || bytes <= rt.memory().limit().saturating_sub(rt.memory().used())
                {
                    held.grow(bytes)?;
                    let mut offsets = Vec::with_capacity(self.right_blocks.len());
                    let mut offset = 0u32;
                    for b in &self.right_blocks {
                        offsets.push(offset);
                        offset += b.rows() as u32;
                    }
                    let merged = super::block::concatenate_blocks(
                        std::mem::take(&mut self.right_blocks),
                        right_schema.clone(),
                    )?;
                    for (b, r) in &mut self.all_right_rows {
                        *r += offsets[*b as usize];
                        *b = 0;
                    }
                    self.right_blocks.push(merged);
                    held.shrink(bytes);
                }
            }
            let numeric_residual = self.residual.and_then(|expr| {
                let EvalExpr::Compare {
                    op,
                    null_safe: false,
                    left,
                    right,
                    call,
                } = expr
                else {
                    return None;
                };
                if call.arg_types() != [DataType::Float64, DataType::Float64] {
                    return None;
                }
                let (EvalExpr::Column(a), EvalExpr::Column(b)) = (left.as_ref(), right.as_ref())
                else {
                    return None;
                };
                let (probe, build, reverse) = if *a < self.left_width && *b >= self.left_width {
                    (*a, *b - self.left_width, false)
                } else if *b < self.left_width && *a >= self.left_width {
                    (*b, *a - self.left_width, true)
                } else {
                    return None;
                };
                Some((probe, build, *op, reverse))
            });
            self.parallel_probe = Some(ParallelProbe {
                slots: Arc::new(slots),
                left_register: self.direct.map_or(0, |(register, _)| register),
                packed: packed_inputs,
                right_blocks: std::mem::take(&mut self.right_blocks).into(),
                right_schema: Arc::clone(right_schema),
                left_width: self.left_width,
                right_width: self.right_width,
                required: required.map(Arc::from),
                numeric_residual,
                residual: self
                    .residual
                    .filter(|_| numeric_residual.is_none())
                    .cloned()
                    .map(Arc::new),
                session: rt.worker_session(),
                now_ns: rt.now_ns(),
                process: rt.query_status(),
                swap_output: self.swap_output,
                join_type: self.join_type.clone(),
                left_fill: Arc::from(self.left_fill),
                right_fill: Arc::from(self.right_fill),
                matched_right: matches!(self.join_type, JoinType::Right | JoinType::Full).then(
                    || {
                        Arc::new(
                            (0..self.all_right_rows.len())
                                .map(|_| AtomicBool::new(false))
                                .collect(),
                        )
                    },
                ),
                runtime_range: self.runtime_range,
                table: Arc::new(std::mem::take(&mut self.direct_table)),
                next_rows: std::mem::take(&mut self.next_rows).into(),
                all_right_rows: std::mem::take(&mut self.all_right_rows).into(),
                memory: rt.memory().clone(),
                cancel: Arc::clone(&self.cancel),
                deadline: rt.deadline(),
            });
        }
        held.settle();
        self.held = Some(held);
        self.built = true;
        Ok(())
    }

    fn first_candidate(&mut self, probe: &BlockProbe, row: usize) -> Result<usize> {
        if let Some((register, _)) = self.direct {
            let key = integer_value(probe.block.column(register)?, row)?;
            return Ok(key.map_or(usize::MAX, |key| self.direct_table.first(key)));
        }
        if block_join_key(&probe.keys, row, self.key_collations, &mut self.probe_key) {
            return Ok(self
                .table
                .get(self.probe_key.as_slice())
                .map_or(usize::MAX, |entry| entry.0));
        }
        Ok(usize::MAX)
    }

    fn predicate_mask(
        &self,
        predicate: &EvalExpr,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
        rt: &mut Runtime,
    ) -> Result<Column> {
        let pairs = assemble_output(
            &self.right_blocks,
            self.right_schema.as_ref().expect("candidate schema"),
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            &[],
            &[],
            self.residual_columns.as_deref(),
        )?;
        let mut held = Reservation::new(rt.memory());
        held.grow(pairs.allocated_bytes())?;
        coordinator_expr::eval_block_auto(
            predicate,
            &pairs,
            &mut EvalCtx {
                env: self.env,
                rt,
                outer: &[],
            },
        )
    }

    /** Test successive candidates only for probe rows still waiting for their first
     * true match. Rows keep their original order even if their chains finish in
     * different rounds. */
    fn existence_batch(
        &mut self,
        predicate: &EvalExpr,
        probe: &mut BlockProbe,
        limit: usize,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        let start = probe.next_row;
        let end = (start + limit).min(probe.block.rows());
        probe.next_row = end;
        let mut pending = Vec::new();
        let mut found = vec![usize::MAX; end - start];
        for row in start..end {
            let head = self.first_candidate(probe, row)?;
            if head != usize::MAX {
                pending.push((row, head));
            }
        }
        let mut held = Reservation::new(rt.memory());
        held.grow(
            (found.capacity() * size_of::<usize>()
                + pending.capacity() * size_of::<(usize, usize)>()) as u64,
        )?;
        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        let mut indices = Vec::new();
        let mut staged = Reservation::new(rt.memory());
        let mut lookahead = 1;
        while !pending.is_empty() {
            rt.check_deadline()?;
            let per_row = (limit / pending.len()).clamp(1, lookahead);
            lookahead = (lookahead * 2).min(limit);
            for (row, next) in &mut pending {
                for _ in 0..per_row {
                    let index = *next;
                    left_rows.push(*row as u32);
                    right_rows.push(Some(self.all_right_rows[index]));
                    indices.push(index);
                    *next = self.next_rows[index];
                    if *next == usize::MAX {
                        break;
                    }
                }
            }
            let bytes = left_rows.capacity() * size_of::<u32>()
                + right_rows.capacity() * size_of::<Option<(u32, u32)>>()
                + indices.capacity() * size_of::<usize>();
            staged.grow(bytes as u64 - staged.bytes())?;
            let mask = self.predicate_mask(predicate, &probe.block, &left_rows, &right_rows, rt)?;
            let mut mask_held = Reservation::new(rt.memory());
            mask_held.grow(mask.allocated_bytes())?;
            for (i, (&row, &index)) in left_rows.iter().zip(&indices).enumerate() {
                let first = &mut found[row as usize - start];
                if *first == usize::MAX && mask.truth(i) == Some(true) {
                    *first = index;
                }
            }
            pending.retain(|(row, next)| *next != usize::MAX && found[*row - start] == usize::MAX);
            left_rows.clear();
            right_rows.clear();
            indices.clear();
        }
        let semi = matches!(self.join_type, JoinType::Semi);
        for (offset, index) in found.into_iter().enumerate() {
            if (index != usize::MAX) == semi {
                left_rows.push((start + offset) as u32);
                right_rows.push((index != usize::MAX).then(|| self.all_right_rows[index]));
            }
        }
        self.residual_output(&probe.block, &left_rows, &right_rows, rt)
    }

    fn residual_output(
        &self,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
        rt: &Runtime,
    ) -> Result<Option<Block>> {
        if left_rows.is_empty() {
            return Ok(None);
        }
        let output = self.output(left, left_rows, right_rows)?;
        let mut held = Reservation::new(rt.memory());
        held.grow(output.allocated_bytes())?;
        Ok(Some(output.with_reservation(held)))
    }

    /** A probe row is unmatched only after its final candidate, even when its
     * duplicate chain spans several batches. */
    fn residual_batch(&mut self, predicate: &EvalExpr, rt: &mut Runtime) -> Result<Option<Block>> {
        let limit = match rt.memory().limit() {
            0 => 8192,
            bytes => (bytes.saturating_sub(rt.memory().used()) / 128).clamp(1, 8192) as usize,
        };
        let mut probe = self.probe.take().expect("active probe");
        if matches!(self.join_type, JoinType::Semi | JoinType::Anti) {
            let output = self.existence_batch(predicate, &mut probe, limit, rt)?;
            if probe.next_row < probe.block.rows() {
                self.probe = Some(probe);
            }
            return Ok(output);
        }
        let mut events = Vec::new();
        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        while events.len() < limit {
            if probe.next_match == usize::MAX {
                if probe.next_row == probe.block.rows() {
                    break;
                }
                probe.next_match = self.first_candidate(&probe, probe.next_row)?;
                probe.next_row += 1;
            }
            let row = (probe.next_row - 1) as u32;
            let index = probe.next_match;
            if index != usize::MAX {
                left_rows.push(row);
                right_rows.push(Some(self.all_right_rows[index]));
                probe.next_match = self.next_rows[index];
            }
            events.push((row, index, probe.next_match == usize::MAX));
        }
        let mut held = Reservation::new(rt.memory());
        held.grow(
            (events.capacity() * size_of::<(u32, usize, bool)>()
                + left_rows.capacity() * size_of::<u32>()
                + right_rows.capacity() * size_of::<Option<(u32, u32)>>()) as u64,
        )?;
        let mask = if left_rows.is_empty() {
            None
        } else {
            let mask = self.predicate_mask(predicate, &probe.block, &left_rows, &right_rows, rt)?;
            held.grow(mask.allocated_bytes())?;
            Some(mask)
        };
        left_rows.clear();
        right_rows.clear();
        let mut at = 0;
        for (row, index, last) in events {
            if index != usize::MAX {
                if mask.as_ref().expect("candidate mask").truth(at) == Some(true) {
                    left_rows.push(row);
                    right_rows.push(Some(self.all_right_rows[index]));
                    self.residual_matched = true;
                    self.matched_right[index] = true;
                }
                at += 1;
            }
            if last {
                if !self.residual_matched
                    && matches!(self.join_type, JoinType::Left | JoinType::Full)
                {
                    left_rows.push(row);
                    right_rows.push(None);
                }
                self.residual_matched = false;
            }
        }
        let result = self.residual_output(&probe.block, &left_rows, &right_rows, rt)?;
        if probe.next_row < probe.block.rows() || probe.next_match != usize::MAX {
            self.probe = Some(probe);
        }
        Ok(result)
    }

    fn cancel_tasks(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        let tasks = std::mem::take(&mut self.tasks);
        let mut finished = Vec::with_capacity(tasks.len());
        for task in tasks {
            drop(task.blocks);
            finished.push(task.finished);
        }
        for result in finished {
            let _ = crate::worker::WorkerPool::receive(&result);
        }
    }

    fn next_parallel(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            if self.tasks.is_empty() {
                if self.right_schema.is_none() {
                    while self.left.next_block(rt)?.is_some() {
                        rt.check_deadline()?;
                    }
                    self.done = true;
                    return Ok(None);
                }
                let build = self.parallel_probe.as_ref().expect("parallel join build");
                let workers = build.slots.0;
                let mut blocks = Vec::with_capacity(workers);
                for _ in 0..workers {
                    rt.check_deadline()?;
                    let next = match self.prefetched_probe.take() {
                        Some(block) => Some(block),
                        None => self.left.next_block(rt)?,
                    };
                    match next {
                        Some(block) => blocks.push(block),
                        None => break,
                    }
                }
                if blocks.is_empty() {
                    self.done = true;
                    return Ok(None);
                }
                for block in blocks {
                    self.sample_packed_filter(&block, rt)?;
                    let build = self
                        .parallel_probe
                        .as_ref()
                        .expect("parallel join build")
                        .clone();
                    let filter = self.packed_filter;
                    let (send, blocks) = mpsc::sync_channel(1);
                    let (done, finished) = mpsc::channel();
                    crate::worker::WorkerPool::spawn(move || {
                        let result = build.probe(block, filter, send);
                        let _ = done.send(result);
                    });
                    self.tasks.push_back(ProbeTask { blocks, finished });
                }
            }
            let received = crate::worker::WorkerPool::receive(
                &self.tasks.front().expect("task present").blocks,
            );
            match received {
                Ok(Ok(block)) => return Ok(Some(block)),
                Ok(Err(error)) => {
                    self.cancel_tasks();
                    return Err(error);
                }
                Err(_) => {
                    let task = self.tasks.pop_front().expect("task present");
                    match crate::worker::WorkerPool::receive(&task.finished) {
                        Ok(Ok(())) => continue,
                        Ok(Err(error)) => {
                            self.cancel_tasks();
                            return Err(error);
                        }
                        Err(_) => {
                            self.cancel_tasks();
                            return Err(coordinator_types::Error::internal(
                                "parallel join worker stopped without a result",
                            ));
                        }
                    }
                }
            }
        }
    }

    fn right_unmatched(&mut self, rt: &Runtime) -> Result<Option<Block>> {
        if self.right_unmatched_done {
            return Ok(None);
        }
        let (addresses, blocks, shared) = match &self.parallel_probe {
            Some(build) => (
                &build.all_right_rows[..],
                &build.right_blocks[..],
                build.matched_right.as_deref(),
            ),
            None => (&self.all_right_rows[..], &self.right_blocks[..], None),
        };
        let mut right_rows = Vec::new();
        let limit = if self.residual.is_some() {
            match rt.memory().limit() {
                0 => 8192,
                bytes => (bytes.saturating_sub(rt.memory().used()) / 128).clamp(1, 8192) as usize,
            }
        } else {
            8192
        };
        while self.unmatched_position < addresses.len() && right_rows.len() < limit {
            let index = self.unmatched_position;
            if index.is_multiple_of(4096) {
                rt.check_deadline()?;
            }
            self.unmatched_position += 1;
            let matched = shared.map_or_else(
                || self.matched_right[index],
                |flags| flags[index].load(Ordering::Relaxed),
            );
            if !matched {
                right_rows.push(addresses[index]);
            }
        }
        self.right_unmatched_done = self.unmatched_position == addresses.len();
        if right_rows.is_empty() {
            return Ok(None);
        }
        let left = self
            .left_template
            .as_ref()
            .expect("left schema available for unmatched right rows");
        let right_schema = self.right_schema.as_ref().expect("right schema present");
        let mut columns = Vec::with_capacity(self.left_width + self.right_width);
        let mut types = Vec::with_capacity(self.left_width + self.right_width);
        for register in 0..self.left_width {
            let output_type = if self.left_fill.is_empty() {
                left.schema().types()[register].clone()
            } else {
                left.schema().types()[register].make_nullable()
            };
            types.push(output_type.clone());
            if self
                .required
                .as_ref()
                .is_some_and(|required| !required[register])
            {
                columns.push(None);
                continue;
            }
            let fill = self
                .left_fill
                .get(register)
                .cloned()
                .unwrap_or_else(|| output_type.default_value());
            columns.push(Some(Column::constant(output_type, fill, right_rows.len())));
        }
        for register in 0..self.right_width {
            let output_type = if self.right_fill.is_empty() {
                right_schema.types()[register].clone()
            } else {
                right_schema.types()[register].make_nullable()
            };
            types.push(output_type.clone());
            if self
                .required
                .as_ref()
                .is_some_and(|required| !required[self.left_width + register])
            {
                columns.push(None);
                continue;
            }
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(right_rows.len());
            for (block, row) in &right_rows {
                match blocks[*block as usize].columns()[register].as_ref() {
                    Some(column) => output.push_column_row(column, *row as usize)?,
                    None => output.push_default(),
                }
            }
            columns.push(Some(Column::new(Arc::new(output))));
        }
        let block = Block::new(Arc::new(BlockSchema::new(types)), columns, right_rows.len())?;
        let block = reorder_output(block, self.left_width, self.swap_output)?;
        if self.residual.is_some() {
            let mut held = Reservation::new(rt.memory());
            held.grow(block.allocated_bytes())?;
            return Ok(Some(block.with_reservation(held)));
        }
        Ok(Some(block))
    }

    fn output(
        &self,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
    ) -> Result<Block> {
        let block = assemble_output(
            &self.right_blocks,
            self.right_schema.as_ref().expect("matched right schema"),
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            self.left_fill,
            self.right_fill,
            self.required.as_deref(),
        )?;
        reorder_output(block, self.left_width, self.swap_output)
    }
}

fn reorder_output(block: Block, left_width: usize, swap: bool) -> Result<Block> {
    if !swap {
        return Ok(block);
    }
    let mut types = block.schema().types()[left_width..].to_vec();
    types.extend_from_slice(&block.schema().types()[..left_width]);
    let mut columns = block.columns()[left_width..].to_vec();
    columns.extend_from_slice(&block.columns()[..left_width]);
    Block::new(Arc::new(BlockSchema::new(types)), columns, block.rows())
}

/** A contiguous probe run shares its source columns without building an address vector. */
fn match_selection(rows: &[u32], source_rows: usize) -> RowSelection {
    if let (Some(&first), Some(&last)) = (rows.first(), rows.last())
        && last
            .checked_sub(first)
            .is_some_and(|span| span as usize + 1 == rows.len())
        && rows.windows(2).all(|w| w[0].checked_add(1) == Some(w[1]))
    {
        if first == 0 && rows.len() == source_rows {
            return RowSelection::All;
        }
        if let Some(end) = last.checked_add(1) {
            return RowSelection::range(first..end);
        }
    }
    RowSelection::indices(rows.to_vec())
}

/** Widen matched numeric rows to the outer join's nullable type in one pass. */
fn matched_nullable(column: &Column, selection: &RowSelection) -> Result<Option<Column>> {
    let rows = selection.len(column.len());
    if let Some(value) = column.constant_value() {
        return Ok(Some(Column::constant(
            column.data_type().make_nullable(),
            value.clone(),
            rows,
        )));
    }
    let Some((buffer, source)) = column.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    if view.nulls.is_some() {
        return Ok(None);
    }
    macro_rules! gather {
        ($values:expr, $constructor:ident) => {{
            let positions = source.select(selection, buffer.len());
            let values = match positions {
                RowSelection::All => $values.to_vec(),
                RowSelection::Range { start, end } => {
                    $values[start as usize..end as usize].to_vec()
                }
                RowSelection::Indices(rows) => rows.iter().map(|&i| $values[i as usize]).collect(),
            };
            ColumnBuffer::$constructor(values)
        }};
    }
    let values = match (column.data_type(), view.values) {
        (DataType::UInt64, ColumnView::UInt64(v)) => gather!(v, from_u64),
        (DataType::Int64, ColumnView::Int64(v)) => gather!(v, from_i64),
        (DataType::Float64, ColumnView::Float64(v)) => gather!(v, from_f64),
        _ => return Ok(None),
    };
    Ok(Some(Column::new(Arc::new(
        values.with_numeric_nulls(vec![0; rows])?,
    ))))
}

#[allow(clippy::too_many_arguments)]
fn assemble_output(
    right_blocks: &[Block],
    right_schema: &Arc<BlockSchema>,
    left_width: usize,
    right_width: usize,
    left: &Block,
    left_rows: &[u32],
    right_rows: &[Option<(u32, u32)>],
    left_fill: &[Value],
    right_fill: &[Value],
    required: Option<&[bool]>,
) -> Result<Block> {
    let rows = left_rows.len();
    let left_selection = match_selection(left_rows, left.rows());
    let mut columns = Vec::with_capacity(left_width + right_width);
    let mut types = Vec::with_capacity(left_width + right_width);
    for register in 0..left_width {
        let output_type = if left_fill.is_empty() {
            left.schema().types()[register].clone()
        } else {
            left.schema().types()[register].make_nullable()
        };
        let source_type = &left.schema().types()[register];
        if required.is_some_and(|required| !required[register]) {
            columns.push(None);
            types.push(output_type);
            continue;
        }
        if source_type == &output_type {
            columns.push(
                left.columns()[register]
                    .as_ref()
                    .map(|column| column.selected(left_selection.clone())),
            );
        } else if let Some(column) = &left.columns()[register]
            && let Some(nullable) = matched_nullable(column, &left_selection)?
        {
            columns.push(Some(nullable));
        } else {
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(rows);
            for &row in left_rows {
                match left.columns()[register].as_ref() {
                    Some(column) => output.push_column_row(column, row as usize)?,
                    None => output.push_default(),
                }
            }
            columns.push(Some(Column::new(Arc::new(output))));
        }
        types.push(output_type);
    }
    let same_block = right_rows
        .first()
        .and_then(|first| first.map(|(block, _)| block))
        .filter(|first| {
            right_rows
                .iter()
                .all(|address| address.map(|(block, _)| block) == Some(*first))
        });
    let right_selection = same_block.map(|_| {
        RowSelection::indices(
            right_rows
                .iter()
                .filter_map(|address| address.map(|(_, row)| row))
                .collect::<Vec<_>>(),
        )
    });
    for register in 0..right_width {
        let output_type = if right_fill.is_empty() {
            right_schema.types()[register].clone()
        } else {
            right_schema.types()[register].make_nullable()
        };
        types.push(output_type.clone());
        if required.is_some_and(|required| !required[left_width + register]) {
            columns.push(None);
            continue;
        }
        let column = if let (Some(block_index), Some(selection)) = (same_block, &right_selection)
            && let Some(column) = &right_blocks[block_index as usize].columns()[register]
        {
            if right_schema.types()[register] == output_type {
                Some(column.selected(selection.clone()))
            } else if let Some(nullable) = matched_nullable(column, selection)? {
                Some(nullable)
            } else {
                let mut output = ColumnBuffer::new(&output_type);
                output.reserve(rows);
                output.extend_column(&column.selected(selection.clone()))?;
                Some(Column::new(Arc::new(output)))
            }
        } else {
            let mut output = ColumnBuffer::new(&output_type);
            output.reserve(right_rows.len());
            for address in right_rows {
                let Some((block, row)) = address else {
                    output.push(
                        right_fill
                            .get(register)
                            .cloned()
                            .unwrap_or_else(|| output_type.default_value()),
                    )?;
                    continue;
                };
                match &right_blocks[*block as usize].columns()[register] {
                    Some(column) => output.push_column_row(column, *row as usize)?,
                    None => output.push_default(),
                }
            }
            Some(Column::new(Arc::new(output)))
        };
        columns.push(column);
    }
    Block::new(Arc::new(BlockSchema::new(types)), columns, rows)
}

type PackedProbeKeys = (Arc<PackedJoinIndex>, Arc<[(EvalExpr, DataType)]>);

#[derive(Clone)]
struct ParallelProbe {
    slots: Arc<crate::worker::WorkerSlots>,
    left_register: usize,
    packed: Option<PackedProbeKeys>,
    left_fill: Arc<[Value]>,
    right_fill: Arc<[Value]>,
    right_blocks: Arc<[Block]>,
    right_schema: Arc<BlockSchema>,
    left_width: usize,
    right_width: usize,
    residual: Option<Arc<EvalExpr>>,
    numeric_residual: Option<(usize, usize, coordinator_types::ComparisonOp, bool)>,
    session: crate::runtime::WorkerSession,
    now_ns: i128,
    process: Option<Arc<QueryStatus>>,
    required: Option<Arc<[bool]>>,
    swap_output: bool,
    join_type: JoinType,
    matched_right: Option<Arc<Vec<AtomicBool>>>,
    runtime_range: Option<(u64, u64)>,
    table: Arc<IntegerIndex>,
    next_rows: Arc<[usize]>,
    all_right_rows: Arc<[(u32, u32)]>,
    memory: MemoryTracker,
    cancel: Arc<AtomicBool>,
    deadline: Option<std::time::Instant>,
}

/** Borrow contiguous native values once per probe block; selected inputs retain their mapping. */
fn contiguous<'a, T>(values: &'a [T], rows: &RowSelection) -> Option<&'a [T]> {
    match rows {
        RowSelection::All => Some(values),
        RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
        RowSelection::Indices(_) => None,
    }
}

struct FloatOperand<'a> {
    source: &'a Column,
    dense: Option<&'a [f64]>,
}

impl<'a> FloatOperand<'a> {
    fn new(source: &'a Column) -> Self {
        let dense = source.buffer().and_then(|(b, rows)| match b.view().values {
            ColumnView::Float64(values) => contiguous(values, rows),
            _ => None,
        });
        Self { source, dense }
    }
    fn at(&self, row: usize) -> f64 {
        self.dense.map_or_else(
            || self.source.as_f64(row).expect("Float64 join operand"),
            |v| v[row],
        )
    }
}

impl ParallelProbe {
    fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        Ok(())
    }

    fn emit(
        &self,
        sender: &mpsc::SyncSender<Result<Block>>,
        left: &Block,
        left_rows: &[u32],
        right_rows: &[Option<(u32, u32)>],
    ) -> Result<bool> {
        let block = assemble_output(
            &self.right_blocks,
            &self.right_schema,
            self.left_width,
            self.right_width,
            left,
            left_rows,
            right_rows,
            &self.left_fill,
            &self.right_fill,
            self.required.as_deref(),
        )?;
        let block = if let Some(predicate) = &self.residual {
            let mut ctx = super::parallel::WorkerCtx::new(0)
                .with_session(&self.session)
                .with_now_ns(self.now_ns)
                .with_resources(self.memory.clone(), self.deadline, self.process.clone());
            let filtered = super::block::filtered(&block, predicate, &mut ctx)?;
            if filtered.is_empty() {
                return Ok(true);
            }
            filtered
        } else {
            block
        };
        let block = reorder_output(block, self.left_width, self.swap_output)?;
        let mut held = Reservation::new(&self.memory);
        held.grow(block.allocated_bytes())?;
        let block = block.with_reservation(held);
        Ok(sender.send(Ok(block)).is_ok())
    }

    fn probe(
        &self,
        left: Block,
        filter: bool,
        sender: mpsc::SyncSender<Result<Block>>,
    ) -> Result<()> {
        let _thread = self.process.as_ref().map(QueryStatus::enter_thread);
        let capacity = left.rows().min(65_536);
        let mut left_rows = Vec::with_capacity(capacity);
        let mut right_rows = Vec::with_capacity(capacity);
        let direct = self
            .packed
            .is_none()
            .then(|| left.column(self.left_register))
            .transpose()?;
        let mut scratch = Vec::new();
        let mut key_memory = Reservation::new(&self.memory);
        let packed_keys = if let Some((_, inputs)) = &self.packed {
            let mut ctx = super::parallel::WorkerCtx::new(0)
                .with_session(&self.session)
                .with_now_ns(self.now_ns)
                .with_resources(self.memory.clone(), self.deadline, self.process.clone());
            let mut columns = Vec::with_capacity(inputs.len());
            for (expr, ty) in inputs.iter() {
                let key = eval_block(expr, ty, &left, &mut ctx)?;
                if !matches!(expr, EvalExpr::Column(_)) {
                    key_memory.grow(key.allocated_bytes())?;
                }
                columns.push(key);
            }
            Some(columns)
        } else {
            None
        };
        let dense_pair = packed_keys.as_deref().and_then(|keys| {
            let pair = self.packed.as_ref()?.0.pair.as_ref()?;
            let [key, value] = keys else { return None };
            let (k, kp) = key.buffer()?;
            let (v, vp) = value.buffer()?;
            let (k, v) = (k.view(), v.view());
            if k.nulls.is_some() || v.nulls.is_some() {
                return None;
            }
            let (ColumnView::UInt64(k), ColumnView::Float64(v)) = (k.values, v.values) else {
                return None;
            };
            Some((pair, kp.contiguous(k)?, vp.contiguous(v)?))
        });

        let unsigned_keys =
            direct
                .and_then(|column| column.buffer())
                .and_then(|(buffer, positions)| {
                    let view = buffer.view();
                    if let ColumnView::UInt64(values) = view.values
                        && view.nulls.is_none()
                    {
                        Some((values, positions))
                    } else {
                        None
                    }
                });
        // A unique integer key maps to at most one build row. A filtered probe
        // block can read its selected keys directly without following duplicate links.
        if matches!(self.join_type, JoinType::Inner)
            && self.numeric_residual.is_none()
            && self.matched_right.is_none()
            && let Some((keys, positions)) = unsigned_keys
            && let IntegerIndex::Dense {
                base,
                heads,
                unique: true,
            } = self.table.as_ref()
        {
            for row in 0..left.rows() {
                if row % 256 == 0 {
                    self.check()?;
                }
                let key = keys[positions.source_row(row)];
                let head = IntegerIndex::dense_head(*base, heads, key);
                if head == usize::MAX {
                    continue;
                }
                left_rows.push(row as u32);
                right_rows.push(Some(self.all_right_rows[head]));
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                }
            }
            if !left_rows.is_empty() {
                self.emit(&sender, &left, &left_rows, &right_rows)?;
            }
            return Ok(());
        }
        let dense_keys = unsigned_keys.and_then(|(values, positions)| positions.contiguous(values));
        let dense_index = match self.table.as_ref() {
            IntegerIndex::Dense { base, heads, .. } => Some((*base, heads.as_slice())),
            _ => None,
        };
        let residual = self
            .numeric_residual
            .map(|(p, b, op, rev)| -> Result<_> {
                Ok((
                    FloatOperand::new(left.column(p)?),
                    self.right_blocks
                        .iter()
                        .map(|block| block.column(b).map(FloatOperand::new))
                        .collect::<Result<Vec<_>>>()?,
                    op,
                    rev,
                ))
            })
            .transpose()?;
        for row in 0..left.rows() {
            if row % 256 == 0 {
                self.check()?;
            }
            let mut current = if let Some((pair, keys, values)) = dense_pair {
                pair.first(keys[row], values[row].to_bits())
            } else if let (Some((base, heads)), Some((keys, positions))) =
                (dense_index, unsigned_keys)
            {
                IntegerIndex::dense_head(base, heads, keys[positions.source_row(row)])
            } else if let Some(keys) = dense_keys {
                self.table.first(keys[row])
            } else if let Some(keys) = direct {
                match integer_value(keys, row)? {
                    Some(key)
                        if self
                            .runtime_range
                            .is_none_or(|(min, max)| key >= min && key <= max) =>
                    {
                        self.table.first(key)
                    }
                    _ => usize::MAX,
                }
            } else {
                let (table, _) = self.packed.as_ref().unwrap();
                table.probe(
                    packed_keys.as_ref().unwrap().iter(),
                    row,
                    &mut scratch,
                    filter,
                )?
            };
            let unmatched = current == usize::MAX;
            if !unmatched && matches!(self.join_type, JoinType::Anti) {
                continue;
            }
            let probe_value = residual.as_ref().map(|(probe, ..)| probe.at(row));
            while current != usize::MAX {
                if let Some(matched) = &self.matched_right
                    && !matched[current].load(Ordering::Relaxed)
                {
                    matched[current].store(true, Ordering::Relaxed);
                }
                if let (Some(mut a), Some((_, build, op, reverse))) = (probe_value, &residual) {
                    let (b, r) = self.all_right_rows[current];
                    let mut b = build[b as usize].at(r as usize);
                    if *reverse {
                        std::mem::swap(&mut a, &mut b);
                    }
                    use coordinator_types::ComparisonOp::*;
                    let keep = match op {
                        Equals => a == b,
                        NotEquals => a != b,
                        Less => a < b,
                        Greater => a > b,
                        LessOrEquals => a <= b,
                        GreaterOrEquals => a >= b,
                    };
                    if !keep {
                        current = self.next_rows[current];
                        continue;
                    }
                }
                left_rows.push(row as u32);
                right_rows.push(Some(self.all_right_rows[current]));
                current = if matches!(self.join_type, JoinType::Semi) {
                    usize::MAX
                } else {
                    self.next_rows[current]
                };
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                    self.check()?;
                }
            }
            if unmatched
                && matches!(
                    self.join_type,
                    JoinType::Left | JoinType::Full | JoinType::Anti
                )
            {
                left_rows.push(row as u32);
                right_rows.push(None);
                if left_rows.len() == 65_536 {
                    if !self.emit(&sender, &left, &left_rows, &right_rows)? {
                        return Ok(());
                    }
                    left_rows.clear();
                    right_rows.clear();
                    self.check()?;
                }
            }
        }
        if !left_rows.is_empty() {
            self.emit(&sender, &left, &left_rows, &right_rows)?;
        }
        Ok(())
    }
}

impl BlockHashJoin<'_> {
    fn output_schema(&self) -> Option<Arc<BlockSchema>> {
        let left = self.left_template.as_ref()?;
        let right = self.right_schema.as_ref()?;
        let mut types = Vec::with_capacity(self.left_width + self.right_width);
        for register in 0..self.left_width {
            let ty = &left.schema().types()[register];
            types.push(if self.left_fill.is_empty() {
                ty.clone()
            } else {
                ty.make_nullable()
            });
        }
        for register in 0..self.right_width {
            let ty = &right.types()[register];
            types.push(if self.right_fill.is_empty() {
                ty.clone()
            } else {
                ty.make_nullable()
            });
        }
        if self.swap_output {
            let mut original = types[self.left_width..].to_vec();
            original.extend_from_slice(&types[..self.left_width]);
            types = original;
        }
        Some(Arc::new(BlockSchema::new(types)))
    }
}

impl BlockCursor for BlockHashJoin<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.output_schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            if matches!(self.join_type, JoinType::Right | JoinType::Full) {
                return self.right_unmatched(rt);
            }
            return Ok(None);
        }
        if !self.built {
            self.build(rt)?;
        }
        if self.parallel_probe.is_some() {
            if let Some(block) = self.next_parallel(rt)? {
                return Ok(Some(block));
            }
            if matches!(self.join_type, JoinType::Right | JoinType::Full)
                && !self.right_unmatched_done
            {
                return self.right_unmatched(rt);
            }
            return Ok(None);
        }
        let capacity = if self.residual.is_some() { 0 } else { 65_536 };
        let mut left_rows = Vec::with_capacity(capacity);
        let mut right_rows = Vec::with_capacity(capacity);
        loop {
            if self.probe.is_none() {
                let next = match self.prefetched_probe.take() {
                    Some(block) => Some(block),
                    None => self.left.next_block(rt)?,
                };
                let Some(block) = next else {
                    self.done = true;
                    if matches!(self.join_type, JoinType::Right | JoinType::Full)
                        && !self.right_unmatched_done
                    {
                        return self.right_unmatched(rt);
                    }
                    return Ok(None);
                };
                if self.left_template.is_none() {
                    self.left_template = Some(block.slice(0..0)?);
                }
                self.sample_packed_filter(&block, rt)?;
                let keys = if self.direct.is_none() {
                    eval_join_columns(rt, self.env, self.left_keys, self.key_types, &block)?
                } else {
                    Vec::new()
                };
                self.probe = Some(BlockProbe {
                    block,
                    keys,
                    next_row: 0,
                    next_match: usize::MAX,
                });
            }
            if let Some(predicate) = self.residual {
                rt.check_deadline()?;
                if let Some(block) = self.residual_batch(predicate, rt)? {
                    return Ok(Some(block));
                }
                continue;
            }
            let probe = self.probe.as_mut().expect("probe initialized");
            if probe.next_match == usize::MAX && probe.next_row >= probe.block.rows() {
                self.probe = None;
                continue;
            }
            if probe.next_match == usize::MAX {
                let row = probe.next_row;
                if row.is_multiple_of(256) {
                    rt.check_deadline()?;
                }
                probe.next_row += 1;
                probe.next_match = if let Some((left_register, _)) = self.direct {
                    match integer_value(probe.block.column(left_register)?, row)? {
                        Some(key)
                            if self
                                .runtime_range
                                .is_none_or(|(min, max)| key >= min && key <= max) =>
                        {
                            self.direct_table.first(key)
                        }
                        _ => usize::MAX,
                    }
                } else if let Some(table) = &self.packed_table {
                    table.probe(
                        probe.keys.iter(),
                        row,
                        &mut self.packed_key,
                        self.packed_filter,
                    )?
                } else if block_join_key(&probe.keys, row, self.key_collations, &mut self.probe_key)
                {
                    self.table
                        .get(self.probe_key.as_slice())
                        .map_or(usize::MAX, |(first, _)| *first)
                } else {
                    usize::MAX
                };
                if probe.next_match == usize::MAX {
                    if matches!(
                        self.join_type,
                        JoinType::Left | JoinType::Full | JoinType::Anti
                    ) {
                        left_rows.push((probe.next_row - 1) as u32);
                        right_rows.push(None);
                        if left_rows.len() == 65_536 || probe.next_row >= probe.block.rows() {
                            let left = probe.block.clone();
                            return self.output(&left, &left_rows, &right_rows).map(Some);
                        }
                    }
                    if !left_rows.is_empty() && probe.next_row >= probe.block.rows() {
                        let left = probe.block.clone();
                        return self.output(&left, &left_rows, &right_rows).map(Some);
                    }
                    continue;
                }
            }
            if matches!(self.join_type, JoinType::Anti) {
                probe.next_match = usize::MAX;
                if !left_rows.is_empty() && probe.next_row >= probe.block.rows() {
                    let left = probe.block.clone();
                    return self.output(&left, &left_rows, &right_rows).map(Some);
                }
                continue;
            }
            while probe.next_match != usize::MAX && left_rows.len() < 65_536 {
                left_rows.push((probe.next_row - 1) as u32);
                let right_index = probe.next_match;
                right_rows.push(Some(self.all_right_rows[right_index]));
                self.matched_right[right_index] = true;
                probe.next_match = if matches!(self.join_type, JoinType::Semi) {
                    usize::MAX
                } else {
                    self.next_rows[right_index]
                };
            }
            if left_rows.len() == 65_536
                || (probe.next_row >= probe.block.rows() && probe.next_match == usize::MAX)
            {
                let left = probe.block.clone();
                return self.output(&left, &left_rows, &right_rows).map(Some);
            }
        }
    }
}

impl Drop for BlockHashJoin<'_> {
    fn drop(&mut self) {
        if !self.tasks.is_empty() {
            self.cancel_tasks();
        }
    }
}

// ---- shared row helpers ---------------------------------------------------

/**
 * `left ++ right` — the combined join row. Width is `left.len() + right.len()`
 * (which is `WL + WR` when each side emits its declared width).
 */
fn concat(left: &[Value], right: &[Value]) -> Row {
    let mut row = Vec::with_capacity(left.len() + right.len());
    row.extend_from_slice(left);
    row.extend_from_slice(right);
    row
}

fn fill_right(left: &[Value], outer_width: usize, left_width: usize, fill: &[Value]) -> Row {
    debug_assert_eq!(
        left.len(),
        outer_width + left_width,
        "left row width matches the outer prefix plus the plan's declared WL"
    );
    let mut row = Vec::with_capacity(left.len() + fill.len());
    row.extend_from_slice(left);
    row.extend_from_slice(fill);
    row
}

/**
 * `outer ++ fill ++ right` — a right row that matched no left (`Right`/`Full`). The
 * right operand is the STANDALONE right row (built with an empty outer, so no prefix),
 * so the correlated `outer` prefix is re-prepended here and the left side filled from
 * the plan's left fill ([`Join::left_fill`], one value per left register): the combined
 * row keeps the single prefix `outer ++ fill ++ right_local`. The present right side
 * keeps its actual bytes, asserted (debug) to equal `right_width`. `outer` is empty at
 * the top level, so the shape (`fill ++ right`) is unchanged there.
 */
fn fill_left(outer: &[Value], right: &[Value], fill: &[Value], right_width: usize) -> Row {
    debug_assert_eq!(
        right.len(),
        right_width,
        "right row width matches the plan's declared WR"
    );
    let mut row = Vec::with_capacity(outer.len() + fill.len() + right.len());
    row.extend_from_slice(outer);
    row.extend_from_slice(fill);
    row.extend_from_slice(right);
    row
}

/**
 * Keep a candidate pair iff `on` (when `Some`) evaluates TRUE under three-valued
 * logic — a NULL or FALSE `on` rejects it; `on == None` (a cross product) keeps
 * every pair. `combined` is the already-assembled join row the predicate binds
 * against. The single home of the join-`on` 3VL rule, so NestedLoop, Hash, and
 * IndexNestedLoop cannot drift on it.
 *
 * # Errors
 *
 * Propagates the predicate's evaluation error.
 */
fn on_keeps(on: Option<&EvalExpr>, env: Env, rt: &mut Runtime, combined: &[Value]) -> Result<bool> {
    match on {
        None => Ok(true),
        Some(pred) => {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: combined,
            };
            Ok(truth(&eval(pred, combined, &mut ctx)?) == Some(true))
        }
    }
}

/**
 * Assemble the combined `left ++ right` row and keep it only if [`on_keeps`]. Returns
 * `Some(combined)` for a kept pair, `None` for a dropped one. Used by NestedLoop and
 * Hash, which assemble the pair here; IndexNestedLoop's combined row is pre-built by
 * its right leaf, so it calls [`on_keeps`] directly.
 *
 * # Errors
 *
 * Propagates the `on` predicate's evaluation error.
 */
fn try_pair(
    on: Option<&EvalExpr>,
    env: Env,
    rt: &mut Runtime,
    left: &[Value],
    right: &[Value],
) -> Result<Option<Row>> {
    let combined = concat(left, right);
    Ok(if on_keeps(on, env, rt, &combined)? {
        Some(combined)
    } else {
        None
    })
}

/**
 * Evaluate the equijoin key expressions against `row` into a fresh OWNED canonical key
 * vector, or `None` if ANY key value matches nothing ([`join_key`]: a NULL, as SQL `=`
 * with NULL is never true). Used by the BUILD side, where the key is moved into the table and so must
 * be owned; the probe side reuses a buffer via [`eval_cell_keys_into`]. This is a thin
 * wrapper so the actual key fold lives in ONE place (`eval_cell_keys_into`).
 *
 * # Errors
 *
 * Propagates a key expression's evaluation error.
 */
fn eval_cell_keys(
    rt: &mut Runtime,
    env: Env,
    keys: &[EvalExpr],
    collations: &[Collation],
    row: &[Value],
) -> Result<Option<Vec<CellKey>>> {
    let mut out = Vec::with_capacity(keys.len());
    Ok(eval_cell_keys_into(rt, env, keys, collations, row, &mut out)?.then_some(out))
}

/**
 * The SINGLE home of the equijoin key fold: evaluate each key expression against `row`
 * and canonicalize it into `out` (cleared first) with [`join_key`], returning `false`
 * when ANY key value matches nothing (a NULL; on a `false` return `out` is left
 * partially filled and the caller must NOT use it). The PROBE path calls this
 * directly with a REUSED buffer, so a probe row makes no per-row key allocation (the
 * capacity is retained across rows); [`eval_cell_keys`] wraps it with a fresh `Vec` for
 * the BUILD side, whose key is moved into the table. A missing collation defaults to
 * `Binary`, matching [`row_key`](crate::keys::row_key).
 *
 * # Errors
 *
 * Propagates a key expression's evaluation error; keys after an unmatchable one are not
 * evaluated.
 */
fn eval_cell_keys_into(
    rt: &mut Runtime,
    env: Env,
    keys: &[EvalExpr],
    collations: &[Collation],
    row: &[Value],
    out: &mut Vec<CellKey>,
) -> Result<bool> {
    out.clear();
    let mut ctx = EvalCtx {
        rt,
        env,
        outer: row,
    };
    for (i, k) in keys.iter().enumerate() {
        let v = eval(k, row, &mut ctx)?;
        match join_key(&v, collations.get(i).copied().unwrap_or(Collation::Binary)) {
            Some(key) => out.push(key),
            None => return Ok(false),
        }
    }
    Ok(true)
}

/**
 * `(need_left_fill, need_right_fill)` for a join flavor — an EXHAUSTIVE match so a
 * new [`JoinType`] variant is a compile error here rather than silently classifying
 * as no-fill (an inner join).
 */
fn outer_fills(t: &JoinType) -> (bool, bool) {
    match t {
        JoinType::Inner | JoinType::Asof => (false, false),
        JoinType::Left | JoinType::AsofLeft => (true, false),
        JoinType::Right | JoinType::RightAnti => (false, true),
        JoinType::Full => (true, true),
        JoinType::Cross | JoinType::Semi | JoinType::RightSemi => (false, false),
        JoinType::Anti => (true, false),
    }
}

/**
 * Phase-B step shared by NestedLoop and Hash: advance `emit_pos` to the next right
 * row that matched no left and return it NULL-filled on the left (with the `outer`
 * prefix re-prepended, via [`fill_left`]), or `None` once the unmatched-right rows are
 * exhausted. Keeps the `Right`/`Full` emission identical across the two strategies.
 */
fn next_unmatched_right(
    emit_pos: &mut usize,
    outer: &[Value],
    right_rows: &[Row],
    right_matched: &[bool],
    left_fill: &[Value],
    right_width: usize,
) -> Option<Row> {
    while *emit_pos < right_rows.len() {
        let idx = *emit_pos;
        *emit_pos += 1;
        if !right_matched[idx] {
            return Some(fill_left(outer, &right_rows[idx], left_fill, right_width));
        }
    }
    None
}

// ---- NestedLoop -----------------------------------------------------------

/**
 * Build a [`NestedLoopCursor`]: the left child now (with `outer`), the right child on
 * the first pull.
 *
 * # Errors
 *
 * Propagates the left child's build error.
 */
fn nested_loop<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&j.left, env, outer)?;
    let (need_left_fill, need_right_fill) = outer_fills(&j.join_type);
    Ok(Box::new(NestedLoopCursor {
        left,
        right_node: &j.right,
        on: j.on.as_ref(),
        join_type: &j.join_type,
        env,
        outer,
        left_width: j.left_width,
        right_width: j.right_width,
        left_fill: &j.left_fill,
        right_fill: &j.right_fill,
        need_left_fill,
        need_right_fill,
        cur_left: None,
        cur_left_matched: false,
        right_rows: Vec::new(),
        right_matched: Vec::new(),
        right_pos: 0,
        right_materialized: false,
        left_done: false,
        emit_right_pos: 0,
        held: None,
    }))
}

/**
 * Nested-loop join. The left is streamed once; the right is materialized once into
 * `right_rows` and iterated by index for every left row. `Right`/`Full` additionally use
 * `right_matched` to null-fill the right rows that matched no left after the left loop.
 */
struct NestedLoopCursor<'e> {
    /** The left (outer-loop) input, streamed once; carries the `outer` prefix. */
    left: Box<dyn RowCursor + 'e>,

    right_node: &'e coordinator_plan::PlanNode,
    /** The join predicate; `None` keeps every pair. */
    on: Option<&'e EvalExpr>,
    join_type: &'e JoinType,
    /** Read context for the children and the `on` predicate. */
    env: Env<'e>,
    /**
     * The correlated `outer` prefix (empty at the top level). It is NOT used to build
     * the right (that gets [`NO_OUTER`]) — the left spine already prepended it once —
     * it is used only to re-prepend the prefix on a `Right`/`Full` null-fill and to
     * size the `Left`/`Full` fill's debug assertion.
     */
    outer: &'e [Value],
    /** The plan's declared left width (`WL`), excluding the `outer` prefix. */
    left_width: usize,
    /** The plan's declared right width (`WR`). */
    right_width: usize,
    /** The left registers of an unmatched right row's output ([`Join::left_fill`]). */
    left_fill: &'e [Value],
    /** The right registers of an unmatched left row's output ([`Join::right_fill`]). */
    right_fill: &'e [Value],
    /** `Left`/`Full`: emit `left ++ NULLs` for a left row that matched nothing. */
    need_left_fill: bool,
    /** `Right`/`Full`: emit `outer ++ NULLs ++ right` for each unmatched right row. */
    need_right_fill: bool,

    /** The left row currently being paired; `None` between rows. */
    cur_left: Option<Row>,
    /** Whether `cur_left` has produced at least one kept pair (for `Left`/`Full`). */
    cur_left_matched: bool,

    // --- the right side, materialized once and replayed per left row ---
    /** The right side buffered once; iterated by index for every left row. */
    right_rows: Vec<Row>,
    /** Which `right_rows[i]` have been emitted in a kept pair (for `Right`/`Full`). */
    right_matched: Vec<bool>,
    /** Position within `right_rows` for the current left row. */
    right_pos: usize,
    /** Set once `materialize_right` has run (on the first pull). */
    right_materialized: bool,

    /** Set once the left input is exhausted; phase B (unmatched right rows) follows. */
    left_done: bool,
    /** Phase-B cursor over `right_rows` for the unmatched-right emission. */
    emit_right_pos: usize,
    /** The memory `right_rows` takes against the statement's budget. */
    held: Option<Reservation>,
}

impl NestedLoopCursor<'_> {
    fn materialize_right(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = build_cursor(self.right_node, self.env, NO_OUTER)?;
        let mut rows: Vec<Row> = Vec::new();
        let mut held = Reservation::new(rt.memory());
        while let Some(r) = right.next_row(rt)? {
            rt.check_deadline()?;
            held.grow(row_bytes(&r))?;
            rows.push(r);
        }
        let track_right = self.need_right_fill || matches!(self.join_type, JoinType::RightSemi);
        self.right_matched = if track_right {
            held.grow(rows.len() as u64)?;
            vec![false; rows.len()]
        } else {
            Vec::new()
        };
        self.held = Some(held);
        self.right_rows = rows;
        self.right_materialized = true;
        Ok(())
    }
}

impl RowCursor for NestedLoopCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        // Materialize the right once; every left row then iterates the same buffer.
        if !self.right_materialized {
            self.materialize_right(rt)?;
        }

        loop {
            // Ensure a current left row, positioned at the start of the right buffer.
            if self.cur_left.is_none() {
                if self.left_done {
                    break;
                }
                match self.left.next_row(rt)? {
                    None => {
                        self.left_done = true;
                        break;
                    }
                    Some(l) => {
                        self.cur_left = Some(l);
                        self.cur_left_matched = false;
                        self.right_pos = 0;
                    }
                }
            }

            // Emit the next kept pair for the current left row over the buffered right.
            while self.right_pos < self.right_rows.len() {
                let idx = self.right_pos;
                self.right_pos += 1;
                let pair = {
                    let l = self.cur_left.as_ref().expect("cur_left present");
                    try_pair(self.on, self.env, rt, l, &self.right_rows[idx])?
                };
                if let Some(row) = pair {
                    self.cur_left_matched = true;
                    if matches!(self.join_type, JoinType::RightAnti) {
                        self.right_matched[idx] = true;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::RightSemi) {
                        if self.right_matched[idx] {
                            continue;
                        }
                        self.right_matched[idx] = true;
                        return Ok(Some(row));
                    }
                    if self.need_right_fill {
                        self.right_matched[idx] = true;
                    }
                    if matches!(self.join_type, JoinType::Anti) {
                        self.right_pos = self.right_rows.len();
                        continue;
                    }
                    if matches!(self.join_type, JoinType::Semi) {
                        self.right_pos = self.right_rows.len();
                    }
                    return Ok(Some(row));
                }
            }

            // Right exhausted for this left row.
            let l = self
                .cur_left
                .take()
                .expect("cur_left present at exhaustion");
            if self.need_left_fill && !self.cur_left_matched {
                return Ok(Some(fill_right(
                    &l,
                    self.outer.len(),
                    self.left_width,
                    self.right_fill,
                )));
            }
            // Otherwise advance to the next left row.
        }

        // Phase B: right rows that matched no left (Right/Full).
        if self.need_right_fill {
            return Ok(next_unmatched_right(
                &mut self.emit_right_pos,
                self.outer,
                &self.right_rows,
                &self.right_matched,
                self.left_fill,
                self.right_width,
            ));
        }
        Ok(None)
    }
}

// ---- Hash -----------------------------------------------------------------

/**
 * Build a [`HashJoinCursor`]: the left (probe) child now, with `outer`; the right
 * (build) side is drained into the hash table on the first pull. `left_keys[i]` is
 * compared with `right_keys[i]` under `key_collations[i]`.
 *
 * # Errors
 *
 * Propagates the left child's build error.
 */
fn hash_join<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
    left_keys: &'e [EvalExpr],
    right_keys: &'e [EvalExpr],
    key_collations: &'e [Collation],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&j.left, env, outer)?;
    let (need_left_fill, need_right_fill) = outer_fills(&j.join_type);
    Ok(Box::new(HashJoinCursor {
        left,
        right_node: &j.right,
        on: j.on.as_ref(),
        join_type: &j.join_type,
        env,
        outer,
        left_keys,
        right_keys,
        key_collations,
        left_width: j.left_width,
        right_width: j.right_width,
        left_fill: &j.left_fill,
        right_fill: &j.right_fill,
        need_left_fill,
        need_right_fill,
        built: false,
        right_rows: Vec::new(),
        table: HashMap::new(),
        flat_buckets: Vec::new(),
        right_matched: Vec::new(),
        cur_left: None,
        cur_left_matched: false,
        cur_start: 0,
        cur_len: 0,
        cur_pos: 0,
        probe_key: Vec::new(),
        emit_right_pos: 0,
        held: None,
    }))
}

struct HashJoinCursor<'e> {
    /** The left (probe) input, streamed once; carries the `outer` prefix. */
    left: Box<dyn RowCursor + 'e>,

    right_node: &'e coordinator_plan::PlanNode,
    /** The residual join predicate the hash keys do not capture; `None` if none. */
    on: Option<&'e EvalExpr>,
    join_type: &'e JoinType,
    /** Read context for the children, the key expressions, and `on`. */
    env: Env<'e>,
    /**
     * The correlated `outer` prefix (empty at the top level). The right BUILD side is
     * drained with [`NO_OUTER`], so this is not used to build it; it re-prepends the
     * prefix on a `Right`/`Full` null-fill and sizes the `Left`/`Full` fill assertion.
     * The prefix on a matched pair rides along with the probing left row.
     */
    outer: &'e [Value],
    /** Equijoin key expressions evaluated against each probe (left) row. */
    left_keys: &'e [EvalExpr],
    /** Equijoin key expressions evaluated against each standalone right row. */
    right_keys: &'e [EvalExpr],
    /** Per-key collation both sides' keys are folded under (missing = `Binary`). */
    key_collations: &'e [Collation],
    /** The plan's declared left width (`WL`), excluding the `outer` prefix. */
    left_width: usize,
    /** The plan's declared right width (`WR`). */
    right_width: usize,
    /** The left registers of an unmatched right row's output ([`Join::left_fill`]). */
    left_fill: &'e [Value],
    /** The right registers of an unmatched left row's output ([`Join::right_fill`]). */
    right_fill: &'e [Value],
    /** `Left`/`Full`: emit `left ++ NULLs` for a probe row that matched nothing. */
    need_left_fill: bool,
    /** `Right`/`Full`: emit `outer ++ NULLs ++ right` for each unmatched right row. */
    need_right_fill: bool,

    /** Set once `build` has drained the right side (on the first pull). */
    built: bool,
    /** Every right row, in build order; the index space `flat_buckets`/`right_matched` use. */
    right_rows: Vec<Row>,
    /**
     * Equijoin key → the `[start, start+len)` slice of `flat_buckets` holding that
     * key's right-row indices (non-NULL-key rows only). A probe stores the matched
     * key's `(start, len)` — two `usize`s, `Copy` — instead of cloning the bucket, so
     * there is no per-probe allocation on the hottest path (see `build`).
     */
    table: HashMap<Vec<CellKey>, (usize, usize)>,
    /**
     * All buckets' `right_rows` indices concatenated, grouped by key: the range
     * `table[key]` names is contiguous here. One flat allocation shared by every
     * probe (a probe iterates its range by index, holding no borrow of it across the
     * `&mut rt` pulls — the fields it advances are plain `usize`s).
     */
    flat_buckets: Vec<usize>,
    /** Which `right_rows[i]` have been emitted (for `Right`/`Full`). */
    right_matched: Vec<bool>,

    /** The left row currently probing; `None` between rows. */
    cur_left: Option<Row>,
    /** Whether `cur_left` has produced at least one kept pair (for `Left`/`Full`). */
    cur_left_matched: bool,
    /**
     * The current left row's matching-bucket range in `flat_buckets`
     * (`cur_start .. cur_start + cur_len`) and the position within it. Plain `usize`s
     * (no owned bucket), so advancing them never conflicts with borrowing
     * `flat_buckets` / `right_rows` / `rt` in the emit loop.
     */
    cur_start: usize,
    /** Length of the current bucket range (see `cur_start`); 0 when nothing matches. */
    cur_len: usize,
    /** Next offset within the current bucket range (see `cur_start`). */
    cur_pos: usize,
    /**
     * Reused probe-key scratch: each left row's equijoin key is folded into this buffer
     * (cleared first) and the table is looked up by its SLICE, so a probe makes no
     * per-row `Vec<CellKey>` spine allocation. `HashMap<Vec<CellKey>, _>::get` accepts a
     * `&[CellKey]` and hashes it identically to the stored `Vec`, so the lookup is exact.
     * The build side still owns its keys (they are moved into the table), so only the
     * probe path reuses this — the hottest loop (once per probe row).
     */
    probe_key: Vec<CellKey>,

    /** Phase-B cursor over `right_rows` for the unmatched-right emission. */
    emit_right_pos: usize,
    /** The memory the build side takes against the statement's budget. */
    held: Option<Reservation>,
}

impl HashJoinCursor<'_> {
    /**
     * Drain the right build side once, indexing non-NULL-key rows. Built with an EMPTY
     * outer ([`NO_OUTER`]) so each stored right row is its own columns with no prefix:
     * the planner rebased every right key by `base_offset + left_width`, so the keys
     * index that standalone row, and the single `outer` prefix rides on the probing
     * left row (matched pairs) or is re-prepended by [`fill_left`] (unmatched right).
     *
     * # Errors
     *
     * Propagates the right child's build and pull errors and right-key evaluation errors;
     * `built` stays `false` in that case.
     */
    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = build_cursor(self.right_node, self.env, NO_OUTER)?;
        let mut rows: Vec<Row> = Vec::new();
        // Group right-row indices by key first, then flatten into one contiguous array
        // so a probe names its bucket by a `(start, len)` range instead of cloning a
        // per-key `Vec`. Grouping preserves each bucket's build order (ascending index),
        // so a probe emits its matches in right-input order.
        let mut groups: HashMap<Vec<CellKey>, Vec<usize>> = HashMap::new();
        let mut held = Reservation::new(rt.memory());
        while let Some(r) = right.next_row(rt)? {
            rt.check_deadline()?;
            let idx = rows.len();
            // The row and its index in a bucket; a new key also its entry in the table.
            held.grow(row_bytes(&r) + size_of::<usize>() as u64)?;
            if let Some(key) =
                eval_cell_keys(rt, self.env, self.right_keys, self.key_collations, &r)?
            {
                let bytes = row_bytes(&key) + size_of::<(usize, usize)>() as u64;
                match groups.entry(key) {
                    Entry::Occupied(bucket) => bucket.into_mut().push(idx),
                    Entry::Vacant(slot) => {
                        held.grow(bytes)?;
                        slot.insert(vec![idx]);
                    }
                }
            }
            // A NULL-key row is not indexed (unmatchable) but is still stored so a
            // Right/Full join can null-fill it in phase B.
            rows.push(r);
        }
        // Flatten: concatenate each key's indices into `flat_buckets` and record its
        // `(start, len)` range in `table`. `append` moves each bucket's elements once
        // (emptying and freeing the small per-key `Vec`), so the whole index set ends
        // up in one allocation the probe side borrows by range.
        let mut flat_buckets: Vec<usize> = Vec::with_capacity(rows.len());
        let mut table: HashMap<Vec<CellKey>, (usize, usize)> = HashMap::with_capacity(groups.len());
        for (key, mut idxs) in groups {
            let start = flat_buckets.len();
            let len = idxs.len();
            flat_buckets.append(&mut idxs);
            table.insert(key, (start, len));
        }
        // Right/Full/RightAnti/RightSemi read `right_matched`; skip the allocation for Inner/Left.
        let track_right = self.need_right_fill || matches!(self.join_type, JoinType::RightSemi);
        self.right_matched = if track_right {
            held.grow(rows.len() as u64)?;
            vec![false; rows.len()]
        } else {
            Vec::new()
        };
        self.held = Some(held);
        self.right_rows = rows;
        self.table = table;
        self.flat_buckets = flat_buckets;
        self.built = true;
        Ok(())
    }

    /**
     * Pull the next probe (left) row and set up its bucket range: fold the probe key into
     * the reused `probe_key` buffer, look the table up by SLICE (no per-probe key
     * allocation), and set `cur_start`/`cur_len`/`cur_pos`/`cur_left`. Returns `false`
     * when the left side is exhausted. Shared by `next_row` and `count_rows` so the two
     * cannot drift on the probe-key lookup. Does NOT touch `cur_left_matched` — only the
     * outer-fill path in `next_row` reads it, and it resets it itself.
     *
     * # Errors
     *
     * Propagates the left child's pull error and left-key evaluation errors.
     */
    fn load_next_probe(&mut self, rt: &mut Runtime) -> Result<bool> {
        match self.left.next_row(rt)? {
            Some(l) => {
                // A NULL left key, or a key absent from the table, matches nothing (an
                // empty range). The probe key is canonicalized the same way the build side
                // was, so a present key finds the exact bucket.
                let (start, len) = if eval_cell_keys_into(
                    rt,
                    self.env,
                    self.left_keys,
                    self.key_collations,
                    &l,
                    &mut self.probe_key,
                )? {
                    self.table
                        .get(self.probe_key.as_slice())
                        .copied()
                        .unwrap_or((0, 0))
                } else {
                    (0, 0)
                };
                self.cur_start = start;
                self.cur_len = len;
                self.cur_pos = 0;
                self.cur_left = Some(l);
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

impl RowCursor for HashJoinCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.built {
            self.build(rt)?;
        }

        loop {
            // Emit remaining matches for the current left row. `cur_start`/`cur_len`
            // name a range of `flat_buckets`; indexing it fresh each step holds no
            // borrow across `try_pair`'s `&mut rt` pulls (the range fields are `usize`),
            // so there is no per-probe bucket clone.
            while self.cur_pos < self.cur_len {
                let idx = self.flat_buckets[self.cur_start + self.cur_pos];
                self.cur_pos += 1;
                let pair = {
                    let l = self
                        .cur_left
                        .as_ref()
                        .expect("cur_left present during probe");
                    try_pair(self.on, self.env, rt, l, &self.right_rows[idx])?
                };
                if let Some(row) = pair {
                    self.cur_left_matched = true;
                    if matches!(self.join_type, JoinType::RightAnti) {
                        self.right_matched[idx] = true;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::RightSemi) {
                        if self.right_matched[idx] {
                            continue;
                        }
                        self.right_matched[idx] = true;
                        return Ok(Some(row));
                    }
                    if self.need_right_fill {
                        self.right_matched[idx] = true;
                    }
                    if matches!(self.join_type, JoinType::Anti) {
                        self.cur_pos = self.cur_len;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::Semi) {
                        self.cur_pos = self.cur_len;
                    }
                    return Ok(Some(row));
                }
            }

            // Bucket exhausted: null-fill an unmatched left row (Left/Full), then
            // advance. `take` clears cur_left so the next pull loads a new one.
            if let Some(l) = self.cur_left.take()
                && self.need_left_fill
                && !self.cur_left_matched
            {
                return Ok(Some(fill_right(
                    &l,
                    self.outer.len(),
                    self.left_width,
                    self.right_fill,
                )));
            }

            if self.load_next_probe(rt)? {
                self.cur_left_matched = false;
            } else {
                break;
            }
        }

        // Phase B: right rows that matched no left (Right/Full).
        if self.need_right_fill {
            return Ok(next_unmatched_right(
                &mut self.emit_right_pos,
                self.outer,
                &self.right_rows,
                &self.right_matched,
                self.left_fill,
                self.right_width,
            ));
        }
        Ok(None)
    }

    /**
     * Count the join's rows without materializing a combined `Row` per pair — the
     * alloc-free path a `count(*)`-over-join consumer takes (see
     * [`RowCursor::count_rows`]). For an INNER equijoin (no outer fills) the count is
     * exactly the number of matched `(probe, bucket-entry)` pairs, so it is accumulated
     * by walking each probe's bucket range and never building the pair row. A residual
     * `on` (a predicate the hash keys did not fully capture) is evaluated against a
     * REUSED scratch row, so even that case allocates no per-pair row. `Left`/`Right`/
     * `Full` additionally emit null-filled rows whose count the buckets do not capture,
     * so they defer to the default drain (correct, just not alloc-free). The pair count
     * and the `on` evaluation match [`RowCursor::next_row`]'s inner path exactly, so the
     * returned count is identical — this changes cost, not results.
     */
    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if self.need_left_fill
            || self.need_right_fill
            || matches!(
                self.join_type,
                JoinType::Semi | JoinType::RightSemi | JoinType::RightAnti
            )
        {
            let mut n = 0usize;
            while self.next_row(rt)?.is_some() {
                n += 1;
            }
            return Ok(n);
        }
        if !self.built {
            self.build(rt)?;
        }
        let mut count = 0usize;
        // Reused only for the residual-`on` case; stays empty (no allocation) otherwise.
        let mut scratch: Row = Vec::new();
        loop {
            rt.check_deadline()?;
            // Count the in-flight probe's remaining matches. A freshly built cursor has
            // `cur_left == None`, so this is skipped until the first probe is loaded; it
            // also correctly resumes if some rows were already pulled via `next_row`.
            if let Some(l) = self.cur_left.as_ref() {
                match self.on {
                    // ON fully captured by the hash keys: EVERY entry in the bucket
                    // matches (this mirrors `try_pair(None, ..)`, which never evaluates a
                    // predicate). So count the whole remaining range at once — O(1) per
                    // probe instead of one bounds-checked read + increment per pair — and
                    // skip to the range end.
                    None => {
                        count += self.cur_len - self.cur_pos;
                        self.cur_pos = self.cur_len;
                    }
                    // Residual ON the hash keys did not fully capture: evaluate it per pair
                    // against the combined row (reused `scratch` buffer), routed through
                    // `on_keeps` — the single home of the join-`on` 3VL rule — so the count
                    // path cannot drift from `next_row`/`try_pair`.
                    Some(_) => {
                        while self.cur_pos < self.cur_len {
                            let idx = self.flat_buckets[self.cur_start + self.cur_pos];
                            self.cur_pos += 1;
                            scratch.clear();
                            scratch.extend_from_slice(l);
                            scratch.extend_from_slice(&self.right_rows[idx]);
                            if on_keeps(self.on, self.env, rt, &scratch)? {
                                count += 1;
                            }
                        }
                    }
                }
            }
            // Advance to the next probe row — shared with `next_row` so the probe-key
            // lookup cannot drift.
            if !self.load_next_probe(rt)? {
                break;
            }
        }
        self.cur_left = None;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_plan::Plan;
    use coordinator_storage::StorageSet;
    use coordinator_types::DatabaseId;

    struct OneShotEmptyLeft {
        schema: Arc<BlockSchema>,
        eof_returned: bool,
    }

    impl BlockCursor for OneShotEmptyLeft {
        fn schema(&self) -> Option<Arc<BlockSchema>> {
            Some(Arc::clone(&self.schema))
        }

        fn next_block(&mut self, _rt: &mut Runtime) -> Result<Option<Block>> {
            assert!(
                !self.eof_returned,
                "BlockHashJoin must not re-poll left after EOF while draining unmatched right rows"
            );
            self.eof_returned = true;
            Ok(None)
        }
    }

    struct MultiBatchRight {
        schema: Arc<BlockSchema>,
        remaining: usize,
    }

    impl BlockCursor for MultiBatchRight {
        fn schema(&self) -> Option<Arc<BlockSchema>> {
            Some(Arc::clone(&self.schema))
        }

        fn next_block(&mut self, _rt: &mut Runtime) -> Result<Option<Block>> {
            if self.remaining == 0 {
                return Ok(None);
            }
            let count = self.remaining.min(4096);
            self.remaining -= count;
            let mut col = ColumnBuffer::new(&DataType::Int64);
            for i in 0..count {
                col.push(Value::Int64(i as i64))?;
            }
            Ok(Some(Block::new(
                Arc::clone(&self.schema),
                vec![Some(Column::new(Arc::new(col)))],
                count,
            )?))
        }
    }

    fn test_plan() -> Plan {
        Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    #[test]
    fn outer_and_anti_block_join_decline_schemaless_children() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = test_plan();
        let env = Env::new(&catalog, StorageSet { session: &session }.view(), &plan);
        let with_schema = PlanNode::Project {
            input: Box::new(PlanNode::SingleRow),
            exprs: vec![EvalExpr::Literal(Value::Int64(1))],
            types: vec![DataType::Int64],
        };
        let schemaless = PlanNode::RecursiveScan { column_count: 1 };

        for join_type in [
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::Anti,
        ] {
            for (left, right) in [
                (schemaless.clone(), with_schema.clone()),
                (with_schema.clone(), schemaless.clone()),
            ] {
                let join = Join {
                    join_type: join_type.clone(),
                    left: Box::new(left),
                    right: Box::new(right),
                    on: None,
                    strategy: JoinStrategy::Hash {
                        left_keys: vec![EvalExpr::Column(0)],
                        right_keys: vec![EvalExpr::Column(0)],
                        key_types: vec![DataType::Int64],
                        key_collations: vec![Collation::Binary],
                    },
                    left_width: 1,
                    right_width: 1,
                    left_fill: vec![Value::Null],
                    right_fill: vec![Value::Null],
                };
                assert!(
                    block_join(&join, env).expect("build ok").is_none(),
                    "{join_type:?} must fall back when a child has no upfront schema"
                );
            }
        }
    }

    #[test]
    fn serial_right_join_does_not_repoll_left_after_eof() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = test_plan();
        let env = Env::new(&catalog, StorageSet { session: &session }.view(), &plan);
        let schema = Arc::new(BlockSchema::new(vec![DataType::Int64]));
        let left_keys = [EvalExpr::Column(0)];
        let right_keys = [EvalExpr::Column(0)];
        let key_types = [DataType::Int64];
        let key_collations = [Collation::Binary];
        let left_fill = [Value::Null];
        let right_fill: [Value; 0] = [];
        let mut cursor = BlockHashJoin {
            env,
            left: Box::new(OneShotEmptyLeft {
                schema: Arc::clone(&schema),
                eof_returned: false,
            }),
            right: Some(Box::new(MultiBatchRight {
                schema: Arc::clone(&schema),
                remaining: 9000,
            })),
            left_keys: &left_keys,
            right_keys: &right_keys,
            key_types: &key_types,
            key_collations: &key_collations,
            join_type: JoinType::Right,
            left_fill: &left_fill,
            right_fill: &right_fill,
            left_width: 1,
            right_width: 1,
            direct: Some((0, 0)),
            required: None,
            residual: None,
            residual_columns: None,
            residual_matched: false,
            swap_output: false,
            build_rows: None,
            direct_table: IntegerIndex::default(),
            parallel_probe: None,
            parallel_input: false,
            probe_breaker: false,
            prefetched_probe: None,
            runtime_range: None,
            right_blocks: Vec::new(),
            right_schema: Some(Arc::clone(&schema)),
            left_template: Some(Block::new(Arc::clone(&schema), vec![None], 0).unwrap()),
            all_right_rows: Vec::new(),
            matched_right: Vec::new(),
            right_unmatched_done: false,
            unmatched_position: 0,
            table: JoinIndex::default(),
            packed_table: None,
            packed_key: Vec::new(),
            packed_sampled: 0,
            packed_sample_blocks: 0,
            packed_rejected: 0,
            packed_filter: false,
            next_rows: Vec::new(),
            probe_key: Vec::new(),
            probe: None,
            tasks: VecDeque::new(),
            cancel: Arc::new(AtomicBool::new(false)),
            built: false,
            done: false,
            held: None,
        };
        let mut rt = Runtime::new();
        let mut settings = rt.query_settings().clone();
        settings.max_workers = 1;
        rt.set_query_settings(settings);
        let mut total = 0;
        while let Some(block) = cursor.next_block(&mut rt).expect("next_block ok") {
            total += block.rows();
        }
        assert_eq!(total, 9000);
    }
}
