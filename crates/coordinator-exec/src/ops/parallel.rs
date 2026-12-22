/*!
 * `Parallel` — run a part of the plan on several threads ([`PlanNode::Parallel`]): a
 * chain `scan → (Filter | Project)*`, optionally under one `Aggregate`, `Sort`, or `Distinct`, over a
 * table whose engine splits its scan into morsels
 * ([`StorageTable::parallel_scan`](coordinator_storage::StorageTable::parallel_scan)).
 *
 * On the first pull the cursor asks the table for morsels of at least the statement's
 * `merge_min_rows_per_task` rows and starts `min(max_workers, morsels)`
 * threads. It runs the part on the statement's thread instead, as it would without the
 * node, when that is one thread, when the table does not split, or when the part runs
 * per outer row (a correlated context, which the planner does not mark but a plan may
 * still carry). The threads claim morsels in order from one counter, so each thread reads
 * its morsels in ascending order, and each runs the steps over its blocks with a context of
 * its own ([`WorkerCtx`]: the planner excludes connection-dependent subqueries and
 * nondeterministic functions; uncorrelated scalar values arrive prepared). What they
 * do with the blocks depends on the top of the part:
 *
 * * **Rows** (a chain): each morsel's blocks go to the statement's thread in order, so the
 *   rows come out in the order of one scan. A thread
 *   does not start a morsel more than `2 × threads` past the one being yielded, and stops
 *   filling one that holds [`MAX_CHUNKS`] unread chunks, so the rows in flight are
 *   bounded. A morsel's error is returned where its rows would have been: after the rows
 *   before it, and never when a `LIMIT` above stops pulling first.
 * * **Distinct**: each morsel drops its own duplicate rows before the same ordered
 *   exchange; the statement thread applies the global set, so dynamic morsel claiming
 *   cannot hide an earlier occurrence and a `LIMIT` still stops the input early.
 * * **Aggregate**: each thread folds its rows into groups of its own; the statement's
 *   thread merges the groups (an accumulator's state into another's, which the planner
 *   allows only for aggregates whose result does not depend on the order,
 *   [`AggregateFunction::merges_in_any_order`](coordinator_expr::AggregateFunction::merges_in_any_order)),
 *   orders them by their first row in one scan, which also picks the key values a
 *   collation shows, and finalizes them as the aggregation on one thread does.
 * * **Sort**: each thread sorts its rows (or keeps its first `retain` under a `LIMIT`),
 *   ties ordered by the row's place in one scan (its morsel, then its number in the
 *   morsel); the statement's thread merges the threads' runs, which gives the order of a
 *   stable sort on one thread.
 *
 * In the aggregate and sort modes an error ends a thread's work; morsels after the first
 * that failed are skipped, and of the errors the one earliest in one scan is returned,
 * the error one thread would have met first. A panic on a thread is caught and returned
 * as `INTERNAL_ERROR`. Dropping the cursor stops the threads and waits for them, so no
 * thread reads the table after the statement that started it.
 *
 * Every block and partial state a thread buffers is counted against the statement's memory
 * budget (`max_query_memory`), from every thread into the one budget. The native root consumes
 * the exchange as blocks; row decoding remains only on the legacy cursor boundary.
 *
 * A recognized vector top-k has explicit candidate phases instead of materializing full
 * rows before `Sort`: HNSW or exact fallback returns addresses and exact distances, workers
 * post-filter ANN candidates before local top-k, and the statement thread materializes only
 * the global winners. Exact prefilter evaluates the storage predicate before reading vectors
 * and scoring the surviving rows. The same phases run on the statement thread when
 * `max_workers = 1`.
 */

use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::mem::size_of;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{
    EvalContext, EvalExpr, FnContext, SortKey, SubqueryId, column_refs, eval, eval_block,
    scalar_subquery_refs,
};
use coordinator_plan::{Aggregate, PlanNode, SortingKeyScan};
use coordinator_storage::{ScanCursor, ScanMorsels, ScanRequest, VectorAddress, VectorScanMorsels};
use coordinator_system::QueryStatus;
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, NullOrder, Result, Row, SortOrder, Value, truth,
    value_bytes,
};

use crate::RowCursor;
use crate::context::{EvalCtx, PreparedSubquery};
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, column_key};
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::ops::aggregate::short_strings::ShortStrings;
use crate::ops::aggregate::{DenseGroups, GroupRows, GroupState, merge_dense_groups};
use crate::ops::scan::prepare_scan;
use crate::ops::sort::{BlockHeapItem, SortedRuns};
use crate::row::resolve_base_table;
use crate::runner::build_cursor;
use crate::runtime::{Runtime, WorkerSession};
use crate::spill::SpillManager;

/** The most rows a thread hands over at once in the rows mode: one storage granule. */
const CHUNK_ROWS: usize = 8192;

/** The most unread chunks one morsel holds in the rows mode before its thread waits. */
const MAX_CHUNKS: usize = 4;

/**
 * Build the cursor of a [`PlanNode::Parallel`] over `input`. Nothing starts here: the
 * cursor decides on its first pull, with the statement's settings, whether threads run.
 */
pub(crate) fn parallel<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
) -> Box<dyn RowCursor + 'e> {
    Box::new(ParallelCursor {
        input,
        env,
        outer,
        state: State::Pending,
        held: Vec::new(),
    })
}

/** Expose a parallel plan as blocks without routing its exchange through rows. */
pub(crate) fn block_parallel<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
) -> Box<dyn crate::BlockCursor + 'e> {
    block_parallel_cursor(input, env, schema, false)
}

pub(super) fn ordered_lookup<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
) -> Box<dyn crate::BlockCursor + 'e> {
    block_parallel_cursor(input, env, schema, true)
}

/**
 * Drive a splittable row-producing scan chain directly into persistent per-worker
 * consumers without routing blocks through an ordered exchange or wave barrier.
 *
 * Returns `Ok(None)` when `plan` cannot run on multiple morsel workers (for example
 * when `max_workers = 1`, the table does not split, or the chain holds scalar
 * subqueries); callers then fall back to pulling blocks normally.
 */
pub(crate) fn run_scan_workers<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    run_scan_workers_mode(plan, env, rt, false, init, step)
}

/**
 * Contiguous-range variant of [`run_scan_workers`] that assigns each worker a disjoint
 * ascending slice of morsels (`0..threads`) so callers can merge associative,
 * order-sensitive states (`argMin`/`argMax`) left-to-right with exact scan tie-breaking.
 */
pub(super) fn run_scan_workers_ordered<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    run_scan_workers_mode(plan, env, rt, true, init, step)
}

fn run_scan_workers_mode<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    ordered: bool,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    let inner = match plan {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let requested = rt.query_settings().workers();
    let threads = if requested > 1 {
        requested.min(crate::worker::WorkerPool::capacity().max(1))
    } else {
        requested
    };
    if threads <= 1 {
        return Ok(None);
    }
    // Unordered `UNION ALL` over same-table scans shares a single parallel table scan across
    // all arms so callers like `DirectJoinAggregate` stream every arm on all worker threads.
    if !ordered
        && let PlanNode::SetOp(set) = inner
        && matches!(set.op, coordinator_plan::SetOpKind::UnionAll)
        && set.shared_input.is_none()
    {
        let mut arms = Vec::new();
        super::setop::collect_union_all_arms(inner, &mut arms);
        if arms.len() >= 2
            && let Some((scan_node, specs)) = super::setop::try_build_shared_union_scan(&arms)
        {
            let specs = Arc::new(specs);
            let step = Arc::new(step);
            let shared_step = move |state: &mut S,
                                    block: Block,
                                    base_first: u128,
                                    ctx: &mut WorkerCtx<'_>|
                  -> Result<()> {
                if block.rows() == 0 {
                    return Ok(());
                }
                let mut scratch = Vec::new();
                for (arm_idx, arm) in specs.iter().enumerate() {
                    let filtered_block = if let Some(pred) = &arm.predicate {
                        let fb = super::block::filtered(&block, pred, ctx)?;
                        if fb.is_empty() {
                            continue;
                        }
                        fb
                    } else {
                        block.clone()
                    };
                    let mut cols = Vec::with_capacity(arm.exprs.len());
                    for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                        cols.push(Some(super::block::eval_typed_with(
                            expr,
                            ty,
                            &filtered_block,
                            ctx,
                            &mut scratch,
                        )?));
                    }
                    let arm_block =
                        Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                    let arm_first = ((arm_idx as u128) << 96) | base_first;
                    step(state, arm_block, arm_first, ctx)?;
                }
                Ok(())
            };
            return run_scan_workers_core(&scan_node, env, rt, false, init, shared_step);
        }
    }
    run_scan_workers_core(inner, env, rt, ordered, init, step)
}

fn run_scan_workers_core<S, Init, StepFn>(
    inner: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    ordered: bool,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    let requested = rt.query_settings().workers();
    let threads = if requested > 1 {
        requested.min(crate::worker::WorkerPool::capacity().max(1))
    } else {
        requested
    };
    if threads <= 1 {
        return Ok(None);
    }
    let Some((mut segment, leaf)) = Segment::split(inner) else {
        return Ok(None);
    };
    if !matches!(segment.top, Top::Rows) {
        return Ok(None);
    }
    let subquery_ids = segment.scalar_subqueries();
    if subquery_ids.iter().any(|&id| {
        env.plan
            .subqueries
            .get(id)
            .is_none_or(|sub| sub.correlated || sub.reads_working_table)
    }) {
        return Ok(None);
    }
    let helper = ParallelCursor {
        input: inner,
        env,
        outer: &[],
        state: State::Pending,
        held: Vec::new(),
    };
    let scalar_subqueries = helper.prepare_scalar_subqueries(&segment, rt)?;
    if let Some(prepared) = &scalar_subqueries {
        inline_prepared_scalars(&mut segment, prepared);
    }
    let inlined_prewhere = if scalar_subqueries.is_some() {
        helper.extract_inlined_prewhere(&segment, leaf)?
    } else {
        None
    };
    let target = rt.query_settings().merge_min_rows_per_task;
    let Some(ParallelScan {
        morsels,
        total_rows,
    }) = helper.morsels(
        leaf,
        rt,
        target,
        None,
        inlined_prewhere.as_ref().map(|(expr, _)| expr),
    )?
    else {
        return Ok(None);
    };
    if let Some((_, residual)) = inlined_prewhere {
        match residual {
            Some(expr) => segment.steps[0] = Step::Filter(expr),
            None => {
                segment.steps.remove(0);
            }
        }
    }
    if morsels.len() <= 1 {
        return Ok(None);
    }
    let Some(schema) = morsels.schema().cloned() else {
        return Ok(None);
    };
    let threads = threads.min(morsels.len());
    let segment = Arc::new(segment);
    let session = rt.worker_session();
    let process = rt.query_status();
    let now_ns = rt.now_ns();
    let deadline = rt.deadline();
    let memory = rt.memory().clone();
    let next = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(AtomicBool::new(false));
    let failed_at = Arc::new(AtomicUsize::new(usize::MAX));
    let init = Arc::new(init);
    let step = Arc::new(step);
    rt.process_total_rows(total_rows);
    let total_morsels = morsels.len();
    let jobs = (0..threads)
        .map(|worker_id| {
            let morsels = Arc::clone(&morsels);
            let schema = Arc::clone(&schema);
            let segment = Arc::clone(&segment);
            let scalar_subqueries = scalar_subqueries.clone();
            let session = session.clone();
            let process = process.clone();
            let memory = memory.clone();
            let next = Arc::clone(&next);
            let cancel = Arc::clone(&cancel);
            let failed_at = Arc::clone(&failed_at);
            let init = Arc::clone(&init);
            let step = Arc::clone(&step);
            let range_start = worker_id * total_morsels / threads;
            let range_end = (worker_id + 1) * total_morsels / threads;
            crate::pipeline::Processor::new(Vec::new(), move || {
                let _thread = process.as_ref().map(QueryStatus::enter_thread);
                let mut ctx = WorkerCtx::new(worker_id)
                    .with_session(&session)
                    .with_now_ns(now_ns)
                    .with_resources(memory, deadline, process.clone())
                    .with_scalar_subqueries(scalar_subqueries);
                let mut state = init()?;
                let mut first_err: Option<(usize, Error)> = None;
                let mut range_cur = range_start;
                loop {
                    if cancel.load(Atomic::Relaxed) {
                        break;
                    }
                    let morsel = if ordered {
                        if range_cur >= range_end {
                            break;
                        }
                        let m = range_cur;
                        range_cur += 1;
                        m
                    } else {
                        next.fetch_add(1, Atomic::Relaxed)
                    };
                    if morsel >= total_morsels || morsel >= failed_at.load(Atomic::Acquire) {
                        break;
                    }
                    let run_morsel = (|| -> Result<()> {
                        let mut cursor = morsels.open(morsel)?;
                        let mut block_in_morsel = 0u64;
                        while let Some(block) = cursor.next_block(&schema, &mut ctx)? {
                            if cancel.load(Atomic::Relaxed) {
                                break;
                            }
                            coordinator_functions::TableFunctionContext::check_deadline(&ctx)?;
                            if let Some(process) = &process {
                                process.add_read(block.rows() as u64, block.estimated_bytes());
                            }
                            Segment::apply_block(
                                &segment.steps,
                                block,
                                &mut ctx,
                                &mut |ctx, block| {
                                    let base = ((morsel as u128) << 80)
                                        | ((block_in_morsel as u128) << 48);
                                    block_in_morsel += 1;
                                    step(&mut state, block, base, ctx)?;
                                    Ok(!cancel.load(Atomic::Relaxed))
                                },
                            )?;
                        }
                        Ok(())
                    })();
                    if let Err(err) = run_morsel {
                        failed_at.fetch_min(morsel, Atomic::AcqRel);
                        cancel.store(true, Atomic::Relaxed);
                        first_err = Some((morsel, err));
                        break;
                    }
                }
                Ok((state, first_err))
            })
        })
        .collect();
    let outcomes = crate::pipeline::run(threads, jobs)?;
    let mut earliest_err: Option<(usize, Error)> = None;
    let mut states = Vec::with_capacity(outcomes.len());
    for (state, err) in outcomes {
        if let Some((morsel, error)) = err
            && earliest_err.as_ref().is_none_or(|(best, _)| morsel < *best)
        {
            earliest_err = Some((morsel, error));
        }
        states.push(state);
    }
    if let Some((_, error)) = earliest_err {
        return Err(error);
    }
    Ok(Some(states))
}

fn block_parallel_cursor<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    short_lookup: bool,
) -> Box<dyn crate::BlockCursor + 'e> {
    Box::new(ParallelBlocks {
        inner: ParallelCursor {
            input,
            env,
            outer: &[],
            state: State::Pending,
            held: Vec::new(),
        },
        schema,
        single: None,
        short_lookup,
        buffered: None,
    })
}

struct ParallelBlocks<'e> {
    inner: ParallelCursor<'e>,
    schema: Arc<BlockSchema>,
    single: Option<Box<dyn crate::BlockCursor + 'e>>,
    short_lookup: bool,
    buffered: Option<std::vec::IntoIter<Block>>,
}

impl ParallelBlocks<'_> {
    fn collect(
        schema: &Arc<BlockSchema>,
        mut next: impl FnMut(&mut Runtime) -> Result<Option<Row>>,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        let mut rows = Vec::with_capacity(CHUNK_ROWS);
        while rows.len() < CHUNK_ROWS {
            match next(rt)? {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        Block::from_rows(Arc::clone(schema), rows).map(Some)
    }

    fn distinct_block(
        rows: &mut RowsStream,
        collations: &[Collation],
        seen: &mut DistinctKeys,
        held: &mut Option<Reservation>,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        while let Some(block) = rows.next_block()? {
            let block = seen.insert_block(
                block,
                collations,
                held.get_or_insert_with(|| Reservation::batched(rt.memory())),
            )?;
            if !block.is_empty() {
                return Ok(Some(block));
            }
        }
        Ok(None)
    }
}

impl crate::BlockCursor for ParallelBlocks<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn sorted_by(&self, keys: &[coordinator_expr::SortKey]) -> bool {
        if let Some(single) = &self.single {
            return single.sorted_by(keys);
        }
        super::block::plan_sorted_by(self.inner.input, keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.short_lookup {
            self.short_lookup = false;
            self.buffered = self.inner.read_ordered_lookup(rt)?.map(Vec::into_iter);
        }
        if let Some(blocks) = &mut self.buffered {
            return Ok(blocks.next());
        }
        if let Some(single) = &mut self.single {
            return single.next_block(rt);
        }
        if let State::Pending = self.inner.state {
            self.inner.state = self.inner.start(rt)?;
        }
        if matches!(&self.inner.state, State::Single(_))
            && let Some(input) = super::block::build(self.inner.input, self.inner.env, &[])?
        {
            self.single = Some(input);
            return self
                .single
                .as_mut()
                .expect("single block input")
                .next_block(rt);
        }
        let schema = Arc::clone(&self.schema);
        match &mut self.inner.state {
            State::Pending => unreachable!("parallel state started above"),
            State::Single(cursor) => Self::collect(&schema, |rt| cursor.next_row(rt), rt),
            State::Rows(rows) => rows.next_block(),
            State::Distinct {
                rows,
                collations,
                seen,
                held,
            } => Self::distinct_block(rows, collations, seen, held, rt),
            State::Groups(rows) => rows.next_block(rt, schema),
            State::Sorted(runs) => runs.next_block(rt, schema),
            State::SortedBlocks { cursor, .. } => cursor.next_block(rt),
            State::Candidates { rows, .. } => Self::collect(&schema, |_| Ok(rows.next()), rt),
        }
    }
}

pub(crate) fn candidate_explain<'a>(
    input: &'a PlanNode,
    env: Env<'a>,
    outer: &'a [Value],
    rt: &mut Runtime,
) -> Result<Option<(String, VectorStats)>> {
    if !outer.is_empty() {
        return Ok(None);
    }
    let Some((segment, leaf)) = Segment::split(input) else {
        return Ok(None);
    };
    let Some((scan, _)) = CandidatePlan::new(&segment, leaf) else {
        return Ok(None);
    };
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let (probe, kind) = if let Some(probe) = &scan.text {
        (probe.index, "Full-text index")
    } else {
        (
            scan.vector
                .as_ref()
                .expect("candidate scan has a probe")
                .index,
            "Vector index",
        )
    };
    let name = def
        .skipping_indexes()
        .iter()
        .find(|index| index.id == probe)
        .map(|index| format!("{kind} {}.{}", scan.table, index.name))
        .unwrap_or_else(|| format!("{kind} {}.unknown", scan.table));
    let mut cursor = ParallelCursor {
        input,
        env,
        outer,
        state: State::Pending,
        held: Vec::new(),
    };
    let Some(state) = cursor.start_candidates(&segment, leaf, rt)? else {
        return Ok(None);
    };
    let State::Candidates { stats, .. } = state else {
        return Ok(None);
    };
    let name = if stats.exact {
        name.replacen("Vector index", "Exact vector scan", 1)
    } else {
        name
    };
    Ok(Some((name, stats)))
}

/** The cursor behind [`parallel`]. */
struct ParallelCursor<'e> {
    /** The part to run: the node under `Parallel`. */
    input: &'e PlanNode,
    /** The shared read context. */
    env: Env<'e>,
    /** The correlated outer row; a non-empty one runs the part on this thread. */
    outer: &'e [Value],
    /** Where the cursor is. */
    state: State<'e>,
    /** The memory the threads' groups or sorted rows hold, given back on drop. */
    held: Vec<Reservation>,
}

/** What a [`ParallelCursor`] yields its rows from. */
enum State<'e> {
    /** Not started: the first pull decides. */
    Pending,
    /** The part runs on this thread. */
    Single(Box<dyn RowCursor + 'e>),
    /** Threads stream a chain's rows. */
    Rows(RowsStream),
    /** Locally deduplicated morsels, followed by the global first-occurrence filter. */
    Distinct {
        rows: RowsStream,
        collations: Vec<Collation>,
        seen: DistinctKeys,
        held: Option<Reservation>,
    },
    /** The finalized groups of a parallel aggregation. */
    Groups(GroupRows<'e>),
    /** The merge of the threads' sorted runs. */
    Sorted(SortedRuns<'e>),
    /** Unbounded parallel columnar sort over pre-compacted blocks. */
    SortedBlocks {
        cursor: Box<dyn crate::BlockCursor + 'e>,
        buffered: VecDeque<Row>,
    },
    /** Rows materialized after the vector candidate global top-k. */
    Candidates {
        rows: std::vec::IntoIter<Row>,
        stats: VectorStats,
    },
}

impl RowCursor for ParallelCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        if let State::Pending = self.state {
            self.state = self.start(rt)?;
        }
        match &mut self.state {
            State::Pending => unreachable!("started above"),
            State::Single(cursor) => cursor.next_row(rt),
            State::Rows(stream) => stream.next_row(),
            State::Distinct {
                rows,
                collations,
                seen,
                held,
            } => loop {
                let Some(row) = rows.next_row()? else {
                    return Ok(None);
                };
                if seen.insert_row(
                    &row,
                    collations,
                    held.get_or_insert_with(|| Reservation::batched(rt.memory())),
                )? {
                    return Ok(Some(row));
                }
            },
            State::Groups(rows) => rows.next_row(rt),
            State::Sorted(merge) => merge.next_row(rt),
            State::SortedBlocks { cursor, buffered } => loop {
                if let Some(row) = buffered.pop_front() {
                    return Ok(Some(row));
                }
                let Some(block) = cursor.next_block(rt)? else {
                    return Ok(None);
                };
                if block.rows() == 0 {
                    continue;
                }
                buffered.extend(block.to_rows()?);
            },
            State::Candidates { rows, .. } => Ok(rows.next()),
        }
    }

    /**
     * The rows the part would yield. A chain with no `Filter` is counted on this thread
     * by its scan, which an engine may answer without reading a row; anything else is
     * pulled and counted.
     */
    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        rt.check_deadline()?;
        if let State::Pending = self.state
            && counts_without_reading(self.input)
        {
            return build_cursor(self.input, self.env, self.outer)?.count_rows(rt);
        }
        let mut n = 0;
        while self.next_row(rt)?.is_some() {
            n += 1;
        }
        Ok(n)
    }
}

/** Whether `node` is a chain of `Project`s over a scan, whose count is the scan's. */
fn counts_without_reading(node: &PlanNode) -> bool {
    match node {
        PlanNode::Project { input, .. } => counts_without_reading(input),
        PlanNode::SeqScan(_) => true,
        PlanNode::SortingKeyScan(scan) => scan.prewhere.is_none(),
        _ => false,
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct VectorStats {
    pub candidates: u64,
    pub rescored: u64,
    pub after_filter: u64,
    pub materialized_granules: u64,
    pub search_rounds: u64,
    pub exact: bool,
    pub selectivity: Option<f64>,
}

const AUTO_PREFILTER_SELECTIVITY: f64 = 0.01;

fn automatic_candidates(base: u64, retain: usize, selectivity: f64, rows: Option<u64>) -> u64 {
    let needed = (retain as f64 * 1.5 / selectivity).ceil();
    let estimated = if needed.is_finite() && needed < u64::MAX as f64 {
        needed as u64
    } else {
        u64::MAX
    };
    let limit = base.max(estimated);
    rows.map_or(limit, |rows| limit.min(rows.max(base)))
}

fn candidate_filter(plan: &CandidatePlan) -> Option<EvalExpr> {
    let mut filters = plan.filters.iter().cloned();
    let mut predicate = filters.next()?;
    for next in filters {
        predicate = EvalExpr::And(Box::new(predicate), Box::new(next));
    }
    Some(predicate)
}

#[derive(Clone)]
struct CandidatePlan {
    filters: Vec<EvalExpr>,
    project: Vec<EvalExpr>,
    filter_columns: Vec<usize>,
    output_columns: Vec<usize>,
    score_output: Option<usize>,
    score_column: Option<usize>,
    retain: usize,
    order: SortOrder,
}

impl CandidatePlan {
    fn new<'a>(segment: &Segment, leaf: &'a PlanNode) -> Option<(&'a SortingKeyScan, Self)> {
        let PlanNode::SortingKeyScan(scan) = leaf else {
            return None;
        };
        if scan.vector.is_none() && scan.text.is_none() {
            return None;
        }
        let Top::Sort {
            keys,
            retain: Some(retain),
            ..
        } = &segment.top
        else {
            return None;
        };
        let [key] = keys.as_slice() else {
            return None;
        };
        let Some((Step::Project { exprs: project, .. }, filters)) = segment.steps.split_last()
        else {
            return None;
        };
        let EvalExpr::Column(output) = &key.expr else {
            return None;
        };
        project.get(*output)?;
        let mut predicates =
            Vec::with_capacity(filters.len() + usize::from(scan.prewhere.is_some()));
        let mut filter_columns = Vec::new();
        if let Some(prewhere) = &scan.prewhere {
            filter_columns.extend(column_refs(prewhere));
            predicates.push(prewhere.clone());
        }
        for step in filters {
            let Step::Filter(predicate) = step else {
                return None;
            };
            filter_columns.extend(column_refs(predicate));
            predicates.push(predicate.clone());
        }
        filter_columns.sort_unstable();
        filter_columns.dedup();
        let score_output = (scan.text.is_some() || scan.vector.is_some()).then_some(*output);
        let mut output_columns = Vec::new();
        for (pos, expression) in project.iter().enumerate() {
            if score_output == Some(pos) {
                continue;
            }
            output_columns.extend(column_refs(expression));
        }
        output_columns.sort_unstable();
        output_columns.dedup();
        let score_column = if scan.text.is_some() {
            match project.get(*output) {
                Some(EvalExpr::Func { args, .. }) => match args.first() {
                    Some(EvalExpr::Column(col)) => Some(*col),
                    _ => None,
                },
                _ => None,
            }
        } else {
            None
        };
        Some((
            scan,
            Self {
                filters: predicates,
                project: project.clone(),
                filter_columns,
                output_columns,
                score_output,
                score_column,
                retain: *retain,
                order: SortOrder {
                    descending: key.desc,
                    nulls_first: key.nulls_sort_first(),
                    collation: key.collation,
                },
            },
        ))
    }
}

#[derive(Debug, Clone, Copy)]
struct CandidateScore {
    address: VectorAddress,
    distance: f64,
    sequence: u128,
    order: SortOrder,
}

impl CandidateScore {
    fn output_cmp(&self, other: &Self) -> std::cmp::Ordering {
        let nan = match self.order.null_order() {
            NullOrder::Greatest => std::cmp::Ordering::Greater,
            NullOrder::Least => std::cmp::Ordering::Less,
        };
        let order = match (self.distance.is_nan(), other.distance.is_nan()) {
            (false, false) => self
                .distance
                .partial_cmp(&other.distance)
                .unwrap_or(std::cmp::Ordering::Equal),
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => nan,
            (false, true) => nan.reverse(),
        };
        let order = if self.order.descending {
            order.reverse()
        } else {
            order
        };
        order.then(self.sequence.cmp(&other.sequence))
    }
}

impl PartialEq for CandidateScore {
    fn eq(&self, other: &Self) -> bool {
        self.output_cmp(other).is_eq()
    }
}
impl Eq for CandidateScore {}
impl PartialOrd for CandidateScore {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for CandidateScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.output_cmp(other)
    }
}

struct CandidateTopK {
    heap: BinaryHeap<CandidateScore>,
    retain: usize,
}

impl CandidateTopK {
    fn new(retain: usize) -> Self {
        Self {
            heap: BinaryHeap::new(),
            retain,
        }
    }

    fn offer(&mut self, candidate: CandidateScore) -> Option<CandidateScore> {
        if self.retain == 0 {
            return Some(candidate);
        }
        if self.heap.len() < self.retain {
            self.heap.push(candidate);
            return None;
        }
        if self.heap.peek().is_some_and(|last| candidate < *last) {
            let last = self.heap.pop().expect("full top-k heap is not empty");
            self.heap.push(candidate);
            return Some(last);
        }
        Some(candidate)
    }

    fn into_sorted(mut self) -> Vec<CandidateScore> {
        let mut items: Vec<_> = self.heap.drain().collect();
        items.sort_unstable_by(CandidateScore::output_cmp);
        items
    }
}

impl<'e> ParallelCursor<'e> {
    /** Read a few independent primary-key morsels without a blocking exchange. */
    fn read_ordered_lookup(&self, rt: &mut Runtime) -> Result<Option<Vec<Block>>> {
        let settings = rt.query_settings();
        let workers = settings
            .workers()
            .min(crate::worker::WorkerPool::capacity());
        if workers < 2
            || settings.max_query_memory != 0
            || settings.merge_min_rows_per_task > 65_536
        {
            return Ok(None);
        }
        let Some((segment, leaf)) = Segment::split(self.input) else {
            return Ok(None);
        };
        if !segment.scalar_subqueries().is_empty() {
            return Ok(None);
        }
        let target = settings.merge_min_rows_per_task.div_ceil(2).max(1);
        let Some(ParallelScan {
            morsels,
            total_rows,
        }) = self.morsels(leaf, rt, target, None, None)?
        else {
            return Ok(None);
        };
        if morsels.len() > 8 {
            return Ok(None);
        }
        let Some(schema) = morsels.schema().cloned() else {
            return Ok(None);
        };
        let segment = Arc::new(segment);
        let session = rt.worker_session();
        let process = rt.query_status();
        let now = rt.now_ns();
        let deadline = rt.deadline();
        rt.process_total_rows(total_rows);
        let jobs = (0..morsels.len())
            .map(|i| {
                let morsels = Arc::clone(&morsels);
                let schema = schema.clone();
                let segment = segment.clone();
                let session = session.clone();
                let process = process.clone();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(i)
                        .with_session(&session)
                        .with_now_ns(now)
                        .with_resources(memory.clone(), deadline, process.clone());
                    let mut cursor = morsels.open(i)?;
                    let mut blocks = Vec::new();
                    while let Some(block) = cursor.next_block(&schema, &mut ctx)? {
                        coordinator_functions::TableFunctionContext::check_deadline(&ctx)?;
                        if let Some(process) = &process {
                            process.add_read(block.rows() as u64, block.estimated_bytes());
                        }
                        Segment::apply_block(&segment.steps, block, &mut ctx, &mut |_, block| {
                            let mut held = Reservation::new(&memory);
                            held.grow(block.allocated_bytes())?;
                            blocks.push(block.with_reservation(held));
                            Ok(true)
                        })?;
                    }
                    Ok(blocks)
                })
            })
            .collect();
        let blocks = crate::pipeline::run(workers, jobs)?
            .into_iter()
            .flatten()
            .collect();
        Ok(Some(blocks))
    }

    /**
     * Decide how the part runs and start it: on this thread, or split into morsels on
     * threads (see the module documentation for when).
     *
     * # Errors
     *
     * * The errors of opening the scanned table and of splitting its scan, and of
     *   evaluating a sorting-key scan's key terms.
     * * In the aggregate and sort modes, the first error of the threads in scan order
     *   (`QUERY_MEMORY_LIMIT_EXCEEDED` among them), and `INTERNAL_ERROR` for a thread
     *   that panicked.
     */
    fn start(&mut self, rt: &mut Runtime) -> Result<State<'e>> {
        let requested = rt.query_settings().workers();
        let threads = if requested > 1 {
            requested.min(crate::worker::WorkerPool::capacity().max(1))
        } else {
            requested
        };
        let split = if self.outer.is_empty() {
            Segment::split(self.input)
        } else {
            None
        };
        if let Some((segment, leaf)) = &split
            && segment.scalar_subqueries().is_empty()
            && let Some(state) = self.start_candidates(segment, leaf, rt)?
        {
            return Ok(state);
        }
        let Some((mut segment, leaf)) = split.filter(|_| threads > 1) else {
            return self.single();
        };
        // Address selection can read projection pages. Reserve one consumer before
        // planning it, so a saturated pool takes the serial path before doing that work.
        let projection_slot = if matches!(leaf, PlanNode::SortingKeyScan(s) if !s.projection_keys.is_empty())
        {
            let Some(slot) = crate::worker::WorkerPool::reserve(1) else {
                return self.single();
            };
            Some(slot)
        } else {
            None
        };
        let target = rt.query_settings().merge_min_rows_per_task;
        let scalar_subqueries = self.prepare_scalar_subqueries(&segment, rt)?;
        let mut inlined_scalars = false;
        if let Some(prepared) = scalar_subqueries.as_deref() {
            inline_prepared_scalars(&mut segment, prepared);
            inlined_scalars = true;
        }
        let pushed_prewhere = if inlined_scalars {
            self.extract_inlined_prewhere(&segment, leaf)?
        } else {
            None
        };
        let filter_hint = segment.leaf_filter_hint();
        let Some(ParallelScan {
            morsels,
            total_rows,
        }) = self.morsels(
            leaf,
            rt,
            target,
            filter_hint,
            pushed_prewhere.as_ref().map(|(expr, _)| expr),
        )?
        else {
            return self.single();
        };
        if let Some((_, residual)) = pushed_prewhere {
            match residual {
                Some(expr) => segment.steps[0] = Step::Filter(expr),
                None => {
                    segment.steps.remove(0);
                }
            }
        }
        // A short timestamp histogram fits in one worker's cache. Each extra
        // worker would build another group table and merge the same time buckets.
        const SERIAL_TIME_BUCKET_ROWS: u64 = 131_072;
        if rt.query_settings().max_workers == 0
            && total_rows.is_some_and(|rows| rows <= SERIAL_TIME_BUCKET_ROWS)
            && segment.steps.is_empty()
            && matches!(leaf, PlanNode::SortingKeyScan(scan) if scan.prewhere.is_none() && scan.key.is_empty())
            && let Top::Aggregate(a) = &segment.top
            && matches!(a.group_types.as_slice(), [DataType::DateTime(_)])
            && matches!(a.group_by.as_slice(), [EvalExpr::Func { kernel, .. }]
                if kernel.signature().is_some_and(|(name, _, _)| name.eq_ignore_ascii_case("start_of_interval")))
            && !a.aggregates.is_empty()
            && a.aggregates.iter().all(|c| {
                c.func.is_row_count() && c.args.is_empty() && !c.distinct && c.filter.is_none()
            })
        {
            return self.single();
        }
        let threads = threads.min(morsels.len());
        if let Top::Aggregate(a) = &segment.top
            && rt.query_settings().max_group_by_memory == 0
            && matches!(self.input, PlanNode::Aggregate(original) if super::aggregate::distinct_key(original))
        {
            segment.steps.push(Step::Project {
                exprs: a.group_by.clone(),
                types: a.group_types.clone(),
            });
            segment.top = Top::Distinct {
                types: a.group_types.clone(),
                collations: a.group_collations.clone(),
            };
        }
        let budget = match &segment.top {
            Top::Aggregate(_) => rt.query_settings().max_group_by_memory,
            Top::Sort { .. } => rt.query_settings().max_sort_memory,
            _ => 0,
        };
        let budget = SpillManager::working_budget(rt.memory(), budget);
        let spill = if budget > 0 {
            Some(rt.spill_manager()?)
        } else {
            None
        };
        let ordered_morsels = match &segment.top {
            Top::Aggregate(a) => a.aggregates.iter().any(|call| {
                let collation = call
                    .arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary);
                !call
                    .func
                    .merges_in_any_order_with_params(&call.params, &call.arg_types, collation)
            }),
            _ => false,
        };
        if ordered_morsels && spill.is_some() {
            return self.single();
        }
        let strings = match &segment.top {
            Top::Aggregate(a) if !ordered_morsels => {
                ShortStrings::new(a, rt.memory(), budget, total_rows, threads)
            }
            _ => None,
        };
        let worker_space = budget.saturating_sub(strings.as_deref().map_or(0, ShortStrings::bytes));
        let mut shared = Arc::new(Shared {
            strings,
            session: rt.worker_session(),
            now_ns: rt.now_ns(),
            segment,
            scalar_subqueries,
            window: 2 * threads,
            morsels: MorselSource::Rows(morsels),
            candidate: None,
            next: AtomicUsize::new(0),
            cancel: AtomicBool::new(false),
            failed_at: AtomicUsize::new(usize::MAX),
            memory: rt.memory().clone(),
            process: rt.query_status(),
            total_rows,
            deadline: rt.deadline(),
            ordered: matches!(self.input, PlanNode::Aggregate(a) if super::aggregate::ordered_input(a, self.env)),
            ordered_morsels,
            routing: Default::default(),
            worker_budget: (worker_space / threads.max(1) as u64).max(1),
            spill,
            exchange: Mutex::new(Exchange {
                base: 0,
                slots: VecDeque::new(),
            }),
            space: Condvar::new(),
            ready: Condvar::new(),
        });
        let Some(workers) = Workers::spawn(&shared, threads, projection_slot) else {
            // Not one thread could be started (the system is out of threads): the part runs
            // on this one, as it would without the node.
            drop(shared);
            return self.single();
        };
        rt.process_total_rows(shared.total_rows);
        match (&shared.segment.top, self.input) {
            (Top::Rows, _) => Ok(State::Rows(RowsStream {
                workers,
                current: None,
                row: 0,
                scratch: Vec::new(),
                done: false,
            })),
            (Top::Distinct { types, collations }, _) => Ok(State::Distinct {
                rows: RowsStream {
                    workers,
                    current: None,
                    row: 0,
                    scratch: Vec::new(),
                    done: false,
                },
                collations: collations.clone(),
                seen: {
                    let mut seen = DistinctKeys::with_collations(types, collations);
                    if let DistinctKeys::Float(keys) = &mut seen {
                        keys.expected = shared
                            .total_rows
                            .and_then(|rows| usize::try_from(rows).ok())
                            .unwrap_or(0);
                    }
                    seen
                },
                held: None,
            }),
            (Top::Aggregate(_), PlanNode::Aggregate(a)) => {
                let finished = workers.finish()?;
                let strings = Arc::get_mut(&mut shared)
                    .expect("workers released their scan")
                    .strings
                    .take()
                    .map(|strings| strings.into_counts());
                let rows = if shared.spill.is_some() {
                    let batches = finished
                        .into_iter()
                        .map(|outcome| match outcome {
                            Outcome::GroupRuns(runs) => Ok(runs),
                            _ => Err(Error::internal(
                                "group worker returned an unexpected result",
                            )),
                        })
                        .collect::<Result<Vec<_>>>()?;
                    super::aggregate::external::merge(
                        a,
                        batches,
                        self.env,
                        rt,
                        strings.as_ref().map_or(0, |s| s.bytes()),
                    )?
                } else if super::aggregate::dense_grouping(a) {
                    let partials = finished
                        .into_iter()
                        .map(|outcome| match outcome {
                            Outcome::DenseGroups { groups } => Ok(groups),
                            _ => Err(Error::internal(
                                "a dense aggregation worker returned another state layout",
                            )),
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if let Some(Some(route)) = shared.routing.get() {
                        let mut merged = super::aggregate::merge_dense_flat(a, partials, rt)?;
                        for owner in &route.owners {
                            if let Some(bucket) =
                                owner.lock().unwrap_or_else(|p| p.into_inner()).take()
                            {
                                merged.push(bucket);
                            }
                        }
                        super::aggregate::GroupRows::dense(a, self.env, merged)
                    } else {
                        merge_dense_groups(a, partials, self.env, rt)?
                    }
                } else {
                    self.merge_groups(a, finished, rt)?
                };
                if let Some(strings) = strings {
                    return Ok(State::Groups(strings.finish(rows, rt)?));
                }
                Ok(State::Groups(rows))
            }
            (
                Top::Sort { .. },
                PlanNode::Sort {
                    keys,
                    limit,
                    input_types,
                    ..
                },
            ) => {
                let mut runs = Vec::new();
                let mut tagged_blocks: Vec<(usize, u64, Block)> = Vec::new();
                let mut columnar = false;
                let mut held = Reservation::batched(rt.memory());
                for finished in workers.finish()? {
                    match finished {
                        Outcome::SortBatch(batch) => {
                            runs.extend(batch.into_runs(keys, input_types));
                        }
                        Outcome::SortBlocks {
                            blocks,
                            held: worker_held,
                        } => {
                            columnar = true;
                            let bytes: u64 =
                                blocks.iter().map(|(_, _, b)| b.allocated_bytes()).sum();
                            drop(worker_held);
                            held.grow(bytes)?;
                            tagged_blocks.extend(blocks);
                        }
                        _ => {
                            return Err(Error::internal(
                                "sort worker returned an unexpected result",
                            ));
                        }
                    }
                }
                if columnar {
                    tagged_blocks.sort_unstable_by_key(|(m, i, _)| (*m, *i));
                    let blocks: Vec<Block> = tagged_blocks.into_iter().map(|(_, _, b)| b).collect();
                    let cursor = super::column_sort::block_sort_from_blocks(
                        self.env,
                        input_types,
                        keys,
                        blocks,
                        held,
                        rt,
                    )?;
                    return Ok(State::SortedBlocks {
                        cursor,
                        buffered: VecDeque::new(),
                    });
                }
                let remaining = limit
                    .as_ref()
                    .filter(|l| !l.with_ties)
                    .and_then(|l| usize::try_from(l.retain).ok())
                    .unwrap_or(usize::MAX);
                Ok(State::Sorted(SortedRuns::new(
                    rt,
                    runs,
                    remaining,
                    keys,
                    input_types,
                )?))
            }
            _ => Err(Error::internal(
                "the top of a parallel part does not match its plan node",
            )),
        }
    }

    /**
     * Run the part on this thread, as if the plan had no `Parallel` node.
     *
     * # Errors
     *
     * The errors of building the part's cursors.
     */
    fn single(&self) -> Result<State<'e>> {
        Ok(State::Single(build_cursor(
            self.input, self.env, self.outer,
        )?))
    }

    fn start_candidates(
        &mut self,
        segment: &Segment,
        leaf: &PlanNode,
        rt: &mut Runtime,
    ) -> Result<Option<State<'e>>> {
        let Some((scan, plan)) = CandidatePlan::new(segment, leaf) else {
            return Ok(None);
        };
        let env = self.env;
        let settings = rt.query_settings().clone();
        let prepared = {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: self.outer,
            };
            prepare_scan(scan, &mut ctx, self.outer, &settings)?
        };
        let Some(mut prepared) =
            prepared.filter(|prepared| prepared.vector.is_some() || prepared.text.is_some())
        else {
            return Ok(None);
        };
        let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
        let table = env.storage.table(env.catalog, scan.db, def)?;
        let total_rows = table.total_rows(env.storage.read(scan.db)?)?;
        let predicate = candidate_filter(&plan);
        let inline_filter = table.supports_inline_candidate_filter();
        let automatic = scan.vector.is_some()
            && settings.vector_search_filter_strategy == crate::VectorFilterStrategy::Auto;
        let mut selectivity = None;
        if automatic && !inline_filter && !plan.filters.is_empty() {
            let ranges = prepared.ranges();
            let request = ScanRequest {
                columns: scan.columns.as_deref(),
                prewhere: predicate.as_ref(),
                key_ranges: &ranges,
                projection_ranges: &prepared.projection_ranges(),
                indexes: &scan.indexes,
                partition_filter: &scan.partition_filter,
                vector: None,
                text: None,
                qbit: None,
                null_maps: &scan.null_maps,
                lengths: &scan.lengths,
                probe_read_ahead: false,
                include_row_locator: false,
            };
            selectivity = table.sample_filter(env.storage.read(scan.db)?, &request)?;
            if let Some(fraction) = selectivity {
                let vector = prepared.vector.as_mut().expect("automatic vector scan");
                if fraction <= AUTO_PREFILTER_SELECTIVITY {
                    vector.exact = true;
                } else {
                    vector.candidates =
                        automatic_candidates(vector.candidates, plan.retain, fraction, total_rows);
                }
            }
        }
        let mut search_rounds = 0;
        let (shared, winners, mut stats) = loop {
            search_rounds += 1;
            let ranges = prepared.ranges();
            let request = ScanRequest {
                columns: scan.columns.as_deref(),
                prewhere: if inline_filter
                    || prepared.vector.as_ref().is_some_and(|probe| probe.exact)
                {
                    predicate.as_ref().or(scan.prewhere.as_ref())
                } else {
                    scan.prewhere.as_ref()
                },
                key_ranges: &ranges,
                projection_ranges: &prepared.projection_ranges(),
                indexes: &scan.indexes,
                partition_filter: &scan.partition_filter,
                vector: prepared.vector(),
                text: prepared.text(),
                qbit: None,
                null_maps: &scan.null_maps,
                lengths: &scan.lengths,
                probe_read_ahead: false,
                include_row_locator: false,
            };
            let Some(morsels) = table.parallel_vector_scan(
                env.storage.read(scan.db)?,
                &request,
                settings.merge_min_rows_per_task,
            )?
            else {
                return Ok(None);
            };
            if morsels.len() == 0 {
                rt.process_total_rows(total_rows);
                return Ok(Some(State::Candidates {
                    rows: Vec::new().into_iter(),
                    stats: VectorStats {
                        search_rounds,
                        exact: prepared.vector.as_ref().is_some_and(|probe| probe.exact),
                        selectivity,
                        ..VectorStats::default()
                    },
                }));
            }
            let requested = settings.workers();
            let threads = if requested > 1 {
                requested.min(crate::worker::WorkerPool::capacity().max(1))
            } else {
                requested
            }
            .min(morsels.len());
            let shared = Arc::new(Shared {
                session: rt.worker_session(),
                now_ns: rt.now_ns(),
                strings: None,
                segment: segment.clone(),
                scalar_subqueries: None,
                window: 0,
                morsels: MorselSource::Vector(morsels),
                candidate: Some(plan.clone()),
                next: AtomicUsize::new(0),
                cancel: AtomicBool::new(false),
                failed_at: AtomicUsize::new(usize::MAX),
                memory: rt.memory().clone(),
                process: rt.query_status(),
                total_rows,
                deadline: rt.deadline(),
                spill: None,
                ordered: false,
                ordered_morsels: false,
                routing: Default::default(),
                worker_budget: 0,
                exchange: Mutex::new(Exchange {
                    base: 0,
                    slots: VecDeque::new(),
                }),
                space: Condvar::new(),
                ready: Condvar::new(),
            });
            let finished = if threads <= 1 {
                let mut ctx = WorkerCtx::new(0)
                    .with_session(&shared.session)
                    .with_now_ns(shared.now_ns)
                    .with_resources(
                        shared.memory.clone(),
                        shared.deadline,
                        shared.process.clone(),
                    );
                let (outcome, error) = candidate_worker(&shared, &mut ctx);
                if let Some((_, error)) = error {
                    return Err(error);
                }
                vec![outcome]
            } else if let Some(workers) = Workers::spawn(&shared, threads, None) {
                workers.finish()?
            } else {
                let mut ctx = WorkerCtx::new(0)
                    .with_session(&shared.session)
                    .with_now_ns(shared.now_ns)
                    .with_resources(
                        shared.memory.clone(),
                        shared.deadline,
                        shared.process.clone(),
                    );
                let (outcome, error) = candidate_worker(&shared, &mut ctx);
                if let Some((_, error)) = error {
                    return Err(error);
                }
                vec![outcome]
            };
            let plan = shared
                .candidate
                .as_ref()
                .expect("candidate plan is present");
            let mut global = CandidateTopK::new(plan.retain);
            let mut global_held = Reservation::batched(rt.memory());
            let mut stats = VectorStats::default();
            for finished in finished {
                let Outcome::Candidates {
                    items,
                    stats: worker,
                    mut held,
                } = finished
                else {
                    continue;
                };
                stats.candidates += worker.candidates;
                stats.rescored += worker.rescored;
                stats.after_filter += worker.after_filter;
                for candidate in items {
                    global_held.grow(size_of::<CandidateScore>() as u64)?;
                    if global.offer(candidate).is_some() {
                        global_held.shrink(size_of::<CandidateScore>() as u64);
                    }
                    held.shrink(size_of::<CandidateScore>() as u64);
                }
            }
            let winners = global.into_sorted();
            global_held.settle();
            let MorselSource::Vector(morsels) = &shared.morsels else {
                unreachable!("candidate source is vector")
            };
            let expand = !morsels.inline_filter_applied()
                && automatic
                && prepared.vector.as_ref().is_some_and(|probe| !probe.exact)
                && winners.len() < plan.retain;
            if expand {
                if let Some(next) = morsels.next_candidate_limit() {
                    prepared.vector.as_mut().expect("vector probe").candidates = next;
                    continue;
                }
                prepared.vector.as_mut().expect("vector probe").exact = true;
                continue;
            }
            stats.search_rounds = search_rounds;
            stats.exact = prepared.vector.as_ref().is_some_and(|probe| probe.exact);
            stats.selectivity = selectivity;
            rt.process_total_rows(shared.total_rows);
            break (shared, winners, stats);
        };
        let plan = shared
            .candidate
            .as_ref()
            .expect("candidate plan is present");
        let MorselSource::Vector(morsels) = &shared.morsels else {
            unreachable!("candidate source is vector")
        };
        let addresses: Vec<_> = winners.iter().map(|winner| winner.address).collect();
        let address_count = addresses.len();
        stats.materialized_granules = morsels.materialization_granules(&addresses);
        let mut materialization =
            morsels.materialize(&addresses, &plan.output_columns, rt.memory())?;
        let mut final_held = Reservation::batched(rt.memory());
        final_held.grow(
            (address_count * (size_of::<VectorAddress>() + size_of::<(VectorAddress, usize)>()))
                as u64,
        )?;
        let mut positions = HashMap::with_capacity(address_count);
        for (position, address) in addresses.into_iter().enumerate() {
            if positions.insert(address, position).is_some() {
                return Err(Error::internal("duplicate vector candidate address"));
            }
        }
        let mut rows = HashMap::with_capacity(positions.len());
        while let Some((address, row)) = materialization.next_addressed_row()? {
            rt.check_deadline()?;
            let position = positions.remove(&address).ok_or_else(|| {
                Error::internal("materialized a row outside the vector global top-k")
            })?;
            let bytes = row_bytes(&row);
            if let Some(process) = &shared.process {
                process.add_read(1, bytes);
            }
            final_held.grow(bytes + size_of::<(usize, Row)>() as u64)?;
            rows.insert(position, row);
        }
        if !positions.is_empty() {
            return Err(Error::internal(
                "vector materialization omitted a global top-k row",
            ));
        }
        final_held.shrink(
            (address_count * (size_of::<VectorAddress>() + size_of::<(VectorAddress, usize)>()))
                as u64,
        );
        let bm25_target =
            if let (Some(col), Some(text_probe)) = (plan.score_column, prepared.text()) {
                Some((col, text_probe.query.as_bytes().to_vec()))
            } else {
                None
            };
        let score_slot = rows.values().next().map_or(def.columns.len(), Vec::len);
        let mut rewritten_project = plan.project.clone();
        if let Some((bm25_col, ref query_bytes)) = bm25_target {
            let mut probe_ctx = EvalCtx {
                rt,
                env,
                outer: self.outer,
            };
            for expression in &mut rewritten_project {
                coordinator_expr::replace_expr(expression, &mut |node| {
                    let EvalExpr::Func { kernel, args, .. } = node else {
                        return None;
                    };
                    let (name, _, _) = kernel.signature()?;
                    if name != "bm25" || args.len() != 2 {
                        return None;
                    }
                    if !matches!(args[0], EvalExpr::Column(c) if c == bm25_col) {
                        return None;
                    }
                    if let Ok(Value::String(bytes)) = eval(&args[1], &[], &mut probe_ctx)
                        && bytes.as_ref() == query_bytes.as_slice()
                    {
                        return Some(EvalExpr::Column(score_slot));
                    }
                    None
                });
            }
        }
        let mut output = Vec::with_capacity(winners.len());
        for (position, winner) in winners.iter().enumerate() {
            let mut row = rows
                .remove(&position)
                .expect("every winner was materialized");
            final_held.shrink(row_bytes(&row) + size_of::<(usize, Row)>() as u64);
            if bm25_target.is_some() {
                if row.len() < score_slot {
                    row.resize(score_slot, Value::Null);
                }
                row.push(Value::Float64(winner.distance));
            }
            let mut projected = Vec::with_capacity(rewritten_project.len());
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: &row,
            };
            for (position, expression) in rewritten_project.iter().enumerate() {
                if plan.score_output == Some(position) {
                    projected.push(Value::Float64(winner.distance));
                } else {
                    projected.push(eval(expression, &row, &mut ctx)?);
                }
            }
            final_held.grow(row_bytes(&projected))?;
            output.push(projected);
        }
        final_held.settle();
        self.held.push(final_held);
        Ok(Some(State::Candidates {
            rows: output.into_iter(),
            stats,
        }))
    }

    /**
     * The morsels of the scan `leaf`, or `None` to read it on one thread: the table does
     * not split it, or into fewer than two morsels, or a sorting-key scan's key terms let
     * no row pass (the scan on this thread finds that again and yields nothing).
     *
     * # Errors
     *
     * The errors of opening the table, of evaluating the key terms, and of splitting.
     */
    fn morsels(
        &self,
        leaf: &'e PlanNode,
        rt: &mut Runtime,
        morsel_rows: u64,
        filter_hint: Option<&EvalExpr>,
        pushed_prewhere: Option<&EvalExpr>,
    ) -> Result<Option<ParallelScan>> {
        let env = self.env;
        let settings = rt.query_settings().clone();
        let scan = match leaf {
            PlanNode::SeqScan(s) => {
                let def = resolve_base_table(env.catalog, s.db, &s.table)?;
                let table = env.storage.table(env.catalog, s.db, def)?;
                let total_rows = table.total_rows(env.storage.read(s.db)?)?;
                table
                    .parallel_scan(
                        env.storage.read(s.db)?,
                        &ScanRequest {
                            columns: s.columns.as_deref(),
                            ..ScanRequest::default()
                        },
                        morsel_rows,
                    )?
                    .map(|morsels| ParallelScan {
                        morsels: Arc::new(StorageMorsels::new(morsels, def, rt.memory())),
                        total_rows,
                    })
            }
            PlanNode::SortingKeyScan(s) if s.qbit.is_some() => None,
            PlanNode::SortingKeyScan(s) => {
                let def = resolve_base_table(env.catalog, s.db, &s.table)?;
                let table = env.storage.table(env.catalog, s.db, def)?;
                let total_rows = table.total_rows(env.storage.read(s.db)?)?;
                let prepared = {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: self.outer,
                    };
                    prepare_scan(s, &mut ctx, self.outer, &settings)?
                };
                let Some(prepared) = prepared else {
                    return Ok(None);
                };
                let ranges = prepared.ranges();
                let effective_prewhere = pushed_prewhere.or(s.prewhere.as_ref());
                let inline_filter_hint =
                    if effective_prewhere.is_none() && table.supports_inline_candidate_filter() {
                        filter_hint.or_else(|| leaf_filter_hint(self.input))
                    } else {
                        None
                    };
                let request = ScanRequest {
                    columns: s.columns.as_deref(),
                    prewhere: effective_prewhere.or(inline_filter_hint),
                    key_ranges: &ranges,
                    projection_ranges: &prepared.projection_ranges(),
                    indexes: &s.indexes,
                    partition_filter: &s.partition_filter,
                    vector: prepared.vector(),
                    text: prepared.text(),
                    qbit: prepared.qbit(),
                    null_maps: &s.null_maps,
                    lengths: &s.lengths,
                    probe_read_ahead: false,
                    include_row_locator: false,
                };
                // Keep readers open across neighboring blocks in a full reduction.
                // Two tasks per worker leave room to rebalance unequal group costs;
                // PREWHERE reductions use four tasks per worker (capped at 256K rows)
                // to amortize part/column opens while still balancing skewed filters.
                let target = if matches!(self.input, PlanNode::Aggregate(_) | PlanNode::Sort { .. })
                    && ranges.is_empty()
                    && s.indexes.is_empty()
                    && s.projection_keys.is_empty()
                    && s.vector.is_none()
                {
                    if effective_prewhere.is_none() {
                        let wide_global = matches!(self.input, PlanNode::Aggregate(a) if a.group_by.is_empty())
                            && s.columns.as_ref().map_or(def.columns.len(), Vec::len) >= 3;
                        let tasks = (settings.workers() as u64).saturating_mul(if wide_global {
                            1
                        } else {
                            2
                        });
                        total_rows
                            .unwrap_or_default()
                            .div_ceil(tasks)
                            .min(512 * 1024)
                            .max(morsel_rows)
                    } else {
                        let tasks = (settings.workers() as u64).saturating_mul(4);
                        total_rows
                            .unwrap_or_default()
                            .div_ceil(tasks)
                            .min(256 * 1024)
                            .max(morsel_rows)
                    }
                } else {
                    morsel_rows
                };
                table
                    .parallel_scan(env.storage.read(s.db)?, &request, target)?
                    .map(|morsels| ParallelScan {
                        morsels: Arc::new(StorageMorsels::new(morsels, def, rt.memory())),
                        total_rows,
                    })
            }
            PlanNode::TableFunctionScan(s) => {
                let source = s.function.native_source()?;
                source.morsels(morsel_rows).map(|morsels| {
                    let total_rows = morsels.total_rows();
                    ParallelScan {
                        morsels: Arc::new(FunctionMorsels {
                            source: morsels,
                            columns: s.columns.clone(),
                            block_size: s.block_size,
                            schema: Arc::new(BlockSchema::new(
                                s.function
                                    .columns
                                    .iter()
                                    .map(|column| column.data_type.clone())
                                    .collect::<Vec<_>>(),
                            )),
                        }),
                        total_rows,
                    }
                })
            }
            _ => None,
        };
        // The engine may already have narrowed a large projection probe to a single
        // task. Retain its addresses instead of repeating the probe on this thread.
        let narrowed = matches!(leaf, PlanNode::SortingKeyScan(s) if !s.projection_keys.is_empty());
        let Some(scan) =
            scan.filter(|scan| scan.morsels.len() >= 2 || (narrowed && scan.morsels.len() == 1))
        else {
            return Ok(None);
        };
        Ok(Some(scan))
    }

    /**
     * After inlining uncorrelated scalar subqueries into `segment`, push storage-safe
     * leading `Step::Filter` conjuncts into `SortingKeyScan` `PREWHERE` when the target
     * engine enforces `PREWHERE` exactly (MergeColumns).
     *
     * Returns `(combined_prewhere, residual_filter)` if at least one conjunct was pushed;
     * callers must only update `segment.steps[0]` after `morsels()` accepts the scan.
     */
    fn extract_inlined_prewhere(
        &self,
        segment: &Segment,
        leaf: &PlanNode,
    ) -> Result<Option<(EvalExpr, Option<EvalExpr>)>> {
        let PlanNode::SortingKeyScan(s) = leaf else {
            return Ok(None);
        };
        if s.vector.is_some()
            || s.text.is_some()
            || s.qbit.is_some()
            || s.aggregate_projection.is_some()
        {
            return Ok(None);
        }
        let Some(Step::Filter(predicate)) = segment.steps.first() else {
            return Ok(None);
        };
        let def = resolve_base_table(self.env.catalog, s.db, &s.table)?;
        if !def
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::SortingKey)
            || !def
                .storage
                .capabilities
                .contains(coordinator_catalog::Capability::DataSkippingIndex)
        {
            return Ok(None);
        }
        let table = self.env.storage.table(self.env.catalog, s.db, def)?;
        if table.supports_inline_candidate_filter() {
            return Ok(None);
        }
        let plain = |p: usize| {
            def.columns.get(p).is_some_and(|col| {
                col.generated.is_none()
                    && !col.has_computed_default()
                    && !col.name.contains('.')
                    && !s.null_maps.contains(&p)
                    && !s.lengths.contains(&p)
            })
        };
        let mut conjuncts = Vec::new();
        flatten_and_conjuncts(predicate, &mut conjuncts);
        let mut pushed = Vec::new();
        let mut residual = Vec::new();
        for expr in conjuncts {
            if coordinator_plan::prewhere_safe(&expr) && column_refs(&expr).into_iter().all(plain) {
                pushed.push(expr);
            } else {
                residual.push(expr);
            }
        }
        if pushed.is_empty() {
            return Ok(None);
        }
        let pushed_expr = conjoin_exprs(pushed).expect("non-empty pushed conjuncts");
        let combined = match &s.prewhere {
            Some(existing) => EvalExpr::And(Box::new(existing.clone()), Box::new(pushed_expr)),
            None => pushed_expr,
        };
        Ok(Some((combined, conjoin_exprs(residual))))
    }

    /** Evaluate the segment's uncorrelated scalar inputs once before any worker starts. */
    fn prepare_scalar_subqueries(
        &self,
        segment: &Segment,
        rt: &mut Runtime,
    ) -> Result<Option<Arc<[Option<PreparedSubquery>]>>> {
        let ids = segment.scalar_subqueries();
        if ids.is_empty() {
            return Ok(None);
        }
        let mut prepared = Vec::new();
        prepared.resize_with(self.env.plan.subqueries.len(), || None);
        for id in ids {
            let sub = self
                .env
                .plan
                .subqueries
                .get(id)
                .ok_or_else(|| Error::internal("parallel scalar subquery id out of range"))?;
            if sub.correlated || sub.reads_working_table {
                return Err(Error::internal(
                    "a non-preparable scalar subquery reached a parallel query",
                ));
            }
            if sub.in_key.is_some() {
                prepared[id] = Some(PreparedSubquery::shared_set(id, self.env, sub, rt));
                continue;
            }
            let value = EvalCtx {
                rt,
                env: self.env,
                outer: self.outer,
            }
            .eval_scalar_subquery(id, &[])?;
            prepared[id] = Some(PreparedSubquery::Row {
                exists: true,
                scalar: Ok(value),
            });
        }
        Ok(Some(Arc::from(prepared)))
    }

    /**
     * Merge the workers' states, preserving each group's representative key, before finalization.
     *
     * # Errors
     *
     * The errors of writing, merging, or stepping the accumulators' states, reserving their
     * memory, and finalizing group states.
     */
    fn merge_groups(
        &mut self,
        a: &'e Aggregate,
        finished: Vec<Outcome>,
        rt: &mut Runtime,
    ) -> Result<GroupRows<'e>> {
        let workers = rt.query_settings().workers();
        let (groups, bytes) =
            finished
                .iter()
                .fold((0usize, 0u64), |(n, bytes), outcome| match outcome {
                    Outcome::Groups { groups, held, .. } => (
                        n.saturating_add(groups.len()),
                        bytes.saturating_add(held.bytes()),
                    ),
                    _ => (n, bytes),
                });
        if workers > 1
            && a.group_by.is_empty()
            && !a.aggregates.is_empty()
            && a.aggregates.iter().all(|c| !c.distinct)
        {
            let mut states: Vec<(GroupState, Reservation)> = Vec::new();
            let mut extra_held: Vec<Reservation> = Vec::new();
            let mut single_group_all = true;
            for outcome in finished {
                let Outcome::Groups {
                    mut groups,
                    first,
                    held,
                    ..
                } = outcome
                else {
                    continue;
                };
                if groups.is_empty() {
                    extra_held.push(held);
                    continue;
                }
                if groups.len() != 1 {
                    single_group_all = false;
                    extra_held.push(held);
                    continue;
                }
                let mut group = groups.pop().expect("len == 1");
                group.first = first[0];
                states.push((group, held));
            }
            if single_group_all {
                if states.is_empty() {
                    self.held.extend(extra_held);
                    return Ok(GroupRows::generic(a, self.env, Vec::new(), true));
                }
                let mut iter = states.into_iter();
                let (mut into, into_held) = iter.next().expect("non-empty");
                let mut rest_groups = Vec::new();
                let mut rest_held = Vec::new();
                for (mut group, held) in iter {
                    if group.first < into.first {
                        into.first = group.first;
                        into.key_vals = std::mem::take(&mut group.key_vals);
                    }
                    rest_groups.push(group);
                    rest_held.push(held);
                }
                let mut merge_held = Reservation::batched(rt.memory());
                if !rest_groups.is_empty() {
                    let agg_count = into.aggs.len();
                    let mut per_slot: Vec<Vec<Box<dyn coordinator_expr::AggregateAccumulator>>> =
                        (0..agg_count)
                            .map(|_| Vec::with_capacity(rest_groups.len()))
                            .collect();
                    for group in rest_groups {
                        for (slot, agg) in group.aggs.into_iter().enumerate() {
                            per_slot[slot].push(agg.acc);
                        }
                    }
                    let mut state_buf = Vec::new();
                    for (slot, mut others) in per_slot.into_iter().enumerate() {
                        let dst = &mut into.aggs[slot];
                        if !dst.acc.merge_parallel(&mut others, workers) {
                            for mut from_acc in others {
                                if !dst.acc.merge_local(from_acc.as_mut()) {
                                    state_buf.clear();
                                    from_acc.write_state(&mut state_buf)?;
                                    let mut input = &state_buf[..];
                                    dst.acc.merge_state(&mut input)?;
                                }
                            }
                        }
                        dst.track_heap(&mut merge_held)?;
                    }
                    drop(rest_held);
                }
                merge_held.settle();
                self.held.push(into_held);
                self.held.extend(extra_held);
                self.held.push(merge_held);
                return Ok(GroupRows::generic(a, self.env, vec![into], true));
            }
            return Err(Error::internal(
                "ungrouped parallel aggregation produced more than one group",
            ));
        }
        if workers > 1
            && !a.group_by.is_empty()
            && (groups >= 1024 || (groups >= workers * 2 && bytes >= 2 * 1024 * 1024))
            && a.aggregates.iter().all(super::aggregate::is_distinct_count)
        {
            let mut scratch = Reservation::new(rt.memory());
            let per_group = 2 * size_of::<(Vec<CellKey>, GroupState, usize)>();
            if scratch
                .grow(groups.saturating_mul(per_group) as u64)
                .is_ok()
            {
                return self.merge_distinct_count_partitions(a, finished, workers, rt, scratch);
            }
        }
        let mut merged = Vec::new();
        let mut index: HashMap<Vec<CellKey>, usize> = HashMap::new();
        let mut state = Vec::new();
        let mut merge_held = Reservation::batched(rt.memory());
        for outcome in finished {
            let Outcome::Groups {
                groups,
                index: theirs,
                first,
                mut held,
            } = outcome
            else {
                continue;
            };
            // The thread's index maps each key to its group; turn it around to walk the
            // groups with their keys.
            let mut keys: Vec<Option<Vec<CellKey>>> = (0..groups.len()).map(|_| None).collect();
            for (key, i) in theirs {
                keys[i] = Some(key);
            }
            for ((mut group, first), key) in groups.into_iter().zip(first).zip(keys) {
                group.first = first;
                let key = key.ok_or_else(|| {
                    Error::internal("a group of a parallel aggregation has no key")
                })?;
                match index.get(&key) {
                    None => {
                        index.insert(key, merged.len());
                        merged.push(group);
                    }
                    Some(&j) => {
                        // The group folds into one merged already and goes: reserve any
                        // heap growth on the destination accumulator before releasing the
                        // merged source group's reservation so live memory stays accounted for.
                        let bytes = group.held_bytes(&key);
                        merge_group(
                            a,
                            &mut merged[j],
                            group,
                            &mut state,
                            self.env,
                            rt,
                            &mut merge_held,
                        )?;
                        held.shrink(bytes as u64);
                    }
                }
            }
            self.held.push(held);
        }
        merge_held.settle();
        self.held.push(merge_held);
        Ok(GroupRows::generic(a, self.env, merged, true))
    }

    /** Merge large, independent group keys on the query worker pool. */
    fn merge_distinct_count_partitions(
        &mut self,
        a: &'e Aggregate,
        finished: Vec<Outcome>,
        workers: usize,
        rt: &mut Runtime,
        _scratch: Reservation,
    ) -> Result<GroupRows<'e>> {
        let bins = (workers * 4).clamp(4, 64).next_power_of_two();
        let mut partitions = (0..bins).map(|_| Vec::new()).collect::<Vec<_>>();
        let mut sequence = 0;
        for outcome in finished {
            let Outcome::Groups {
                mut groups,
                index,
                first,
                held,
            } = outcome
            else {
                continue;
            };
            for (group, first) in groups.iter_mut().zip(first) {
                group.first = first;
            }
            let mut groups = groups.into_iter().map(Some).collect::<Vec<_>>();
            for (key, index) in index {
                let bucket = crate::hash_table::hash_value(&key) as usize & (bins - 1);
                let group = groups[index]
                    .take()
                    .ok_or_else(|| Error::internal("duplicate partial group index"))?;
                partitions[bucket].push((key, group, sequence + index));
            }
            sequence += groups.len();
            self.held.push(held);
        }
        let deadline = rt.deadline();
        let process = rt.query_status();
        let jobs = partitions
            .into_iter()
            .filter(|partition| !partition.is_empty())
            .map(|partition| {
                let process = process.clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut merged = HashMap::<Vec<CellKey>, (GroupState, usize)>::new();
                    for (key, from, sequence) in partition {
                        if process
                            .as_ref()
                            .is_some_and(|process| process.is_cancelled())
                        {
                            return Err(Error::new(
                                ErrorCode::QueryWasCancelled,
                                "Query was cancelled",
                            ));
                        }
                        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                            return Err(Error::new(
                                ErrorCode::TimeoutExceeded,
                                "Timeout exceeded: elapsed query execution time",
                            ));
                        }
                        match merged.entry(key) {
                            std::collections::hash_map::Entry::Vacant(entry) => {
                                entry.insert((from, sequence));
                            }
                            std::collections::hash_map::Entry::Occupied(mut entry) => {
                                let (to, _) = entry.get_mut();
                                for (to, from) in to.aggs.iter_mut().zip(from.aggs) {
                                    to.seen
                                        .as_mut()
                                        .expect("typed distinct count")
                                        .union_count(from.seen.expect("typed distinct count"))?;
                                }
                                if from.first < to.first {
                                    to.first = from.first;
                                    to.key_vals = from.key_vals;
                                }
                            }
                        }
                    }
                    Ok(merged.into_values().collect::<Vec<_>>())
                })
            })
            .collect();
        let mut merged = crate::pipeline::run(workers, jobs)?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        merged.sort_unstable_by_key(|(_, sequence)| *sequence);
        Ok(GroupRows::generic(
            a,
            self.env,
            merged.into_iter().map(|(group, _)| group).collect(),
            true,
        ))
    }
}

/**
 * Fold the group `from` into `into`. Ordinary
 * accumulators merge their serialized states; DISTINCT unions histories and steps only new
 * values. The key values come from whichever group's first row comes first.
 *
 * # Errors
 *
 * The errors of the accumulators' `write_state` and `merge_state`.
 */
fn merge_group(
    a: &Aggregate,
    into: &mut GroupState,
    from: GroupState,
    state: &mut Vec<u8>,
    env: Env<'_>,
    rt: &mut Runtime,
    merge_held: &mut Reservation,
) -> Result<()> {
    for (position, (to, mut from)) in into.aggs.iter_mut().zip(from.aggs).enumerate() {
        match (&mut to.seen, from.seen) {
            (Some(to_seen), Some(from_seen)) => {
                if super::aggregate::is_distinct_count(&a.aggregates[position]) {
                    to_seen.union_count(from_seen)?;
                    continue;
                }
                let added = to_seen.merge(from_seen, merge_held)?;
                if added.is_empty() {
                    continue;
                }
                let call = &a.aggregates[position];
                let mut columns = Vec::with_capacity(call.arg_types.len());
                for (index, ty) in call.arg_types.iter().enumerate() {
                    let mut output = ColumnBuffer::new(ty);
                    output.reserve(added.len());
                    for row in &added {
                        output.push(row[index].clone())?;
                    }
                    columns.push(Column::new(Arc::new(output)));
                }
                to.acc.step_block(
                    &columns,
                    &mut EvalCtx {
                        rt,
                        env,
                        outer: &[],
                    },
                )?;
                to.track_heap(merge_held)?;
            }
            (None, None) => {
                if !to.acc.merge_local(from.acc.as_mut()) {
                    state.clear();
                    from.acc.write_state(state)?;
                    let mut input = &state[..];
                    to.acc.merge_state(&mut input)?;
                }
                to.track_heap(merge_held)?;
            }
            _ => {
                return Err(Error::internal(
                    "DISTINCT flags differ between parallel aggregate states",
                ));
            }
        }
    }
    if from.first < into.first {
        into.key_vals = from.key_vals;
        into.first = from.first;
    }
    Ok(())
}

/**
 * The place of row `row` of morsel `morsel` in one scan of the table: the morsel in the
 * high 64 bits, the row in the low, so places compare in scan order.
 */
fn place(morsel: usize, row: u64) -> u128 {
    (morsel as u128) << 64 | u128::from(row)
}

/** The part the threads run, owned so that they can hold it. */
#[derive(Clone)]
struct Segment {
    /** The `Filter` and `Project` steps over the scan's rows, in the order they run. */
    steps: Vec<Step>,
    /** What the threads do with each row out of the steps. */
    top: Top,
}

/** One step of a [`Segment`]'s chain. */
#[derive(Clone)]
enum Step {
    /** Keep the rows the predicate is true for. */
    Filter(EvalExpr),
    Expand(EvalExpr, DataType),
    /** Replace each row by these expressions over it. */
    Project {
        exprs: Vec<EvalExpr>,
        types: Vec<DataType>,
    },
    /** Each tuple has a distinct literal group key. Its fields can be projected
     * as one column batch without allocating a tuple for each expanded row. */
    TupleGroups {
        arms: Vec<Vec<EvalExpr>>,
        schema: Arc<BlockSchema>,
    },
    /** Order-insensitive expansion of a literal array (optionally wrapped in a
     * self-contained `array_filter`) whose only projected column is the expanded element.
     * Each arm streams in bounded chunks without copying into an interleaved buffer. */
    ArrayArms {
        arms: Vec<EvalExpr>,
        filter: Option<EvalExpr>,
        schema: Arc<BlockSchema>,
    },
}

/** The top of a [`Segment`]. */
#[derive(Clone)]
enum Top {
    /** Hand the rows over in order. */
    Rows,
    /** Remove duplicates inside each morsel before the global ordered filter. */
    Distinct {
        types: Vec<DataType>,
        collations: Vec<Collation>,
    },

    Aggregate(Box<Aggregate>),
    /** Sort the rows by `keys`, keeping the first `retain` when a `LIMIT` bounds them. */
    Sort {
        keys: Vec<SortKey>,
        types: Vec<DataType>,
        retain: Option<usize>,
    },
}

/** Exact pairs of an integer and an interned binary label. Small observed integer ranges
 * use one label mask per integer. All other pairs use the sparse set. */
#[derive(Default)]
pub(super) struct TextIntegerKeys {
    short_labels: hashbrown::HashMap<u128, usize>,
    labels: hashbrown::HashMap<Box<[u8]>, usize>,
    dense: Option<(u64, Vec<u64>)>,
    sparse: hashbrown::HashSet<(u64, usize)>,
}

impl TextIntegerKeys {
    /** Include the byte length so embedded and trailing zeros remain part of the key. */
    fn short_label(name: &[u8]) -> Option<u128> {
        if name.len() > 15 {
            return None;
        }
        let mut bytes = [0; 16];
        bytes[..name.len()].copy_from_slice(name);
        bytes[15] = name.len() as u8;
        Some(u128::from_le_bytes(bytes))
    }

    pub(super) fn known_label(&self, name: &[u8]) -> Option<usize> {
        match Self::short_label(name) {
            Some(key) => self.short_labels.get(&key).copied(),
            None => self.labels.get(name).copied(),
        }
    }

    pub(super) fn label(&mut self, name: &[u8], held: &mut Reservation) -> Result<usize> {
        let id = self.short_labels.len() + self.labels.len();
        if let Some(key) = Self::short_label(name) {
            let old = self.short_labels.capacity();
            let id = *self.short_labels.entry(key).or_insert(id);
            let growth = self.short_labels.capacity() - old;
            if growth != 0 {
                held.grow((growth * (size_of::<(u128, usize)>() + 1)) as u64)?;
            }
            return Ok(id);
        }
        if let Some(&id) = self.labels.get(name) {
            return Ok(id);
        }
        held.grow((name.len() + size_of::<(Box<[u8]>, usize)>() + 1) as u64)?;
        self.labels.insert(name.into(), id);
        Ok(id)
    }

    pub(super) fn prepare(&mut self, numbers: &Column, held: &mut Reservation) -> Result<()> {
        if self.dense.is_some() || !self.sparse.is_empty() || numbers.len() < 64 {
            return Ok(());
        }
        let mut lo = u64::MAX;
        let mut hi = 0;
        super::aggregate::for_each_u64(numbers, |_, id| {
            lo = lo.min(id);
            hi = hi.max(id);
            Ok(())
        })?;
        let span = hi - lo;
        if span < 262144 && span < (numbers.len() as u64).saturating_mul(8) {
            held.grow((span + 1) * size_of::<u64>() as u64)?;
            self.dense = Some((lo, vec![0; span as usize + 1]));
        }
        Ok(())
    }

    /** Once all known labels occur beside every integer in a small range,
     * a block of already interned labels can add rows only outside that range. */
    fn covers_block(&self, numbers: &Column) -> bool {
        use coordinator_columns::ColumnView;
        let Some((base, words)) = &self.dense else {
            return false;
        };
        let labels = self.short_labels.len() + self.labels.len();
        if !(1..=64).contains(&labels) || words.len() > numbers.len() / 8 {
            return false;
        }
        let mask = u64::MAX >> (64 - labels);
        if !words.iter().all(|word| word & mask == mask) {
            return false;
        }

        let Some((buffer, selection)) = numbers.buffer() else {
            return false;
        };
        fn within<T: Copy + Into<u64>>(
            values: &[T],
            selection: &coordinator_columns::RowSelection,
            base: u64,
            span: u64,
        ) -> bool {
            selection.contiguous(values).is_some_and(|values| {
                values
                    .iter()
                    .all(|&value| value.into().wrapping_sub(base) < span)
            })
        }
        let span = words.len() as u64;
        let view = buffer.view();
        if view.nulls.is_some() {
            return false;
        }
        match view.values {
            ColumnView::UInt8(v) => within(v, selection, *base, span),
            ColumnView::UInt16(v) => within(v, selection, *base, span),
            ColumnView::UInt32(v) => within(v, selection, *base, span),
            ColumnView::UInt64(v) => within(v, selection, *base, span),
            _ => false,
        }
    }

    #[inline]
    pub(super) fn insert(
        &mut self,
        number: u64,
        label: usize,
        held: &mut Reservation,
    ) -> Result<bool> {
        if label < 64
            && let Some((lo, words)) = &mut self.dense
            && let Some(index) = number
                .checked_sub(*lo)
                .and_then(|i| usize::try_from(i).ok())
            && let Some(word) = words.get_mut(index)
        {
            let mask = 1 << label;
            let fresh = *word & mask == 0;
            *word |= mask;
            return Ok(fresh);
        }
        self.insert_sparse(number, label, held)
    }

    fn insert_sparse(&mut self, number: u64, label: usize, held: &mut Reservation) -> Result<bool> {
        let before = self.sparse.capacity();
        let fresh = self.sparse.insert((number, label));
        if self.sparse.capacity() > before {
            held.grow(
                ((self.sparse.capacity() - before) * (size_of::<(u64, usize)>() + 1)) as u64,
            )?;
        }
        Ok(fresh)
    }

    pub(super) fn contains(&self, number: u64, label: usize) -> bool {
        if label < 64
            && let Some((base, words)) = &self.dense
            && let Some(word) = number
                .checked_sub(*base)
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| words.get(i))
        {
            return word & (1 << label) != 0;
        }
        self.sparse.contains(&(number, label))
    }
}

pub(super) enum DistinctKeys {
    Compact(super::distinct::CompactKeys),
    Float(super::distinct::FloatKeys),
    TextInteger {
        text: usize,
        values: TextIntegerKeys,
    },
    Generic(HashSet<Vec<BlockKey>>),
    U64 {
        direct: Vec<u64>,
        overflow: HashSet<u64>,
    },
}

/** A non-null binary label paired with a lossless unsigned integer or timestamp. */
pub(super) fn text_integer_position(types: &[DataType], collations: &[Collation]) -> Option<usize> {
    if types.len() != 2 || collations.iter().any(|&c| c != Collation::Binary) {
        return None;
    }
    (0..2).find(|&text| {
        matches!(
            types[text].remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        ) && matches!(
            types[1 - text],
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date
                | DataType::DateTime(_)
        )
    })
}

impl DistinctKeys {
    const DIRECT_KEYS: u64 = 1 << 24;

    pub(super) fn with_collations(types: &[DataType], collations: &[Collation]) -> Self {
        if let Some(keys) = super::distinct::CompactKeys::new(types, collations) {
            return Self::Compact(keys);
        }
        if let Some(text) = text_integer_position(types, collations) {
            return Self::TextInteger {
                text,
                values: Default::default(),
            };
        }
        Self::new(types)
    }
    pub(super) fn new(types: &[DataType]) -> Self {
        if matches!(types, [DataType::Float32 | DataType::Float64]) {
            Self::Float(Default::default())
        } else if types == [DataType::UInt64] {
            Self::U64 {
                direct: Vec::new(),
                overflow: HashSet::new(),
            }
        } else {
            Self::Generic(HashSet::new())
        }
    }

    /** A populated bitmap word needs one load and one store on the hot path. */
    #[inline]
    fn insert_u64(
        direct: &mut Vec<u64>,
        overflow: &mut HashSet<u64>,
        key: u64,
        held: &mut Reservation,
    ) -> Result<bool> {
        let word = key / 64;
        if word < direct.len() as u64 {
            let bits = &mut direct[word as usize];
            let mask = 1_u64 << (key % 64);
            let fresh = *bits & mask == 0;
            *bits |= mask;
            return Ok(fresh);
        }
        Self::insert_outside_bitmap(direct, overflow, key, held)
    }

    fn insert_outside_bitmap(
        direct: &mut Vec<u64>,
        overflow: &mut HashSet<u64>,
        key: u64,
        held: &mut Reservation,
    ) -> Result<bool> {
        if key >= Self::DIRECT_KEYS {
            let previous = overflow.capacity();
            let inserted = overflow.insert(key);
            if overflow.capacity() != previous {
                held.grow(((overflow.capacity() - previous) * (size_of::<u64>() + 2)) as u64)?;
            }
            return Ok(inserted);
        }
        let word = key as usize / 64;
        let len = (word + 1).next_power_of_two();
        held.grow(((len - direct.len()) * size_of::<u64>()) as u64)?;
        direct.resize(len, 0);
        direct[word] = 1_u64 << (key % 64);
        Ok(true)
    }

    /** Set a whole run of consecutive new keys or skip one already represented.
     * Mixed ranges keep the ordinary row-level insertion order. */
    fn insert_run(
        column: &Column,
        direct: &mut Vec<u64>,
        held: &mut Reservation,
    ) -> Result<Option<bool>> {
        let Some((buffer, selection)) = column.buffer() else {
            return Ok(None);
        };
        let coordinator_columns::ColumnView::UInt64(values) = buffer.view().values else {
            return Ok(None);
        };
        let Some(values) = selection.contiguous(values) else {
            return Ok(None);
        };
        if values.len() < 64 {
            return Ok(None);
        }
        let first = values[0];
        let last = values[values.len() - 1];
        if last >= Self::DIRECT_KEYS
            || first.checked_add(values.len() as u64 - 1) != Some(last)
            || !values
                .iter()
                .enumerate()
                .all(|(i, &k)| k == first + i as u64)
        {
            return Ok(None);
        }
        let start = first as usize / 64;
        let end = last as usize / 64;
        let mask = |i| {
            let low = if i == start {
                u64::MAX << (first % 64)
            } else {
                u64::MAX
            };
            let high = if i == end {
                u64::MAX >> (63 - last % 64)
            } else {
                u64::MAX
            };
            low & high
        };
        let fresh = direct.get(start).is_none_or(|word| word & mask(start) == 0);
        for i in start..=end.min(direct.len().saturating_sub(1)) {
            let word = direct.get(i).copied().unwrap_or(0);
            if word & mask(i) != (if fresh { 0 } else { mask(i) }) {
                return Ok(None);
            }
        }
        if !fresh {
            return Ok((end < direct.len()).then_some(false));
        }
        if end >= direct.len() {
            let len = (end + 1).next_power_of_two();
            held.grow(((len - direct.len()) * size_of::<u64>()) as u64)?;
            direct.resize(len, 0);
        }
        for (offset, word) in direct[start..=end].iter_mut().enumerate() {
            *word |= mask(start + offset);
        }
        Ok(Some(true))
    }

    /** Insert one key when the caller has already read its typed value. */
    #[inline]
    pub(super) fn insert_unsigned(&mut self, key: u64, held: &mut Reservation) -> Result<bool> {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        Self::insert_u64(direct, overflow, key, held)
    }

    /**
     * Insert a contiguous slice of non-null unsigned keys into the bitmap with one
     * pre-flight range check and resize per block instead of per-row bounds checks.
     *
     * # Errors
     *
     * Returns memory-limit errors if growing the bitmap or overflow set exceeds budget.
     */
    pub(super) fn insert_unsigned_slice(
        &mut self,
        values: &[u64],
        held: &mut Reservation,
    ) -> Result<()> {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        let Some(&max_key) = values.iter().max() else {
            return Ok(());
        };
        if max_key < Self::DIRECT_KEYS {
            let need = (max_key as usize >> 6) + 1;
            if need > direct.len() {
                let target = need
                    .next_multiple_of(64)
                    .min((Self::DIRECT_KEYS as usize) >> 6);
                held.grow(((target - direct.len()) * size_of::<u64>()) as u64)?;
                direct.resize(target, 0);
            }
            let bits = direct.as_mut_slice();
            for &key in values {
                let word = (key >> 6) as usize;
                bits[word] |= 1u64 << (key & 63);
            }
            return Ok(());
        }
        for &key in values {
            Self::insert_u64(direct, overflow, key, held)?;
        }
        Ok(())
    }

    pub(super) fn unsigned_cardinality(&self) -> usize {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        direct
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum::<usize>()
            + overflow.len()
    }

    /** Borrow the dense bitmap words and overflow set of an unsigned `DistinctKeys`. */
    pub(super) fn unsigned_parts(&self) -> (&[u64], &HashSet<u64>) {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        (direct.as_slice(), overflow)
    }

    /** Count common keys without materializing the distinct intersection. */
    pub(super) fn unsigned_overlap(&self, other: &Self) -> usize {
        let (
            Self::U64 {
                direct: a,
                overflow: left,
            },
            Self::U64 {
                direct: b,
                overflow: right,
            },
        ) = (self, other)
        else {
            unreachable!("unsigned distinct state")
        };
        a.iter()
            .zip(b)
            .map(|(&x, &y)| (x & y).count_ones() as usize)
            .sum::<usize>()
            + left.intersection(right).count()
    }

    #[inline]
    pub(super) fn contains_unsigned(&self, key: u64) -> bool {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        if key >= Self::DIRECT_KEYS {
            return overflow.contains(&key);
        }
        direct
            .get(key as usize / 64)
            .is_some_and(|&word| word & (1 << (key % 64)) != 0)
    }

    /** Consume one right-hand key after its first match in a distinct intersection. */
    #[inline]
    pub(super) fn take_unsigned(&mut self, key: u64) -> bool {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        if key >= Self::DIRECT_KEYS {
            return overflow.remove(&key);
        }
        let Some(word) = direct.get_mut(key as usize / 64) else {
            return false;
        };
        let bit = 1u64 << (key % 64);
        let present = *word & bit != 0;
        *word &= !bit;
        present
    }

    /** Merge storage already reserved by the two partial aggregations. */
    pub(super) fn union_unsigned(&mut self, other: Self) {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        let Self::U64 {
            direct: mut words,
            overflow: mut extra,
        } = other
        else {
            unreachable!("unsigned distinct state")
        };
        if words.len() > direct.len() {
            std::mem::swap(direct, &mut words);
        }
        for (target, source) in direct.iter_mut().zip(words) {
            *target |= source;
        }
        if extra.len() > overflow.len() {
            std::mem::swap(overflow, &mut extra);
        }
        overflow.extend(extra);
    }

    pub(super) fn insert_row(
        &mut self,
        row: &Row,
        collations: &[Collation],
        held: &mut Reservation,
    ) -> Result<bool> {
        match self {
            Self::Compact(keys) => keys.insert_row(row, held),
            Self::Float(keys) => {
                let old = keys.bytes();
                let fresh = keys.insert(row[0].as_f64().expect("float key"));
                if keys.bytes() > old {
                    held.grow((keys.bytes() - old) as u64)?;
                }
                Ok(fresh)
            }
            Self::TextInteger { text, values } => {
                let key = row[*text]
                    .as_bytes()
                    .ok_or_else(|| Error::internal("binary distinct key is missing"))?;
                let id = row[1 - *text]
                    .as_u64()
                    .ok_or_else(|| Error::internal("unsigned distinct key is missing"))?;
                let label = values.label(key, held)?;
                values.insert(id, label, held)
            }
            Self::U64 { direct, overflow } => {
                let key = row[0].as_u64().ok_or_else(|| {
                    Error::internal("an unsigned distinct key has no integer value")
                })?;
                Self::insert_u64(direct, overflow, key, held)
            }
            Self::Generic(seen) => {
                let key = row
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(position, value)| {
                        BlockKey::from_value(
                            value,
                            collations
                                .get(position)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                    })
                    .collect::<Vec<_>>();
                let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                if seen.insert(key) {
                    held.grow(bytes)?;
                    return Ok(true);
                }
                Ok(false)
            }
        }
    }

    /** The ordered reader owns the final set. Skip the local hash table when
     * sampled keys are mostly unique and a second table would remove few rows. */
    fn useful_partial(&self, block: &Block) -> Result<bool> {
        const SAMPLE: usize = 64;
        if block.rows() < SAMPLE * 4 || !matches!(self, Self::TextInteger { .. } | Self::Float(_)) {
            return Ok(true);
        }
        let mut sample = [0u64; SAMPLE];
        let stride = block.rows() / SAMPLE;
        match self {
            Self::Float(_) => {
                let column = block.column(0)?;
                for (position, key) in sample.iter_mut().enumerate() {
                    *key = super::distinct::float_bits(
                        column.as_f64(position * stride).expect("float key"),
                    );
                }
            }
            Self::TextInteger { text, .. } => {
                let numbers = block.column(1 - *text)?;
                for (position, key) in sample.iter_mut().enumerate() {
                    *key = numbers
                        .as_u64(position * stride)
                        .expect("unsigned distinct key");
                }
            }
            _ => unreachable!(),
        }
        sample.sort_unstable();
        Ok(sample.windows(2).filter(|pair| pair[0] == pair[1]).count() >= SAMPLE / 8)
    }

    pub(super) fn insert_block(
        &mut self,
        block: Block,
        collations: &[Collation],
        held: &mut Reservation,
    ) -> Result<Block> {
        match self {
            Self::Compact(keys) => keys.insert_block(block, held),
            Self::Float(keys) => {
                let column = block.column(0)?;
                let old = keys.bytes();
                keys.prepare(column, held);
                use coordinator_columns::ColumnView;
                let native =
                    column
                        .buffer()
                        .and_then(|(buffer, selection)| match buffer.view().values {
                            ColumnView::Float32(v) => selection
                                .contiguous(v)
                                .map(|v| keys.select(v.iter().copied().map(f64::from))),
                            ColumnView::Float64(v) => selection
                                .contiguous(v)
                                .map(|v| keys.select(v.iter().copied())),
                            _ => None,
                        });
                let keep = native.unwrap_or_else(|| {
                    keys.select((0..block.rows()).map(|row| column.as_f64(row).expect("float key")))
                });
                let new = keys.bytes();
                if new > old {
                    held.grow((new - old) as u64)?;
                } else if new < old {
                    held.shrink((old - new) as u64);
                }
                if keep.len() == block.rows() {
                    Ok(block)
                } else {
                    block.selected(coordinator_columns::RowSelection::indices(keep))
                }
            }
            Self::TextInteger { text, values } => {
                let keys = block.column(*text)?;
                let numbers = block.column(1 - *text)?;
                values.prepare(numbers, held)?;
                let codes = keys.map_string_cycles(|_, bytes| values.label(bytes, held))?;
                if codes.is_some() && values.covers_block(numbers) {
                    return block.selected(coordinator_columns::RowSelection::range(0..0));
                }
                let mut retained = Vec::with_capacity(block.rows());
                {
                    let read = keys.string_reader();
                    super::aggregate::for_each_u64(numbers, |row, id| {
                        let label = match &codes {
                            Some(codes) => codes[row],
                            None => values.label(read(row).expect("binary distinct key"), held)?,
                        };
                        if values.insert(id, label, held)? {
                            retained.push(row as u32);
                        }
                        Ok(())
                    })?;
                }
                if retained.len() == block.rows() {
                    Ok(block)
                } else {
                    block.selected(coordinator_columns::RowSelection::indices(retained))
                }
            }
            Self::U64 { direct, overflow } => {
                let column = block.column(0)?;
                if let Some(fresh) = Self::insert_run(column, direct, held)? {
                    return if fresh {
                        Ok(block)
                    } else {
                        block.selected(coordinator_columns::RowSelection::range(0..0))
                    };
                }
                let mut retained = Vec::with_capacity(block.rows());
                super::aggregate::for_each_u64(column, |row, key| {
                    if Self::insert_u64(direct, overflow, key, held)? {
                        retained.push(row as u32);
                    }
                    Ok(())
                })?;
                if retained.len() == block.rows() {
                    return Ok(block);
                }
                block.selected(coordinator_columns::RowSelection::indices(retained))
            }
            Self::Generic(seen) => {
                let mut retained = Vec::with_capacity(block.rows());
                for row in 0..block.rows() {
                    let key = (0..block.schema().len())
                        .map(|register| match block.column(register) {
                            Ok(column) => column_key(
                                column,
                                row,
                                collations
                                    .get(register)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            ),
                            Err(_) => BlockKey::Null,
                        })
                        .collect::<Vec<_>>();
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if seen.insert(key) {
                        held.grow(bytes)?;
                        retained.push(row as u32);
                    }
                }
                block.selected(coordinator_columns::RowSelection::indices(retained))
            }
        }
    }
}

impl Segment {
    fn split(input: &PlanNode) -> Option<(Segment, &PlanNode)> {
        let (top, mut node) = match input {
            PlanNode::Aggregate(a) if a.phase == coordinator_plan::AggregatePhase::Single => {
                let calls = Aggregate {
                    phase: coordinator_plan::AggregatePhase::Single,
                    key_limit: a.key_limit,
                    input: Box::new(PlanNode::SingleRow),
                    group_by: a.group_by.clone(),
                    group_types: a.group_types.clone(),
                    group_collations: a.group_collations.clone(),
                    grouping_sets: Vec::new(),
                    totals_set_id: None,
                    aggregates: a.aggregates.clone(),
                    having: None,
                };
                (Top::Aggregate(Box::new(calls)), &*a.input)
            }
            PlanNode::Sort {
                input,
                keys,
                limit,
                input_types,
            } => {
                let retain = limit
                    .as_ref()
                    .filter(|l| !l.with_ties)
                    .and_then(|l| usize::try_from(l.retain).ok());
                (
                    Top::Sort {
                        keys: keys.clone(),
                        types: input_types.clone(),
                        retain,
                    },
                    &**input,
                )
            }
            PlanNode::Distinct {
                input,
                column_types,
                column_collations,
            } => (
                Top::Distinct {
                    types: column_types.clone(),
                    collations: column_collations.clone(),
                },
                &**input,
            ),
            other => (Top::Rows, other),
        };
        let mut steps = Vec::new();
        loop {
            match node {
                PlanNode::Filter { input, predicate } => {
                    steps.push(Step::Filter(predicate.clone()));
                    node = input;
                }
                PlanNode::Expand {
                    input,
                    exprs,
                    array_types,
                    left,
                } if !left && exprs.len() == 1 => {
                    steps.push(Step::Expand(exprs[0].clone(), array_types[0].clone()));
                    node = input;
                }
                PlanNode::Project {
                    input,
                    exprs,
                    types,
                } if types.len() == exprs.len() => {
                    steps.push(Step::Project {
                        exprs: exprs.clone(),
                        types: types.clone(),
                    });
                    node = input;
                }
                PlanNode::SeqScan(_)
                | PlanNode::SortingKeyScan(_)
                | PlanNode::TableFunctionScan(_) => break,
                _ => return None,
            }
        }
        steps.reverse();
        let mut segment = Segment { steps, top };
        if segment.project_tuple_groups(node).is_none() {
            segment.project_array_arms(node);
        }
        Some((segment, node))
    }

    fn project_tuple_groups(&mut self, scan: &PlanNode) -> Option<()> {
        let Top::Aggregate(aggregate) = &mut self.top else {
            return None;
        };
        let width = match scan {
            PlanNode::SeqScan(scan) => scan.column_count,
            PlanNode::SortingKeyScan(scan) => scan.column_count,
            _ => return None,
        };
        // Handle both `[Expand, Project([Column(width)])]` and `[Expand]` when
        // `fold_project_into_aggregate` already folded the single-column projection
        // into the aggregate.
        let (items, tuple, tuple_reg) = match self.steps.as_slice() {
            [
                Step::Expand(EvalExpr::Array(items), DataType::Array(element)),
                Step::Project { exprs, .. },
            ] if matches!(exprs.as_slice(), [EvalExpr::Column(r)] if *r == width) => {
                let DataType::Tuple(tuple) = element.as_ref() else {
                    return None;
                };
                (items, tuple, 0usize)
            }
            [Step::Expand(EvalExpr::Array(items), DataType::Array(element))] => {
                let DataType::Tuple(tuple) = element.as_ref() else {
                    return None;
                };
                (items, tuple, width)
            }
            _ => return None,
        };
        if aggregate.key_limit.is_some()
            || !aggregate.grouping_sets.is_empty()
            || aggregate
                .aggregates
                .iter()
                .any(|a| a.filter.is_some() || !a.order_by.is_empty())
        {
            return None;
        }
        let field = |expr: &EvalExpr| -> Option<usize> {
            let EvalExpr::Func { kernel, args, .. } = expr else {
                return None;
            };
            let [
                EvalExpr::Column(reg),
                EvalExpr::Literal(Value::UInt64(position)),
            ] = args.as_slice()
            else {
                return None;
            };
            if *reg != tuple_reg {
                return None;
            }
            let index = usize::try_from(*position).ok()?.checked_sub(1)?;
            (kernel.signature()?.0 == "tuple_element" && index < tuple.elements.len())
                .then_some(index)
        };
        let [key] = aggregate.group_by.as_slice() else {
            return None;
        };
        let key = field(key)?;
        if !matches!(
            tuple.elements[key],
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::String
        ) {
            return None;
        }
        #[derive(PartialEq, Eq, Hash)]
        enum ArmKey {
            U(u64),
            I(i64),
            S(Box<[u8]>),
        }
        fn const_literal(expr: &EvalExpr) -> Option<Value> {
            match expr {
                EvalExpr::Literal(v) => Some(v.clone()),
                EvalExpr::Cast { operand, caster } => caster.cast(const_literal(operand)?).ok(),
                EvalExpr::Unary { call, operand, .. } => call.apply(&const_literal(operand)?).ok(),
                _ => None,
            }
        }
        let mut labels = HashSet::new();
        let mut arms = Vec::with_capacity(items.len());
        for item in items {
            let (fields, src_elements) = match item {
                EvalExpr::Tuple(fields) => (fields, None),
                EvalExpr::Cast { operand, caster }
                    if matches!(caster.mode(), coordinator_types::CastMode::Cast) =>
                {
                    let EvalExpr::Tuple(fields) = operand.as_ref() else {
                        return None;
                    };
                    let DataType::Tuple(src_tuple) = caster.from_type() else {
                        return None;
                    };
                    if src_tuple.elements.len() != tuple.elements.len() {
                        return None;
                    }
                    (fields, Some(&src_tuple.elements))
                }
                _ => return None,
            };
            if fields.len() != tuple.elements.len() {
                return None;
            }
            let mut normalized = Vec::with_capacity(fields.len());
            for (idx, field_expr) in fields.iter().enumerate() {
                let target_ty = &tuple.elements[idx];
                let src_ty = src_elements.map(|els| &els[idx]);
                if let EvalExpr::Column(_) = field_expr {
                    if src_ty.is_some_and(|st| st != target_ty) {
                        return None;
                    }
                    normalized.push(field_expr.clone());
                } else if let Some(mut lit) = const_literal(field_expr) {
                    if let Some(st) = src_ty
                        && st != target_ty
                    {
                        let caster = coordinator_types::Caster::new(
                            st,
                            target_ty,
                            coordinator_types::CastMode::Cast,
                        )
                        .ok()?;
                        lit = caster.cast(lit).ok()?;
                    }
                    normalized.push(EvalExpr::Literal(lit));
                } else {
                    return None;
                }
            }
            let arm_key = match &normalized[key] {
                EvalExpr::Literal(Value::UInt64(v)) => ArmKey::U(*v),
                EvalExpr::Literal(Value::Int64(v)) => ArmKey::I(*v),
                EvalExpr::Literal(Value::String(s)) => ArmKey::S(s.as_ref().into()),
                _ => return None,
            };
            if !labels.insert(arm_key) {
                return None;
            }
            arms.push(normalized);
        }
        // The first input row introduces groups in arm order. Each group then
        // consumes its rows in scan order, just as in row-major expansion.
        let arguments = aggregate
            .aggregates
            .iter()
            .map(|call| {
                call.args
                    .iter()
                    .map(|arg| field(arg).map(EvalExpr::Column))
                    .collect::<Option<Vec<_>>>()
            })
            .collect::<Option<Vec<_>>>()?;
        aggregate.group_by[0] = EvalExpr::Column(key);
        for (call, args) in aggregate.aggregates.iter_mut().zip(arguments) {
            call.args = args;
        }
        self.steps = vec![Step::TupleGroups {
            arms,
            schema: Arc::new(BlockSchema::new(tuple.elements.clone())),
        }];
        Some(())
    }

    /**
     * Rewrite `[Step::Expand(Array(items) | array_filter(x -> pred(x), Array(items))), Step::Project([Column(width)])]`
     * feeding an order-insensitive `Top::Aggregate` into `Step::ArrayArms`, eliminating row-major
     * interleaving copies, `RowSelection` indirection on discarded input columns, and 65K-row
     * temporary allocations on computed arms.
     */
    fn project_array_arms(&mut self, scan: &PlanNode) -> Option<()> {
        let Top::Aggregate(aggregate) = &self.top else {
            return None;
        };
        if aggregate.key_limit.is_some()
            || !aggregate.grouping_sets.is_empty()
            || aggregate.aggregates.iter().any(|call| {
                let collation = call
                    .arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary);
                !call.order_by.is_empty()
                    || !call.func.merges_in_any_order_with_params(
                        &call.params,
                        &call.arg_types,
                        collation,
                    )
            })
        {
            return None;
        }
        let mut width = match scan {
            PlanNode::SeqScan(scan) => scan.column_count,
            PlanNode::SortingKeyScan(scan) => scan.column_count,
            _ => return None,
        };
        let mut expand_idx = None;
        for (idx, step) in self.steps.iter().enumerate() {
            match step {
                Step::Filter(_) => {}
                Step::Project { types, .. } => width = types.len(),
                Step::Expand(_, _) => {
                    expand_idx = Some((idx, width));
                    break;
                }
                Step::TupleGroups { .. } | Step::ArrayArms { .. } => return None,
            }
        }
        let (idx, input_width) = expand_idx?;
        let has_trailing_project = match self.steps.get(idx + 1) {
            Some(Step::Project { exprs, .. }) if matches!(exprs.as_slice(), [EvalExpr::Column(r)] if *r == input_width) => {
                true
            }
            None => {
                // When `fold_project_into_aggregate` already folded `Project([Column(input_width)])`
                // into the `Aggregate`, rewrite `Step::Expand` directly as long as the aggregate
                // only references the expanded output register (`input_width`).
                let only_expanded = |expr: &EvalExpr| {
                    coordinator_expr::column_refs(expr)
                        .into_iter()
                        .all(|col| col == input_width)
                };
                if !aggregate.group_by.iter().all(only_expanded)
                    || !aggregate.aggregates.iter().all(|call| {
                        call.args.iter().all(only_expanded)
                            && call.filter.as_ref().is_none_or(only_expanded)
                    })
                {
                    return None;
                }
                false
            }
            _ => return None,
        };
        let Step::Expand(expr, DataType::Array(element)) = &self.steps[idx] else {
            return None;
        };
        let (arms, filter) = match expr {
            EvalExpr::Array(items) if !items.is_empty() => (items.clone(), None),
            EvalExpr::HigherOrderFunc {
                kernel,
                args,
                lambdas,
                ..
            } if kernel
                .signature()
                .is_some_and(|(name, _, _)| name == "array_filter")
                && let [EvalExpr::Array(items)] = args.as_slice()
                && !items.is_empty()
                && let [lambda] = lambdas.as_slice()
                && lambda.parameters == 1
                && lambda.deterministic
                && matches!(lambda.return_type, DataType::Bool | DataType::UInt8)
                && coordinator_expr::column_refs(&lambda.body)
                    .into_iter()
                    .all(|col| col == lambda.parameter_base) =>
            {
                let mut predicate = lambda.body.clone();
                coordinator_expr::replace_columns(&mut predicate, &mut |r| {
                    (r == lambda.parameter_base).then_some(EvalExpr::Column(0))
                });
                (items.clone(), Some(predicate))
            }
            _ => return None,
        };
        let replacement = Step::ArrayArms {
            arms,
            filter,
            schema: Arc::new(BlockSchema::new(vec![element.as_ref().clone()])),
        };
        if has_trailing_project {
            self.steps
                .splice(idx..=idx + 1, std::iter::once(replacement));
        } else {
            self.steps[idx] = replacement;
            if let Top::Aggregate(aggregate) = &mut self.top {
                let mut remap = |col: usize| (col == input_width).then_some(EvalExpr::Column(0));
                for expr in &mut aggregate.group_by {
                    coordinator_expr::replace_columns(expr, &mut remap);
                }
                for call in &mut aggregate.aggregates {
                    for arg in &mut call.args {
                        coordinator_expr::replace_columns(arg, &mut remap);
                    }
                    if let Some(filter) = &mut call.filter {
                        coordinator_expr::replace_columns(filter, &mut remap);
                    }
                }
            }
        }
        Some(())
    }

    /** First `Step::Filter` predicate directly above the scan leaf, if any. */
    fn leaf_filter_hint(&self) -> Option<&EvalExpr> {
        match self.steps.first() {
            Some(Step::Filter(predicate)) => Some(predicate),
            _ => None,
        }
    }

    /** Scalar subplans whose values this segment's workers need. */
    fn scalar_subqueries(&self) -> Vec<SubqueryId> {
        let mut ids = Vec::new();
        for step in &self.steps {
            match step {
                Step::Filter(EvalExpr::InSubquery { subject, id, .. }) => {
                    ids.push(*id);
                    ids.extend(scalar_subquery_refs(subject));
                }
                Step::Filter(EvalExpr::InSubqueryRow { subjects, id, .. }) => {
                    ids.push(*id);
                    for subject in subjects {
                        ids.extend(scalar_subquery_refs(subject));
                    }
                }
                Step::TupleGroups { .. } => {}
                Step::ArrayArms { arms, filter, .. } => {
                    for arm in arms {
                        ids.extend(scalar_subquery_refs(arm));
                    }
                    if let Some(predicate) = filter {
                        ids.extend(scalar_subquery_refs(predicate));
                    }
                }
                Step::Filter(predicate) | Step::Expand(predicate, _) => {
                    ids.extend(scalar_subquery_refs(predicate))
                }
                Step::Project { exprs, .. } => {
                    for expr in exprs {
                        ids.extend(scalar_subquery_refs(expr));
                    }
                }
            }
        }
        match &self.top {
            Top::Aggregate(a) => {
                for expr in &a.group_by {
                    ids.extend(scalar_subquery_refs(expr));
                }
                for call in &a.aggregates {
                    for expr in &call.args {
                        ids.extend(scalar_subquery_refs(expr));
                    }
                    if let Some(filter) = &call.filter {
                        ids.extend(scalar_subquery_refs(filter));
                    }
                }
            }
            Top::Sort { keys, .. } => {
                for key in keys {
                    ids.extend(scalar_subquery_refs(&key.expr));
                }
            }
            Top::Rows | Top::Distinct { .. } => {}
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    fn apply_block(
        steps: &[Step],
        mut block: Block,
        ctx: &mut WorkerCtx,
        each: &mut impl FnMut(&mut WorkerCtx, Block) -> Result<bool>,
    ) -> Result<bool> {
        for (i, step) in steps.iter().enumerate() {
            match step {
                Step::Filter(predicate) => {
                    block = super::block::filtered(&block, predicate, ctx)?;
                    if block.rows() == 0 {
                        return Ok(true);
                    }
                }
                Step::TupleGroups { arms, schema } => {
                    for fields in arms {
                        let columns = fields
                            .iter()
                            .zip(schema.types())
                            .map(|(expr, ty)| eval_block(expr, ty, &block, ctx).map(Some))
                            .collect::<Result<Vec<_>>>()?;
                        let arm = block.project(schema.clone(), columns)?;
                        if !Self::apply_block(&steps[i + 1..], arm, ctx, each)? {
                            return Ok(false);
                        }
                    }
                    return Ok(true);
                }
                Step::ArrayArms {
                    arms,
                    filter,
                    schema,
                } => {
                    let element = &schema.types()[0];
                    for arm in arms {
                        let chunk_rows = if matches!(arm, EvalExpr::Column(_)) && filter.is_none() {
                            block.rows().max(1)
                        } else {
                            8192
                        };
                        let mut start = 0;
                        while start < block.rows() {
                            let end = (start + chunk_rows).min(block.rows());
                            let slice = if start == 0 && end == block.rows() {
                                block.clone()
                            } else {
                                block.slice(start..end)?
                            };
                            let col = eval_block(arm, element, &slice, ctx)?;
                            let mut arm_block = slice.project(schema.clone(), vec![Some(col)])?;
                            if let Some(predicate) = filter {
                                arm_block = super::block::filtered(&arm_block, predicate, ctx)?;
                                if arm_block.rows() == 0 {
                                    start = end;
                                    continue;
                                }
                            }
                            coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                            if !Self::apply_block(&steps[i + 1..], arm_block, ctx, each)? {
                                return Ok(false);
                            }
                            start = end;
                        }
                    }
                    return Ok(true);
                }
                Step::Expand(expr, ty) => {
                    let memory = ctx.memory().clone();
                    let mut expansion =
                        super::expand::Expansion::new(block, expr, ty, ctx, &memory)?;
                    while let Some(block) = expansion.next(&memory)? {
                        coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                        if !Self::apply_block(&steps[i + 1..], block, ctx, each)? {
                            return Ok(false);
                        }
                    }
                    return Ok(true);
                }
                Step::Project { exprs, types } => {
                    let mut columns = Vec::with_capacity(exprs.len());
                    for (expr, ty) in exprs.iter().zip(types) {
                        columns.push(Some(eval_block(expr, ty, &block, ctx)?));
                    }
                    block = block.project(Arc::new(BlockSchema::new(types.clone())), columns)?;
                }
            }
        }
        each(ctx, block)
    }
}

/** A parallel scan and the estimate reported after its workers start. */
struct ParallelScan {
    morsels: Arc<dyn ParallelMorsels>,
    total_rows: Option<u64>,
}

/** One storage or generated morsel opened on a query worker. */
enum MorselCursor<'a> {
    Storage(Box<dyn ScanCursor + Send + 'a>),
    Function(Box<dyn coordinator_functions::TableFunctionCursor + Send>),
}

impl MorselCursor<'_> {
    fn next_block(
        &mut self,
        schema: &Arc<BlockSchema>,
        ctx: &mut WorkerCtx<'_>,
    ) -> Result<Option<Block>> {
        match self {
            Self::Storage(cursor) => cursor.next_block(schema),
            Self::Function(cursor) => {
                let mut rows = Vec::with_capacity(CHUNK_ROWS);
                while rows.len() < CHUNK_ROWS {
                    match cursor.next_row(ctx)? {
                        Some(row) => rows.push(row),
                        None => break,
                    }
                }
                if rows.is_empty() {
                    return Ok(None);
                }
                Block::from_rows(Arc::clone(schema), rows).map(Some)
            }
        }
    }
}

/** The common lazy range contract shared by storage and table functions. */
trait ParallelMorsels: Send + Sync {
    fn len(&self) -> usize;
    fn open(&self, morsel: usize) -> Result<MorselCursor<'_>>;
    fn schema(&self) -> Option<&Arc<BlockSchema>> {
        None
    }
}

struct StorageMorsels {
    inner: Arc<dyn ScanMorsels>,
    schema: Arc<BlockSchema>,
}

impl StorageMorsels {
    fn new(
        inner: Arc<dyn ScanMorsels>,
        def: &coordinator_catalog::TableDef,
        memory: &MemoryTracker,
    ) -> Self {
        inner.track_memory(memory);
        Self {
            inner,
            schema: Arc::new(BlockSchema::new(
                def.columns
                    .iter()
                    .map(|column| column.data_type.clone())
                    .collect::<Vec<_>>(),
            )),
        }
    }
}

impl ParallelMorsels for StorageMorsels {
    fn len(&self) -> usize {
        self.inner.len()
    }

    fn open(&self, morsel: usize) -> Result<MorselCursor<'_>> {
        Ok(MorselCursor::Storage(self.inner.open(morsel)?))
    }

    fn schema(&self) -> Option<&Arc<BlockSchema>> {
        Some(&self.schema)
    }
}

struct FunctionMorsels {
    source: Arc<dyn coordinator_functions::TableFunctionMorsels>,
    columns: Option<Vec<usize>>,
    block_size: Option<usize>,
    schema: Arc<BlockSchema>,
}

impl ParallelMorsels for FunctionMorsels {
    fn len(&self) -> usize {
        self.source.len()
    }

    fn open(&self, morsel: usize) -> Result<MorselCursor<'_>> {
        Ok(MorselCursor::Function(self.source.open(
            morsel,
            self.columns.as_deref(),
            self.block_size,
        )?))
    }

    fn schema(&self) -> Option<&Arc<BlockSchema>> {
        Some(&self.schema)
    }
}

enum MorselSource {
    Rows(Arc<dyn ParallelMorsels>),
    Vector(Arc<dyn VectorScanMorsels>),
}

impl MorselSource {
    fn len(&self) -> usize {
        match self {
            Self::Rows(morsels) => morsels.len(),
            Self::Vector(morsels) => morsels.len(),
        }
    }

    fn open(&self, morsel: usize) -> Result<MorselCursor<'_>> {
        match self {
            Self::Rows(morsels) => morsels.open(morsel),
            Self::Vector(_) => Err(Error::internal("row cursor opened for vector candidates")),
        }
    }

    fn schema(&self) -> Option<&Arc<BlockSchema>> {
        match self {
            Self::Rows(morsels) => morsels.schema(),
            Self::Vector(_) => None,
        }
    }
}

/** What the threads of one part share. */
struct Shared {
    strings: Option<Box<ShortStrings>>,
    session: WorkerSession,
    /** The statement's wall-clock timestamp, identical in every worker. */
    now_ns: i128,
    /** The part they run. */
    segment: Segment,
    /** Uncorrelated scalar results prepared on the statement thread, indexed by subquery ID. */
    scalar_subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    /** How far past the morsel being yielded a thread may start one (rows mode). */
    window: usize,
    /** The scan's morsels. */
    morsels: MorselSource,
    /** Vector candidate phases when this is a recognized ANN top-k. */
    candidate: Option<CandidatePlan>,
    /** The next morsel to claim. */
    next: AtomicUsize,
    /** Stop: the cursor was dropped, or the rows mode returned an error. */
    cancel: AtomicBool,
    /** The first morsel a thread failed in (aggregate and sort modes); later ones are skipped. */
    failed_at: AtomicUsize,
    /** The statement's memory budget. */
    memory: MemoryTracker,
    /** Live progress shared by every worker. */
    process: Option<Arc<QueryStatus>>,
    /** The row estimate reported only after workers start successfully. */
    total_rows: Option<u64>,
    /** The statement's monotonic deadline shared with workers. */
    deadline: Option<std::time::Instant>,
    /** Shared statement spill manager when external sort is enabled. */
    spill: Option<Arc<SpillManager>>,
    worker_budget: u64,
    ordered: bool,
    /** When true, each lane scans a contiguous morsel slice so ordered merges preserve scan order. */
    ordered_morsels: bool,
    routing: std::sync::OnceLock<Option<GroupRouting>>,

    /** The morsels' chunks on their way to the statement's thread (rows mode). */
    exchange: Mutex<Exchange>,
    /** Producers wait for a free slot or space in their own queue. */
    space: Condvar,
    /** The sole ordered reader waits for a block, error, or end of the current slot. */
    ready: Condvar,
}

impl Shared {
    /** The next morsel this thread should read, or `None` when there is none or it should stop. */
    fn claim(&self) -> Option<usize> {
        if self.cancel.load(Atomic::Relaxed) {
            return None;
        }
        let m = self.next.fetch_add(1, Atomic::Relaxed);
        (m < self.morsels.len() && m < self.failed_at.load(Atomic::Relaxed)).then_some(m)
    }

    /** Whether the reading of morsel `m` should stop. */
    fn abandons(&self, m: usize) -> bool {
        self.cancel.load(Atomic::Relaxed) || m > self.failed_at.load(Atomic::Relaxed)
    }

    fn check_deadline(&self) -> Result<()> {
        if self
            .process
            .as_ref()
            .is_some_and(|process| process.is_cancelled())
        {
            return Err(Error::new(
                ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        Ok(())
    }

    /** The exchange, locked; a thread that panicked holding it left nothing half done. */
    fn lock(&self) -> MutexGuard<'_, Exchange> {
        self.exchange
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn wait_for_space<'g>(&self, guard: MutexGuard<'g, Exchange>) -> MutexGuard<'g, Exchange> {
        self.space
            .wait(guard)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /** Stop every thread and wake those that wait. */
    fn stop(&self) {
        self.cancel.store(true, Atomic::Relaxed);
        let _guard = self.lock();
        self.space.notify_all();
        self.ready.notify_one();
    }

    /** Read, transform and hand over one morsel as blocks. */
    fn each_block(
        &self,
        m: usize,
        ctx: &mut WorkerCtx,
        mut each: impl FnMut(&mut WorkerCtx, u64, Block) -> Result<bool>,
    ) -> std::result::Result<(), (u64, Error)> {
        let Some(schema) = self.morsels.schema().cloned() else {
            return Err((0, Error::internal("parallel morsel schema is unknown")));
        };
        let mut cursor = self.morsels.open(m).map_err(|e| (0, e))?;
        let mut i = 0u64;
        loop {
            self.check_deadline().map_err(|e| (i, e))?;
            if self.abandons(m) {
                return Ok(());
            }
            let block = match cursor.next_block(&schema, ctx) {
                Ok(Some(block)) => block,
                Ok(None) => return Ok(()),
                Err(e) => return Err((i, e)),
            };
            if let Some(process) = &self.process {
                process.add_read(block.rows() as u64, block.estimated_bytes());
            }
            let running =
                Segment::apply_block(&self.segment.steps, block, ctx, &mut |ctx, block| {
                    let rows = block.rows() as u64;
                    let keep = each(ctx, i, block)?;
                    i += rows;
                    Ok(keep)
                })
                .map_err(|error| (i, error))?;
            if !running {
                return Ok(());
            }
        }
    }
}

/** The chunks of the morsels being yielded (rows mode). */
struct Exchange {
    /** The morsel being yielded; `slots[0]` is its slot. */
    base: usize,
    /** The slots of morsels `base..base + slots.len()`. */
    slots: VecDeque<Slot>,
}

impl Exchange {
    /** The slot of morsel `m` (at or after `base`), made if missing. */
    fn slot(&mut self, m: usize) -> &mut Slot {
        let at = m - self.base;
        while self.slots.len() <= at {
            self.slots.push_back(Slot::default());
        }
        &mut self.slots[at]
    }
}

/** One morsel's rows on their way to the statement's thread. */
#[derive(Default)]
struct Slot {
    /** The chunks not yet read, each with the bytes it holds against the budget. */
    chunks: VecDeque<(Block, u64)>,
    /** The morsel's thread has handed over all of it. */
    done: bool,
    /** The error that ended the morsel, returned after its chunks. */
    error: Option<Error>,
}

/** What one thread ends with. */
#[allow(clippy::large_enum_variant)]
enum Outcome {
    /** Rows mode: everything went through the exchange. */
    Rows,
    /** Aggregate mode using dense states shared by all calls. */
    DenseGroups {
        groups: DenseGroups,
    },
    /** Aggregate mode: the thread's groups. */
    Groups {
        /** The groups, in the order the thread met them. */
        groups: Vec<GroupState>,
        /** Each group's canonical key and its index in `groups`. */
        index: HashMap<Vec<CellKey>, usize>,
        /** Each group's first row's place in one scan ([`place`]). */
        first: Vec<u128>,
        /** The memory the groups hold. */
        held: Reservation,
    },
    /** Aggregate states or evaluated arguments ready for the final merge. */
    GroupRuns(super::aggregate::external::Batch),
    SortBatch(super::sort::SortBatch),
    /** Unbounded columnar sort blocks tagged by `(morsel, row_offset)` for scan-order tie-breaking. */
    SortBlocks {
        blocks: Vec<(usize, u64, Block)>,
        held: Reservation,
    },
    /** Exact-scored addresses retained after this worker's post-filter top-k. */
    Candidates {
        items: Vec<CandidateScore>,
        stats: VectorStats,
        held: Reservation,
    },
}

/** A thread's end: what it made, and the error that stopped it with the error's place. */
type Finished = (Outcome, Option<(u128, Error)>);

/** The threads of one part. Dropping it stops them and waits for them. */
struct Workers {
    _slots: crate::worker::WorkerSlots,
    /** What they share. */
    shared: Arc<Shared>,
    /** Their result channels, taken by [`finish`](Workers::finish). */
    handles: Vec<mpsc::Receiver<Finished>>,
    /** The statement's reduction lane starts after its scan progress is registered. */
    inline_lane: Option<(usize, MorselIter, mpsc::Sender<Finished>)>,
}

/** Per-lane morsel assignment: dynamic stealing or a contiguous ordered slice. */
enum MorselIter {
    Dynamic,
    Range(std::ops::Range<usize>),
}

impl MorselIter {
    fn next(&mut self, shared: &Shared) -> Option<usize> {
        match self {
            Self::Dynamic => shared.claim(),
            Self::Range(range) => {
                if shared.cancel.load(Atomic::Relaxed) {
                    return None;
                }
                let m = range.next()?;
                (m < shared.morsels.len() && m < shared.failed_at.load(Atomic::Relaxed))
                    .then_some(m)
            }
        }
    }
}

impl Workers {
    /** Queue up to `threads` workers on the process-wide reusable query pool. */
    fn spawn(
        shared: &Arc<Shared>,
        threads: usize,
        reserved: Option<crate::worker::WorkerSlots>,
    ) -> Option<Workers> {
        // Reductions produce a private result and never wait on the row exchange.
        // Their caller can scan one lane while the pool processes the others.
        let inline = threads > 0
            && reserved.is_none()
            && shared.candidate.is_none()
            && matches!(shared.segment.top, Top::Aggregate(_) | Top::Sort { .. });
        let background = threads - usize::from(inline);
        let slots = if let Some(mut slots) = reserved {
            if background > slots.0
                && let Some(mut extra) = crate::worker::WorkerPool::reserve(background - slots.0)
            {
                slots.0 += std::mem::take(&mut extra.0);
            }
            slots
        } else if inline {
            crate::worker::WorkerPool::reserve(background).unwrap_or(crate::worker::WorkerSlots(0))
        } else {
            crate::worker::WorkerPool::reserve(background)?
        };
        let threads = slots.0 + usize::from(inline);
        let total_morsels = shared.morsels.len();
        let mut workers = Workers {
            _slots: slots,
            shared: Arc::clone(shared),
            handles: Vec::with_capacity(threads),
            inline_lane: None,
        };
        let caller = std::thread::current().id();
        let mut lanes = Vec::with_capacity(threads - usize::from(inline));
        for n in 0..threads {
            let shared = Arc::clone(shared);
            let iter = if shared.ordered_morsels {
                let start = n * total_morsels / threads;
                let end = (n + 1) * total_morsels / threads;
                MorselIter::Range(start..end)
            } else {
                MorselIter::Dynamic
            };
            let (send, receive) = mpsc::channel();
            workers.handles.push(receive);
            if inline && n + 1 == threads {
                workers.inline_lane = Some((n, iter, send));
                continue;
            }
            lanes.push(move || {
                let result = work(
                    &shared,
                    n,
                    iter,
                    inline && std::thread::current().id() == caller,
                );
                drop(shared);
                let _ = send.send(result);
            });
        }
        // Only reductions can run on the caller while it waits for a result.
        crate::worker::WorkerPool::spawn_lanes(inline, lanes);
        if workers.handles.is_empty() {
            None
        } else {
            Some(workers)
        }
    }

    /**
     * Wait for every thread and take what they made.
     *
     * # Errors
     *
     * The error of the threads earliest in one scan; `INTERNAL_ERROR` for a thread whose
     * panic was not caught.
     */
    fn finish(mut self) -> Result<Vec<Outcome>> {
        if let Some((lane, iter, send)) = self.inline_lane.take() {
            let _ = send.send(work(&self.shared, lane, iter, true));
        }
        let mut outcomes = Vec::with_capacity(self.handles.len());
        let mut first_error: Option<(u128, Error)> = None;
        for handle in std::mem::take(&mut self.handles) {
            let (outcome, error) = crate::worker::WorkerPool::receive(&handle)
                .map_err(|_| Error::internal("a parallel query worker stopped without a result"))?;
            outcomes.push(outcome);
            if let Some((at, e)) = error
                && first_error.as_ref().is_none_or(|(first, _)| at < *first)
            {
                first_error = Some((at, e));
            }
        }
        match first_error {
            Some((_, e)) => Err(e),
            None => Ok(outcomes),
        }
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        drop(self.inline_lane.take());
        if self.handles.is_empty() {
            return;
        }
        self.shared.stop();
        for handle in self.handles.drain(..) {
            // A worker's own errors and panics are its result, which nobody reads now.
            let _ = crate::worker::WorkerPool::receive(&handle);
        }
    }
}

/**
 * The body of thread `n`: claim morsels and run the part over them, in the mode of the
 * part's top.
 */
fn work(shared: &Shared, n: usize, mut iter: MorselIter, on_caller: bool) -> Finished {
    let _process_thread = shared
        .process
        .as_ref()
        .filter(|_| !on_caller)
        .map(QueryStatus::enter_thread);
    let mut ctx = WorkerCtx::new(n)
        .with_session(&shared.session)
        .with_now_ns(shared.now_ns)
        .with_scalar_subqueries(shared.scalar_subqueries.clone())
        .with_resources(
            shared.memory.clone(),
            shared.deadline,
            shared.process.clone(),
        );
    let ran = catch_unwind(AssertUnwindSafe(|| {
        if shared.candidate.is_some() {
            candidate_worker(shared, &mut ctx)
        } else {
            match &shared.segment.top {
                Top::Rows | Top::Distinct { .. } => {
                    rows_worker(shared, &mut ctx);
                    (Outcome::Rows, None)
                }
                Top::Aggregate(a) => aggregate_worker(shared, &mut ctx, &mut iter, a),
                Top::Sort {
                    keys,
                    retain,
                    types,
                } => sort_worker(shared, &mut ctx, keys, types, *retain),
            }
        }
    }));
    ran.unwrap_or_else(|panic| {
        // A panic outside a morsel (in the final sort of a thread's rows) has no place.
        (Outcome::Rows, Some((u128::MAX, panic_error(&panic))))
    })
}

/** `INTERNAL_ERROR` for the panic `panic` of a thread. */
fn panic_error(panic: &Box<dyn std::any::Any + Send>) -> Error {
    let text = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    Error::internal(format!("a thread of a parallel query panicked: {text}"))
}

/**
 * Run `read` over morsel `m` with panics caught: the error that stopped it, with its row's
 * number in the morsel (0 for a panic).
 */
fn guarded(read: impl FnOnce() -> std::result::Result<(), (u64, Error)>) -> Option<(u64, Error)> {
    match catch_unwind(AssertUnwindSafe(read)) {
        Ok(Ok(())) => None,
        Ok(Err(failed)) => Some(failed),
        Err(panic) => Some((0, panic_error(&panic))),
    }
}

/** Read morsels and hand their transformed blocks over in scan order. */
fn rows_worker(shared: &Shared, ctx: &mut WorkerCtx) {
    while let Some(m) = shared.claim() {
        {
            let mut exchange = shared.lock();
            while m >= exchange.base + shared.window && !shared.cancel.load(Atomic::Relaxed) {
                exchange = shared.wait_for_space(exchange);
            }
            if shared.cancel.load(Atomic::Relaxed) {
                return;
            }
            exchange.slot(m);
        }
        // A worker may claim later morsels before earlier ones. Keeping this set across
        // morsels could therefore hide the first occurrence, so partial DISTINCT is local
        // to exactly one morsel and the consumer makes the final decision in scan order.
        let mut seen = match &shared.segment.top {
            Top::Distinct { types, collations } => {
                Some(DistinctKeys::with_collations(types, collations))
            }
            _ => None,
        };
        let mut seen_held = Reservation::batched(&shared.memory);
        let failed = guarded(|| {
            shared.each_block(m, ctx, |_, _, mut block| {
                if let Some(seen) = &mut seen
                    && (shared.memory.limit() != 0 || seen.useful_partial(&block)?)
                {
                    let collations = match &shared.segment.top {
                        Top::Distinct { collations, .. } => collations,
                        _ => unreachable!("DISTINCT set exists only in DISTINCT mode"),
                    };
                    block = seen.insert_block(block, collations, &mut seen_held)?;
                }
                hand_over(shared, m, block)?;
                Ok(true)
            })?;
            Ok(())
        });
        let failed = failed.map(|(_, error)| error);
        let mut exchange = shared.lock();
        if m >= exchange.base {
            let slot = exchange.slot(m);
            slot.done = true;
            slot.error = failed;
            if m == exchange.base {
                shared.ready.notify_one();
            }
        }
    }
}

/**
 * Hand `chunk` of morsel `m`, of `bytes` bytes, to the statement's thread, waiting while
 * the morsel holds [`MAX_CHUNKS`] unread chunks. An empty chunk is not handed over.
 *
 * # Errors
 *
 * `QUERY_MEMORY_LIMIT_EXCEEDED` when the chunk would take the statement past its budget.
 */
fn hand_over(shared: &Shared, m: usize, block: Block) -> Result<()> {
    if block.is_empty() {
        return Ok(());
    }
    let bytes = block.estimated_bytes();
    shared.memory.reserve(bytes)?;
    let mut exchange = shared.lock();
    loop {
        if shared.cancel.load(Atomic::Relaxed) || m < exchange.base {
            shared.memory.release(bytes);
            return Ok(());
        }
        if exchange.slot(m).chunks.len() < MAX_CHUNKS {
            break;
        }
        exchange = shared.wait_for_space(exchange);
    }
    exchange.slot(m).chunks.push_back((block, bytes));
    if m == exchange.base {
        shared.ready.notify_one();
    }
    Ok(())
}

/**
 * The aggregate mode of a thread: fold the rows of its morsels into groups of its own,
 * noting each group's first row.
 */
fn aggregate_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    if let Some(manager) = &shared.spill {
        let mut writer = super::aggregate::external::GroupWriter::new(
            a,
            Arc::clone(manager),
            &shared.memory,
            shared.worker_budget,
        );
        while let Some(m) = iter.next(shared) {
            if let Err((row, error)) = shared.each_block(m, ctx, |ctx, i, block| {
                let block = if let Some(strings) = &shared.strings {
                    let Some(rest) = strings.remainder(block, place(m, i))? else {
                        return Ok(true);
                    };
                    rest
                } else {
                    block
                };
                writer.block(a, &block, place(m, i), ctx)?;
                Ok(true)
            }) {
                shared.failed_at.fetch_min(m, Atomic::Relaxed);
                return (Outcome::Rows, Some((place(m, row), error)));
            }
        }
        return match writer.finish(a) {
            Ok(runs) => (Outcome::GroupRuns(runs), None),
            Err(error) => (Outcome::Rows, Some((u128::MAX, error))),
        };
    }
    if super::aggregate::dense_grouping(a) {
        return aggregate_dense_worker(shared, ctx, iter, a);
    }
    if let Some(register) = super::aggregate::string_group_column(a) {
        return aggregate_string_worker(shared, ctx, iter, a, register);
    }
    if super::aggregate::numeric_group(a) {
        return aggregate_numeric_worker(shared, ctx, iter, a);
    }
    if a.group_by.is_empty()
        && a.grouping_sets.is_empty()
        && a.aggregates
            .iter()
            .all(|call| !call.distinct && call.filter.is_none() && call.order_by.is_empty())
    {
        return aggregate_global_worker(shared, ctx, iter, a);
    }
    let mut groups = Vec::new();
    let mut typed_index = crate::hash_table::GroupTable::new(&a.group_types, &a.group_collations);
    let mut block_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let block = if let Some(strings) = &shared.strings {
                    let Some(rest) = strings.remainder(block, place(m, i))? else {
                        return Ok(true);
                    };
                    rest
                } else {
                    block
                };
                let created = super::aggregate::ingest_grouped_block(
                    a,
                    ctx,
                    &block,
                    &mut groups,
                    &mut typed_index,
                    &mut block_index,
                    &mut held,
                    &mut scratch,
                    true,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    // The groups go to the statement's thread: what was taken ahead goes back.
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

/** Keys with a binary representation that is consistent across blocks and dictionaries. */
enum RoutingColumns<'a> {
    Unsigned(&'a Column),
    Composite(Vec<(&'a Column, &'a DataType)>),
}

impl RoutingColumns<'_> {
    fn key(&self, row: usize) -> Result<u64> {
        match self {
            Self::Unsigned(column) => column
                .as_u64(row)
                .ok_or_else(|| Error::internal("expected UInt64 group key")),
            Self::Composite(columns) => {
                let mut hash = 0_u64;
                for (column, ty) in columns {
                    let part = if column.is_null(row) {
                        u64::MAX
                    } else if ty.base().is_string_or_fixed_string() {
                        let bytes = column
                            .as_bytes(row)
                            .ok_or_else(|| Error::internal("expected string group key"))?;
                        crate::hash_table::hash_value(bytes)
                    } else {
                        crate::hash_table::u64_key(column, row)?
                    };
                    hash = crate::hash_table::hash_value((hash, part));
                }
                Ok(hash)
            }
        }
    }
}

/** Frequent sampled keys stay local. Each remaining key has one owner across the scan. */
struct GroupRouting {
    frequent: HashSet<u64>,
    owners: Vec<Mutex<Option<DenseGroups>>>,
    _held: Reservation,
}

impl GroupRouting {
    fn sample(
        keys: &RoutingColumns,
        rows: usize,
        workers: usize,
        memory: &MemoryTracker,
    ) -> Option<Self> {
        let sample = rows.min(4096);
        if sample < 1024 {
            return None;
        }
        let mut held = Reservation::new(memory);
        // Fall back to the regular grouping path if the optional sample cannot fit.
        held.grow((sample.next_power_of_two() * 2 * (size_of::<(u64, usize)>() + 1)) as u64)
            .ok()?;
        let mut counts = HashMap::<u64, usize>::with_capacity(sample);
        let mut largest = 0;
        for row in 0..sample {
            let key = keys.key(row).ok()?;
            largest = largest.max(key);
            *counts.entry(key).or_default() += 1;
        }
        if counts.len() * 2 < sample
            || (matches!(keys, RoutingColumns::Unsigned(_)) && largest < (1 << 20))
        {
            return None;
        }
        let frequent: HashSet<_> = counts
            .into_iter()
            .filter_map(|(key, count)| (count >= 4).then_some(key))
            .collect();
        let bytes = held.bytes();
        held.shrink(bytes.saturating_sub((frequent.capacity() * 2 * size_of::<u64>()) as u64));
        Some(Self {
            frequent,
            _held: held,
            owners: (0..workers.clamp(2, 32).next_power_of_two())
                .map(|_| Mutex::new(None))
                .collect(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest(
        &self,
        a: &Aggregate,
        ctx: &mut WorkerCtx,
        block: &Block,
        keys: &RoutingColumns,
        local: &mut DenseGroups,
        scratch: &mut Vec<Value>,
        first: u128,
        memory: &MemoryTracker,
    ) -> Result<()> {
        let mut temporary = Reservation::batched(memory);
        temporary.grow((block.rows() * 2 * size_of::<u32>()) as u64)?;
        let mut batches = vec![Vec::new(); self.owners.len() + 1];
        for row in 0..block.rows() {
            let key = keys.key(row)?;
            let bucket = if !self.frequent.is_empty() && self.frequent.contains(&key) {
                self.owners.len()
            } else {
                (crate::hash_table::hash_value(key) as usize) & (self.owners.len() - 1)
            };
            batches[bucket].push(row as u32);
        }
        for (bucket, indices) in batches
            .into_iter()
            .enumerate()
            .filter(|(_, rows)| !rows.is_empty())
        {
            let selection = coordinator_columns::RowSelection::indices(indices);
            let selected = block.selected(selection.clone())?;
            let mut guard;
            let groups = if bucket == self.owners.len() {
                &mut *local
            } else {
                guard = self.owners[bucket]
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                guard.get_or_insert_with(|| DenseGroups::partitioned(a, memory))
            };
            let created = groups.ingest_block(a, ctx, &selected, scratch)?;
            groups.extend_first(
                created
                    .into_iter()
                    .map(|row| first + selection.source_row(row) as u128),
            );
        }
        Ok(())
    }
}

fn aggregate_dense_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = DenseGroups::new(a, &shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    let registers = if !shared.ordered_morsels
        && shared.total_rows.is_some_and(|rows| rows >= 1_048_576)
        && a.aggregates.iter().all(|call| {
            call.filter.is_none()
                // Routing can change the order of additions. Keep floating results on the
                // worker-local path, as well as aggregates that allocate a state per key.
                && !call.bound.return_type.base().is_float()
                && call.bound.kernel.dense_group_aggregate().is_some()
                && call
                    .args
                    .iter()
                    .all(|arg| matches!(arg, EvalExpr::Column(_) | EvalExpr::Literal(_)))
        }) {
        a.group_by
            .iter()
            .zip(&a.group_types)
            .map(|(expr, ty)| match expr {
                EvalExpr::Column(reg)
                    if matches!(
                        ty.base(),
                        DataType::UInt64
                            | DataType::Int64
                            | DataType::UInt32
                            | DataType::Int32
                            | DataType::String
                            | DataType::FixedString(_)
                    ) =>
                {
                    Some(*reg)
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
    } else {
        None
    };
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                if let Some(registers) = &registers
                    && !matches!(shared.routing.get(), Some(None))
                {
                    let keys = if registers.len() == 1 && a.group_types[0] == DataType::UInt64 {
                        RoutingColumns::Unsigned(block.column(registers[0])?)
                    } else {
                        RoutingColumns::Composite(
                            registers
                                .iter()
                                .zip(&a.group_types)
                                .map(|(&reg, ty)| Ok((block.column(reg)?, ty)))
                                .collect::<Result<Vec<_>>>()?,
                        )
                    };
                    if let Some(route) = shared.routing.get_or_init(|| {
                        GroupRouting::sample(&keys, block.rows(), shared.window / 2, &shared.memory)
                    }) {
                        route.ingest(
                            a,
                            ctx,
                            &block,
                            &keys,
                            &mut groups,
                            &mut scratch,
                            place(m, i),
                            &shared.memory,
                        )?;
                        return Ok(true);
                    }
                }
                let created = groups.ingest(a, ctx, &block, &mut scratch, shared.ordered)?;
                groups.extend_first(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    (Outcome::DenseGroups { groups }, error)
}

fn aggregate_numeric_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = Vec::new();
    let mut numeric_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let keys = super::block::eval_typed_with(
                    &a.group_by[0],
                    &a.group_types[0],
                    &block,
                    ctx,
                    &mut scratch,
                )?;
                let created = super::aggregate::ingest_numeric_block(
                    a,
                    ctx,
                    &block,
                    &keys,
                    &mut groups,
                    &mut numeric_index,
                    &mut held,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

fn aggregate_string_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
    register: usize,
) -> Finished {
    let mut groups = Vec::new();
    let mut string_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let created = super::aggregate::ingest_string_block(
                    a,
                    ctx,
                    &block,
                    register,
                    &mut groups,
                    &mut string_index,
                    &mut held,
                    None,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let index_bytes = string_index.keys().map(|key| key.len()).sum::<usize>() as u64;
    held.shrink(index_bytes);
    string_index.clear();
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

fn aggregate_global_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = vec![GroupState::new(Vec::new(), &a.aggregates)];
    let mut index = HashMap::new();
    index.insert(Vec::new(), 0);
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    if let Err(e) = held.grow(groups[0].held_bytes(&[]) as u64) {
        shared.failed_at.fetch_min(0, Atomic::Relaxed);
        return (Outcome::Rows, Some((0, e)));
    }
    let mut error = None;
    let mut scratch = Vec::new();
    // For global `count()` / `count(*)` over a single `Step::Filter`, count truthy rows
    // directly without building a `RowSelection::Indices` or projecting a filtered block.
    if super::aggregate::is_row_count_only(a)
        && let [Step::Filter(predicate)] = shared.segment.steps.as_slice()
    {
        let Some(schema) = shared.morsels.schema().cloned() else {
            shared.failed_at.fetch_min(0, Atomic::Relaxed);
            return (
                Outcome::Rows,
                Some((0, Error::internal("parallel morsel schema is unknown"))),
            );
        };
        while let Some(m) = iter.next(shared) {
            let failed = guarded(|| {
                let mut cursor = shared.morsels.open(m).map_err(|e| (0, e))?;
                let mut i = 0u64;
                loop {
                    shared.check_deadline().map_err(|e| (i, e))?;
                    if shared.abandons(m) {
                        return Ok(());
                    }
                    let block = match cursor.next_block(&schema, ctx) {
                        Ok(Some(block)) => block,
                        Ok(None) => return Ok(()),
                        Err(e) => return Err((i, e)),
                    };
                    let rows = block.rows();
                    if let Some(process) = &shared.process {
                        process.add_read(rows as u64, block.estimated_bytes());
                    }
                    if rows > 0 {
                        let matched = coordinator_expr::count_block_true(predicate, &block, ctx)
                            .map_err(|e| (i, e))?;
                        if matched > 0 {
                            if first.is_empty() {
                                first.push(place(m, i));
                            }
                            for agg in &mut groups[0].aggs {
                                agg.acc.step_many(matched, &[], ctx).map_err(|e| (i, e))?;
                                agg.track_heap(&mut held).map_err(|e| (i, e))?;
                            }
                        }
                        i += rows as u64;
                    }
                }
            });
            if let Some((i, e)) = failed {
                shared.failed_at.fetch_min(m, Atomic::Relaxed);
                error = Some((place(m, i), e));
                break;
            }
        }
        if first.is_empty() {
            first.push(0);
        }
        held.settle();
        return (
            Outcome::Groups {
                groups,
                index,
                first,
                held,
            },
            error,
        );
    }
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                if first.is_empty() && block.rows() > 0 {
                    first.push(place(m, i));
                }
                for (position, call) in a.aggregates.iter().enumerate() {
                    if let Some(sum) = super::aggregate::string_sum(call, &block)? {
                        groups[0].aggs[position]
                            .acc
                            .step(&[Value::UInt64(sum)], ctx)?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    if block.rows() != 0
                        && let Some(sum) = super::aggregate::f64_linear_sum(call, &block)?
                    {
                        groups[0].aggs[position]
                            .acc
                            .step(&[Value::Float64(sum)], ctx)?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    if block.rows() != 0
                        && !call.distinct
                        && call.filter.is_none()
                        && call.order_by.is_empty()
                        && let [arg] = call.args.as_slice()
                        && call.arg_types[0].remove_nullable() == &DataType::Float64
                        && let Some((sum, count)) =
                            coordinator_expr::reduce_dense_f64_sum_count(arg, &block)
                        && groups[0].aggs[position].acc.step_f64_sum_count(sum, count)
                    {
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    let mut args = Vec::with_capacity(call.args.len().max(1));
                    for (expr, ty) in call.args.iter().zip(&call.arg_types) {
                        args.push(super::block::eval_typed_with(
                            expr,
                            ty,
                            &block,
                            ctx,
                            &mut scratch,
                        )?);
                    }
                    if args.is_empty() {
                        args.push(coordinator_columns::Column::constant(
                            coordinator_types::DataType::UInt8,
                            Value::UInt64(1),
                            block.rows(),
                        ));
                    }
                    groups[0].aggs[position].acc.step_block(&args, ctx)?;
                    groups[0].aggs[position].track_heap(&mut held)?;
                }
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    if first.is_empty() {
        first.push(0);
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

/**
 * The sort mode of a thread: evaluate the sort keys of the rows of its morsels and sort
 * them (or keep the first `retain`), ties by their place in one scan.
 */
fn sort_block_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    keys: &[SortKey],
    retain: usize,
) -> Finished {
    let mut heap: BinaryHeap<BlockHeapItem<'_>> = BinaryHeap::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut values = Vec::with_capacity(keys.len());
    let mut scratch = Vec::new();
    let mut recycled: Option<BlockHeapItem<'_>> = None;
    let direct = keys
        .iter()
        .all(|key| matches!(key.expr, EvalExpr::Column(_)));
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                scratch.resize(block.schema().len(), Value::Null);
                let block_present: Arc<[bool]> = block
                    .columns()
                    .iter()
                    .map(|column| column.is_some())
                    .collect();
                // Compare native keys against the live heap threshold even in the first
                // block, as soon as it fills. Only competitive rows need owned keys.
                let key_columns = if direct && retain > 0 {
                    keys.iter()
                        .map(|key| match &key.expr {
                            EvalExpr::Column(register) => block.column(*register).cloned(),
                            _ => unreachable!("direct top-k has only column keys"),
                        })
                        .collect::<Result<Vec<_>>>()?
                } else {
                    Vec::new()
                };
                let dense = crate::ops::sortkey::dense_key_slices(&key_columns);
                for start in (0..block.rows()).step_by(256) {
                    shared.check_deadline()?;
                    let end = (start + 256).min(block.rows());
                    if let Some(crate::ops::sortkey::KeySlice::F64(leading)) =
                        dense.as_ref().and_then(|keys| keys.first())
                        && heap.len() == retain
                        && let Some(crate::keys::BlockKey::Float(bits)) =
                            heap.peek().and_then(|last| last.keys.first())
                    {
                        // Strict comparisons leave ties and NaNs to the complete sort order.
                        let threshold = f64::from_bits(*bits);
                        let chunk = &leading[start..end];
                        let outside = if keys[0].desc {
                            chunk.iter().all(|&key| key < threshold)
                        } else {
                            chunk.iter().all(|&key| key > threshold)
                        };
                        if outside {
                            continue;
                        }
                    }
                    for row in start..end {
                        if !key_columns.is_empty() && heap.len() == retain {
                            let last = heap.peek().expect("full top-k heap");
                            let order = match dense.as_ref().and_then(|slices| {
                                crate::ops::sortkey::compare_dense_block_keys(
                                    slices, row, &last.keys, keys,
                                )
                            }) {
                                Some(order) => order,
                                None => crate::ops::sortkey::compare_column_block_keys(
                                    &key_columns,
                                    row,
                                    &last.keys,
                                    keys,
                                )?,
                            };
                            if !order
                                .then_with(|| place(m, i + row as u64).cmp(&last.seq))
                                .is_lt()
                            {
                                continue;
                            }
                        }
                        if !direct {
                            block.fill_row(row, &mut scratch)?;
                        }
                        values.clear();
                        for key in keys {
                            match &key.expr {
                                EvalExpr::Column(register) => {
                                    values.push(crate::keys::column_key(
                                        block.column(*register)?,
                                        row,
                                        key.collation,
                                    ));
                                }
                                expr => values.push(crate::keys::BlockKey::from_value(
                                    eval(expr, &scratch, ctx)?,
                                    key.collation,
                                )),
                            }
                        }
                        let sequence = place(m, i + row as u64);
                        if retain == 0 {
                            continue;
                        }
                        if key_columns.is_empty()
                            && heap.len() >= retain
                            && heap.peek().is_some_and(|last: &BlockHeapItem<'_>| {
                                !crate::keys::compare_key_lists(&values, &last.keys, keys)
                                    .then(sequence.cmp(&last.seq))
                                    .is_lt()
                            })
                        {
                            continue;
                        }
                        if heap.len() >= retain
                            && let Some(dropped) = heap.pop()
                        {
                            held.shrink(dropped.bytes());
                            recycled = Some(dropped);
                        }
                        // A dropped item's buffers serve the next candidate: steady-state top-N
                        // pushes allocate nothing beyond the reused key and row vectors.
                        let candidate = match recycled.take() {
                            Some(mut item) => {
                                std::mem::swap(&mut values, &mut item.keys);
                                item.seq = sequence;
                                item.row.fill(Value::Null);
                                block.fill_row(row, &mut item.row)?;
                                item.present = Arc::clone(&block_present);
                                item
                            }
                            None => {
                                let mut retained_row = vec![Value::Null; block.schema().len()];
                                block.fill_row(row, &mut retained_row)?;
                                BlockHeapItem {
                                    keys: std::mem::take(&mut values),
                                    seq: sequence,
                                    row: retained_row,
                                    present: Arc::clone(&block_present),
                                    sort_keys: keys,
                                }
                            }
                        };
                        held.grow(candidate.bytes())?;
                        heap.push(candidate);
                        if values.capacity() == 0 {
                            values = Vec::with_capacity(keys.len());
                        }
                    }
                }
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut winners = heap.into_vec();
    winners.sort_unstable_by(BlockHeapItem::output_cmp);
    let items = winners
        .into_iter()
        .map(|item| {
            (
                item.keys
                    .into_iter()
                    .map(|key| crate::keys::BlockKey::value(&key))
                    .collect::<Vec<_>>(),
                item.seq,
                item.row,
            )
        })
        .collect();
    held.settle();
    (
        Outcome::SortBatch(super::sort::SortBatch {
            runs: Vec::new(),
            items,
            held,
        }),
        error,
    )
}

fn sort_unbounded_block_worker(shared: &Shared, ctx: &mut WorkerCtx) -> Finished {
    let mut held = Reservation::batched(&shared.memory);
    let mut blocks: Vec<(usize, u64, Block)> = Vec::new();
    let mut error = None;
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |_, i, block| {
                if block.rows() == 0 {
                    return Ok(true);
                }
                let compacted = super::column_sort::compact_sparse_block(block)?;
                held.grow(compacted.allocated_bytes())?;
                blocks.push((m, i, compacted));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    held.settle();
    (Outcome::SortBlocks { blocks, held }, error)
}

fn sort_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    keys: &[SortKey],
    types: &[DataType],
    retain: Option<usize>,
) -> Finished {
    if shared.spill.is_none() && shared.morsels.schema().is_some() {
        if let Some(retain) = retain {
            return sort_block_worker(shared, ctx, keys, retain);
        }
        return sort_unbounded_block_worker(shared, ctx);
    }
    let mut buffer = super::sort::SortBuffer::new(
        keys,
        types,
        retain,
        shared.worker_budget,
        shared.spill.clone(),
        &shared.memory,
    );
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                buffer.block(&block, place(m, i), ctx)?;
                Ok(true)
            })
        });
        if let Some((i, error)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            return (Outcome::Rows, Some((place(m, i), error)));
        }
    }
    (Outcome::SortBatch(buffer.finish()), None)
}

fn candidate_worker(shared: &Shared, ctx: &mut WorkerCtx) -> Finished {
    let plan = shared
        .candidate
        .as_ref()
        .expect("candidate worker has a candidate plan");
    let MorselSource::Vector(morsels) = &shared.morsels else {
        return (
            Outcome::Rows,
            Some((
                u128::MAX,
                Error::internal("candidate worker has row morsels"),
            )),
        );
    };
    let mut held = Reservation::batched(&shared.memory);
    let mut top = CandidateTopK::new(plan.retain);
    let mut stats = VectorStats::default();
    let mut error = None;
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            let skip_filters = morsels.inline_filter_applied();
            let filter_cols: &[usize] = if skip_filters {
                &[]
            } else {
                &plan.filter_columns
            };
            let mut cursor = morsels
                .open_candidates(m, filter_cols, &shared.memory)
                .map_err(|error| (0, error))?;
            let mut position = 0u64;
            loop {
                shared.check_deadline().map_err(|error| (position, error))?;
                if shared.abandons(m) {
                    return Ok(());
                }
                let Some(candidate) = cursor.next_candidate().map_err(|error| (position, error))?
                else {
                    return Ok(());
                };
                stats.candidates += 1;
                stats.rescored += 1;
                if let Some(process) = &shared.process {
                    process.add_read(
                        1,
                        candidate.row.iter().map(value_bytes).sum::<usize>() as u64,
                    );
                }
                let mut keep = true;
                if !skip_filters {
                    for predicate in &plan.filters {
                        if truth(
                            &eval(predicate, &candidate.row, ctx)
                                .map_err(|error| (position, error))?,
                        ) != Some(true)
                        {
                            keep = false;
                            break;
                        }
                    }
                }
                if keep {
                    stats.after_filter += 1;
                    let score = CandidateScore {
                        address: candidate.address,
                        distance: candidate.distance,
                        sequence: place(m, position),
                        order: plan.order,
                    };
                    held.grow(size_of::<CandidateScore>() as u64)
                        .map_err(|error| (position, error))?;
                    if top.offer(score).is_some() {
                        held.shrink(size_of::<CandidateScore>() as u64);
                    }
                }
                position += 1;
            }
        });
        if let Some((position, failure)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, position), failure));
            break;
        }
    }
    morsels.rows_after_filter(stats.after_filter);
    held.settle();
    (
        Outcome::Candidates {
            items: top.into_sorted(),
            stats,
            held,
        },
        error,
    )
}

/** The statement's side of the rows mode: the morsels' rows in order. */
struct RowsStream {
    /** The threads. */
    workers: Workers,
    /** The block being yielded at the external row boundary. */
    current: Option<Block>,
    row: usize,
    scratch: Row,
    /** Every morsel was yielded, or an error ended the stream. */
    done: bool,
}

impl RowsStream {
    /** Return the next transformed block in scan order. */
    fn next_block(&mut self) -> Result<Option<Block>> {
        self.current = None;
        if self.done {
            return Ok(None);
        }
        let shared = &self.workers.shared;
        let mut exchange = shared.lock();
        loop {
            if exchange.base >= shared.morsels.len() {
                self.done = true;
                return Ok(None);
            }
            let base = exchange.base;
            let slot = exchange.slot(base);
            if let Some((block, bytes)) = slot.chunks.pop_front() {
                shared.memory.release(bytes);
                if slot.chunks.len() + 1 == MAX_CHUNKS {
                    shared.space.notify_all();
                }
                return Ok(Some(block));
            }
            if let Some(e) = slot.error.take() {
                self.done = true;
                drop(exchange);
                shared.stop();
                return Err(e);
            }
            if slot.done {
                exchange.slots.pop_front();
                exchange.base += 1;
                shared.space.notify_all();
                continue;
            }
            exchange = shared
                .ready
                .wait(exchange)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    /** Read one row at the compatibility boundary. */
    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some(block) = &self.current
                && self.row < block.rows()
            {
                self.scratch.resize(block.schema().len(), Value::Null);
                block.fill_row(self.row, &mut self.scratch)?;
                self.row += 1;
                return Ok(Some(self.scratch.clone()));
            }
            let Some(block) = self.next_block()? else {
                return Ok(None);
            };
            self.current = Some(block);
            self.row = 0;
        }
    }
}

impl Drop for RowsStream {
    /** Give back the budget of the chunks no one will read; the threads stop with `workers`. */
    fn drop(&mut self) {
        let shared = &self.workers.shared;
        shared.stop();
        let mut exchange = shared.lock();
        for slot in exchange.slots.drain(..) {
            for (_, bytes) in slot.chunks {
                shared.memory.release(bytes);
            }
        }
    }
}

pub(crate) struct WorkerCtx<'a> {
    current_database: &'a str,
    current_user: &'a str,
    uptime_seconds: u64,
    connection_id: u128,
    /** The statement timestamp shared by query workers. */
    now_ns: i128,

    /**
     * What a mutation's subqueries gave when it was taken up, by subquery id; `None` on a SELECT
     * worker, which instead receives its uncorrelated scalar snapshot below.
     */
    subqueries: Option<Arc<[PreparedSubquery]>>,
    /** Scalar results shared by a SELECT's parallel workers, indexed by subquery ID. */
    scalar_subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    /** The state of the thread's SplitMix64 generator. */
    rng: u64,
    /** The statement memory shared with table sources on this worker. */
    memory: MemoryTracker,
    /** The statement deadline shared with table sources on this worker. */
    deadline: Option<std::time::Instant>,
    /** The query status shared with table sources on this worker. */
    process: Option<Arc<QueryStatus>>,
}

impl<'a> WorkerCtx<'a> {
    /** Share the statement's session metadata (`current_database`, `current_user`, `uptime`, `connection_id`). */
    pub(crate) fn with_session(mut self, session: &'a WorkerSession) -> Self {
        self.current_database = &session.database;
        self.current_user = &session.user;
        self.uptime_seconds = session.uptime_seconds;
        self.connection_id = session.connection_id;
        self
    }

    /** The statement memory shared by every operator on this worker. */
    pub(crate) fn memory(&self) -> &MemoryTracker {
        &self.memory
    }

    /** Use the timestamp captured by the statement's root runtime. */
    pub(crate) fn with_now_ns(mut self, now_ns: i128) -> Self {
        self.now_ns = now_ns;
        self
    }

    /** Share the statement's memory budget and deadline with table-function cursors. */
    pub(crate) fn with_resources(
        mut self,
        memory: MemoryTracker,
        deadline: Option<std::time::Instant>,
        process: Option<Arc<QueryStatus>>,
    ) -> Self {
        self.memory = memory;
        self.deadline = deadline;
        self.process = process;
        self
    }

    /** The context of worker `n`, borrowing its statement's database when one is set. */
    pub(crate) fn new(n: usize) -> Self {
        WorkerCtx {
            current_database: "default",
            current_user: "default",
            uptime_seconds: 0,
            connection_id: 0,
            now_ns: crate::runtime::wall_now_ns(),
            subqueries: None,
            scalar_subqueries: None,
            rng: 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(n as u64 + 1),
            memory: MemoryTracker::unlimited(),
            deadline: None,
            process: None,
        }
    }

    /** The context of the `draw`th evaluation of a mutation's expression, which reads `subqueries`. */
    pub(crate) fn of_mutation(subqueries: Option<Arc<[PreparedSubquery]>>, draw: u64) -> Self {
        WorkerCtx {
            subqueries,
            ..WorkerCtx::new(draw as usize)
        }
    }

    /** Share scalar values computed before this SELECT's workers started. */
    fn with_scalar_subqueries(
        mut self,
        subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    ) -> Self {
        self.scalar_subqueries = subqueries;
        self
    }

    /** What subquery `id` gave, when the context reads a mutation's. */
    fn prepared(&self, id: SubqueryId) -> Result<&PreparedSubquery> {
        self.scalar_subqueries
            .as_deref()
            .and_then(|all| all.get(id)?.as_ref())
            .or_else(|| self.subqueries.as_deref()?.get(id))
            .ok_or_else(no_subquery)
    }

    /** The next number of the thread's SplitMix64 generator. */
    fn next_random(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

impl FnContext for WorkerCtx<'_> {
    fn current_database(&self) -> &str {
        self.current_database
    }

    fn current_user(&self) -> &str {
        self.current_user
    }

    fn uptime_seconds(&self) -> u64 {
        self.uptime_seconds
    }

    fn host_name(&self) -> &str {
        coordinator_system::hostname()
    }

    fn connection_id(&self) -> u128 {
        self.connection_id
    }

    fn now_unix_millis(&self) -> i64 {
        (self.now_ns / 1_000_000) as i64
    }

    fn now_unix_nanos(&self) -> i128 {
        self.now_ns
    }

    fn random_i64(&mut self) -> i64 {
        self.next_random() as i64
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next_random().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

impl coordinator_functions::TableFunctionContext for WorkerCtx<'_> {
    fn memory(&self) -> MemoryTracker {
        self.memory.clone()
    }

    fn check_deadline(&self) -> Result<()> {
        if self
            .process
            .as_ref()
            .is_some_and(|process| process.is_cancelled())
        {
            return Err(Error::new(
                ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        Ok(())
    }
}

/** `INTERNAL_ERROR` for a subquery that reached a thread of a parallel part. */
fn no_subquery() -> Error {
    Error::internal("a subquery reached a thread of a parallel query")
}

impl EvalContext for WorkerCtx<'_> {
    fn subquery_uses_row(&self, _: SubqueryId) -> bool {
        false // Workers only receive prepared, uncorrelated subqueries.
    }

    fn eval_scalar_subquery(&mut self, id: SubqueryId, _: &[Value]) -> Result<Value> {
        if let Some(subqueries) = &self.scalar_subqueries {
            return subqueries
                .get(id)
                .and_then(Option::as_ref)
                .ok_or_else(no_subquery)?
                .scalar();
        }
        self.prepared(id)?.scalar()
    }

    fn eval_exists(&mut self, id: SubqueryId, _: &[Value]) -> Result<bool> {
        self.prepared(id)?.exists()
    }

    fn eval_in_subquery(
        &mut self,
        id: SubqueryId,
        probe: &Value,
        _: &[Value],
    ) -> Result<Option<bool>> {
        self.prepared(id)?.contains(probe)
    }

    fn eval_in_subquery_column(
        &mut self,
        id: SubqueryId,
        probe: &Column,
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        self.prepared(id)?.contains_column(probe, negated, ty)
    }

    fn eval_in_subquery_columns(
        &mut self,
        id: SubqueryId,
        probe: &[Column],
        negated: bool,
        ty: &DataType,
    ) -> Result<Option<Column>> {
        self.prepared(id)?.contains_row_columns(probe, negated, ty)
    }

    fn eval_in_subquery_row(
        &mut self,
        id: SubqueryId,
        probe: &[Value],
        _: &[Value],
    ) -> Result<Option<bool>> {
        self.prepared(id)?.contains_row(probe)
    }
}

/**
 * Substitute already-evaluated uncorrelated scalar subqueries into a parallel segment's
 * expressions as `EvalExpr::Literal`, folding trivial identity casts so SIMD literal
 * filters and inline candidate pushdown fire without per-block subquery evaluation.
 */
fn inline_prepared_scalars(segment: &mut Segment, prepared: &[Option<PreparedSubquery>]) {
    for step in &mut segment.steps {
        match step {
            Step::Filter(expr) | Step::Expand(expr, _) => inline_scalar_expr(expr, prepared),
            Step::Project { exprs, .. } => {
                for expr in exprs {
                    inline_scalar_expr(expr, prepared);
                }
            }
            Step::TupleGroups { arms, .. } => {
                for arm in arms {
                    for expr in arm {
                        inline_scalar_expr(expr, prepared);
                    }
                }
            }
            Step::ArrayArms { arms, filter, .. } => {
                for arm in arms {
                    inline_scalar_expr(arm, prepared);
                }
                if let Some(predicate) = filter {
                    inline_scalar_expr(predicate, prepared);
                }
            }
        }
    }
    match &mut segment.top {
        Top::Aggregate(a) => {
            for expr in &mut a.group_by {
                inline_scalar_expr(expr, prepared);
            }
            for call in &mut a.aggregates {
                for expr in &mut call.args {
                    inline_scalar_expr(expr, prepared);
                }
                if let Some(filter) = &mut call.filter {
                    inline_scalar_expr(filter, prepared);
                }
            }
        }
        Top::Sort { keys, .. } => {
            for key in keys {
                inline_scalar_expr(&mut key.expr, prepared);
            }
        }
        Top::Rows | Top::Distinct { .. } => {}
    }
}

fn inline_scalar_expr(expr: &mut EvalExpr, prepared: &[Option<PreparedSubquery>]) {
    coordinator_expr::replace_expr(expr, &mut |node| match node {
        EvalExpr::ScalarSubquery(id) => match prepared.get(*id) {
            Some(Some(PreparedSubquery::Row {
                scalar: Ok(value), ..
            })) => Some(EvalExpr::Literal(value.clone())),
            _ => None,
        },
        EvalExpr::Cast { operand, caster } => {
            if let EvalExpr::ScalarSubquery(id) = operand.as_ref()
                && let Some(Some(PreparedSubquery::Row {
                    scalar: Ok(value), ..
                })) = prepared.get(*id)
                && let Ok(casted) = caster.cast(value.clone())
            {
                Some(EvalExpr::Literal(casted))
            } else {
                None
            }
        }
        _ => None,
    });
}

fn flatten_and_conjuncts(expr: &EvalExpr, out: &mut Vec<EvalExpr>) {
    if let EvalExpr::And(left, right) = expr {
        flatten_and_conjuncts(left, out);
        flatten_and_conjuncts(right, out);
    } else {
        out.push(expr.clone());
    }
}

fn conjoin_exprs(exprs: Vec<EvalExpr>) -> Option<EvalExpr> {
    let mut it = exprs.into_iter();
    let mut acc = it.next()?;
    for expr in it {
        acc = EvalExpr::And(Box::new(acc), Box::new(expr));
    }
    Some(acc)
}

/** Return a direct `Filter` predicate immediately wrapping a scan leaf as a pushdown hint. */
fn leaf_filter_hint(mut node: &PlanNode) -> Option<&EvalExpr> {
    loop {
        match node {
            PlanNode::Filter { input, predicate } => {
                if matches!(
                    input.as_ref(),
                    PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_)
                ) {
                    return Some(predicate);
                }
                node = input;
            }
            PlanNode::Project { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Distinct { input, .. }
            | PlanNode::Parallel { input } => node = input,
            PlanNode::Aggregate(a) => node = &a.input,
            PlanNode::DistinctOn(d) => node = &d.input,
            PlanNode::LimitBy(lb) => node = &lb.input,
            _ => return None,
        }
    }
}
