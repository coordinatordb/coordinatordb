/*! Statement-side cursor, startup coordination, group merging, and ordered row streaming. */

use std::collections::{HashMap, VecDeque};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};
use std::sync::{Arc, Condvar, Mutex};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{EvalContext, EvalExpr, column_refs};
use coordinator_plan::{Aggregate, PlanNode};
use coordinator_storage::{ScanMetrics, ScanRequest};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Row, Value};

use crate::RowCursor;
use crate::context::{EvalCtx, PreparedSubquery};
use crate::env::Env;
use crate::keys::CellKey;
use crate::memory::Reservation;
use crate::ops::aggregate::short_strings::ShortStrings;
use crate::ops::aggregate::{GroupRows, GroupState, merge_dense_groups};
use crate::ops::scan::prepare_scan;
use crate::ops::sort::SortedRuns;
use crate::row::resolve_base_table;
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::spill::SpillManager;

use super::candidates::VectorStats;
use super::ctx::WorkerCtx;
use super::distinct_keys::DistinctKeys;
use super::morsels::{
    Exchange, FunctionMorsels, MorselSource, Outcome, ParallelScan, Shared, StorageMorsels, Workers,
};
use super::segment::{
    Segment, Step, Top, conjoin_exprs, flatten_and_conjuncts, inline_prepared_scalars,
    leaf_filter_hint,
};
use super::{MAX_CHUNKS, counts_without_reading};

/** The cursor behind [`super::parallel`]. */
pub(super) struct ParallelCursor<'e> {
    /** The part to run: the node under `Parallel`. */
    pub(super) input: &'e PlanNode,
    /** The shared read context. */
    pub(super) env: Env<'e>,
    /** The correlated outer row; a non-empty one runs the part on this thread. */
    pub(super) outer: &'e [Value],
    /** Where the cursor is. */
    pub(super) state: State<'e>,
    /** The memory the threads' groups or sorted rows hold, given back on drop. */
    pub(super) held: Vec<Reservation>,
}

/** What a [`ParallelCursor`] yields its rows from. */
pub(super) enum State<'e> {
    /** Not started: the first pull decides. */
    Pending,
    /** The part runs on this thread (built lazily so `ParallelBlocks` can prefer block mode). */
    Single(Option<Box<dyn RowCursor + 'e>>),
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
            State::Single(cursor) => {
                if cursor.is_none() {
                    *cursor = Some(build_cursor(self.input, self.env, self.outer)?);
                }
                cursor
                    .as_mut()
                    .expect("single row cursor initialized")
                    .next_row(rt)
            }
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

impl<'e> ParallelCursor<'e> {
    /** Read a few independent primary-key morsels without a blocking exchange. */
    pub(super) fn read_ordered_lookup(&self, rt: &mut Runtime) -> Result<Option<Vec<Block>>> {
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
            scan_metrics,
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
        let profile_node = rt.profiler().and_then(|p| p.current_node());
        if let (Some(node), Some(metrics)) = (&profile_node, scan_metrics) {
            node.attach_scan_metrics_if_empty(metrics);
        }
        let actual_workers = workers.min(morsels.len());
        if actual_workers > 1
            && let Some(node) = &profile_node
        {
            node.worker_count
                .fetch_max(actual_workers as u64, Atomic::Relaxed);
        }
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
                let profile_node = (actual_workers > 1).then(|| profile_node.clone()).flatten();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let _cpu = crate::profile::WorkerCpuGuard::start(profile_node.as_ref());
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
    pub(super) fn start(&mut self, rt: &mut Runtime) -> Result<State<'e>> {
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
            scan_metrics,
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
            && matches!(self.input, PlanNode::Aggregate(original) if crate::ops::aggregate::distinct_key(original))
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
        let strings = match (&segment.top, self.input) {
            (Top::Aggregate(a), PlanNode::Aggregate(original))
                if !ordered_morsels
                    && original.having.is_none()
                    && original.grouping_sets.is_empty()
                    && original.totals_set_id.is_none() =>
            {
                ShortStrings::new(a, rt.memory(), budget, total_rows, threads)
            }
            _ => None,
        };
        let worker_space = budget.saturating_sub(strings.as_deref().map_or(0, ShortStrings::bytes));
        let (max_read_rows, read_rows_baseline, statement_read_rows, quota_budget) =
            rt.parallel_read_limits();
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
            profile_node: rt.profiler().and_then(|p| p.current_node()),
            total_rows,
            deadline: rt.deadline(),
            max_read_rows,
            read_rows_baseline,
            statement_read_rows,
            quota_budget,
            ordered: matches!(self.input, PlanNode::Aggregate(a) if crate::ops::aggregate::ordered_input(a, self.env)),
            ordered_morsels,
            routing: Default::default(),
            worker_budget: (worker_space / threads.max(1) as u64).max(1),
            spill,
            exchange: Mutex::new(Exchange {
                base: 0,
                slots: VecDeque::new(),
                fatal_error: None,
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
        if let (Some(node), Some(metrics)) = (&shared.profile_node, scan_metrics) {
            node.attach_scan_metrics_if_empty(metrics);
        }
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
                    crate::ops::aggregate::external::merge(
                        a,
                        batches,
                        self.env,
                        rt,
                        strings.as_ref().map_or(0, |s| s.bytes()),
                    )?
                } else if crate::ops::aggregate::dense_grouping(a) {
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
                        let mut merged = crate::ops::aggregate::merge_dense_flat(a, partials, rt)?;
                        for owner in &route.owners {
                            if let Some(bucket) =
                                owner.lock().unwrap_or_else(|p| p.into_inner()).take()
                            {
                                merged.push(bucket);
                            }
                        }
                        crate::ops::aggregate::GroupRows::dense(a, self.env, merged)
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
                    let cursor = crate::ops::column_sort::block_sort_from_blocks(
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
        Ok(State::Single(None))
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
    pub(super) fn morsels(
        &self,
        leaf: &'e PlanNode,
        rt: &mut Runtime,
        morsel_rows: u64,
        filter_hint: Option<&EvalExpr>,
        pushed_prewhere: Option<&EvalExpr>,
    ) -> Result<Option<ParallelScan>> {
        let env = self.env;
        let settings = rt.query_settings().clone();
        let active_scan_metrics = |rt: &Runtime| -> Option<Arc<ScanMetrics>> {
            let profiler = rt.profiler()?;
            let existing = profiler.current_node().and_then(|node| node.scan_metrics());
            Some(existing.unwrap_or_else(|| Arc::new(ScanMetrics::new())))
        };
        let scan = match leaf {
            PlanNode::SeqScan(s) => {
                let def = resolve_base_table(env.catalog, s.db, &s.table)?;
                let table = env.storage.table(env.catalog, s.db, def)?;
                let total_rows = table.total_rows(env.storage.read(s.db)?)?;
                let runtime_filters = rt.resolve_runtime_filters(&s.runtime_filters);
                let scan_metrics = active_scan_metrics(rt);
                table
                    .parallel_scan(
                        env.storage.read(s.db)?,
                        &ScanRequest {
                            columns: s.columns.as_deref(),
                            include_row_locator: s.include_row_locator,
                            runtime_filters: &runtime_filters,
                            metrics: scan_metrics.as_ref(),
                            ..ScanRequest::default()
                        },
                        morsel_rows,
                    )?
                    .map(|morsels| ParallelScan {
                        morsels: Arc::new(StorageMorsels::new(morsels, def, rt.memory())),
                        total_rows,
                        scan_metrics,
                    })
            }
            PlanNode::SortingKeyScan(s) if s.qbit.is_some() => None,
            PlanNode::SortingKeyScan(s) => {
                let def = resolve_base_table(env.catalog, s.db, &s.table)?;
                let table = env.storage.table(env.catalog, s.db, def)?;
                let total_rows = table.total_rows(env.storage.read(s.db)?)?;
                let runtime_filters = rt.resolve_runtime_filters(&s.runtime_filters);
                let bm25_global_stats = rt.bm25_global_stats().cloned();
                let prepared = {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: self.outer,
                    };
                    prepare_scan(
                        s,
                        &mut ctx,
                        self.outer,
                        &settings,
                        Some(def),
                        bm25_global_stats.as_deref(),
                    )?
                };
                let Some(prepared) = prepared else {
                    return Ok(None);
                };
                let ranges = prepared.ranges();
                let effective_prewhere = pushed_prewhere.or(s.prewhere.as_ref());
                let inline_filter_hint = if !s.final_merge
                    && effective_prewhere.is_none()
                    && table.supports_inline_candidate_filter()
                {
                    filter_hint.or_else(|| leaf_filter_hint(self.input))
                } else {
                    None
                };
                let scan_metrics = active_scan_metrics(rt);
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
                    include_row_locator: s.include_row_locator,
                    runtime_filters: &runtime_filters,
                    metrics: scan_metrics.as_ref(),
                    final_merge: s.final_merge,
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
                        scan_metrics,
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
                        scan_metrics: None,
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
     * engine enforces `PREWHERE` exactly (ColumnStore).
     *
     * Returns `(combined_prewhere, residual_filter)` if at least one conjunct was pushed;
     * callers must only update `segment.steps[0]` after `morsels()` accepts the scan.
     */
    pub(super) fn extract_inlined_prewhere(
        &self,
        segment: &Segment,
        leaf: &PlanNode,
    ) -> Result<Option<(EvalExpr, Option<EvalExpr>)>> {
        let PlanNode::SortingKeyScan(s) = leaf else {
            return Ok(None);
        };
        if s.final_merge
            || s.vector.is_some()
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
    pub(super) fn prepare_scalar_subqueries(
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
            && a.aggregates
                .iter()
                .all(crate::ops::aggregate::is_distinct_count)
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
        let active_partitions: Vec<_> = partitions
            .into_iter()
            .filter(|partition| !partition.is_empty())
            .collect();
        let actual_workers = workers.min(active_partitions.len());
        let profile_node = (actual_workers > 1)
            .then(|| rt.profiler().and_then(|p| p.current_node()))
            .flatten();
        if let Some(node) = &profile_node {
            node.worker_count
                .fetch_max(actual_workers as u64, Atomic::Relaxed);
        }
        let jobs = active_partitions
            .into_iter()
            .map(|partition| {
                let process = process.clone();
                let profile_node = profile_node.clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let _cpu = crate::profile::WorkerCpuGuard::start(profile_node.as_ref());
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
                if crate::ops::aggregate::is_distinct_count(&a.aggregates[position]) {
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

/** The statement's side of the rows mode: the morsels' rows in order. */
pub(super) struct RowsStream {
    /** The threads. */
    pub(super) workers: Workers,
    /** The block being yielded at the external row boundary. */
    pub(super) current: Option<Block>,
    pub(super) row: usize,
    pub(super) scratch: Row,
    /** Every morsel was yielded, or an error ended the stream. */
    pub(super) done: bool,
}

impl RowsStream {
    /** Return the next transformed block in scan order. */
    pub(super) fn next_block(&mut self) -> Result<Option<Block>> {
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
            if let Some(e) = exchange.fatal_error.take() {
                self.done = true;
                drop(exchange);
                shared.stop();
                return Err(e);
            }
            exchange = shared
                .ready
                .wait(exchange)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    /** Read one row at the compatibility boundary. */
    pub(super) fn next_row(&mut self) -> Result<Option<Row>> {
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
