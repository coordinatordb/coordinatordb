/*! Morsel abstractions, shared parallel execution state, and worker pool lifecycle. */

use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, mpsc};

use coordinator_columns::{Block, BlockSchema};
use coordinator_storage::{ScanCursor, ScanMorsels, VectorScanMorsels};
use coordinator_system::QueryStatus;
use coordinator_types::{Error, ErrorCode, Result};

use crate::context::PreparedSubquery;
use crate::keys::CellKey;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::aggregate::short_strings::ShortStrings;
use crate::ops::aggregate::{DenseGroups, GroupState};
use crate::runtime::WorkerSession;
use crate::spill::SpillManager;

use super::CHUNK_ROWS;
use super::candidates::{CandidatePlan, CandidateScore, VectorStats, candidate_worker};
use super::ctx::WorkerCtx;
use super::segment::{Segment, Top};
use super::workers::{GroupRouting, aggregate_worker, rows_worker, sort_worker};

/** A parallel scan and the estimate reported after its workers start. */
pub(super) struct ParallelScan {
    pub(super) morsels: Arc<dyn ParallelMorsels>,
    pub(super) total_rows: Option<u64>,
    pub(super) scan_metrics: Option<Arc<coordinator_storage::ScanMetrics>>,
}

/** One storage or generated morsel opened on a query worker. */
pub(super) enum MorselCursor<'a> {
    Storage(Box<dyn ScanCursor + Send + 'a>),
    Function(Box<dyn coordinator_functions::TableFunctionCursor + Send>),
}

impl MorselCursor<'_> {
    pub(super) fn next_block(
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
pub(super) trait ParallelMorsels: Send + Sync {
    fn len(&self) -> usize;
    fn open(&self, morsel: usize) -> Result<MorselCursor<'_>>;
    fn schema(&self) -> Option<&Arc<BlockSchema>> {
        None
    }
}

pub(super) struct StorageMorsels {
    inner: Arc<dyn ScanMorsels>,
    schema: Arc<BlockSchema>,
}

impl StorageMorsels {
    pub(super) fn new(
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

pub(super) struct FunctionMorsels {
    pub(super) source: Arc<dyn coordinator_functions::TableFunctionMorsels>,
    pub(super) columns: Option<Vec<usize>>,
    pub(super) block_size: Option<usize>,
    pub(super) schema: Arc<BlockSchema>,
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

pub(super) enum MorselSource {
    Rows(Arc<dyn ParallelMorsels>),
    Vector(Arc<dyn VectorScanMorsels>),
}

impl MorselSource {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Rows(morsels) => morsels.len(),
            Self::Vector(morsels) => morsels.len(),
        }
    }

    pub(super) fn open(&self, morsel: usize) -> Result<MorselCursor<'_>> {
        match self {
            Self::Rows(morsels) => morsels.open(morsel),
            Self::Vector(_) => Err(Error::internal("row cursor opened for vector candidates")),
        }
    }

    pub(super) fn schema(&self) -> Option<&Arc<BlockSchema>> {
        match self {
            Self::Rows(morsels) => morsels.schema(),
            Self::Vector(_) => None,
        }
    }
}

/** What the threads of one part share. */
pub(super) struct Shared {
    pub(super) strings: Option<Box<ShortStrings>>,
    pub(super) session: WorkerSession,
    /** The statement's wall-clock timestamp, identical in every worker. */
    pub(super) now_ns: i128,
    /** The part they run. */
    pub(super) segment: Segment,
    /** Uncorrelated scalar results prepared on the statement thread, indexed by subquery ID. */
    pub(super) scalar_subqueries: Option<Arc<[Option<PreparedSubquery>]>>,
    /** How far past the morsel being yielded a thread may start one (rows mode). */
    pub(super) window: usize,
    /** The scan's morsels. */
    pub(super) morsels: MorselSource,
    /** Vector candidate phases when this is a recognized ANN top-k. */
    pub(super) candidate: Option<CandidatePlan>,
    /** The next morsel to claim. */
    pub(super) next: AtomicUsize,
    /** Stop: the cursor was dropped, or the rows mode returned an error. */
    pub(super) cancel: AtomicBool,
    /** The first morsel a thread failed in (aggregate and sort modes); later ones are skipped. */
    pub(super) failed_at: AtomicUsize,
    /** The statement's memory budget. */
    pub(super) memory: MemoryTracker,
    /** Live progress shared by every worker. */
    pub(super) process: Option<Arc<QueryStatus>>,
    /** Active profile node when `EXPLAIN ANALYZE` is running, or `None` for zero overhead. */
    pub(super) profile_node: Option<Arc<crate::profile::ProfileNode>>,
    /** The row estimate reported only after workers start successfully. */
    pub(super) total_rows: Option<u64>,
    /** The statement's monotonic deadline shared with workers. */
    pub(super) deadline: Option<std::time::Instant>,
    /** Per-statement `max_read_rows` limit (`0` = unlimited). */
    pub(super) max_read_rows: u64,
    /** Baseline `QueryStatus::read_rows()` captured at statement start. */
    pub(super) read_rows_baseline: u64,
    /** Statement-local atomic physical read-row counter. */
    pub(super) statement_read_rows: Arc<std::sync::atomic::AtomicU64>,
    /** Active live mid-query quota budget, if any. */
    pub(super) quota_budget: Option<Arc<crate::runtime::QuotaLiveBudget>>,
    /** Shared statement spill manager when external sort is enabled. */
    pub(super) spill: Option<Arc<SpillManager>>,
    pub(super) worker_budget: u64,
    pub(super) ordered: bool,
    /** When true, each lane scans a contiguous morsel slice so ordered merges preserve scan order. */
    pub(super) ordered_morsels: bool,
    pub(super) routing: std::sync::OnceLock<Option<GroupRouting>>,

    /** The morsels' chunks on their way to the statement's thread (rows mode). */
    pub(super) exchange: Mutex<Exchange>,
    /** Producers wait for a free slot or space in their own queue. */
    pub(super) space: Condvar,
    /** The sole ordered reader waits for a block, error, or end of the current slot. */
    pub(super) ready: Condvar,
}

impl Shared {
    /** The next morsel this thread should read, or `None` when there is none or it should stop. */
    pub(super) fn claim(&self) -> Option<usize> {
        if self.cancel.load(Atomic::Relaxed) {
            return None;
        }
        let m = self.next.fetch_add(1, Atomic::Relaxed);
        (m < self.morsels.len() && m < self.failed_at.load(Atomic::Relaxed)).then_some(m)
    }

    /** Whether the reading of morsel `m` should stop. */
    pub(super) fn abandons(&self, m: usize) -> bool {
        self.cancel.load(Atomic::Relaxed) || m > self.failed_at.load(Atomic::Relaxed)
    }

    pub(super) fn check_deadline(&self) -> Result<()> {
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
        let local = self.statement_read_rows.load(Atomic::Relaxed);
        let process_delta = self.process.as_ref().map_or(0, |process| {
            process.read_rows().saturating_sub(self.read_rows_baseline)
        });
        let read_rows = local.max(process_delta);
        if self.max_read_rows > 0 && read_rows > self.max_read_rows {
            return Err(Error::new(
                ErrorCode::ReadRowsLimitExceeded,
                format!(
                    "Read rows limit exceeded: read {read_rows} rows, max_read_rows = {}",
                    self.max_read_rows
                ),
            ));
        }
        if let Some(budget) = &self.quota_budget {
            budget.check_read_and_time(read_rows)?;
        }
        Ok(())
    }

    /**
     * Account physical source rows read by a worker and immediately enforce
     * cancellation, timeout, `max_read_rows`, and live quota limits.
     */
    pub(super) fn record_read(&self, rows: u64, bytes: u64) -> Result<()> {
        if rows > 0 {
            self.statement_read_rows.fetch_add(rows, Atomic::Relaxed);
        }
        if let Some(process) = &self.process {
            process.add_read(rows, bytes);
        }
        self.check_deadline()
    }

    /** The exchange, locked; a thread that panicked holding it left nothing half done. */
    pub(super) fn lock(&self) -> MutexGuard<'_, Exchange> {
        self.exchange
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn wait_for_space<'g>(
        &self,
        guard: MutexGuard<'g, Exchange>,
    ) -> MutexGuard<'g, Exchange> {
        self.space
            .wait(guard)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /** Stop every thread and wake those that wait. */
    pub(super) fn stop(&self) {
        self.cancel.store(true, Atomic::Relaxed);
        let _guard = self.lock();
        self.space.notify_all();
        self.ready.notify_one();
    }

    /** Record an unrecoverable rows-mode worker failure and wake the consumer and siblings. */
    pub(super) fn fail_rows(&self, error: Error) {
        self.cancel.store(true, Atomic::Relaxed);
        let mut exchange = self.lock();
        exchange.fatal_error.get_or_insert(error);
        self.space.notify_all();
        self.ready.notify_one();
    }

    /** Read, transform and hand over one morsel as blocks. */
    pub(super) fn each_block(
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
            self.record_read(block.rows() as u64, block.estimated_bytes())
                .map_err(|e| (i, e))?;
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
pub(super) struct Exchange {
    /** The morsel being yielded; `slots[0]` is its slot. */
    pub(super) base: usize,
    /** The slots of morsels `base..base + slots.len()`. */
    pub(super) slots: VecDeque<Slot>,
    /** Fatal worker error (e.g. a panic outside per-morsel guards) that aborted rows mode. */
    pub(super) fatal_error: Option<Error>,
}

impl Exchange {
    /** The slot of morsel `m` (at or after `base`), made if missing. */
    pub(super) fn slot(&mut self, m: usize) -> &mut Slot {
        let at = m - self.base;
        while self.slots.len() <= at {
            self.slots.push_back(Slot::default());
        }
        &mut self.slots[at]
    }
}

/** One morsel's rows on their way to the statement's thread. */
#[derive(Default)]
pub(super) struct Slot {
    /** The chunks not yet read, each with the bytes it holds against the budget. */
    pub(super) chunks: VecDeque<(Block, u64)>,
    /** The morsel's thread has handed over all of it. */
    pub(super) done: bool,
    /** The error that ended the morsel, returned after its chunks. */
    pub(super) error: Option<Error>,
}

/** What one thread ends with. */
#[allow(clippy::large_enum_variant)]
pub(super) enum Outcome {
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
        /** Each group's first row's place in one scan ([`super::place`]). */
        first: Vec<u128>,
        /** The memory the groups hold. */
        held: Reservation,
    },
    /** Aggregate states or evaluated arguments ready for the final merge. */
    GroupRuns(crate::ops::aggregate::external::Batch),
    SortBatch(crate::ops::sort::SortBatch),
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
pub(super) type Finished = (Outcome, Option<(u128, Error)>);

/** The threads of one part. Dropping it stops them and waits for them. */
pub(super) struct Workers {
    _slots: crate::worker::WorkerSlots,
    /** What they share. */
    pub(super) shared: Arc<Shared>,
    /** Their result channels, drained in lane order by [`finish`](Workers::finish). */
    handles: VecDeque<mpsc::Receiver<Finished>>,
    /** The statement's reduction lane starts after its scan progress is registered. */
    inline_lane: Option<(usize, MorselIter, mpsc::Sender<Finished>)>,
}

/** Per-lane morsel assignment: dynamic stealing or a contiguous ordered slice. */
pub(super) enum MorselIter {
    Dynamic,
    Range(std::ops::Range<usize>),
}

impl MorselIter {
    pub(super) fn next(&mut self, shared: &Shared) -> Option<usize> {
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
    pub(super) fn spawn(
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
        if let Some(node) = &shared.profile_node {
            node.worker_count.fetch_max(threads as u64, Atomic::Relaxed);
        }
        let total_morsels = shared.morsels.len();
        let mut workers = Workers {
            _slots: slots,
            shared: Arc::clone(shared),
            handles: VecDeque::with_capacity(threads),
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
            workers.handles.push_back(receive);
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
    pub(super) fn finish(mut self) -> Result<Vec<Outcome>> {
        if let Some((lane, iter, send)) = self.inline_lane.take() {
            let _ = send.send(work(&self.shared, lane, iter, true));
        }
        let mut outcomes = Vec::with_capacity(self.handles.len());
        let mut first_error: Option<(u128, Error)> = None;
        // Drain one handle at a time so an early disconnect still leaves remaining
        // handles for `Drop` to stop and join before releasing `WorkerSlots`.
        while let Some(handle) = self.handles.pop_front() {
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
    let _cpu = crate::profile::WorkerCpuGuard::start(shared.profile_node.as_ref());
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
        let error = panic_error(&panic);
        if shared.candidate.is_none()
            && matches!(shared.segment.top, Top::Rows | Top::Distinct { .. })
        {
            shared.fail_rows(error.clone());
        }
        // A panic outside a morsel (in the final sort of a thread's rows) has no place.
        (Outcome::Rows, Some((u128::MAX, error)))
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
pub(super) fn guarded(
    read: impl FnOnce() -> std::result::Result<(), (u64, Error)>,
) -> Option<(u64, Error)> {
    match catch_unwind(AssertUnwindSafe(read)) {
        Ok(Ok(())) => None,
        Ok(Err(failed)) => Some(failed),
        Err(panic) => Some((0, panic_error(&panic))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    use coordinator_types::{DataType, Row, Value};

    struct FixedRowsCursor {
        rows: Vec<Row>,
        next: usize,
    }

    impl coordinator_functions::TableFunctionCursor for FixedRowsCursor {
        fn next_row(
            &mut self,
            _ctx: &mut dyn coordinator_functions::TableFunctionContext,
        ) -> Result<Option<Row>> {
            if self.next >= self.rows.len() {
                return Ok(None);
            }
            let row = self.rows[self.next].clone();
            self.next += 1;
            Ok(Some(row))
        }
    }

    struct SingleMorsel {
        rows: Vec<Row>,
        schema: Arc<BlockSchema>,
    }

    impl ParallelMorsels for SingleMorsel {
        fn len(&self) -> usize {
            1
        }

        fn open(&self, _morsel: usize) -> Result<MorselCursor<'_>> {
            Ok(MorselCursor::Function(Box::new(FixedRowsCursor {
                rows: self.rows.clone(),
                next: 0,
            })))
        }

        fn schema(&self) -> Option<&Arc<BlockSchema>> {
            Some(&self.schema)
        }
    }

    fn make_shared(row_count: usize, max_read_rows: u64) -> Shared {
        let schema = Arc::new(BlockSchema::new(vec![DataType::Int64]));
        let rows = (0..row_count)
            .map(|i| vec![Value::Int64(i as i64)])
            .collect();
        let morsels: Arc<dyn ParallelMorsels> = Arc::new(SingleMorsel { rows, schema });
        let rt = crate::Runtime::new();
        Shared {
            strings: None,
            session: rt.worker_session(),
            now_ns: 0,
            segment: Segment {
                steps: Vec::new(),
                top: Top::Rows,
            },
            scalar_subqueries: None,
            window: 2,
            morsels: MorselSource::Rows(morsels),
            candidate: None,
            next: AtomicUsize::new(0),
            cancel: AtomicBool::new(false),
            failed_at: AtomicUsize::new(usize::MAX),
            memory: MemoryTracker::unlimited(),
            process: None,
            profile_node: None,
            total_rows: Some(row_count as u64),
            deadline: None,
            max_read_rows,
            read_rows_baseline: 0,
            statement_read_rows: Arc::new(AtomicU64::new(0)),
            quota_budget: None,
            spill: None,
            worker_budget: 1,
            ordered: false,
            ordered_morsels: false,
            routing: Default::default(),
            exchange: Mutex::new(Exchange {
                base: 0,
                slots: VecDeque::new(),
                fatal_error: None,
            }),
            space: Condvar::new(),
            ready: Condvar::new(),
        }
    }

    #[test]
    fn each_block_accounts_statement_read_rows_and_enforces_max_read_rows_without_process() {
        let shared = make_shared(5, 10);
        let mut ctx = WorkerCtx::new(0);
        let mut seen = 0usize;
        shared
            .each_block(0, &mut ctx, |_, _, block| {
                seen += block.rows();
                Ok(true)
            })
            .expect("scan under max_read_rows succeeds");
        assert_eq!(seen, 5);
        assert_eq!(shared.statement_read_rows.load(Atomic::Relaxed), 5);

        // Even a single-block morsel that stops early (`Ok(false)`) must enforce `max_read_rows`
        // when `process` is `None`.
        let limited = make_shared(5, 3);
        let mut ctx = WorkerCtx::new(0);
        let err = limited
            .each_block(0, &mut ctx, |_, _, _| Ok(false))
            .expect_err("single block exceeding max_read_rows must fail");
        assert_eq!(err.1.error_code(), ErrorCode::ReadRowsLimitExceeded);
        assert_eq!(limited.statement_read_rows.load(Atomic::Relaxed), 5);
    }
}
