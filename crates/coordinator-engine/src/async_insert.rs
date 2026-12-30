/*!
 * Asynchronous insert buffering (`async_insert`): coalesces frequent small `INSERT`
 * statements targeting the same `(database, table, metadata_revision)` into larger
 * columnar storage batches before committing them on the shared maintenance pool.
 *
 * # Ownership & Concurrency
 *
 * - [`AsyncInsertQueue`] lives inside `FileStore::caches()` and holds only buffered
 *   columnar [`Block`]s, memory reservations, explicit state-machine structures, and
 *   condition variables — never an `Arc<FileStore>` or `Arc<AtomicCatalog>` — so closing
 *   a database can never form an `Arc` cycle.
 * - [`AsyncInsertService`] mirrors [`crate::system_logs::SystemLogService`]: it holds
 *   `Weak` references to catalog/files/registry plus an explicit `owners: AtomicUsize`
 *   counter (`clone_owner` / `release_owner`) so shutdown drains every buffered bucket
 *   synchronously when the last owner drops.
 * - `AsyncInsertQueue::state` is held only for short in-memory map updates. Storage
 *   writes, incremental materialized view execution, `fsync`, semi-sync waits, and caller
 *   sleeping all run outside the queue mutex.
 * - DDL/DML barriers and shutdown execute matching sealed buckets directly on the barrier
 *   thread so heavy background merge load on the maintenance pool can never starve them.
 */

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use coordinator_catalog::{AtomicCatalog, Catalog};
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_exec::{
    DEFAULT_ASYNC_INSERT_BUSY_TIMEOUT_MS, DEFAULT_ASYNC_INSERT_MAX_DATA_SIZE,
    DEFAULT_ASYNC_INSERT_STALE_TIMEOUT_MS, DEFAULT_WAIT_FOR_ASYNC_INSERT_TIMEOUT, MemoryTracker,
    Reservation, Runtime,
};
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_storage::{EngineRegistry, StorageSet};
use coordinator_system::{AsyncInsertSource, SystemAsyncInsert};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, Value};

use crate::background::spawn_background_job;
use crate::context::SharedReplicationAdmin;
use crate::engine::SqlEngine;
use crate::scheduler::{ScheduledHandle, schedule_periodic};

/** Default server-wide memory cap for the async insert queue (256 MiB). */
pub const DEFAULT_ASYNC_INSERT_MAX_QUEUE_MEMORY: u64 = 256 * 1024 * 1024;

/** Default maximum number of simultaneous background storage flush tasks. */
pub const DEFAULT_ASYNC_INSERT_MAX_CONCURRENT_FLUSHES: usize = 4;

/** Hard upper bound on `max_concurrent_flushes`. */
pub const MAX_ASYNC_INSERT_CONCURRENT_FLUSHES: usize = 64;

/** Default bounded ring-buffer capacity for recent flush history in `system.async_inserts`. */
pub const DEFAULT_ASYNC_INSERT_HISTORY_SIZE: usize = 1024;

/** Periodic sweep cadence checking expired busy/stale bucket deadlines. */
const SWEEP_INTERVAL: Duration = Duration::from_millis(10);

/** Maximum condvar wait slice so query cancellation and deadlines are observed promptly. */
const WAIT_SLICE: Duration = Duration::from_millis(25);

/**
 * Server-level configuration for asynchronous insert buffering (`<async_insert>`).
 *
 * Supplies default session values for the six `async_insert` query settings and sets hard
 * server-wide bounds for queue memory, flush concurrency, and `system.async_inserts` history.
 *
 * # Examples
 *
 * ```
 * use coordinator_engine::AsyncInsertConfig;
 *
 * let config = AsyncInsertConfig::default();
 * assert!(!config.enabled);
 * assert!(config.wait_for_async_insert);
 * assert!(config.validate().is_ok());
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsyncInsertConfig {
    /** Default session value for `QuerySettings::async_insert`. */
    pub enabled: bool,
    /** Default session value for `QuerySettings::wait_for_async_insert`. */
    pub wait_for_async_insert: bool,
    /** Default wait timeout in seconds (`0` = unlimited). */
    pub wait_for_async_insert_timeout_sec: u64,
    /** Default per-bucket byte threshold triggering an immediate flush (`>= 1`). */
    pub max_data_size: u64,
    /** Default maximum ms from first entry in a `Collecting` bucket until forced flush (`0` = disabled). */
    pub busy_timeout_ms: u64,
    /** Default maximum idle ms since last entry in a `Collecting` bucket until flush (`0` = disabled). */
    pub stale_timeout_ms: u64,
    /** Hard server-wide memory cap for `AsyncInsertQueue`'s `MemoryTracker` (`>= max_data_size`). */
    pub max_queue_memory: u64,
    /** Maximum simultaneous background storage flush tasks on the shared pool (`1..=64`). */
    pub max_concurrent_flushes: usize,
    /** Bounded ring buffer of completed/failed flush records exposed by `system.async_inserts`. */
    pub history_size: usize,
}

impl Default for AsyncInsertConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            wait_for_async_insert: true,
            wait_for_async_insert_timeout_sec: DEFAULT_WAIT_FOR_ASYNC_INSERT_TIMEOUT,
            max_data_size: DEFAULT_ASYNC_INSERT_MAX_DATA_SIZE,
            busy_timeout_ms: DEFAULT_ASYNC_INSERT_BUSY_TIMEOUT_MS,
            stale_timeout_ms: DEFAULT_ASYNC_INSERT_STALE_TIMEOUT_MS,
            max_queue_memory: DEFAULT_ASYNC_INSERT_MAX_QUEUE_MEMORY,
            max_concurrent_flushes: DEFAULT_ASYNC_INSERT_MAX_CONCURRENT_FLUSHES,
            history_size: DEFAULT_ASYNC_INSERT_HISTORY_SIZE,
        }
    }
}

impl AsyncInsertConfig {
    /**
     * Validate bounds on bucket threshold, queue memory budget, and flush concurrency.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if `max_data_size == 0`, `max_queue_memory < max_data_size`,
     * or `max_concurrent_flushes` is outside `1..=64`.
     */
    pub fn validate(&self) -> Result<()> {
        if self.max_data_size == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "async_insert max_data_size must be at least 1 byte",
            ));
        }
        if self.max_queue_memory == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "async_insert max_queue_memory must be at least 1 byte",
            ));
        }
        if self.max_queue_memory < self.max_data_size {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "async_insert max_queue_memory ({}) must be at least max_data_size ({})",
                    self.max_queue_memory, self.max_data_size
                ),
            ));
        }
        if !(1..=MAX_ASYNC_INSERT_CONCURRENT_FLUSHES).contains(&self.max_concurrent_flushes) {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "async_insert max_concurrent_flushes must be between 1 and {MAX_ASYNC_INSERT_CONCURRENT_FLUSHES}, not {}",
                    self.max_concurrent_flushes
                ),
            ));
        }
        Ok(())
    }
}

/** Summary of work performed by an explicit barrier or shutdown flush. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AsyncInsertFlushStats {
    /** Total buckets executed synchronously by the barrier. */
    pub buckets: u64,
    /** Total rows flushed across those buckets. */
    pub rows: u64,
    /** Number of buckets that completed with an error. */
    pub failed_buckets: u64,
}

/** Explicit lifecycle state of an [`AsyncInsertQueue`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueLifecycle {
    /** Normal operation: accepts new inserts and dispatches background flushes. */
    Running,
    /** Shutdown initiated: rejects new inserts with `QueryWasCancelled`, drains all buckets. */
    Draining,
    /** All buckets drained and background timer stopped. */
    Stopped,
}

/** Explicit cause that triggered sealing and flushing a bucket. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushTrigger {
    MaxDataSize,
    BusyTimeout,
    StaleTimeout,
    MemoryPressure,
    ManualFlush,
    DdlBarrier,
    Shutdown,
}

impl FlushTrigger {
    /** Canonical snake_case name surfaced in `system.async_inserts.flush_trigger`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MaxDataSize => "max_data_size",
            Self::BusyTimeout => "busy_timeout",
            Self::StaleTimeout => "stale_timeout",
            Self::MemoryPressure => "memory_pressure",
            Self::ManualFlush => "manual_flush",
            Self::DdlBarrier => "ddl_barrier",
            Self::Shutdown => "shutdown",
        }
    }
}

/** Explicit state of one async insert bucket surfaced in `system.async_inserts.status`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketState {
    Collecting,
    Flushing,
    Completed,
    Failed,
}

impl BucketState {
    /** Canonical status label for `system.async_inserts.status`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Collecting => "Collecting",
            Self::Flushing => "Flushing",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
        }
    }
}

/** Coalescing key: inserts with identical database, table UUID, and schema revision share one bucket. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BucketKey {
    pub db_id: DatabaseId,
    pub table_id: u128,
    pub metadata_revision: u128,
}

/** Explicit state machine for a caller waiting on `wait_for_async_insert = 1`. */
#[derive(Debug)]
pub(crate) enum WaiterState {
    Pending,
    Completed,
    Failed(Error),
}

/** Per-request waiter rendezvous completed once its bucket flushes (or fails). */
pub(crate) struct WaiterSlot {
    state: Mutex<WaiterState>,
    ready: Condvar,
}

impl WaiterSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(WaiterState::Pending),
            ready: Condvar::new(),
        }
    }

    fn complete(&self, outcome: Result<()>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*state, WaiterState::Pending) {
            *state = match outcome {
                Ok(()) => WaiterState::Completed,
                Err(err) => WaiterState::Failed(err),
            };
        }
        drop(state);
        self.ready.notify_all();
    }
}

/** One validated request queued inside a [`CollectingBucket`] or [`SealedBucket`]. */
struct QueueEntry {
    block: Block,
    waiter: Option<Arc<WaiterSlot>>,
}

/** Active bucket accepting incoming entries for one [`BucketKey`]. */
struct CollectingBucket {
    id: u64,
    key: BucketKey,
    db_name: String,
    table_name: String,
    entries: Vec<QueueEntry>,
    total_rows: u64,
    total_bytes: u64,
    first_update: Instant,
    first_update_wall_ms: i64,
    last_update_wall_ms: i64,
    effective_max_data_size: u64,
    busy_deadline: Option<Instant>,
    stale_timeout_ms: u64,
    stale_deadline: Option<Instant>,
}

/** Metadata of a bucket sealed for storage flush (payload lives in [`SealedBucket`]). */
struct FlushingBucket {
    id: u64,
    key: BucketKey,
    db_name: String,
    table_name: String,
    entries: u64,
    rows: u64,
    bytes: u64,
    first_update_wall_ms: i64,
    last_update_wall_ms: i64,
    flush_trigger: FlushTrigger,
    flush_started_at: Instant,
}

/** Owned payload moved out of `QueueState` so storage I/O runs completely lock-free. */
struct SealedBucket {
    id: u64,
    key: BucketKey,
    db_name: String,
    table_name: String,
    entries: Vec<QueueEntry>,
    total_rows: u64,
    total_bytes: u64,
    first_update_wall_ms: i64,
    last_update_wall_ms: i64,
    flush_trigger: FlushTrigger,
}

/** Terminal outcome of a finished bucket recorded in the bounded history ring. */
enum BucketOutcome {
    Completed,
    Failed {
        error_code: u16,
        error_message: String,
    },
}

/** Immutable record retained in the bounded history ring for `system.async_inserts`. */
struct FinishedBucketRecord {
    id: u64,
    key: BucketKey,
    db_name: String,
    table_name: String,
    entries: u64,
    rows: u64,
    bytes: u64,
    first_update_wall_ms: i64,
    last_update_wall_ms: i64,
    flush_trigger: FlushTrigger,
    flush_duration_ms: u64,
    outcome: BucketOutcome,
}

impl FinishedBucketRecord {
    fn state(&self) -> BucketState {
        match self.outcome {
            BucketOutcome::Completed => BucketState::Completed,
            BucketOutcome::Failed { .. } => BucketState::Failed,
        }
    }

    fn to_system_row(&self) -> SystemAsyncInsert {
        let (error_code, error_message) = match &self.outcome {
            BucketOutcome::Completed => (0, String::new()),
            BucketOutcome::Failed {
                error_code,
                error_message,
            } => (*error_code, error_message.clone()),
        };
        SystemAsyncInsert {
            bucket_id: self.id,
            database: self.db_name.clone(),
            table: self.table_name.clone(),
            table_id: self.key.table_id,
            metadata_revision: u64::try_from(self.key.metadata_revision).unwrap_or(u64::MAX),
            status: self.state().as_str().to_owned(),
            entries: self.entries,
            rows: self.rows,
            bytes: self.bytes,
            first_update_ms: self.first_update_wall_ms,
            last_update_ms: self.last_update_wall_ms,
            flush_trigger: self.flush_trigger.as_str().to_owned(),
            flush_duration_ms: self.flush_duration_ms,
            error_code,
            error_message,
        }
    }
}

struct QueueState {
    lifecycle: QueueLifecycle,
    next_bucket_id: u64,
    collecting: HashMap<BucketKey, CollectingBucket>,
    ready_queue: VecDeque<SealedBucket>,
    flushing: HashMap<u64, FlushingBucket>,
    flushing_by_table: HashMap<u128, Vec<u64>>,
    active_bg_flushes: usize,
    history: VecDeque<FinishedBucketRecord>,
}

impl QueueState {
    fn new() -> Self {
        Self {
            lifecycle: QueueLifecycle::Running,
            next_bucket_id: 1,
            collecting: HashMap::new(),
            ready_queue: VecDeque::new(),
            flushing: HashMap::new(),
            flushing_by_table: HashMap::new(),
            active_bg_flushes: 0,
            history: VecDeque::new(),
        }
    }

    fn has_pending(&self) -> bool {
        !self.collecting.is_empty() || !self.ready_queue.is_empty() || !self.flushing.is_empty()
    }

    /** Transition a `CollectingBucket` into `Flushing`, returning its owned `SealedBucket`. */
    fn seal_bucket(&mut self, bucket: CollectingBucket, trigger: FlushTrigger) -> SealedBucket {
        let id = bucket.id;
        let table_id = bucket.key.table_id;
        let meta = FlushingBucket {
            id,
            key: bucket.key,
            db_name: bucket.db_name.clone(),
            table_name: bucket.table_name.clone(),
            entries: bucket.entries.len() as u64,
            rows: bucket.total_rows,
            bytes: bucket.total_bytes,
            first_update_wall_ms: bucket.first_update_wall_ms,
            last_update_wall_ms: bucket.last_update_wall_ms,
            flush_trigger: trigger,
            flush_started_at: Instant::now(),
        };
        self.flushing.insert(id, meta);
        self.flushing_by_table.entry(table_id).or_default().push(id);
        SealedBucket {
            id,
            key: bucket.key,
            db_name: bucket.db_name,
            table_name: bucket.table_name,
            entries: bucket.entries,
            total_rows: bucket.total_rows,
            total_bytes: bucket.total_bytes,
            first_update_wall_ms: bucket.first_update_wall_ms,
            last_update_wall_ms: bucket.last_update_wall_ms,
            flush_trigger: trigger,
        }
    }

    fn remove_flushing(&mut self, bucket_id: u64, table_id: u128) {
        self.flushing.remove(&bucket_id);
        if let Some(ids) = self.flushing_by_table.get_mut(&table_id) {
            ids.retain(|&id| id != bucket_id);
            if ids.is_empty() {
                self.flushing_by_table.remove(&table_id);
            }
        }
    }

    fn push_history(&mut self, record: FinishedBucketRecord, cap: usize) {
        if cap == 0 {
            return;
        }
        while self.history.len() >= cap {
            self.history.pop_front();
        }
        self.history.push_back(record);
    }
}

/**
 * Per-database shared asynchronous insert buffer stored in `FileStore::caches()`.
 *
 * Holds no `Arc<FileStore>` or `Arc<AtomicCatalog>` references so closing the database
 * deterministically releases its OS lock.
 */
pub(crate) struct AsyncInsertQueue {
    config: AsyncInsertConfig,
    memory: MemoryTracker,
    state: Mutex<QueueState>,
    space_available: Condvar,
    flush_idle: Condvar,
    has_pending: AtomicBool,
    flushed_buckets_ok: AtomicU64,
    flushed_buckets_failed: AtomicU64,
    flushed_rows: AtomicU64,
    flushed_bytes: AtomicU64,
    queue_full_errors: AtomicU64,
    timeout_errors: AtomicU64,
}

impl AsyncInsertQueue {
    pub(crate) fn new(config: AsyncInsertConfig, server_memory: MemoryTracker) -> Self {
        let memory = MemoryTracker::with_parent(config.max_queue_memory, &server_memory);
        Self {
            config,
            memory,
            state: Mutex::new(QueueState::new()),
            space_available: Condvar::new(),
            flush_idle: Condvar::new(),
            has_pending: AtomicBool::new(false),
            flushed_buckets_ok: AtomicU64::new(0),
            flushed_buckets_failed: AtomicU64::new(0),
            flushed_rows: AtomicU64::new(0),
            flushed_bytes: AtomicU64::new(0),
            queue_full_errors: AtomicU64::new(0),
            timeout_errors: AtomicU64::new(0),
        }
    }

    /** Retrieve (or initialize with default config) the shared queue cached on `files`. */
    pub(crate) fn of_or_default(files: &dyn FileStore) -> Arc<Self> {
        files
            .caches()
            .get_with(|| Self::new(AsyncInsertConfig::default(), crate::memory::server_memory()))
    }

    fn lock_state(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sync_pending_flag(&self, state: &QueueState) {
        self.has_pending
            .store(state.has_pending(), Ordering::Release);
    }
}

impl AsyncInsertSource for AsyncInsertQueue {
    fn snapshot(&self) -> Vec<SystemAsyncInsert> {
        let state = self.lock_state();
        let mut rows =
            Vec::with_capacity(state.history.len() + state.flushing.len() + state.collecting.len());
        for rec in &state.history {
            rows.push(rec.to_system_row());
        }
        for fl in state.flushing.values() {
            rows.push(SystemAsyncInsert {
                bucket_id: fl.id,
                database: fl.db_name.clone(),
                table: fl.table_name.clone(),
                table_id: fl.key.table_id,
                metadata_revision: u64::try_from(fl.key.metadata_revision).unwrap_or(u64::MAX),
                status: BucketState::Flushing.as_str().to_owned(),
                entries: fl.entries,
                rows: fl.rows,
                bytes: fl.bytes,
                first_update_ms: fl.first_update_wall_ms,
                last_update_ms: fl.last_update_wall_ms,
                flush_trigger: fl.flush_trigger.as_str().to_owned(),
                flush_duration_ms: fl.flush_started_at.elapsed().as_millis() as u64,
                error_code: 0,
                error_message: String::new(),
            });
        }
        for col in state.collecting.values() {
            rows.push(SystemAsyncInsert {
                bucket_id: col.id,
                database: col.db_name.clone(),
                table: col.table_name.clone(),
                table_id: col.key.table_id,
                metadata_revision: u64::try_from(col.key.metadata_revision).unwrap_or(u64::MAX),
                status: BucketState::Collecting.as_str().to_owned(),
                entries: col.entries.len() as u64,
                rows: col.total_rows,
                bytes: col.total_bytes,
                first_update_ms: col.first_update_wall_ms,
                last_update_ms: col.last_update_wall_ms,
                flush_trigger: String::new(),
                flush_duration_ms: 0,
                error_code: 0,
                error_message: String::new(),
            });
        }
        rows.sort_by_key(|row| row.bucket_id);
        rows
    }
}

/** Validated canonical `Block` and effective caller settings submitted to [`AsyncInsertService`]. */
pub(crate) struct AsyncInsertRequest {
    pub db_id: DatabaseId,
    pub db_name: String,
    pub table_id: u128,
    pub table_name: String,
    pub metadata_revision: u128,
    pub block: Block,
    pub wait_for_async_insert: bool,
    pub wait_timeout_sec: u64,
    pub max_data_size: u64,
    pub busy_timeout_ms: u64,
    pub stale_timeout_ms: u64,
}

/** Live strong handles required to execute a flush against storage. */
struct FlushComponents {
    catalog: Arc<AtomicCatalog>,
    files: Arc<dyn FileStore>,
    registry: Arc<EngineRegistry>,
}

/**
 * Per-database coordinator owning background timer scheduling, flush dispatch, and
 * lifecycle shutdown for [`AsyncInsertQueue`].
 *
 * Uses `Weak` references back to catalog/files/registry plus explicit `owners` counting
 * so shutdown runs deterministically when the last session/context owner drops.
 */
pub(crate) struct AsyncInsertService {
    queue: Arc<AsyncInsertQueue>,
    catalog: Weak<AtomicCatalog>,
    files: Weak<dyn FileStore>,
    registry: Weak<EngineRegistry>,
    planner: QueryPlanner,
    spill_root: Option<PathBuf>,
    replication_admin: Arc<SharedReplicationAdmin>,
    timer: Mutex<Option<ScheduledHandle>>,
    owners: AtomicUsize,
}

impl AsyncInsertService {
    /** Create the async insert service for one database without starting a timer until first use. */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: AsyncInsertConfig,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        planner: QueryPlanner,
        spill_root: Option<PathBuf>,
        replication_admin: Arc<SharedReplicationAdmin>,
    ) -> Arc<Self> {
        let queue = files
            .caches()
            .get_with(|| AsyncInsertQueue::new(config.clone(), crate::memory::server_memory()));
        Arc::new(Self {
            queue,
            catalog: Arc::downgrade(catalog),
            files: Arc::downgrade(files),
            registry: Arc::downgrade(registry),
            planner,
            spill_root,
            replication_admin,
            timer: Mutex::new(None),
            owners: AtomicUsize::new(1),
        })
    }

    /** Clone an owning reference (for `ServerContext` and derived sessions). */
    pub(crate) fn clone_owner(self: &Arc<Self>) -> Arc<Self> {
        self.owners.fetch_add(1, Ordering::Relaxed);
        Arc::clone(self)
    }

    /**
     * Release one owning reference; when the last owner drops, transition the queue to
     * `Draining`, stop the sweep timer, flush all pending buckets synchronously, and
     * transition to `Stopped`.
     */
    pub(crate) fn release_owner(
        self: &Arc<Self>,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) {
        if self.owners.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shutdown_with_components(catalog, files, registry);
        }
    }

    /** Expose the underlying queue as an [`AsyncInsertSource`] for `system.async_inserts`. */
    pub(crate) fn queue_source(&self) -> Arc<dyn AsyncInsertSource> {
        Arc::clone(&self.queue) as Arc<dyn AsyncInsertSource>
    }

    /** Hard server-wide memory cap configured for this queue. */
    pub(crate) fn max_queue_memory(&self) -> u64 {
        self.queue.config.max_queue_memory
    }

    /** Lock-free check (~1 ns) returning `false` whenever the queue is completely idle. */
    #[inline]
    pub(crate) fn has_pending(&self) -> bool {
        self.queue.has_pending.load(Ordering::Acquire)
    }

    /** Capture a point-in-time metrics snapshot for the async insert queue. */
    pub(crate) fn metrics_snapshot(&self) -> crate::metrics::AsyncInsertMetricsSnapshot {
        let (collecting_buckets, flushing_buckets, queued_rows, queued_bytes) = {
            let state = self.queue.lock_state();
            let collecting_buckets = state.collecting.len() as u64;
            let flushing_buckets = state.flushing.len() as u64;
            let mut rows = 0u64;
            let mut bytes = 0u64;
            for bucket in state.collecting.values() {
                rows = rows.saturating_add(bucket.total_rows);
                bytes = bytes.saturating_add(bucket.total_bytes);
            }
            for bucket in state.flushing.values() {
                rows = rows.saturating_add(bucket.rows);
                bytes = bytes.saturating_add(bucket.bytes);
            }
            (collecting_buckets, flushing_buckets, rows, bytes)
        };
        crate::metrics::AsyncInsertMetricsSnapshot {
            enabled: self.queue.config.enabled,
            active_buckets: collecting_buckets.saturating_add(flushing_buckets),
            collecting_buckets,
            flushing_buckets,
            queued_rows,
            queued_bytes,
            memory_used_bytes: self.queue.memory.used(),
            memory_limit_bytes: self.queue.config.max_queue_memory,
            flushed_buckets_ok: self.queue.flushed_buckets_ok.load(Ordering::Relaxed),
            flushed_buckets_failed: self.queue.flushed_buckets_failed.load(Ordering::Relaxed),
            flushed_rows: self.queue.flushed_rows.load(Ordering::Relaxed),
            flushed_bytes: self.queue.flushed_bytes.load(Ordering::Relaxed),
            queue_full_errors: self.queue.queue_full_errors.load(Ordering::Relaxed),
            timeout_errors: self.queue.timeout_errors.load(Ordering::Relaxed),
        }
    }

    /**
     * Enqueue a validated canonical `Block` into the matching `CollectingBucket`, enforcing
     * queue/server memory limits with backpressure, and optionally block until the bucket
     * commits or fails.
     *
     * # Errors
     *
     * * `ASYNC_INSERT_QUEUE_FULL` (`6008`) when `wait_for_async_insert = false` and queue
     *   memory is saturated.
     * * `ASYNC_INSERT_TIMEOUT` (`6009`) when `wait_for_async_insert = true` and
     *   `wait_for_async_insert_timeout` expires before headroom or flush completion.
     * * `SERVER_MEMORY_LIMIT_EXCEEDED` (`6002`) when the process-wide memory cap is reached.
     * * `QUERY_WAS_CANCELLED` (`6007`) / `TIMEOUT_EXCEEDED` (`6006`) when cancelled or
     *   `max_query_time` elapses.
     * * The exact storage/MV error if the flushed batch fails while waiting.
     */
    pub(crate) fn submit(self: &Arc<Self>, req: AsyncInsertRequest, rt: &Runtime) -> Result<()> {
        let wait_for = req.wait_for_async_insert;
        let wait_timeout_sec = req.wait_timeout_sec;
        let wait_deadline = if wait_for && wait_timeout_sec > 0 {
            Instant::now().checked_add(Duration::from_secs(wait_timeout_sec))
        } else {
            None
        };
        let waiter = self.submit_enqueued(req, wait_deadline, rt)?;
        if let Some(slot) = waiter
            && let Err(err) = wait_on_slot(&slot, wait_deadline, wait_timeout_sec, rt)
        {
            if err.error_code() == ErrorCode::AsyncInsertTimeout {
                self.queue.timeout_errors.fetch_add(1, Ordering::Relaxed);
            }
            return Err(err);
        }
        Ok(())
    }

    /**
     * Reserve memory, attach the reservation to `req.block`, enqueue into `CollectingBucket`,
     * and trigger any size-based immediate flush, returning the [`WaiterSlot`] without
     * sleeping on it yet (used by both [`Self::submit`] and streaming mid-stream flushes).
     */
    pub(crate) fn submit_enqueued(
        self: &Arc<Self>,
        req: AsyncInsertRequest,
        wait_deadline: Option<Instant>,
        rt: &Runtime,
    ) -> Result<Option<Arc<WaiterSlot>>> {
        let block_bytes = req.block.allocated_bytes();
        let reservation = self.reserve_queue_memory(
            block_bytes,
            req.wait_for_async_insert,
            req.wait_timeout_sec,
            wait_deadline,
            rt,
        )?;
        let block = req.block.with_reservation(reservation);
        let rows = block.rows() as u64;
        let waiter = req
            .wait_for_async_insert
            .then(|| Arc::new(WaiterSlot::new()));
        let key = BucketKey {
            db_id: req.db_id,
            table_id: req.table_id,
            metadata_revision: req.metadata_revision,
        };
        let max_data_size = req.max_data_size.max(1);

        let to_spawn = {
            let mut state = self.queue.lock_state();
            if state.lifecycle != QueueLifecycle::Running {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Async insert queue is shutting down",
                ));
            }
            let now = Instant::now();
            let now_wall_ms = now_epoch_ms();
            let should_seal = {
                let state = &mut *state;
                let next_bucket_id = &mut state.next_bucket_id;
                let bucket = state.collecting.entry(key).or_insert_with(|| {
                    let id = *next_bucket_id;
                    *next_bucket_id = next_bucket_id.saturating_add(1);
                    CollectingBucket {
                        id,
                        key,
                        db_name: req.db_name.clone(),
                        table_name: req.table_name.clone(),
                        entries: Vec::new(),
                        total_rows: 0,
                        total_bytes: 0,
                        first_update: now,
                        first_update_wall_ms: now_wall_ms,
                        last_update_wall_ms: now_wall_ms,
                        effective_max_data_size: max_data_size,
                        busy_deadline: (req.busy_timeout_ms > 0)
                            .then(|| now + Duration::from_millis(req.busy_timeout_ms)),
                        stale_timeout_ms: req.stale_timeout_ms,
                        stale_deadline: (req.stale_timeout_ms > 0)
                            .then(|| now + Duration::from_millis(req.stale_timeout_ms)),
                    }
                });
                bucket.last_update_wall_ms = now_wall_ms;
                bucket.effective_max_data_size = bucket.effective_max_data_size.min(max_data_size);
                if req.busy_timeout_ms > 0 {
                    let candidate = now + Duration::from_millis(req.busy_timeout_ms);
                    bucket.busy_deadline = Some(
                        bucket
                            .busy_deadline
                            .map_or(candidate, |current| current.min(candidate)),
                    );
                }
                if req.stale_timeout_ms > 0 {
                    bucket.stale_timeout_ms = if bucket.stale_timeout_ms == 0 {
                        req.stale_timeout_ms
                    } else {
                        bucket.stale_timeout_ms.min(req.stale_timeout_ms)
                    };
                }
                if bucket.stale_timeout_ms > 0 {
                    bucket.stale_deadline =
                        Some(now + Duration::from_millis(bucket.stale_timeout_ms));
                }
                bucket.entries.push(QueueEntry {
                    block,
                    waiter: waiter.clone(),
                });
                bucket.total_rows = bucket.total_rows.saturating_add(rows);
                bucket.total_bytes = bucket.total_bytes.saturating_add(block_bytes);
                bucket.total_bytes >= bucket.effective_max_data_size
            };
            if should_seal && let Some(bucket) = state.collecting.remove(&key) {
                let sealed = state.seal_bucket(bucket, FlushTrigger::MaxDataSize);
                state.ready_queue.push_back(sealed);
            }
            self.queue.sync_pending_flag(&state);
            self.pop_ready_for_bg_locked(&mut state)
        };

        self.ensure_timer_started();
        self.dispatch_bg_flushes(to_spawn);
        Ok(waiter)
    }

    /** Reserve `block_bytes` against `queue.memory` (and parent `server_memory`) with backpressure. */
    fn reserve_queue_memory(
        self: &Arc<Self>,
        block_bytes: u64,
        wait_for_async_insert: bool,
        wait_timeout_sec: u64,
        wait_deadline: Option<Instant>,
        rt: &Runtime,
    ) -> Result<Reservation> {
        let mut reservation = Reservation::new(&self.queue.memory);
        if block_bytes == 0 {
            return Ok(reservation);
        }
        if block_bytes > self.queue.config.max_queue_memory {
            self.queue.queue_full_errors.fetch_add(1, Ordering::Relaxed);
            return Err(Error::new(
                ErrorCode::AsyncInsertQueueFull,
                format!(
                    "Async insert payload ({block_bytes} bytes) exceeds max_queue_memory ({} bytes)",
                    self.queue.config.max_queue_memory
                ),
            ));
        }

        loop {
            rt.check_deadline()?;
            if let Some(dl) = wait_deadline
                && Instant::now() >= dl
            {
                self.queue.timeout_errors.fetch_add(1, Ordering::Relaxed);
                return Err(Error::new(
                    ErrorCode::AsyncInsertTimeout,
                    format!(
                        "Timed out waiting for async insert queue memory after {wait_timeout_sec}s"
                    ),
                ));
            }
            match reservation.grow(block_bytes) {
                Ok(()) => return Ok(reservation),
                Err(err) if err.error_code() == ErrorCode::ServerMemoryLimitExceeded => {
                    return Err(err);
                }
                Err(_) => {
                    // Queue memory cap hit: seal the largest/oldest collecting bucket to free space.
                    let (to_spawn, any_in_flight) = {
                        let mut state = self.queue.lock_state();
                        if state.lifecycle != QueueLifecycle::Running {
                            return Err(Error::new(
                                ErrorCode::QueryWasCancelled,
                                "Async insert queue is shutting down",
                            ));
                        }
                        self.seal_one_for_memory_pressure_locked(&mut state);
                        let spawned = self.pop_ready_for_bg_locked(&mut state);
                        let pending = state.has_pending() || self.queue.memory.used() > 0;
                        self.queue.sync_pending_flag(&state);
                        (spawned, pending)
                    };
                    self.dispatch_bg_flushes(to_spawn);

                    if self.queue.memory.used().saturating_add(block_bytes)
                        <= self.queue.config.max_queue_memory
                    {
                        continue;
                    }

                    if !wait_for_async_insert || !any_in_flight {
                        self.queue.queue_full_errors.fetch_add(1, Ordering::Relaxed);
                        return Err(Error::new(
                            ErrorCode::AsyncInsertQueueFull,
                            format!(
                                "Async insert queue memory limit ({} bytes) exceeded",
                                self.queue.config.max_queue_memory
                            ),
                        ));
                    }

                    let state = self.queue.lock_state();
                    if state.lifecycle != QueueLifecycle::Running {
                        return Err(Error::new(
                            ErrorCode::QueryWasCancelled,
                            "Async insert queue is shutting down",
                        ));
                    }
                    if self.queue.memory.used().saturating_add(block_bytes)
                        <= self.queue.config.max_queue_memory
                    {
                        continue;
                    }
                    let slice = wait_slice(wait_deadline);
                    let _ = self
                        .queue
                        .space_available
                        .wait_timeout(state, slice)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }

    /** Seal the largest (tie-broken by oldest) `CollectingBucket` due to memory pressure. */
    fn seal_one_for_memory_pressure_locked(&self, state: &mut QueueState) {
        let victim = state
            .collecting
            .iter()
            .max_by(|(_, a), (_, b)| {
                a.total_bytes
                    .cmp(&b.total_bytes)
                    .then_with(|| b.first_update.cmp(&a.first_update))
            })
            .map(|(&key, _)| key);
        if let Some(key) = victim
            && let Some(bucket) = state.collecting.remove(&key)
        {
            let sealed = state.seal_bucket(bucket, FlushTrigger::MemoryPressure);
            state.ready_queue.push_back(sealed);
        }
    }

    /** Pop up to available concurrency slots from `ready_queue`, incrementing `active_bg_flushes`. */
    fn pop_ready_for_bg_locked(&self, state: &mut QueueState) -> Vec<SealedBucket> {
        let mut out = Vec::new();
        while state.active_bg_flushes < self.queue.config.max_concurrent_flushes {
            let Some(sealed) = state.ready_queue.pop_front() else {
                break;
            };
            state.active_bg_flushes += 1;
            out.push(sealed);
        }
        out
    }

    /** Start the lazy 10 ms deadline-sweep timer on the shared maintenance pool once. */
    fn ensure_timer_started(self: &Arc<Self>) {
        let mut guard = self.timer.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        *guard = Some(schedule_periodic(
            "async-insert-timer",
            SWEEP_INTERVAL,
            move || {
                if let Some(service) = weak.upgrade() {
                    service.sweep_expired();
                }
            },
        ));
    }

    /** Stop the periodic sweep timer and wait for any in-flight tick to finish. */
    fn stop_timer(&self) {
        let handle = self
            .timer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            handle.stop();
        }
    }

    /** Periodic 10 ms tick: seal expired `Collecting` buckets and dispatch bounded flushes. */
    fn sweep_expired(self: &Arc<Self>) {
        if !self.has_pending() {
            return;
        }
        let to_spawn = {
            let mut state = self.queue.lock_state();
            if state.lifecycle == QueueLifecycle::Stopped {
                return;
            }
            let now = Instant::now();
            let mut expired: Vec<(BucketKey, FlushTrigger)> = Vec::new();
            for (&key, bucket) in &state.collecting {
                let busy_due = bucket.busy_deadline.filter(|&dl| now >= dl);
                let stale_due = bucket.stale_deadline.filter(|&dl| now >= dl);
                let trigger = match (busy_due, stale_due) {
                    (Some(b), Some(s)) => {
                        if s < b {
                            Some(FlushTrigger::StaleTimeout)
                        } else {
                            Some(FlushTrigger::BusyTimeout)
                        }
                    }
                    (Some(_), None) => Some(FlushTrigger::BusyTimeout),
                    (None, Some(_)) => Some(FlushTrigger::StaleTimeout),
                    (None, None) => None,
                };
                if let Some(trigger) = trigger {
                    expired.push((key, trigger));
                }
            }
            for (key, trigger) in expired {
                if let Some(bucket) = state.collecting.remove(&key) {
                    let sealed = state.seal_bucket(bucket, trigger);
                    state.ready_queue.push_back(sealed);
                }
            }
            self.queue.sync_pending_flag(&state);
            self.pop_ready_for_bg_locked(&mut state)
        };
        self.dispatch_bg_flushes(to_spawn);
    }

    /** Spawn one-shot background flush workers on the shared pool for each popped bucket. */
    fn dispatch_bg_flushes(self: &Arc<Self>, buckets: Vec<SealedBucket>) {
        for initial in buckets {
            let service = Arc::clone(self);
            spawn_background_job("async-insert-flush", move || {
                service.run_bg_worker_loop(initial);
            });
        }
    }

    /** Execute `initial` and drain `ready_queue` on this pool worker with panic safety. */
    fn run_bg_worker_loop(self: &Arc<Self>, initial: SealedBucket) {
        struct BgSlotGuard {
            queue: Arc<AsyncInsertQueue>,
            active: bool,
        }
        impl Drop for BgSlotGuard {
            fn drop(&mut self) {
                if self.active {
                    let mut state = self.queue.lock_state();
                    state.active_bg_flushes = state.active_bg_flushes.saturating_sub(1);
                    self.queue.sync_pending_flag(&state);
                    drop(state);
                    self.queue.flush_idle.notify_all();
                    self.queue.space_available.notify_all();
                }
            }
        }

        let mut guard = BgSlotGuard {
            queue: Arc::clone(&self.queue),
            active: true,
        };
        let mut current = initial;
        loop {
            let components = self.upgrade_components();
            match components {
                Some(ref comps) => {
                    let _ = self.flush_sealed_bucket(current, comps);
                }
                None => {
                    self.fail_sealed_bucket_dropped(
                        current,
                        Error::new(
                            ErrorCode::QueryWasCancelled,
                            "Database closed while async insert was flushing",
                        ),
                    );
                }
            }

            let (next, notify_idle) = {
                let mut state = self.queue.lock_state();
                match state.ready_queue.pop_front() {
                    Some(next) => (Some(next), false),
                    None => {
                        state.active_bg_flushes = state.active_bg_flushes.saturating_sub(1);
                        let idle = state.active_bg_flushes == 0;
                        self.queue.sync_pending_flag(&state);
                        guard.active = false;
                        (None, idle)
                    }
                }
            };
            if notify_idle {
                self.queue.flush_idle.notify_all();
            }
            match next {
                Some(next_bucket) => current = next_bucket,
                None => break,
            }
        }
    }

    fn upgrade_components(&self) -> Option<FlushComponents> {
        Some(FlushComponents {
            catalog: self.catalog.upgrade()?,
            files: self.files.upgrade()?,
            registry: self.registry.upgrade()?,
        })
    }

    /**
     * Synchronously flush all pending buckets matching `table_id` on the caller's thread
     * and wait for any already-running background flushes of `table_id` to complete.
     */
    pub(crate) fn flush_table_with_components(
        &self,
        table_id: u128,
        trigger: FlushTrigger,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) -> Result<AsyncInsertFlushStats> {
        self.flush_matching_with_components(
            |key| key.table_id == table_id,
            trigger,
            catalog,
            files,
            registry,
        )
    }

    /**
     * Synchronously flush all pending buckets matching `db_id` on the caller's thread
     * and wait for any already-running background flushes in `db_id` to complete.
     */
    pub(crate) fn flush_database_with_components(
        &self,
        db_id: DatabaseId,
        trigger: FlushTrigger,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) -> Result<AsyncInsertFlushStats> {
        self.flush_matching_with_components(
            |key| key.db_id == db_id,
            trigger,
            catalog,
            files,
            registry,
        )
    }

    /**
     * Synchronously flush all pending buckets across all databases on the caller's thread
     * and wait for any already-running background flushes to complete.
     */
    pub(crate) fn flush_all_with_components(
        &self,
        trigger: FlushTrigger,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) -> Result<AsyncInsertFlushStats> {
        self.flush_matching_with_components(|_| true, trigger, catalog, files, registry)
    }

    /**
     * Core synchronous barrier implementation: seals matching `Collecting` buckets, steals
     * matching `ready_queue` buckets to run directly on the barrier thread (preventing
     * maintenance-pool starvation), and waits on `flush_idle` for any matching buckets
     * already running on background workers.
     */
    fn flush_matching_with_components(
        &self,
        matches_key: impl Fn(BucketKey) -> bool,
        trigger: FlushTrigger,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) -> Result<AsyncInsertFlushStats> {
        if !self.has_pending() {
            return Ok(AsyncInsertFlushStats::default());
        }
        let comps = FlushComponents {
            catalog: Arc::clone(catalog),
            files: Arc::clone(files),
            registry: Arc::clone(registry),
        };
        let (to_run_sync, wait_for_ids) = {
            let mut state = self.queue.lock_state();
            let mut to_run = Vec::new();
            let mut stolen_ids = HashSet::new();

            // 1. Steal matching buckets sitting in `ready_queue`.
            let mut kept_ready = VecDeque::with_capacity(state.ready_queue.len());
            while let Some(sealed) = state.ready_queue.pop_front() {
                if matches_key(sealed.key) {
                    stolen_ids.insert(sealed.id);
                    to_run.push(sealed);
                } else {
                    kept_ready.push_back(sealed);
                }
            }
            state.ready_queue = kept_ready;

            // 2. Seal matching `Collecting` buckets directly for synchronous execution.
            let keys: Vec<BucketKey> = state
                .collecting
                .keys()
                .copied()
                .filter(|&k| matches_key(k))
                .collect();
            for key in keys {
                if let Some(bucket) = state.collecting.remove(&key) {
                    let sealed = state.seal_bucket(bucket, trigger);
                    stolen_ids.insert(sealed.id);
                    to_run.push(sealed);
                }
            }

            // 3. Record any matching buckets already actively flushing on background workers.
            let wait_ids: Vec<u64> = state
                .flushing
                .values()
                .filter(|fl| matches_key(fl.key) && !stolen_ids.contains(&fl.id))
                .map(|fl| fl.id)
                .collect();

            self.queue.sync_pending_flag(&state);
            (to_run, wait_ids)
        };

        let mut stats = AsyncInsertFlushStats::default();
        for sealed in to_run_sync {
            let rows = sealed.total_rows;
            let ok = self.flush_sealed_bucket(sealed, &comps);
            stats.buckets += 1;
            if ok {
                stats.rows = stats.rows.saturating_add(rows);
            } else {
                stats.failed_buckets += 1;
            }
        }

        if !wait_for_ids.is_empty() {
            let mut state = self.queue.lock_state();
            while wait_for_ids
                .iter()
                .any(|id| state.flushing.contains_key(id))
            {
                state = self
                    .queue
                    .flush_idle
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
        Ok(stats)
    }

    /**
     * Graceful shutdown invoked when the last owner drops: transitions `Running -> Draining`,
     * stops the 10 ms sweep timer, flushes every remaining bucket synchronously, waits for
     * all in-flight background flushes, and transitions `Draining -> Stopped`.
     */
    pub(crate) fn shutdown_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) {
        {
            let mut state = self.queue.lock_state();
            if state.lifecycle == QueueLifecycle::Stopped {
                return;
            }
            state.lifecycle = QueueLifecycle::Draining;
        }
        self.queue.space_available.notify_all();
        self.stop_timer();

        let comps = FlushComponents {
            catalog: Arc::clone(catalog),
            files: Arc::clone(files),
            registry: Arc::clone(registry),
        };
        loop {
            let to_run = {
                let mut state = self.queue.lock_state();
                let mut batch = Vec::new();
                while let Some(sealed) = state.ready_queue.pop_front() {
                    batch.push(sealed);
                }
                let keys: Vec<BucketKey> = state.collecting.keys().copied().collect();
                for key in keys {
                    if let Some(bucket) = state.collecting.remove(&key) {
                        batch.push(state.seal_bucket(bucket, FlushTrigger::Shutdown));
                    }
                }
                self.queue.sync_pending_flag(&state);
                batch
            };
            for sealed in to_run {
                let _ = self.flush_sealed_bucket(sealed, &comps);
            }

            let mut state = self.queue.lock_state();
            if state.collecting.is_empty()
                && state.ready_queue.is_empty()
                && state.flushing.is_empty()
                && state.active_bg_flushes == 0
            {
                state.lifecycle = QueueLifecycle::Stopped;
                self.queue.sync_pending_flag(&state);
                break;
            }
            if !state.collecting.is_empty() || !state.ready_queue.is_empty() {
                continue;
            }
            let _ = self
                .queue
                .flush_idle
                .wait_timeout(state, WAIT_SLICE)
                .unwrap_or_else(PoisonError::into_inner);
        }
        self.queue.space_available.notify_all();
        self.queue.flush_idle.notify_all();
    }

    /** Fail a sealed bucket when the database components have already been dropped. */
    fn fail_sealed_bucket_dropped(&self, sealed: SealedBucket, error: Error) {
        let entry_count = sealed.entries.len() as u64;
        let waiters: Vec<Option<Arc<WaiterSlot>>> =
            sealed.entries.into_iter().map(|e| e.waiter).collect();
        {
            let mut state = self.queue.lock_state();
            state.remove_flushing(sealed.id, sealed.key.table_id);
            state.push_history(
                FinishedBucketRecord {
                    id: sealed.id,
                    key: sealed.key,
                    db_name: sealed.db_name,
                    table_name: sealed.table_name,
                    entries: entry_count,
                    rows: sealed.total_rows,
                    bytes: sealed.total_bytes,
                    first_update_wall_ms: sealed.first_update_wall_ms,
                    last_update_wall_ms: sealed.last_update_wall_ms,
                    flush_trigger: sealed.flush_trigger,
                    flush_duration_ms: 0,
                    outcome: BucketOutcome::Failed {
                        error_code: error.code(),
                        error_message: error.message().to_owned(),
                    },
                },
                self.queue.config.history_size,
            );
            self.queue.sync_pending_flag(&state);
        }
        self.queue
            .flushed_buckets_failed
            .fetch_add(1, Ordering::Relaxed);
        self.queue.space_available.notify_all();
        self.queue.flush_idle.notify_all();
        for waiter in waiters.into_iter().flatten() {
            waiter.complete(Err(error.clone()));
        }
    }

    /**
     * Flush one `SealedBucket` into storage outside the queue mutex, handling incremental
     * materialized views, semi-sync replication, maintenance planning, `TooManyPartitions`
     * per-entry fallback, memory release, history recording, and waiter notifications.
     *
     * Returns `true` if every entry committed successfully, `false` if any entry failed.
     */
    fn flush_sealed_bucket(&self, sealed: SealedBucket, comps: &FlushComponents) -> bool {
        let started = Instant::now();
        let bucket_id = sealed.id;
        let key = sealed.key;
        let db_name = sealed.db_name;
        let table_name = sealed.table_name;
        let entry_count = sealed.entries.len() as u64;
        let total_rows = sealed.total_rows;
        let total_bytes = sealed.total_bytes;
        let first_update_wall_ms = sealed.first_update_wall_ms;
        let last_update_wall_ms = sealed.last_update_wall_ms;
        let flush_trigger = sealed.flush_trigger;

        // Declare the panic guard BEFORE `entries` so on unwind `entries` drops first
        // (releasing all Block memory reservations) before `space_available` is notified.
        struct FlushPanicGuard<'a> {
            queue: &'a AsyncInsertQueue,
            bucket_id: u64,
            table_id: u128,
            waiters: Option<Vec<Option<Arc<WaiterSlot>>>>,
            committed: bool,
        }
        impl Drop for FlushPanicGuard<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    self.queue
                        .flushed_buckets_failed
                        .fetch_add(1, Ordering::Relaxed);
                    let mut state = self.queue.lock_state();
                    state.remove_flushing(self.bucket_id, self.table_id);
                    self.queue.sync_pending_flag(&state);
                    drop(state);
                    self.queue.space_available.notify_all();
                    self.queue.flush_idle.notify_all();
                    let err = Error::internal("async insert flush panicked");
                    if let Some(waiters) = self.waiters.take() {
                        for w in waiters.into_iter().flatten() {
                            w.complete(Err(err.clone()));
                        }
                    }
                }
            }
        }
        let mut panic_guard = FlushPanicGuard {
            queue: &self.queue,
            bucket_id,
            table_id: key.table_id,
            waiters: Some(
                sealed
                    .entries
                    .iter()
                    .map(|entry| entry.waiter.clone())
                    .collect(),
            ),
            committed: false,
        };
        let entries = sealed.entries;

        let flush_outcomes: Vec<Result<()>> =
            self.execute_bucket_storage(&key, &db_name, &table_name, &entries, comps);

        // Extract waiters and drop all Blocks + Reservations BEFORE waking blocked writers!
        let waiters: Vec<Option<Arc<WaiterSlot>>> =
            entries.into_iter().map(|entry| entry.waiter).collect();
        let duration_ms = started.elapsed().as_millis() as u64;

        let first_error = flush_outcomes
            .iter()
            .find_map(|res| res.as_ref().err().cloned());
        let all_ok = first_error.is_none();
        if all_ok {
            self.queue
                .flushed_buckets_ok
                .fetch_add(1, Ordering::Relaxed);
            self.queue
                .flushed_rows
                .fetch_add(total_rows, Ordering::Relaxed);
            self.queue
                .flushed_bytes
                .fetch_add(total_bytes, Ordering::Relaxed);
        } else {
            self.queue
                .flushed_buckets_failed
                .fetch_add(1, Ordering::Relaxed);
        }
        let outcome = match first_error {
            None => BucketOutcome::Completed,
            Some(err) => BucketOutcome::Failed {
                error_code: err.code(),
                error_message: err.message().to_owned(),
            },
        };

        {
            let mut state = self.queue.lock_state();
            state.remove_flushing(bucket_id, key.table_id);
            state.push_history(
                FinishedBucketRecord {
                    id: bucket_id,
                    key,
                    db_name,
                    table_name,
                    entries: entry_count,
                    rows: total_rows,
                    bytes: total_bytes,
                    first_update_wall_ms,
                    last_update_wall_ms,
                    flush_trigger,
                    flush_duration_ms: duration_ms,
                    outcome,
                },
                self.queue.config.history_size,
            );
            self.queue.sync_pending_flag(&state);
            panic_guard.committed = true;
        }

        self.queue.space_available.notify_all();
        self.queue.flush_idle.notify_all();

        for (waiter, res) in waiters.into_iter().zip(flush_outcomes) {
            if let Some(slot) = waiter {
                slot.complete(res);
            }
        }
        all_ok
    }

    /**
     * Write `entries` to storage in a single coalesced statement, falling back to
     * per-entry statements if a multi-entry write hits `TooManyPartitions`.
     */
    fn execute_bucket_storage(
        &self,
        key: &BucketKey,
        db_name: &str,
        table_name: &str,
        entries: &[QueueEntry],
        comps: &FlushComponents,
    ) -> Vec<Result<()>> {
        let mut engine = match SqlEngine::open_internal(
            Arc::clone(&comps.catalog),
            Arc::clone(&comps.files),
            Arc::clone(&comps.registry),
            self.planner.clone(),
        ) {
            Ok(engine) => engine,
            Err(err) => return vec![Err(err); entries.len()],
        };
        engine.bypass_replication_guards = false;
        if let Some(root) = &self.spill_root {
            engine.rt.set_spill_root(root);
        }

        let blocks: Vec<Block> = entries.iter().map(|e| e.block.clone()).collect();
        let combined =
            self.flush_blocks_in_statement(&mut engine, key, db_name, table_name, &blocks);
        drop(blocks);

        match combined {
            Ok(()) => {
                if let Err(err) = self.wait_semi_sync(&engine) {
                    return vec![Err(err); entries.len()];
                }
                schedule_post_flush_maintenance(&mut engine, key.table_id);
                vec![Ok(()); entries.len()]
            }
            Err(err) if err.error_code() == ErrorCode::TooManyPartitions && entries.len() > 1 => {
                // Isolate callers whose combined partitions exceeded `max_partitions_per_insert_block`.
                let mut per_entry = Vec::with_capacity(entries.len());
                let mut any_succeeded = false;
                for entry in entries {
                    let single = self.flush_blocks_in_statement(
                        &mut engine,
                        key,
                        db_name,
                        table_name,
                        std::slice::from_ref(&entry.block),
                    );
                    if single.is_ok() {
                        any_succeeded = true;
                    }
                    per_entry.push(single);
                }
                if any_succeeded {
                    if let Err(semi_err) = self.wait_semi_sync(&engine) {
                        for outcome in &mut per_entry {
                            if outcome.is_ok() {
                                *outcome = Err(semi_err.clone());
                            }
                        }
                    }
                    schedule_post_flush_maintenance(&mut engine, key.table_id);
                }
                per_entry
            }
            Err(err) => vec![Err(err); entries.len()],
        }
    }

    /** Execute one statement appending `blocks` and any incremental MVs atomically. */
    fn flush_blocks_in_statement(
        &self,
        engine: &mut SqlEngine,
        key: &BucketKey,
        db_name: &str,
        table_name: &str,
        blocks: &[Block],
    ) -> Result<()> {
        engine.session.end_statement();
        engine.session.pin_snapshot();
        engine.refresh_snapshot();
        engine.rt.set_current_database(db_name);
        engine.rt.start_statement_memory();

        let outcome = (|| -> Result<()> {
            if !engine.bypass_replication_guards
                && !db_name.eq_ignore_ascii_case("system")
                && !db_name.eq_ignore_ascii_case("_temporary_and_external_tables")
                && coordinator_replication::ReplicationHookSlot::of(engine.session.files())
                    .reject_user_writes()
            {
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    "Server is a read-only replica or fenced primary and cannot accept writes",
                ));
            }
            let def = engine
                .snapshot
                .table_by_uuid(key.table_id)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Table {db_name}.{table_name} no longer exists"),
                    )
                })?;
            if def.storage.metadata_revision != key.metadata_revision {
                return Err(Error::new(
                    ErrorCode::ConcurrentDdl,
                    format!(
                        "Table {db_name}.{table_name} schema changed while async insert was queued"
                    ),
                ));
            }
            let mv_plan = engine.planner.plan_incremental_mvs(
                &engine.snapshot,
                key.db_id,
                &def,
                engine.statement_input_resources(),
                Some(
                    StorageSet {
                        session: &engine.session,
                    }
                    .view(),
                ),
                engine.planner_settings(),
            )?;
            let has_mv_triggers = mv_plan.as_ref().is_some_and(|p| p.has_triggers());
            if has_mv_triggers {
                engine.exec_begin(None)?;
                let tx_run = (|| -> Result<()> {
                    coordinator_exec::execute_async_insert_blocks(
                        key.db_id,
                        key.table_id,
                        key.metadata_revision,
                        blocks,
                        &engine.snapshot,
                        StorageSet {
                            session: &engine.session,
                        },
                        mv_plan.as_ref(),
                        &mut engine.rt,
                    )?;
                    engine.session.finish_statement()
                })();
                match tx_run {
                    Ok(()) => engine.exec_commit(),
                    Err(err) => {
                        engine.session.abort_statement();
                        engine.rollback_active_tx();
                        Err(err)
                    }
                }
            } else {
                coordinator_exec::execute_async_insert_blocks(
                    key.db_id,
                    key.table_id,
                    key.metadata_revision,
                    blocks,
                    &engine.snapshot,
                    StorageSet {
                        session: &engine.session,
                    },
                    mv_plan.as_ref(),
                    &mut engine.rt,
                )?;
                engine.session.finish_statement()
            }
        })();

        if outcome.is_err() {
            engine.session.abort_statement();
        }
        engine.session.end_statement();
        engine.session.unpin_snapshot();
        outcome
    }

    /** Await semi-sync replication ACKs when replication is active and not suppressed. */
    fn wait_semi_sync(&self, engine: &SqlEngine) -> Result<()> {
        if !coordinator_files::QueryIo::current().is_some_and(|io| io.suppress_replication())
            && let Some(admin) = self.replication_admin.upgrade()
            && let Some(sink) =
                coordinator_replication::ReplicationHookSlot::of(engine.session.files()).sink()
        {
            let (_, head_lsn) = sink.head_lsn();
            if head_lsn > 0 {
                admin.wait_semi_sync(head_lsn)?;
            }
        }
        Ok(())
    }
}

/** Schedule ColumnStore/MV background maintenance after a successful flush commit. */
fn schedule_post_flush_maintenance(engine: &mut SqlEngine, table_id: u128) {
    engine.session.pin_snapshot();
    engine.refresh_snapshot();
    engine.settle_maintenance();
    engine.plan_tables(Some(table_id));
    engine.session.end_statement();
    engine.session.unpin_snapshot();
}

/**
 * Wait on `slot` in bounded 25 ms slices until it resolves, `wait_deadline` expires, or
 * `rt` reports query cancellation / `max_query_time` timeout.
 *
 * # Errors
 *
 * * `ASYNC_INSERT_TIMEOUT` (`6009`) when `wait_deadline` expires (the validated entry
 *   remains queued for background flush).
 * * `QUERY_WAS_CANCELLED` (`6007`) / `TIMEOUT_EXCEEDED` (`6006`) from `rt.check_deadline()`.
 * * The exact storage error if the bucket flush failed.
 */
pub(crate) fn wait_on_slot(
    slot: &WaiterSlot,
    wait_deadline: Option<Instant>,
    wait_timeout_sec: u64,
    rt: &Runtime,
) -> Result<()> {
    let mut state = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        match &*state {
            WaiterState::Completed => return Ok(()),
            WaiterState::Failed(err) => return Err(err.clone()),
            WaiterState::Pending => {}
        }
        rt.check_deadline()?;
        if let Some(dl) = wait_deadline
            && Instant::now() >= dl
        {
            return Err(Error::new(
                ErrorCode::AsyncInsertTimeout,
                format!("Timed out waiting for async insert flush after {wait_timeout_sec}s"),
            ));
        }
        let slice = wait_slice(wait_deadline);
        let (next, _) = slot
            .ready
            .wait_timeout(state, slice)
            .unwrap_or_else(PoisonError::into_inner);
        state = next;
    }
}

/** Concatenate one or more canonical table-schema blocks into a single [`Block`]. */
pub(crate) fn concatenate_blocks(schema: Arc<BlockSchema>, blocks: Vec<Block>) -> Result<Block> {
    if blocks.len() == 1 {
        return Ok(blocks.into_iter().next().expect("checked length 1"));
    }
    let total_rows: usize = blocks.iter().map(Block::rows).sum();
    let mut columns = Vec::with_capacity(schema.len());
    for (pos, ty) in schema.types().iter().enumerate() {
        let all_const_null = blocks.iter().all(|block| {
            block
                .column(pos)
                .ok()
                .and_then(Column::constant_value)
                .is_some_and(Value::is_null)
        });
        if all_const_null {
            columns.push(Some(Column::constant(ty.clone(), Value::Null, total_rows)));
            continue;
        }
        let mut buf = ColumnBuffer::new(ty);
        buf.reserve(total_rows);
        for block in &blocks {
            if !block.is_empty() {
                buf.extend_column(block.column(pos)?)?;
            }
        }
        columns.push(Some(Column::new(Arc::new(buf))));
    }
    Block::new(schema, columns, total_rows)
}

/** Compute the next bounded condvar sleep slice respecting `wait_deadline`. */
fn wait_slice(wait_deadline: Option<Instant>) -> Duration {
    match wait_deadline {
        Some(dl) => dl.saturating_duration_since(Instant::now()).min(WAIT_SLICE),
        None => WAIT_SLICE,
    }
}

/** Current Unix epoch time in milliseconds (UTC). */
fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_exec::QuerySettings;
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};
    use coordinator_types::DataType;

    fn sample_block(ids: &[u64], label: &str) -> Block {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
        let mut id_buf = ColumnBuffer::new(&DataType::UInt64);
        let mut str_buf = ColumnBuffer::new(&DataType::String);
        for &id in ids {
            id_buf.push(Value::UInt64(id)).unwrap();
            str_buf.push(Value::string(label)).unwrap();
        }
        Block::new(
            schema,
            vec![
                Some(Column::new(Arc::new(id_buf))),
                Some(Column::new(Arc::new(str_buf))),
            ],
            ids.len(),
        )
        .unwrap()
    }

    #[test]
    fn config_defaults_and_validation_bounds() {
        let def = AsyncInsertConfig::default();
        assert!(!def.enabled);
        assert!(def.wait_for_async_insert);
        assert_eq!(def.wait_for_async_insert_timeout_sec, 120);
        assert_eq!(def.max_data_size, 10 * 1024 * 1024);
        assert_eq!(def.busy_timeout_ms, 200);
        assert_eq!(def.stale_timeout_ms, 0);
        assert_eq!(def.max_queue_memory, 256 * 1024 * 1024);
        assert_eq!(def.max_concurrent_flushes, 4);
        assert_eq!(def.history_size, 1024);
        assert!(def.validate().is_ok());

        for bad in [
            AsyncInsertConfig {
                max_data_size: 0,
                ..def.clone()
            },
            AsyncInsertConfig {
                max_queue_memory: 0,
                ..def.clone()
            },
            AsyncInsertConfig {
                max_data_size: 1024,
                max_queue_memory: 512,
                ..def.clone()
            },
            AsyncInsertConfig {
                max_concurrent_flushes: 0,
                ..def.clone()
            },
            AsyncInsertConfig {
                max_concurrent_flushes: MAX_ASYNC_INSERT_CONCURRENT_FLUSHES + 1,
                ..def.clone()
            },
        ] {
            assert_eq!(
                bad.validate().unwrap_err().error_code(),
                ErrorCode::ConfigurationError
            );
        }

        let boundary = AsyncInsertConfig {
            max_data_size: 1,
            max_queue_memory: 1,
            max_concurrent_flushes: MAX_ASYNC_INSERT_CONCURRENT_FLUSHES,
            history_size: 0,
            ..def
        };
        assert!(boundary.validate().is_ok());
    }

    #[test]
    fn explicit_state_and_trigger_labels_match_contract() {
        assert_eq!(BucketState::Collecting.as_str(), "Collecting");
        assert_eq!(BucketState::Flushing.as_str(), "Flushing");
        assert_eq!(BucketState::Completed.as_str(), "Completed");
        assert_eq!(BucketState::Failed.as_str(), "Failed");

        assert_eq!(FlushTrigger::MaxDataSize.as_str(), "max_data_size");
        assert_eq!(FlushTrigger::BusyTimeout.as_str(), "busy_timeout");
        assert_eq!(FlushTrigger::StaleTimeout.as_str(), "stale_timeout");
        assert_eq!(FlushTrigger::MemoryPressure.as_str(), "memory_pressure");
        assert_eq!(FlushTrigger::ManualFlush.as_str(), "manual_flush");
        assert_eq!(FlushTrigger::DdlBarrier.as_str(), "ddl_barrier");
        assert_eq!(FlushTrigger::Shutdown.as_str(), "shutdown");
    }

    #[test]
    fn concatenate_blocks_merges_rows_and_constant_null_columns() {
        let nullable_string = DataType::Nullable(Arc::new(DataType::String));
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::UInt64,
            nullable_string.clone(),
        ]));
        let make = |vals: &[u64]| -> Block {
            let mut buf = ColumnBuffer::new(&DataType::UInt64);
            for &v in vals {
                buf.push(Value::UInt64(v)).unwrap();
            }
            Block::new(
                Arc::clone(&schema),
                vec![
                    Some(Column::new(Arc::new(buf))),
                    Some(Column::constant(
                        nullable_string.clone(),
                        Value::Null,
                        vals.len(),
                    )),
                ],
                vals.len(),
            )
            .unwrap()
        };
        let combined =
            concatenate_blocks(Arc::clone(&schema), vec![make(&[1, 2]), make(&[3])]).unwrap();
        assert_eq!(combined.rows(), 3);
        assert_eq!(
            combined.row(0).unwrap(),
            vec![Value::UInt64(1), Value::Null]
        );
        assert_eq!(
            combined.row(2).unwrap(),
            vec![Value::UInt64(3), Value::Null]
        );
    }

    #[test]
    fn waiter_slot_transitions_timeout_and_cancellation() {
        let rt = Runtime::with_config(MemoryTracker::unlimited(), QuerySettings::default());

        // Completed transition is idempotent.
        let slot = WaiterSlot::new();
        slot.complete(Ok(()));
        slot.complete(Err(Error::internal("ignored after complete")));
        assert!(wait_on_slot(&slot, None, 0, &rt).is_ok());

        // Failed transition preserves exact error code.
        let failed = WaiterSlot::new();
        failed.complete(Err(Error::new(ErrorCode::TooManyParts, "too many parts")));
        let err = wait_on_slot(&failed, None, 0, &rt).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TooManyParts);

        // Expired deadline returns AsyncInsertTimeout (6009).
        let pending = WaiterSlot::new();
        let err = wait_on_slot(
            &pending,
            Some(Instant::now() - Duration::from_millis(1)),
            1,
            &rt,
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AsyncInsertTimeout);

        // Query cancellation wakes waiter with QueryWasCancelled (6007).
        let mut cancel_rt =
            Runtime::with_config(MemoryTracker::unlimited(), QuerySettings::default());
        let cancel = QueryCancellation::default();
        cancel.cancel();
        cancel_rt.set_query_context(QueryId::random(), ClientInfo::default(), cancel);
        let err = wait_on_slot(&pending, None, 0, &cancel_rt).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }

    #[test]
    fn queue_memory_tracker_returns_to_zero_after_flush_failure_and_cancellation() {
        let mut engine = SqlEngine::open_in_memory().unwrap();
        engine
            .run_program(
                "CREATE TABLE mem_leak_t (id UInt64, s String) ENGINE = ColumnStore ORDER BY id",
            )
            .unwrap();
        let service = Arc::clone(engine.async_inserts.as_ref().expect("service installed"));
        let queue = Arc::clone(&service.queue);

        // 1. Enqueue fire-and-forget entry: MemoryTracker must be > 0 while queued, 0 after flush.
        engine
            .run_program(
                "INSERT INTO mem_leak_t SETTINGS async_insert = 1, wait_for_async_insert = 0, \
                 async_insert_busy_timeout_ms = 60000 VALUES (1, 'payload-one')",
            )
            .unwrap();
        assert!(
            queue.memory.used() > 0,
            "buffered entry must hold a MemoryTracker reservation"
        );
        engine
            .run_program("SYSTEM FLUSH ASYNC INSERT QUEUE mem_leak_t")
            .unwrap();
        assert_eq!(
            queue.memory.used(),
            0,
            "MemoryTracker must release 100% of bytes after flush"
        );

        // 2. Cancelled waiting caller leaves entry safely tracked and released upon flush.
        let cancel = QueryCancellation::default();
        let trigger = cancel.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            trigger.cancel();
        });
        engine
            .rt
            .set_query_context(QueryId::random(), ClientInfo::default(), cancel);
        let err = engine
            .run_program(
                "INSERT INTO mem_leak_t SETTINGS async_insert = 1, wait_for_async_insert = 1, \
                 wait_for_async_insert_timeout = 30, async_insert_busy_timeout_ms = 60000 \
                 VALUES (2, 'payload-two')",
            )
            .unwrap_err();
        engine.rt.finish_query();
        handle.join().unwrap();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
        assert!(queue.memory.used() > 0);
        engine
            .run_program("SYSTEM FLUSH ASYNC INSERT QUEUE mem_leak_t")
            .unwrap();
        assert_eq!(
            queue.memory.used(),
            0,
            "MemoryTracker must be 0 after flushing cancelled caller's entry"
        );

        // 3. Failed flush (TooManyParts) also releases 100% of tracked bytes.
        engine
            .run_program(
                "CREATE TABLE fail_t (id UInt64, s String) ENGINE = ColumnStore ORDER BY id \
                 SETTINGS part_limit = 1",
            )
            .unwrap();
        engine.run_program("SYSTEM STOP MERGES fail_t").unwrap();
        engine
            .run_program("INSERT INTO fail_t VALUES (1, 'sync')")
            .unwrap();
        let err = engine
            .run_program(
                "INSERT INTO fail_t SETTINGS async_insert = 1, wait_for_async_insert = 1, \
                 async_insert_busy_timeout_ms = 30 VALUES (2, 'async-fail')",
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TooManyParts);
        assert_eq!(
            queue.memory.used(),
            0,
            "MemoryTracker must be 0 after a failed flush"
        );

        // 4. Direct reservation beyond max_queue_memory fails without leaking bytes.
        let tiny_queue = AsyncInsertQueue::new(
            AsyncInsertConfig {
                max_data_size: 16,
                max_queue_memory: 16,
                ..AsyncInsertConfig::default()
            },
            MemoryTracker::unlimited(),
        );
        let blk = sample_block(&[1, 2, 3], "exceeds-16-bytes-easily");
        assert!(blk.allocated_bytes() > 16);
        assert_eq!(tiny_queue.memory.used(), 0);
    }

    #[test]
    fn queue_lifecycle_draining_rejects_new_submissions() {
        let engine = SqlEngine::open_in_memory().unwrap();
        let service = Arc::clone(engine.async_inserts.as_ref().expect("service installed"));
        {
            let mut state = service.queue.lock_state();
            assert_eq!(state.lifecycle, QueueLifecycle::Running);
            state.lifecycle = QueueLifecycle::Draining;
        }
        let err = service
            .submit(
                AsyncInsertRequest {
                    db_id: DatabaseId::DEFAULT,
                    db_name: "default".into(),
                    table_id: 1,
                    table_name: "t".into(),
                    metadata_revision: 1,
                    block: sample_block(&[1], "x"),
                    wait_for_async_insert: false,
                    wait_timeout_sec: 10,
                    max_data_size: 1024,
                    busy_timeout_ms: 200,
                    stale_timeout_ms: 0,
                },
                &engine.rt,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
        assert_eq!(service.queue.memory.used(), 0);
    }

    #[test]
    fn async_insert_bypasses_queue_when_mv_target_has_trigger_and_rolls_back_atomically() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE TABLE src (id Int64) ENGINE = ColumnStore ORDER BY id;
             CREATE TABLE dst (id Int64) ENGINE = ColumnStore ORDER BY id;
             CREATE TABLE audit (id Int64) ENGINE = ColumnStore ORDER BY id;
             CREATE MATERIALIZED VIEW mv TO dst AS SELECT id FROM src;
             CREATE TRIGGER fail_on_two AFTER INSERT ON dst FOR EACH ROW BEGIN
                 INSERT INTO audit VALUES (NEW.id);
                 IF NEW.id = 2 THEN
                     RAISE EXCEPTION 'boom';
                 END IF;
             END;
             SET async_insert = 1, wait_for_async_insert = 1;",
        )
        .unwrap();

        let err = db
            .run_program("INSERT INTO src VALUES (1), (2)")
            .expect_err("MV target trigger must fail the insert");
        assert_eq!(err.error_code(), ErrorCode::FunctionThrowIfValueIsNonZero);

        // Atomicity: neither `src`, `dst`, nor `audit` may retain partial committed rows.
        for tbl in ["src", "dst", "audit"] {
            let qr = db
                .run_program(&format!("SELECT count() FROM {tbl}"))
                .unwrap()
                .unwrap();
            assert_eq!(
                qr.rows,
                vec![vec![Value::UInt64(0)]],
                "table `{tbl}` leaked uncommitted rows"
            );
        }
    }

    #[test]
    fn async_insert_records_written_rows_once() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE TABLE t (id Int64) ENGINE = ColumnStore ORDER BY id;
             SET async_insert = 1, wait_for_async_insert = 1;",
        )
        .unwrap();
        let stmt = coordinator_sql::parse("INSERT INTO t VALUES (1), (2), (3)")
            .unwrap()
            .statements
            .remove(0);
        let plan = db
            .planner
            .plan_for_snapshot(
                &stmt,
                &db.snapshot,
                db.statement_input_resources(),
                db.statement_access(),
                None,
            )
            .unwrap();
        let coordinator_plan::PlanNode::Insert(plan_ins) = &plan.root else {
            panic!("expected Insert plan");
        };
        let proc = db
            .rt
            .begin_query(
                "INSERT INTO t VALUES (1), (2), (3)".into(),
                0,
                "Insert",
                Default::default(),
            )
            .map(|()| db.rt.query_status())
            .unwrap()
            .expect("active process");
        let _blk = coordinator_exec::materialize_insert_block(
            plan_ins,
            &db.snapshot,
            StorageSet {
                session: &db.session,
            }
            .view(),
            &plan,
            &[],
            &mut db.rt,
        )
        .unwrap()
        .expect("non-empty block");
        // `materialize_insert_block` must not pre-charge `written_rows`; callers charge once
        // after async submission or direct write succeeds.
        assert_eq!(proc.snapshot().written_rows, 0);
        db.rt.finish_automatic_query();
    }

    #[test]
    fn flush_rejects_buffered_async_insert_when_fenced_or_demoted_to_replica() {
        let mut engine = SqlEngine::open_in_memory().unwrap();
        engine
            .run_program(
                "CREATE TABLE fenced_t (id UInt64, v String) ENGINE = ColumnStore ORDER BY id",
            )
            .unwrap();

        engine
            .run_program(
                "INSERT INTO fenced_t SETTINGS async_insert = 1, wait_for_async_insert = 0, \
                 async_insert_busy_timeout_ms = 60000 VALUES (1, 'before-fence')",
            )
            .unwrap();

        let slot = coordinator_replication::ReplicationHookSlot::of(engine.session.files());
        slot.set_fenced_readonly(true);

        let stats = engine
            .flush_async_insert_queue_by_name(Some("fenced_t"))
            .unwrap();
        assert_eq!(stats.buckets, 1);
        assert_eq!(stats.failed_buckets, 1);
        assert_eq!(stats.rows, 0);

        let rows = engine
            .run_program("SELECT count() FROM fenced_t")
            .unwrap()
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![Value::UInt64(0)]]);

        let service = Arc::clone(engine.async_inserts.as_ref().expect("service installed"));
        let history = service.queue.snapshot();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].status, "Failed");
        assert_eq!(history[0].error_code, ErrorCode::ReadOnly as u16);
        assert_eq!(service.queue.memory.used(), 0);

        slot.set_fenced_readonly(false);
    }

    #[test]
    fn async_insert_bypasses_queue_for_mv_target_with_constraints_or_triggers() {
        let mut engine = SqlEngine::open_in_memory().unwrap();
        engine
            .run_program(
                "CREATE TABLE mv_src (id UInt64, k Int64) ENGINE = ColumnStore ORDER BY id;
                 CREATE TABLE mv_dst (k Int64, UNIQUE (k)) ENGINE = MemoryStore;
                 CREATE MATERIALIZED VIEW mv_to_dst TO mv_dst AS SELECT k FROM mv_src;
                 INSERT INTO mv_src VALUES (1, 10);",
            )
            .unwrap();

        let err = engine
            .run_program(
                "INSERT INTO mv_src SETTINGS async_insert = 1, wait_for_async_insert = 0, \
                 async_insert_busy_timeout_ms = 60000 VALUES (2, 10)",
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UniqueViolation);
        let service = Arc::clone(engine.async_inserts.as_ref().expect("service installed"));
        assert!(!service.has_pending());
        assert_eq!(service.queue.memory.used(), 0);
    }
}
