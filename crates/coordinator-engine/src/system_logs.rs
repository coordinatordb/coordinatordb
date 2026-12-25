/*!
 * Persistent system log tables backed by real `MergeColumns` tables in the `system`
 * database with automatic `TTL` retention and buffered periodic flushing on the shared
 * background scheduler ([`crate::scheduler`]).
 *
 * Manages:
 *
 * - `system.client_history`: interactive command history buffered in [`ClientHistoryBuffer`]
 *   (`ORDER BY (user_name, entry_id)`, `TTL recorded_at + INTERVAL N DAY DELETE`).
 * - `system.query_log`: completed query telemetry buffered in [`QueryLogBuffer`]
 *   (`ORDER BY (finished_at, query_id)`, `TTL finished_at + INTERVAL N DAY DELETE`).
 *
 * Both buffers live in `FileStore::caches()` and hold no `FileStore` or `AtomicCatalog`
 * references, so [`SystemLogService`] (holding only `Weak` database handles and an explicit
 * owner count) cannot form an `Arc` cycle. Flushing runs through [`SqlEngine::open_internal`]
 * (`system_logs: None`), structurally preventing recursive query logging.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use coordinator_catalog::{AtomicCatalog, Catalog};
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_sql::quote_string;
use coordinator_storage::EngineRegistry;
use coordinator_system::interface_name;
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, Row, Value};

use crate::Engine;
use crate::engine::SqlEngine;
use crate::scheduler::{ScheduledHandle, schedule_periodic};

/** Name of the persistent client history table inside the `system` database. */
pub const CLIENT_HISTORY_TABLE: &str = "client_history";

/** Name of the persistent query log table inside the `system` database. */
pub const QUERY_LOG_TABLE: &str = "query_log";

/** Default maximum history entries recalled per user on interactive client startup. */
pub const DEFAULT_MAX_CLIENT_HISTORY_ENTRIES: usize = 10_000;

/** Default periodic background flush interval in milliseconds (7.5 seconds). */
pub const DEFAULT_CLIENT_HISTORY_FLUSH_INTERVAL_MS: u64 = 7_500;

/** Default batch threshold that triggers an early background flush for `client_history`. */
pub const DEFAULT_CLIENT_HISTORY_FLUSH_BATCH_SIZE: usize = 256;

/** Hard floor on the in-memory `system.client_history` buffer cap so repeated flush errors cannot OOM. */
const DEFAULT_CLIENT_HISTORY_MAX_BUFFER_ROWS: usize = 16_384;

/** Default `MergeColumns` TTL retention window for `system.client_history` in days (6 months). */
pub const DEFAULT_CLIENT_HISTORY_TTL_DAYS: u32 = 180;

/** Minimum allowed background flush interval in milliseconds for `client_history`. */
pub const MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS: u64 = 100;

/** Default periodic background flush interval in milliseconds for `system.query_log`. */
pub const DEFAULT_QUERY_LOG_FLUSH_INTERVAL_MS: u64 = 7_500;

/** Minimum allowed background flush interval in milliseconds for `system.query_log`. */
pub const MIN_QUERY_LOG_FLUSH_INTERVAL_MS: u64 = 100;

/** Default batch threshold that triggers an early background flush for `system.query_log`. */
pub const DEFAULT_QUERY_LOG_FLUSH_BATCH_SIZE: usize = 1_024;

/** Default hard RAM cap on buffered `system.query_log` rows before incoming entries are dropped. */
pub const DEFAULT_QUERY_LOG_MAX_BUFFER_ROWS: usize = 16_384;

/** Default `MergeColumns` TTL retention window for `system.query_log` in days. */
pub const DEFAULT_QUERY_LOG_TTL_DAYS: u32 = 14;

/** Default minimum execution duration in milliseconds for recording successful queries. */
pub const DEFAULT_QUERY_LOG_MIN_DURATION_MS: u64 = 0;

/** Default maximum UTF-8 byte length stored in `system.query_log.query_text` (`0` = unlimited). */
pub const DEFAULT_QUERY_LOG_MAX_QUERY_TEXT_BYTES: usize = 65_536;

/**
 * Configuration for the persistent `system.client_history` `MergeColumns` log table.
 *
 * # Examples
 *
 * ```
 * use coordinator_engine::ClientHistoryConfig;
 *
 * let config = ClientHistoryConfig::default();
 * assert!(config.enabled);
 * assert_eq!(config.ttl_days, 180);
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientHistoryConfig {
    /** Enable persistent recording into `system.client_history`. */
    pub enabled: bool,
    /** Background flush interval in milliseconds (at least 100 ms). */
    pub flush_interval_ms: u64,
    /** Trigger an early background flush once this many entries are buffered. */
    pub flush_batch_size: usize,
    /** `MergeColumns` TTL retention window in days (`0` disables automatic TTL deletion). */
    pub ttl_days: u32,
    /** Maximum number of entries recalled per user when a client connects. */
    pub max_entries_per_user: usize,
}

impl Default for ClientHistoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            flush_interval_ms: DEFAULT_CLIENT_HISTORY_FLUSH_INTERVAL_MS,
            flush_batch_size: DEFAULT_CLIENT_HISTORY_FLUSH_BATCH_SIZE,
            ttl_days: DEFAULT_CLIENT_HISTORY_TTL_DAYS,
            max_entries_per_user: DEFAULT_MAX_CLIENT_HISTORY_ENTRIES,
        }
    }
}

impl ClientHistoryConfig {
    /**
     * Validate bounds on flush interval, batch size, and per-user recall limit.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if any field violates its minimum bound.
     */
    pub fn validate(&self) -> Result<()> {
        if self.flush_interval_ms < MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "client_history flush_interval_ms must be at least {MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS}, not {}",
                    self.flush_interval_ms
                ),
            ));
        }
        if self.flush_batch_size == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "client_history flush_batch_size must be positive",
            ));
        }
        if self.max_entries_per_user == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "client_history max_entries_per_user must be positive",
            ));
        }
        Ok(())
    }
}

/**
 * Configuration for the persistent `system.query_log` `MergeColumns` log table.
 *
 * # Examples
 *
 * ```
 * use coordinator_engine::QueryLogConfig;
 *
 * let config = QueryLogConfig::default();
 * assert!(config.enabled);
 * assert_eq!(config.ttl_days, 14);
 * assert_eq!(config.max_buffer_rows, 16_384);
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryLogConfig {
    /** Enable persistent recording into `system.query_log`. */
    pub enabled: bool,
    /** Background flush interval in milliseconds (at least 100 ms). */
    pub flush_interval_ms: u64,
    /** Trigger an early background flush once this many entries are buffered. */
    pub flush_batch_size: usize,
    /** Hard RAM bound on buffered rows; when reached, new entries are dropped instead of causing OOM. */
    pub max_buffer_rows: usize,
    /** `MergeColumns` TTL retention window in days (`0` disables automatic TTL deletion). */
    pub ttl_days: u32,
    /** Skip successful (`ok`) queries faster than this threshold in ms (`0` records all). */
    pub min_duration_ms: u64,
    /** Whether internal/auxiliary queries (`is_internal_query = 1`) are recorded. */
    pub log_internal_queries: bool,
    /** Maximum UTF-8 byte length stored in `query_text` (`0` disables truncation). */
    pub max_query_text_bytes: usize,
}

impl Default for QueryLogConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            flush_interval_ms: DEFAULT_QUERY_LOG_FLUSH_INTERVAL_MS,
            flush_batch_size: DEFAULT_QUERY_LOG_FLUSH_BATCH_SIZE,
            max_buffer_rows: DEFAULT_QUERY_LOG_MAX_BUFFER_ROWS,
            ttl_days: DEFAULT_QUERY_LOG_TTL_DAYS,
            min_duration_ms: DEFAULT_QUERY_LOG_MIN_DURATION_MS,
            log_internal_queries: false,
            max_query_text_bytes: DEFAULT_QUERY_LOG_MAX_QUERY_TEXT_BYTES,
        }
    }
}

impl QueryLogConfig {
    /** Return a configuration with `system.query_log` disabled (used by embedded `EngineConfig::default`). */
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /**
     * Validate bounds on flush interval, batch size, and RAM buffer limit.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if any field violates its minimum bound.
     */
    pub fn validate(&self) -> Result<()> {
        if self.flush_interval_ms < MIN_QUERY_LOG_FLUSH_INTERVAL_MS {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "query_log flush_interval_ms must be at least {MIN_QUERY_LOG_FLUSH_INTERVAL_MS}, not {}",
                    self.flush_interval_ms
                ),
            ));
        }
        if self.flush_batch_size == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "query_log flush_batch_size must be positive",
            ));
        }
        if self.max_buffer_rows == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "query_log max_buffer_rows must be positive",
            ));
        }
        Ok(())
    }
}

/** Explicit completion outcome recorded in `system.query_log.status`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryLogStatus {
    Ok,
    Error,
    Cancelled,
    Timeout,
}

impl QueryLogStatus {
    /** Canonical low-cardinality string stored in `system.query_log.status`. */
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
        }
    }

    /** Classify a statement error into its `system.query_log.status` value. */
    pub(crate) fn from_error(error: &Error) -> Self {
        match error.error_code() {
            ErrorCode::QueryWasCancelled => Self::Cancelled,
            ErrorCode::TimeoutExceeded | ErrorCode::AsyncInsertTimeout => Self::Timeout,
            _ => Self::Error,
        }
    }
}

/** One completed query telemetry record buffered for `system.query_log`. */
#[derive(Clone, Debug)]
pub(crate) struct QueryLogEntry {
    pub finished_at_ms: i64,
    pub started_at_ms: i64,
    pub duration_ms: u64,
    pub status: QueryLogStatus,
    pub error_code: u32,
    pub error_name: &'static str,
    pub error_message: String,
    pub query_id: String,
    pub initial_query_id: String,
    pub statement_kind: &'static str,
    pub query_fingerprint: u64,
    pub query_text: String,
    pub user_name: String,
    pub database_name: String,
    pub client_interface: i64,
    pub client_application: String,
    pub invoking_agent: String,
    pub peer_ip: u128,
    pub is_internal_query: bool,
    pub rows_read: u64,
    pub bytes_read: u64,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub result_rows: u64,
    pub result_bytes: u64,
    pub peak_memory_bytes: i64,
    pub peak_thread_count: u64,
    pub used_tables: Vec<String>,
    pub query_settings: BTreeMap<String, String>,
}

/** Selects which persistent system log table(s) to flush. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemLogTarget {
    All,
    ClientHistory,
    QueryLog,
}

/** One buffered history row waiting to be flushed into `system.client_history`. */
#[derive(Clone, Debug)]
struct HistoryRow {
    entry_id: u64,
    user: String,
    database: String,
    recorded_at: u64,
    command: String,
}

#[derive(Default)]
struct ClientHistoryBufferState {
    seeded: bool,
    next_entry_id: u64,
    pending: Vec<HistoryRow>,
    in_flight: Vec<HistoryRow>,
    last_by_user: HashMap<String, String>,
}

/**
 * Per-database shared buffer for `system.client_history` stored in `FileStore::caches()`.
 *
 * Holds only plain row buffers and synchronization primitives (never a `FileStore` or
 * `AtomicCatalog` reference) so closing a database always releases its OS lock.
 */
#[derive(Default)]
pub(crate) struct ClientHistoryBuffer {
    state: Mutex<ClientHistoryBufferState>,
    has_pending: AtomicBool,
    dropped_rows: AtomicU64,
    flushed_rows: AtomicU64,
    flush_errors: AtomicU64,
    flush_lock: Mutex<()>,
}

impl ClientHistoryBuffer {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, ClientHistoryBufferState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update_pending_flag(&self, state: &ClientHistoryBufferState) {
        self.has_pending.store(
            !state.pending.is_empty() || !state.in_flight.is_empty(),
            Ordering::Release,
        );
    }

    /**
     * Acquire `flush_lock`, clear buffered rows, and return the guard so callers
     * (`TRUNCATE`/`DROP`) keep concurrent flushes blocked until DDL finishes.
     */
    pub(crate) fn lock_and_clear(&self) -> std::sync::MutexGuard<'_, ()> {
        let flush_guard = self
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = self.lock_state();
        state.pending.clear();
        state.in_flight.clear();
        state.last_by_user.clear();
        self.update_pending_flag(&state);
        flush_guard
    }
}

#[derive(Default)]
struct QueryLogBufferState {
    pending: Vec<QueryLogEntry>,
    in_flight_len: usize,
}

/**
 * Per-database shared buffer for `system.query_log` stored in `FileStore::caches()`.
 *
 * Holds only plain row buffers, an atomic dropped-entry counter, and synchronization
 * primitives (never a `FileStore` or `AtomicCatalog` reference) so closing a database
 * cannot leak handles or form an `Arc` cycle.
 */
#[derive(Default)]
pub(crate) struct QueryLogBuffer {
    state: Mutex<QueryLogBufferState>,
    has_pending: AtomicBool,
    dropped_rows: AtomicU64,
    flushed_rows: AtomicU64,
    flush_errors: AtomicU64,
    flush_lock: Mutex<()>,
}

impl QueryLogBuffer {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, QueryLogBufferState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update_pending_flag(&self, state: &QueryLogBufferState) {
        self.has_pending.store(
            !state.pending.is_empty() || state.in_flight_len > 0,
            Ordering::Release,
        );
    }

    /**
     * Acquire `flush_lock`, clear buffered rows, and return the guard so callers
     * (`TRUNCATE`/`DROP`) keep concurrent flushes blocked until DDL finishes.
     */
    pub(crate) fn lock_and_clear(&self) -> std::sync::MutexGuard<'_, ()> {
        let flush_guard = self
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = self.lock_state();
        state.pending.clear();
        state.in_flight_len = 0;
        self.update_pending_flag(&state);
        flush_guard
    }
}

/**
 * Per-database coordinator for persistent buffered system log tables
 * (`system.client_history` and `system.query_log`).
 *
 * Holds only `Weak` references back to `AtomicCatalog`, `FileStore`, and `EngineRegistry`
 * so the service cannot form an `Arc` cycle with database ownership.
 */
pub(crate) struct SystemLogService {
    client_history_config: ClientHistoryConfig,
    query_log_config: QueryLogConfig,
    client_history_buffer: Option<Arc<ClientHistoryBuffer>>,
    query_log_buffer: Option<Arc<QueryLogBuffer>>,
    catalog: Weak<AtomicCatalog>,
    files: Weak<dyn FileStore>,
    registry: Weak<EngineRegistry>,
    planner: QueryPlanner,
    client_history_handle: Mutex<Option<ScheduledHandle>>,
    query_log_handle: Mutex<Option<ScheduledHandle>>,
    /** Whether clean shutdown should synchronously persist remaining buffered rows. */
    persist_on_shutdown: bool,
    /**
     * Explicit count of owning database/context handles (excluding temporary `Weak::upgrade`
     * references held by background flush ticks) so shutdown fires deterministically when the
     * last owner drops even if a background flush tick is concurrently in flight.
     */
    owners: AtomicUsize,
}

impl SystemLogService {
    /**
     * Create the log service for a database without starting any timer tasks yet.
     *
     * Returns `None` without allocating any cache buffers when both `client_history` and
     * `query_log` are disabled.
     */
    pub(crate) fn new(
        client_history_config: ClientHistoryConfig,
        query_log_config: QueryLogConfig,
        persist_on_shutdown: bool,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        planner: QueryPlanner,
    ) -> Option<Arc<Self>> {
        if !client_history_config.enabled && !query_log_config.enabled {
            return None;
        }
        let client_history_buffer = client_history_config
            .enabled
            .then(|| files.caches().get::<ClientHistoryBuffer>());
        let query_log_buffer = query_log_config
            .enabled
            .then(|| files.caches().get::<QueryLogBuffer>());
        Some(Arc::new(Self {
            client_history_config,
            query_log_config,
            client_history_buffer,
            query_log_buffer,
            catalog: Arc::downgrade(catalog),
            files: Arc::downgrade(files),
            registry: Arc::downgrade(registry),
            planner,
            client_history_handle: Mutex::new(None),
            query_log_handle: Mutex::new(None),
            persist_on_shutdown,
            owners: AtomicUsize::new(1),
        }))
    }

    /** Clone the `system.client_history` buffer handle when enabled (used to lock across DDL). */
    pub(crate) fn client_history_buffer(&self) -> Option<Arc<ClientHistoryBuffer>> {
        self.client_history_buffer.clone()
    }

    /** Clone the `system.query_log` buffer handle when enabled (used to lock across DDL). */
    pub(crate) fn query_log_buffer(&self) -> Option<Arc<QueryLogBuffer>> {
        self.query_log_buffer.clone()
    }

    /** Clone an owning reference to this service (used by `ServerContext` and derived sessions). */
    pub(crate) fn clone_owner(self: &Arc<Self>) -> Arc<Self> {
        self.owners.fetch_add(1, Ordering::Relaxed);
        Arc::clone(self)
    }

    /**
     * Release one owning reference; when it is the last owner, stop all schedulers (waiting
     * for any in-flight flush ticks to complete) and flush remaining buffered rows when
     * backed by persistent storage.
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

    /** Whether `system.query_log` recording is enabled in configuration. */
    pub(crate) fn query_log_enabled(&self) -> bool {
        self.query_log_config.enabled
    }

    /** Total `system.query_log` entries dropped because `max_buffer_rows` was full. */
    pub(crate) fn dropped_query_log_rows(&self) -> u64 {
        self.query_log_buffer
            .as_ref()
            .map_or(0, |buf| buf.dropped_rows.load(Ordering::Relaxed))
    }

    /** Effective RAM cap on buffered `system.client_history` rows. */
    fn client_history_max_buffer_rows(&self) -> usize {
        self.client_history_config
            .max_entries_per_user
            .max(self.client_history_config.flush_batch_size)
            .max(DEFAULT_CLIENT_HISTORY_MAX_BUFFER_ROWS)
    }

    /** Capture point-in-time buffer and flush metrics for `query_log` and `client_history`. */
    pub(crate) fn metrics_snapshot(&self) -> crate::metrics::SystemLogMetricsSnapshot {
        let query_log = if let Some(buf) = self.query_log_buffer.as_ref() {
            let buffered_rows = {
                let state = buf.lock_state();
                state.pending.len().saturating_add(state.in_flight_len) as u64
            };
            crate::metrics::SystemLogBufferSnapshot {
                enabled: self.query_log_config.enabled,
                buffered_rows,
                max_buffer_rows: self.query_log_config.max_buffer_rows as u64,
                dropped_rows_total: buf.dropped_rows.load(Ordering::Relaxed),
                flushed_rows_total: buf.flushed_rows.load(Ordering::Relaxed),
                flush_errors_total: buf.flush_errors.load(Ordering::Relaxed),
            }
        } else {
            crate::metrics::SystemLogBufferSnapshot::default()
        };
        let client_history = if let Some(buf) = self.client_history_buffer.as_ref() {
            let buffered_rows = {
                let state = buf.lock_state();
                state.pending.len().saturating_add(state.in_flight.len()) as u64
            };
            crate::metrics::SystemLogBufferSnapshot {
                enabled: self.client_history_config.enabled,
                buffered_rows,
                max_buffer_rows: self.client_history_max_buffer_rows() as u64,
                dropped_rows_total: buf.dropped_rows.load(Ordering::Relaxed),
                flushed_rows_total: buf.flushed_rows.load(Ordering::Relaxed),
                flush_errors_total: buf.flush_errors.load(Ordering::Relaxed),
            }
        } else {
            crate::metrics::SystemLogBufferSnapshot::default()
        };
        crate::metrics::SystemLogMetricsSnapshot {
            query_log,
            client_history,
        }
    }

    /** Fast lock-free check for buffered `system.client_history` rows. */
    pub(crate) fn has_pending_client_history(&self) -> bool {
        self.client_history_buffer
            .as_ref()
            .is_some_and(|buf| buf.has_pending.load(Ordering::Acquire))
    }

    /** Fast lock-free check for buffered `system.query_log` rows. */
    pub(crate) fn has_pending_query_log(&self) -> bool {
        self.query_log_buffer
            .as_ref()
            .is_some_and(|buf| buf.has_pending.load(Ordering::Acquire))
    }

    /** Start the periodic background flusher for `system.client_history` once. */
    fn ensure_client_history_scheduler_started(self: &Arc<Self>) {
        if !self.client_history_config.enabled {
            return;
        }
        let mut guard = self
            .client_history_handle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let interval = Duration::from_millis(self.client_history_config.flush_interval_ms);
        *guard = Some(schedule_periodic(
            "system-client-history-flush",
            interval,
            move || {
                if let Some(service) = weak.upgrade() {
                    let _ = service.flush_background(SystemLogTarget::ClientHistory);
                }
            },
        ));
    }

    /** Start the periodic background flusher for `system.query_log` once. */
    fn ensure_query_log_scheduler_started(self: &Arc<Self>) {
        if !self.query_log_config.enabled {
            return;
        }
        let mut guard = self
            .query_log_handle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let interval = Duration::from_millis(self.query_log_config.flush_interval_ms);
        *guard = Some(schedule_periodic(
            "system-query-log-flush",
            interval,
            move || {
                if let Some(service) = weak.upgrade() {
                    let _ = service.flush_background(SystemLogTarget::QueryLog);
                }
            },
        ));
    }

    /** Stop all periodic background flushers and wait for any running ticks to finish. */
    pub(crate) fn stop_scheduler(&self) {
        let client_handle = self
            .client_history_handle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = client_handle {
            handle.stop();
        }
        let query_handle = self
            .query_log_handle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = query_handle {
            handle.stop();
        }
    }

    /**
     * Ensure enabled persistent system log tables (`system.client_history`, `system.query_log`)
     * exist as `MergeColumns` tables with their configured `TTL` policies and start their
     * periodic background flushers.
     *
     * # Errors
     *
     * Propagates catalog or storage errors from creating the tables.
     */
    pub(crate) fn ensure_tables(self: &Arc<Self>, engine: &mut SqlEngine) -> Result<()> {
        let prev_suppress = engine.suppress_query_log;
        engine.suppress_query_log = true;
        let result = (|| -> Result<()> {
            if self.client_history_config.enabled {
                ensure_client_history_table(engine, &self.client_history_config)?;
                self.ensure_client_history_scheduler_started();
            }
            if self.query_log_config.enabled {
                ensure_query_log_table(engine, &self.query_log_config)?;
                self.ensure_query_log_scheduler_started();
            }
            Ok(())
        })();
        engine.suppress_query_log = prev_suppress;
        result
    }

    /**
     * Buffer one completed query entry into `system.query_log` if it passes configured
     * filters (`enabled`, `log_internal_queries`, `min_duration_ms`).
     *
     * Truncates `query_text` on a valid UTF-8 boundary when `max_query_text_bytes > 0`.
     * Drops the incoming entry and increments the atomic dropped counter when
     * `max_buffer_rows` is reached instead of growing RAM unboundedly.
     *
     * # Returns
     *
     * `true` if the entry was buffered, `false` if filtered out or dropped at capacity.
     */
    pub(crate) fn record_query_log(self: &Arc<Self>, mut entry: QueryLogEntry) -> bool {
        let Some(buf) = self.query_log_buffer.as_ref() else {
            return false;
        };
        if !self.query_log_config.enabled {
            return false;
        }
        if entry.is_internal_query && !self.query_log_config.log_internal_queries {
            return false;
        }
        if entry.status == QueryLogStatus::Ok
            && self.query_log_config.min_duration_ms > 0
            && entry.duration_ms < self.query_log_config.min_duration_ms
        {
            return false;
        }
        truncate_utf8(
            &mut entry.query_text,
            self.query_log_config.max_query_text_bytes,
        );

        let (recorded, should_trigger) = {
            let mut state = buf.lock_state();
            if state.pending.len().saturating_add(state.in_flight_len)
                >= self.query_log_config.max_buffer_rows
            {
                buf.dropped_rows.fetch_add(1, Ordering::Relaxed);
                (false, !state.pending.is_empty())
            } else {
                state.pending.push(entry);
                buf.update_pending_flag(&state);
                (
                    true,
                    state.pending.len() >= self.query_log_config.flush_batch_size,
                )
            }
        };

        if recorded || should_trigger {
            self.ensure_query_log_scheduler_started();
            if should_trigger {
                let guard = self
                    .query_log_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(handle) = guard.as_ref() {
                    handle.trigger_now();
                }
            }
        }
        recorded
    }

    /**
     * Append `commands` to the in-memory buffer for `user` and trigger an early background
     * flush if the batch threshold is reached.
     *
     * # Returns
     *
     * Number of newly buffered entries (empty strings and consecutive duplicates are skipped).
     */
    pub(crate) fn append_client_history(
        self: &Arc<Self>,
        engine: &SqlEngine,
        user: &str,
        database: &str,
        recorded_at: u64,
        commands: &[&str],
    ) -> Result<usize> {
        let Some(buf) = self.client_history_buffer.as_ref() else {
            return Ok(0);
        };
        if !self.client_history_config.enabled || commands.is_empty() {
            return Ok(0);
        }
        self.seed_next_id_if_needed(engine)?;

        let max_buffer_rows = self.client_history_max_buffer_rows();
        let (added, should_trigger) = {
            let mut state = buf.lock_state();
            let mut last = state.last_by_user.get(user).cloned();
            let mut added = 0usize;
            let mut dropped = 0u64;
            for &raw_command in commands {
                let redacted = coordinator_sql::redact_sql_secrets(raw_command);
                let command: &str = redacted.as_ref();
                if command.is_empty() || last.as_deref() == Some(command) {
                    continue;
                }
                if state.pending.len().saturating_add(state.in_flight.len()) >= max_buffer_rows {
                    dropped += 1;
                    continue;
                }
                let entry_id = state.next_entry_id;
                state.next_entry_id = state.next_entry_id.saturating_add(1);
                state.pending.push(HistoryRow {
                    entry_id,
                    user: user.to_owned(),
                    database: database.to_owned(),
                    recorded_at,
                    command: command.to_owned(),
                });
                last = Some(command.to_owned());
                added += 1;
            }
            if dropped > 0 {
                buf.dropped_rows.fetch_add(dropped, Ordering::Relaxed);
            }
            if added > 0 {
                if let Some(last) = last {
                    state.last_by_user.insert(user.to_owned(), last);
                }
                buf.update_pending_flag(&state);
            }
            (
                added,
                state.pending.len() >= self.client_history_config.flush_batch_size
                    || (dropped > 0 && !state.pending.is_empty()),
            )
        };

        if added > 0 || should_trigger {
            self.ensure_client_history_scheduler_started();
            if should_trigger {
                let guard = self
                    .client_history_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(handle) = guard.as_ref() {
                    handle.trigger_now();
                }
            }
        }
        Ok(added)
    }

    /**
     * Load up to `limit` newest commands for `user` from `system.client_history` merged
     * with any in-flight or buffered entries, oldest first.
     */
    pub(crate) fn load_client_history(
        &self,
        engine: &SqlEngine,
        user: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        let Some(buf) = self.client_history_buffer.as_ref() else {
            return Ok(Vec::new());
        };
        if !self.client_history_config.enabled || limit == 0 {
            return Ok(Vec::new());
        }
        let take = limit.min(self.client_history_config.max_entries_per_user);
        let mut merged: BTreeMap<u64, String> = BTreeMap::new();

        // Snapshot buffered + in-flight rows first, then read committed table rows so
        // an entry flushed concurrently between the two reads is never missed.
        let buffered: Vec<(u64, String)> = {
            let state = buf.lock_state();
            state
                .in_flight
                .iter()
                .chain(state.pending.iter())
                .filter(|row| row.user == user)
                .map(|row| (row.entry_id, row.command.clone()))
                .collect()
        };

        let mut internal = SqlEngine::open_internal(
            Arc::clone(&engine.catalog),
            Arc::clone(engine.session.shared_files()),
            Arc::clone(&engine.registry),
            engine.planner.clone(),
        )?;
        if internal
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
            .is_some()
        {
            let sql = format!(
                "SELECT entry_id, command FROM system.{CLIENT_HISTORY_TABLE} \
                 WHERE user_name = {} ORDER BY entry_id DESC LIMIT {take}",
                quote_string(user.as_bytes())
            );
            let result = internal.query(&sql)?;
            for row in result.rows {
                if let [Value::UInt64(id), Value::String(cmd)] = row.as_slice() {
                    merged.insert(*id, String::from_utf8_lossy(cmd.as_ref()).into_owned());
                }
            }
        }
        for (id, cmd) in buffered {
            merged.insert(id, cmd);
        }

        let skip = merged.len().saturating_sub(take);
        let commands: Vec<String> = merged.into_values().skip(skip).collect();
        if let Some(newest) = commands.last() {
            let mut state = buf.lock_state();
            state
                .last_by_user
                .entry(user.to_owned())
                .or_insert_with(|| newest.clone());
        }
        Ok(commands)
    }

    /**
     * Flush buffered entries for `target` into their persistent `MergeColumns` tables using
     * an existing live catalog/file/registry set, optionally ensuring enabled tables exist
     * even when their buffers are empty.
     */
    pub(crate) fn flush_with_components(
        &self,
        target: SystemLogTarget,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        ensure_empty_table: bool,
    ) -> Result<()> {
        match target {
            SystemLogTarget::All => {
                // Flush both independent log tables so a failure on one does not leave the
                // other unflushed on `SYSTEM FLUSH LOGS`.
                let history_result = self.flush_client_history_with_components(
                    catalog,
                    files,
                    registry,
                    ensure_empty_table,
                );
                let query_result = self.flush_query_log_with_components(
                    catalog,
                    files,
                    registry,
                    ensure_empty_table,
                );
                history_result.and(query_result)
            }
            SystemLogTarget::ClientHistory => self.flush_client_history_with_components(
                catalog,
                files,
                registry,
                ensure_empty_table,
            ),
            SystemLogTarget::QueryLog => {
                self.flush_query_log_with_components(catalog, files, registry, ensure_empty_table)
            }
        }
    }

    fn flush_client_history_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        ensure_empty_table: bool,
    ) -> Result<()> {
        let Some(buf) = self.client_history_buffer.as_ref() else {
            return Ok(());
        };
        if !self.client_history_config.enabled {
            return Ok(());
        }
        let _flush_guard = buf
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        let batch = {
            let mut state = buf.lock_state();
            if state.pending.is_empty() {
                Vec::new()
            } else {
                let pending = std::mem::take(&mut state.pending);
                state.in_flight.extend(pending.iter().cloned());
                buf.update_pending_flag(&state);
                pending
            }
        };

        if batch.is_empty() && !ensure_empty_table {
            return Ok(());
        }

        // Restores `in_flight` rows back into `pending` (bounded by `max_buffer_rows`) on both
        // returned errors and panics so `in_flight` and `has_pending` can never leak.
        let mut restore_guard = ClientHistoryFlushGuard {
            buf,
            max_buffer_rows: self.client_history_max_buffer_rows(),
            completed: false,
        };

        let mut internal = SqlEngine::open_internal(
            Arc::clone(catalog),
            Arc::clone(files),
            Arc::clone(registry),
            self.planner.clone(),
        )?;
        ensure_client_history_table(&mut internal, &self.client_history_config)?;
        if !batch.is_empty() {
            append_client_history_rows(&mut internal, &batch)?;
        }

        let mut state = buf.lock_state();
        if !batch.is_empty() {
            buf.flushed_rows
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
        }
        state.in_flight.clear();
        buf.update_pending_flag(&state);
        restore_guard.completed = true;
        Ok(())
    }

    fn flush_query_log_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
        ensure_empty_table: bool,
    ) -> Result<()> {
        let Some(buf) = self.query_log_buffer.as_ref() else {
            return Ok(());
        };
        if !self.query_log_config.enabled {
            return Ok(());
        }
        let _flush_guard = buf
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        let batch = {
            let mut state = buf.lock_state();
            if state.pending.is_empty() {
                Vec::new()
            } else {
                let pending = std::mem::take(&mut state.pending);
                state.in_flight_len = pending.len();
                buf.update_pending_flag(&state);
                pending
            }
        };

        if batch.is_empty() && !ensure_empty_table {
            return Ok(());
        }

        // Restores `batch` back into `pending` and resets `in_flight_len` on both returned
        // errors and panics so buffer capacity and `has_pending` cannot permanently leak.
        let mut restore_guard = QueryLogFlushGuard {
            buf,
            max_buffer_rows: self.query_log_config.max_buffer_rows,
            batch,
            completed: false,
        };

        let mut internal = SqlEngine::open_internal(
            Arc::clone(catalog),
            Arc::clone(files),
            Arc::clone(registry),
            self.planner.clone(),
        )?;
        ensure_query_log_table(&mut internal, &self.query_log_config)?;
        if !restore_guard.batch.is_empty() {
            append_query_log_rows(&mut internal, &restore_guard.batch)?;
        }

        let mut state = buf.lock_state();
        if !restore_guard.batch.is_empty() {
            buf.flushed_rows
                .fetch_add(restore_guard.batch.len() as u64, Ordering::Relaxed);
        }
        state.in_flight_len = 0;
        buf.update_pending_flag(&state);
        restore_guard.completed = true;
        Ok(())
    }

    /** Periodic background flush invoked by the shared scheduler. */
    fn flush_background(&self, target: SystemLogTarget) -> Result<()> {
        let has_work = match target {
            SystemLogTarget::All => {
                self.has_pending_client_history() || self.has_pending_query_log()
            }
            SystemLogTarget::ClientHistory => self.has_pending_client_history(),
            SystemLogTarget::QueryLog => self.has_pending_query_log(),
        };
        if !has_work {
            return Ok(());
        }
        let (Some(catalog), Some(files), Some(registry)) = (
            self.catalog.upgrade(),
            self.files.upgrade(),
            self.registry.upgrade(),
        ) else {
            return Ok(());
        };
        self.flush_with_components(target, &catalog, &files, &registry, false)
    }

    /** Stop background timers and synchronously flush any remaining buffered rows on persistent DBs. */
    pub(crate) fn shutdown_with_components(
        &self,
        catalog: &Arc<AtomicCatalog>,
        files: &Arc<dyn FileStore>,
        registry: &Arc<EngineRegistry>,
    ) {
        self.stop_scheduler();
        if !self.persist_on_shutdown {
            return;
        }
        if self.has_pending_client_history() {
            let _ = self.flush_with_components(
                SystemLogTarget::ClientHistory,
                catalog,
                files,
                registry,
                false,
            );
        }
        if self.has_pending_query_log() {
            let _ = self.flush_with_components(
                SystemLogTarget::QueryLog,
                catalog,
                files,
                registry,
                false,
            );
        }
    }

    /** Initialize `next_entry_id` from `max(entry_id)` of an existing table once per DB open. */
    fn seed_next_id_if_needed(&self, engine: &SqlEngine) -> Result<()> {
        let Some(buf) = self.client_history_buffer.as_ref() else {
            return Ok(());
        };
        if buf.lock_state().seeded {
            return Ok(());
        }
        let mut internal = SqlEngine::open_internal(
            Arc::clone(&engine.catalog),
            Arc::clone(engine.session.shared_files()),
            Arc::clone(&engine.registry),
            engine.planner.clone(),
        )?;
        let max_id = if internal
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
            .is_some()
        {
            let result = internal.query(&format!(
                "SELECT max(entry_id) FROM system.{CLIENT_HISTORY_TABLE}"
            ))?;
            match result.rows.first().and_then(|row| row.first()) {
                Some(Value::UInt64(max)) => *max,
                _ => 0,
            }
        } else {
            0
        };
        let mut state = buf.lock_state();
        if !state.seeded {
            state.next_entry_id = state.next_entry_id.max(max_id.saturating_add(1)).max(1);
            state.seeded = true;
        }
        Ok(())
    }
}

/** RAII guard that restores unpersisted `client_history` rows on error or panic unwind. */
struct ClientHistoryFlushGuard<'a> {
    buf: &'a ClientHistoryBuffer,
    max_buffer_rows: usize,
    completed: bool,
}

impl Drop for ClientHistoryFlushGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.buf.flush_errors.fetch_add(1, Ordering::Relaxed);
        let mut state = self.buf.lock_state();
        // Put unpersisted rows back in front of any newer entries while respecting the buffer cap
        // so repeated flush failures cannot grow RAM unboundedly.
        let mut restored = std::mem::take(&mut state.in_flight);
        restored.append(&mut state.pending);
        if restored.len() > self.max_buffer_rows {
            let excess = restored.len() - self.max_buffer_rows;
            restored.drain(..excess);
            self.buf
                .dropped_rows
                .fetch_add(excess as u64, Ordering::Relaxed);
        }
        state.pending = restored;
        self.buf.update_pending_flag(&state);
    }
}

/** RAII guard that restores unpersisted `query_log` rows and clears `in_flight_len` on error or panic unwind. */
struct QueryLogFlushGuard<'a> {
    buf: &'a QueryLogBuffer,
    max_buffer_rows: usize,
    batch: Vec<QueryLogEntry>,
    completed: bool,
}

impl Drop for QueryLogFlushGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.buf.flush_errors.fetch_add(1, Ordering::Relaxed);
        let mut state = self.buf.lock_state();
        // Restore unpersisted rows without cloning while respecting `max_buffer_rows` so
        // repeated flush failures cannot grow RAM unboundedly.
        let mut restored = std::mem::take(&mut self.batch);
        restored.append(&mut state.pending);
        if restored.len() > self.max_buffer_rows {
            let excess = restored.len() - self.max_buffer_rows;
            restored.drain(..excess);
            self.buf
                .dropped_rows
                .fetch_add(excess as u64, Ordering::Relaxed);
        }
        state.pending = restored;
        state.in_flight_len = 0;
        self.buf.update_pending_flag(&state);
    }
}

/** Truncate `s` to at most `max_bytes` on a valid UTF-8 character boundary (`0` = unlimited). */
pub(crate) fn truncate_utf8(s: &mut String, max_bytes: usize) {
    if max_bytes == 0 || s.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
}

/** Build the canonical `CREATE TABLE IF NOT EXISTS system.client_history ...` DDL. */
fn create_client_history_table_sql(ttl_days: u32) -> String {
    if ttl_days > 0 {
        format!(
            "CREATE TABLE IF NOT EXISTS system.{CLIENT_HISTORY_TABLE} (\
             entry_id UInt64, \
             user_name String, \
             database_name String, \
             recorded_at DateTime, \
             command String\
             ) ENGINE = MergeColumns ORDER BY (user_name, entry_id) \
             TTL recorded_at + INTERVAL {ttl_days} DAY DELETE"
        )
    } else {
        format!(
            "CREATE TABLE IF NOT EXISTS system.{CLIENT_HISTORY_TABLE} (\
             entry_id UInt64, \
             user_name String, \
             database_name String, \
             recorded_at DateTime, \
             command String\
             ) ENGINE = MergeColumns ORDER BY (user_name, entry_id)"
        )
    }
}

/** Build the canonical `CREATE TABLE IF NOT EXISTS system.query_log ...` DDL. */
fn create_query_log_table_sql(ttl_days: u32) -> String {
    let base = format!(
        "CREATE TABLE IF NOT EXISTS system.{QUERY_LOG_TABLE} (\
         finished_at DateTime64(3), \
         started_at DateTime64(3), \
         duration_ms UInt64, \
         status LowCardinality(String), \
         error_code UInt32, \
         error_name LowCardinality(String), \
         error_message String, \
         query_id String, \
         initial_query_id String, \
         statement_kind LowCardinality(String), \
         query_fingerprint UInt64, \
         query_text String, \
         user_name LowCardinality(String), \
         database_name LowCardinality(String), \
         client_interface LowCardinality(String), \
         client_application LowCardinality(String), \
         invoking_agent LowCardinality(String), \
         peer_ip IPv6, \
         is_internal_query UInt8, \
         rows_read UInt64, \
         bytes_read UInt64, \
         rows_written UInt64, \
         bytes_written UInt64, \
         result_rows UInt64, \
         result_bytes UInt64, \
         peak_memory_bytes Int64, \
         peak_thread_count UInt64, \
         used_tables Array(String), \
         query_settings Map(LowCardinality(String), LowCardinality(String))\
         ) ENGINE = MergeColumns ORDER BY (finished_at, query_id)"
    );
    if ttl_days > 0 {
        format!("{base} TTL finished_at + INTERVAL {ttl_days} DAY DELETE")
    } else {
        base
    }
}

/** Create `system.client_history` if it does not yet exist in `DatabaseId::SYSTEM`. */
fn ensure_client_history_table(engine: &mut SqlEngine, config: &ClientHistoryConfig) -> Result<()> {
    engine.refresh_snapshot();
    if engine
        .snapshot
        .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
        .is_some()
    {
        return Ok(());
    }
    engine.execute(&create_client_history_table_sql(config.ttl_days))?;
    engine.refresh_snapshot();
    Ok(())
}

/** Create `system.query_log` if it does not yet exist in `DatabaseId::SYSTEM`. */
fn ensure_query_log_table(engine: &mut SqlEngine, config: &QueryLogConfig) -> Result<()> {
    engine.refresh_snapshot();
    if engine
        .snapshot
        .table_in(DatabaseId::SYSTEM, QUERY_LOG_TABLE)?
        .is_some()
    {
        return Ok(());
    }
    engine.execute(&create_query_log_table_sql(config.ttl_days))?;
    engine.refresh_snapshot();
    Ok(())
}

/** Append `rows` directly into `system.client_history` via `StorageSession` and schedule maintenance. */
fn append_client_history_rows(engine: &mut SqlEngine, rows: &[HistoryRow]) -> Result<()> {
    engine.session.end_statement();
    engine.session.pin_snapshot();
    engine.refresh_snapshot();
    let table_id = {
        let Some(def) = engine
            .snapshot
            .table_in(DatabaseId::SYSTEM, CLIENT_HISTORY_TABLE)?
        else {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table system.{CLIENT_HISTORY_TABLE}"),
            ));
        };
        let table = engine
            .session
            .writable(&engine.snapshot, DatabaseId::SYSTEM, def)?;
        let read_ctx = engine.session.read();
        for entry in rows {
            let mut row: Row = Vec::with_capacity(def.columns.len());
            for column in &def.columns {
                let value = match column.name.as_str() {
                    "entry_id" => Value::UInt64(entry.entry_id),
                    "user_name" => Value::string(&entry.user),
                    "database_name" => Value::string(&entry.database),
                    "recorded_at" => Value::UInt64(entry.recorded_at),
                    "command" => Value::string(&entry.command),
                    _ => {
                        if column.data_type.holds_null() {
                            Value::Null
                        } else {
                            column.data_type.default_value()
                        }
                    }
                };
                row.push(value);
            }
            if let Err(error) = table.append(read_ctx, row) {
                engine.session.abort_statement();
                engine.session.end_statement();
                return Err(error);
            }
        }
        def.storage.table_id
    };
    let finish = engine.session.finish_statement();
    engine.session.end_statement();
    finish?;
    // Schedule MergeColumns merges and TTL expiration for the newly published part.
    engine.plan_tables(Some(table_id));
    Ok(())
}

/** Append `rows` directly into `system.query_log` via `StorageSession` and schedule maintenance. */
fn append_query_log_rows(engine: &mut SqlEngine, rows: &[QueryLogEntry]) -> Result<()> {
    engine.session.end_statement();
    engine.session.pin_snapshot();
    engine.refresh_snapshot();
    let table_id = {
        let Some(def) = engine
            .snapshot
            .table_in(DatabaseId::SYSTEM, QUERY_LOG_TABLE)?
        else {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table system.{QUERY_LOG_TABLE}"),
            ));
        };
        let table = engine
            .session
            .writable(&engine.snapshot, DatabaseId::SYSTEM, def)?;
        let read_ctx = engine.session.read();
        for entry in rows {
            let mut row: Row = Vec::with_capacity(def.columns.len());
            for column in &def.columns {
                let value = match column.name.as_str() {
                    "finished_at" => Value::Int64(entry.finished_at_ms),
                    "started_at" => Value::Int64(entry.started_at_ms),
                    "duration_ms" => Value::UInt64(entry.duration_ms),
                    "status" => Value::string(entry.status.as_str()),
                    "error_code" => Value::UInt64(u64::from(entry.error_code)),
                    "error_name" => Value::string(entry.error_name),
                    "error_message" => Value::string(&entry.error_message),
                    "query_id" => Value::string(&entry.query_id),
                    "initial_query_id" => Value::string(&entry.initial_query_id),
                    "statement_kind" => Value::string(entry.statement_kind),
                    "query_fingerprint" => Value::UInt64(entry.query_fingerprint),
                    "query_text" => Value::string(&entry.query_text),
                    "user_name" => Value::string(&entry.user_name),
                    "database_name" => Value::string(&entry.database_name),
                    "client_interface" => Value::string(interface_name(entry.client_interface)),
                    "client_application" => Value::string(&entry.client_application),
                    "invoking_agent" => Value::string(&entry.invoking_agent),
                    "peer_ip" => Value::from_u128(entry.peer_ip),
                    "is_internal_query" => Value::UInt64(u64::from(entry.is_internal_query)),
                    "rows_read" => Value::UInt64(entry.rows_read),
                    "bytes_read" => Value::UInt64(entry.bytes_read),
                    "rows_written" => Value::UInt64(entry.rows_written),
                    "bytes_written" => Value::UInt64(entry.bytes_written),
                    "result_rows" => Value::UInt64(entry.result_rows),
                    "result_bytes" => Value::UInt64(entry.result_bytes),
                    "peak_memory_bytes" => Value::Int64(entry.peak_memory_bytes),
                    "peak_thread_count" => Value::UInt64(entry.peak_thread_count),
                    "used_tables" => {
                        Value::Array(entry.used_tables.iter().map(Value::string).collect())
                    }
                    "query_settings" => Value::Map(
                        entry
                            .query_settings
                            .iter()
                            .map(|(k, v)| (Value::string(k), Value::string(v)))
                            .collect(),
                    ),
                    _ => {
                        if column.data_type.holds_null() {
                            Value::Null
                        } else {
                            column.data_type.default_value()
                        }
                    }
                };
                row.push(value);
            }
            if let Err(error) = table.append(read_ctx, row) {
                engine.session.abort_statement();
                engine.session.end_statement();
                return Err(error);
            }
        }
        def.storage.table_id
    };
    let finish = engine.session.finish_statement();
    engine.session.end_statement();
    finish?;
    // Schedule MergeColumns merges and TTL expiration for the newly published part.
    engine.plan_tables(Some(table_id));
    Ok(())
}
