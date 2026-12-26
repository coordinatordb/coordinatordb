/*!
 * Lock-free runtime telemetry registry ([`QueryMetrics`]) and plain point-in-time snapshot
 * DTOs exposed by [`crate::ServerContext`] for Prometheus and observability consumers.
 *
 * When metrics collection is disabled (the default until [`crate::ServerContext::enable_metrics`]
 * is called), [`QueryMetrics::record_completed`] exits on a single relaxed atomic load with
 * zero heap allocations or locks.
 */

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub use coordinator_exec::SpillBytesSnapshot;
use coordinator_sql::Statement;
pub use coordinator_storage::EngineCacheStats;
use coordinator_system::{
    INTERFACE_HTTP, INTERFACE_TCP, SystemMetastore, SystemNode, SystemReplicationStatus,
};
use coordinator_types::{Error, ErrorCategory, ErrorCode};

/** Fixed Prometheus histogram upper bounds in seconds (14 finite buckets + implicit `+Inf`). */
pub const QUERY_DURATION_BUCKETS_SEC: [f64; 14] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/** Matching nanosecond thresholds for integer-only hot-path bucket selection. */
const QUERY_DURATION_BUCKETS_NS: [u64; 14] = [
    1_000_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
    30_000_000_000,
    60_000_000_000,
];

/** Low-cardinality SQL statement kind bucket for query counters and histograms. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub(crate) enum MetricQueryKind {
    Select = 0,
    Insert = 1,
    Dml = 2,
    Ddl = 3,
    Tx = 4,
    Other = 5,
}

impl MetricQueryKind {
    const COUNT: usize = 6;

    const ALL: [Self; Self::COUNT] = [
        Self::Select,
        Self::Insert,
        Self::Dml,
        Self::Ddl,
        Self::Tx,
        Self::Other,
    ];

    /** Canonical snake_case label value. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Select => "select",
            Self::Insert => "insert",
            Self::Dml => "dml",
            Self::Ddl => "ddl",
            Self::Tx => "tx",
            Self::Other => "other",
        }
    }

    /** Classify a parsed SQL [`Statement`] into its fixed telemetry kind. */
    #[inline]
    pub(crate) fn from_statement(statement: &Statement) -> Self {
        Self::from_statement_kind(coordinator_sql::query_kind(statement))
    }

    /** Classify a canonical [`coordinator_sql::query_kind`] label into its fixed telemetry kind. */
    #[inline]
    pub(crate) fn from_statement_kind(kind: &str) -> Self {
        match kind {
            "Select" => Self::Select,
            "Insert" => Self::Insert,
            "Update" | "Delete" | "Merge" | "Truncate" => Self::Dml,
            "Create" | "Drop" | "Rename" | "Alter" | "Optimize" | "Refresh" | "Grant"
            | "Revoke" => Self::Ddl,
            "Begin"
            | "Commit"
            | "Rollback"
            | "Savepoint"
            | "RollbackToSavepoint"
            | "ReleaseSavepoint"
            | "SetTransaction" => Self::Tx,
            _ => Self::Other,
        }
    }
}

/** Low-cardinality client interface bucket for query counters and histograms. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub(crate) enum MetricInterface {
    Tcp = 0,
    Http = 1,
    Internal = 2,
}

impl MetricInterface {
    const COUNT: usize = 3;

    const ALL: [Self; Self::COUNT] = [Self::Tcp, Self::Http, Self::Internal];

    /** Canonical snake_case label value. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Http => "http",
            Self::Internal => "internal",
        }
    }

    /** Map [`coordinator_system::ClientInfo::interface`] into its fixed telemetry bucket. */
    #[inline]
    pub(crate) fn from_client_interface(interface: i64) -> Self {
        match interface {
            INTERFACE_TCP => Self::Tcp,
            INTERFACE_HTTP => Self::Http,
            _ => Self::Internal,
        }
    }
}

/** Low-cardinality query completion status bucket. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub(crate) enum MetricQueryStatus {
    Ok = 0,
    Error = 1,
    Cancelled = 2,
    Timeout = 3,
}

impl MetricQueryStatus {
    const COUNT: usize = 4;

    const ALL: [Self; Self::COUNT] = [Self::Ok, Self::Error, Self::Cancelled, Self::Timeout];

    /** Canonical snake_case label value. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
        }
    }

    /** Classify a query error strictly by its [`ErrorCode`]. */
    #[inline]
    pub(crate) fn from_error(error: &Error) -> Self {
        match error.error_code() {
            ErrorCode::QueryWasCancelled => Self::Cancelled,
            ErrorCode::TimeoutExceeded | ErrorCode::AsyncInsertTimeout => Self::Timeout,
            _ => Self::Error,
        }
    }

    /** Classify an execution outcome strictly by its [`ErrorCode`]. */
    #[inline]
    pub(crate) fn from_outcome(outcome: Result<(), &Error>) -> Self {
        match outcome {
            Ok(()) => Self::Ok,
            Err(error) => Self::from_error(error),
        }
    }
}

/** Low-cardinality error category bucket derived strictly from [`ErrorCategory`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub(crate) enum MetricErrorCategory {
    Sql = 0,
    Format = 1,
    Io = 2,
    Constraint = 3,
    Server = 4,
    ResourceLimit = 5,
}

impl MetricErrorCategory {
    const COUNT: usize = 6;

    const ALL: [Self; Self::COUNT] = [
        Self::Sql,
        Self::Format,
        Self::Io,
        Self::Constraint,
        Self::Server,
        Self::ResourceLimit,
    ];

    /** Canonical snake_case label value. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Format => "format",
            Self::Io => "io",
            Self::Constraint => "constraint",
            Self::Server => "server",
            Self::ResourceLimit => "resource_limit",
        }
    }

    /** Map [`ErrorCategory`] strictly without inspecting message text. */
    #[inline]
    pub(crate) fn from_category(category: ErrorCategory) -> Self {
        match category {
            ErrorCategory::Sql => Self::Sql,
            ErrorCategory::Format => Self::Format,
            ErrorCategory::Io => Self::Io,
            ErrorCategory::Constraint => Self::Constraint,
            ErrorCategory::Server => Self::Server,
            ErrorCategory::ResourceLimit => Self::ResourceLimit,
            _ => Self::Server,
        }
    }
}

/** Lock-free fixed-bucket histogram storing non-cumulative counts for monotonic snapshots. */
struct AtomicHistogram {
    /** Indices `0..14` match finite bounds; index `14` holds observations strictly above 60s. */
    buckets: [AtomicU64; 15],
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl AtomicHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    #[inline]
    fn observe(&self, duration_ns: u64) {
        let mut idx = QUERY_DURATION_BUCKETS_NS.len();
        for (i, &bound) in QUERY_DURATION_BUCKETS_NS.iter().enumerate() {
            if duration_ns <= bound {
                idx = i;
                break;
            }
        }
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(duration_ns, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Option<([u64; 14], u64, f64)> {
        // Quick skip for never-observed (kind, interface) tuples.
        if self.count.load(Ordering::Relaxed) == 0 {
            let mut any = false;
            for bucket in &self.buckets {
                if bucket.load(Ordering::Relaxed) > 0 {
                    any = true;
                    break;
                }
            }
            if !any {
                return None;
            }
        }
        let mut cumulative = [0u64; 14];
        let mut running = 0u64;
        for (i, slot) in cumulative.iter_mut().enumerate() {
            running = running.saturating_add(self.buckets[i].load(Ordering::Relaxed));
            *slot = running;
        }
        let total_count = running.saturating_add(self.buckets[14].load(Ordering::Relaxed));
        if total_count == 0 {
            return None;
        }
        let sum_seconds = (self.sum_nanos.load(Ordering::Relaxed) as f64) / 1_000_000_000.0;
        Some((cumulative, total_count, sum_seconds))
    }
}

/**
 * Lock-free, fixed-memory (~3.2 KiB) query telemetry registry shared by a server context
 * and all sessions opened from it.
 *
 * Disabled by default; call [`Self::enable`] when an observability exporter is active.
 */
pub(crate) struct QueryMetrics {
    enabled: AtomicBool,
    queries_total:
        [AtomicU64; MetricQueryStatus::COUNT * MetricQueryKind::COUNT * MetricInterface::COUNT],
    errors_by_category: [AtomicU64; MetricErrorCategory::COUNT],
    duration_histograms: [AtomicHistogram; MetricQueryKind::COUNT * MetricInterface::COUNT],
    rows_read_total: AtomicU64,
    bytes_read_total: AtomicU64,
    rows_written_total: AtomicU64,
    bytes_written_total: AtomicU64,
}

impl QueryMetrics {
    /** Create a zero-initialized registry in the disabled state. */
    pub(crate) fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            queries_total: std::array::from_fn(|_| AtomicU64::new(0)),
            errors_by_category: std::array::from_fn(|_| AtomicU64::new(0)),
            duration_histograms: std::array::from_fn(|_| AtomicHistogram::new()),
            rows_read_total: AtomicU64::new(0),
            bytes_read_total: AtomicU64::new(0),
            rows_written_total: AtomicU64::new(0),
            bytes_written_total: AtomicU64::new(0),
        }
    }

    /** Enable lock-free query telemetry recording. */
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::Release);
    }

    /** Return whether lock-free query telemetry recording is currently active. */
    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /**
     * Record one completed query with zero locks and zero heap allocations.
     *
     * No-op when [`Self::is_enabled`] is `false`.
     */
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub(crate) fn record_completed(
        &self,
        kind: MetricQueryKind,
        interface: MetricInterface,
        status: MetricQueryStatus,
        error_category: Option<MetricErrorCategory>,
        duration_ns: u64,
        rows_read: u64,
        bytes_read: u64,
        rows_written: u64,
        bytes_written: u64,
    ) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        let q_idx = ((status as usize) * MetricQueryKind::COUNT + (kind as usize))
            * MetricInterface::COUNT
            + (interface as usize);
        self.queries_total[q_idx].fetch_add(1, Ordering::Relaxed);
        if let Some(category) = error_category {
            self.errors_by_category[category as usize].fetch_add(1, Ordering::Relaxed);
        }
        let h_idx = (kind as usize) * MetricInterface::COUNT + (interface as usize);
        self.duration_histograms[h_idx].observe(duration_ns);
        if rows_read > 0 {
            self.rows_read_total.fetch_add(rows_read, Ordering::Relaxed);
        }
        if bytes_read > 0 {
            self.bytes_read_total
                .fetch_add(bytes_read, Ordering::Relaxed);
        }
        if rows_written > 0 {
            self.rows_written_total
                .fetch_add(rows_written, Ordering::Relaxed);
        }
        if bytes_written > 0 {
            self.bytes_written_total
                .fetch_add(bytes_written, Ordering::Relaxed);
        }
    }

    /** Capture a point-in-time [`QueryMetricsSnapshot`] combined with process-wide spill counters. */
    pub(crate) fn snapshot(&self) -> QueryMetricsSnapshot {
        let mut queries = Vec::new();
        for status in MetricQueryStatus::ALL {
            for kind in MetricQueryKind::ALL {
                for interface in MetricInterface::ALL {
                    let idx = ((status as usize) * MetricQueryKind::COUNT + (kind as usize))
                        * MetricInterface::COUNT
                        + (interface as usize);
                    let count = self.queries_total[idx].load(Ordering::Relaxed);
                    if count > 0 {
                        queries.push((
                            QueryCountKey {
                                status: status.as_str(),
                                kind: kind.as_str(),
                                interface: interface.as_str(),
                            },
                            count,
                        ));
                    }
                }
            }
        }

        let errors_by_category = std::array::from_fn(|i| {
            let category = MetricErrorCategory::ALL[i];
            (
                category.as_str(),
                self.errors_by_category[i].load(Ordering::Relaxed),
            )
        });

        let mut histograms = Vec::new();
        for kind in MetricQueryKind::ALL {
            for interface in MetricInterface::ALL {
                let idx = (kind as usize) * MetricInterface::COUNT + (interface as usize);
                if let Some((buckets, count, sum_seconds)) =
                    self.duration_histograms[idx].snapshot()
                {
                    histograms.push(QueryHistogramSnapshot {
                        kind: kind.as_str(),
                        interface: interface.as_str(),
                        buckets,
                        count,
                        sum_seconds,
                    });
                }
            }
        }

        QueryMetricsSnapshot {
            enabled: self.enabled.load(Ordering::Relaxed),
            queries,
            errors_by_category,
            histograms,
            rows_read_total: self.rows_read_total.load(Ordering::Relaxed),
            bytes_read_total: self.bytes_read_total.load(Ordering::Relaxed),
            rows_written_total: self.rows_written_total.load(Ordering::Relaxed),
            bytes_written_total: self.bytes_written_total.load(Ordering::Relaxed),
            spill: coordinator_exec::spill_bytes_snapshot(),
        }
    }
}

impl Default for QueryMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/** Point-in-time snapshot of the process-wide tracked server memory budget. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryMetricsSnapshot {
    /** Current bytes charged to the server memory tracker. */
    pub used: u64,
    /** Peak bytes observed on the server memory tracker. */
    pub peak: u64,
    /** Currently tracked bytes eligible for spilling to disk. */
    pub spillable: u64,
    /** Configured hard server memory limit in bytes (`0` means unlimited). */
    pub limit: u64,
}

/** Label triple identifying one completed query counter series. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QueryCountKey {
    pub status: &'static str,
    pub kind: &'static str,
    pub interface: &'static str,
}

/** Point-in-time cumulative Prometheus histogram snapshot for one `(kind, interface)` series. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QueryHistogramSnapshot {
    pub kind: &'static str,
    pub interface: &'static str,
    /** Cumulative counts aligned with [`QUERY_DURATION_BUCKETS_SEC`]. */
    pub buckets: [u64; 14],
    /** Total observation count (`le="+Inf"` and `_count`). */
    pub count: u64,
    /** Sum of all observed query durations in seconds (`_sum`). */
    pub sum_seconds: f64,
}

/** Point-in-time snapshot of query execution counters, error categories, histograms, and spill I/O. */
#[derive(Debug, Clone, PartialEq)]
pub struct QueryMetricsSnapshot {
    pub enabled: bool,
    pub queries: Vec<(QueryCountKey, u64)>,
    pub errors_by_category: [(&'static str, u64); 6],
    pub histograms: Vec<QueryHistogramSnapshot>,
    pub rows_read_total: u64,
    pub bytes_read_total: u64,
    pub rows_written_total: u64,
    pub bytes_written_total: u64,
    pub spill: SpillBytesSnapshot,
}

impl Default for QueryMetricsSnapshot {
    fn default() -> Self {
        Self {
            enabled: false,
            queries: Vec::new(),
            errors_by_category: std::array::from_fn(|i| (MetricErrorCategory::ALL[i].as_str(), 0)),
            histograms: Vec::new(),
            rows_read_total: 0,
            bytes_read_total: 0,
            rows_written_total: 0,
            bytes_written_total: 0,
            spill: SpillBytesSnapshot::default(),
        }
    }
}

/** Point-in-time count of currently executing SQL queries in the process. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunningQueriesSnapshot {
    pub total: usize,
}

/** Per-table storage summary emitted only when `include_tables` is enabled. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableStorageMetric {
    pub database: String,
    pub table: String,
    pub active_parts: u64,
    pub rows: u64,
    pub bytes: u64,
}

/** Point-in-time catalog, part, row, byte, and mutation summary across all user tables. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageMetricsSnapshot {
    pub databases: u64,
    pub tables: u64,
    pub active_parts: u64,
    pub inactive_parts: u64,
    pub total_rows: u64,
    pub total_bytes: u64,
    pub mutations_active: u64,
    pub mutations_pending_parts: u64,
    pub mutations_failed: u64,
    pub per_table: Vec<TableStorageMetric>,
}

/** Point-in-time snapshot of the asynchronous insert buffering queue. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AsyncInsertMetricsSnapshot {
    pub enabled: bool,
    pub active_buckets: u64,
    pub collecting_buckets: u64,
    pub flushing_buckets: u64,
    pub queued_rows: u64,
    pub queued_bytes: u64,
    pub memory_used_bytes: u64,
    pub memory_limit_bytes: u64,
    pub flushed_buckets_ok: u64,
    pub flushed_buckets_failed: u64,
    pub flushed_rows: u64,
    pub flushed_bytes: u64,
    pub queue_full_errors: u64,
    pub timeout_errors: u64,
}

/** Point-in-time buffer and flush metrics for one persistent system log table. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SystemLogBufferSnapshot {
    pub enabled: bool,
    pub buffered_rows: u64,
    pub max_buffer_rows: u64,
    pub dropped_rows_total: u64,
    pub flushed_rows_total: u64,
    pub flush_errors_total: u64,
}

/** Point-in-time metrics for both persistent system log buffers (`query_log` and `client_history`). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SystemLogMetricsSnapshot {
    pub query_log: SystemLogBufferSnapshot,
    pub client_history: SystemLogBufferSnapshot,
}

/** Point-in-time snapshot of the process background maintenance pool and database maintenance slots. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceMetricsSnapshot {
    pub threads: usize,
    pub capacity: usize,
    pub active: usize,
    pub queued_now: usize,
    pub queued_delayed: usize,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub tasks_retried: u64,
    pub db_active_tasks: usize,
    pub db_delayed_tasks: usize,
    pub db_stopped_tables: usize,
    pub db_all_stopped: bool,
}

/** Point-in-time refresh status breakdown across all materialized views. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MvRefreshMetricsSnapshot {
    pub scheduled: u64,
    pub running: u64,
    pub paused: u64,
    pub failed: u64,
    pub idle: u64,
    pub refreshes_total: u64,
    pub retries_total: u64,
}

/** Point-in-time snapshot of active local MVCC and distributed 2PC transactions. */
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TransactionMetricsSnapshot {
    pub active_local: u64,
    pub oldest_local_age_seconds: f64,
    pub active_distributed: u64,
    pub in_doubt_distributed: u64,
}

/** Point-in-time snapshot of cluster node health, replication streams, and Raft metastore state. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterMetricsSnapshot {
    pub is_readonly: bool,
    pub nodes: Vec<SystemNode>,
    pub replication: Vec<SystemReplicationStatus>,
    pub metastore: Vec<SystemMetastore>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_query_metrics_is_a_noop() {
        let metrics = QueryMetrics::new();
        assert!(!metrics.is_enabled());
        metrics.record_completed(
            MetricQueryKind::Select,
            MetricInterface::Http,
            MetricQueryStatus::Ok,
            None,
            5_000_000,
            100,
            2048,
            0,
            0,
        );
        let snap = metrics.snapshot();
        assert!(!snap.enabled);
        assert!(snap.queries.is_empty());
        assert!(snap.histograms.is_empty());
        assert_eq!(snap.rows_read_total, 0);
    }

    #[test]
    fn enabled_query_metrics_accumulates_counters_categories_and_monotonic_buckets() {
        let metrics = QueryMetrics::new();
        metrics.enable();
        metrics.record_completed(
            MetricQueryKind::Select,
            MetricInterface::Tcp,
            MetricQueryStatus::Ok,
            None,
            500_000, // 0.5ms -> bucket 0 (<= 0.001s)
            10,
            100,
            0,
            0,
        );
        metrics.record_completed(
            MetricQueryKind::Select,
            MetricInterface::Tcp,
            MetricQueryStatus::Error,
            Some(MetricErrorCategory::from_category(
                ErrorCode::UnknownTable.category(),
            )),
            90_000_000_000, // 90s -> overflow bucket (> 60s)
            0,
            0,
            0,
            0,
        );
        let snap = metrics.snapshot();
        assert!(snap.enabled);
        assert_eq!(snap.rows_read_total, 10);
        assert_eq!(snap.bytes_read_total, 100);
        assert_eq!(snap.errors_by_category[0], ("sql", 1));
        assert_eq!(snap.histograms.len(), 1);
        let hist = snap.histograms[0];
        assert_eq!(hist.kind, "select");
        assert_eq!(hist.interface, "tcp");
        assert_eq!(hist.buckets[0], 1);
        assert_eq!(hist.buckets[13], 1);
        assert_eq!(hist.count, 2);
        for pair in hist.buckets.windows(2) {
            assert!(pair[0] <= pair[1]);
        }
        assert!(hist.buckets[13] <= hist.count);
    }
}
