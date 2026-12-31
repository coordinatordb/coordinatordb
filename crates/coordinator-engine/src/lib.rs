#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use coordinator_types::{DataType, QueryResult, Result};
use std::path::Path;
use std::sync::Arc;

// The concrete engine and its per-kind statement handling live in submodules so a
// feature lands in its own file and this hub stays thin. `lib.rs` keeps only the
// `Engine` seam trait and the two named constructors the facade routes through.
mod access;
mod alter;
mod async_insert;
mod background;
pub mod backup;
mod context;
mod ctas;
mod database;
mod ddl;
mod dispatch;
mod engine;
mod memory;
mod metrics;
mod mv_refresh;
mod object_storage;
mod optimize;
mod prepared;
mod procedure;
mod query_log;
mod quota;
mod registry;
mod resolve;
mod scheduler;
mod search;
mod settings;
mod show;
mod stream;
mod system_db;
mod system_logs;
mod tx;

pub use async_insert::{
    AsyncInsertConfig, AsyncInsertFlushStats, DEFAULT_ASYNC_INSERT_HISTORY_SIZE,
    DEFAULT_ASYNC_INSERT_MAX_CONCURRENT_FLUSHES, DEFAULT_ASYNC_INSERT_MAX_QUEUE_MEMORY,
    MAX_ASYNC_INSERT_CONCURRENT_FLUSHES,
};
pub use backup::{
    BACKUP_MANIFEST_FILE, BACKUP_MANIFEST_VERSION, BackupCatalogManifest, BackupCompression,
    BackupDatabaseEntry, BackupDestinationLock, BackupDictionaryEntry, BackupFileEntry,
    BackupFileStorage, BackupFunctionEntry, BackupInlineFileEntry, BackupJobHandle, BackupJobPhase,
    BackupJobRegistration, BackupManifest, BackupMaterializedViewEntry, BackupOperation,
    BackupProcedureEntry, BackupRegistry, BackupScopeManifest, BackupSequenceEntry, BackupSettings,
    BackupSnapshotFileEntry, BackupState, BackupStatsManifest, BackupTableEntry,
    BackupTriggerEntry, BackupUnitEntry, BackupViewEntry, CLUSTER_BACKUP_FORMAT,
    CLUSTER_MANIFEST_FILE, ClusterBackupHandle, ClusterBackupManifest, ClusterShardManifestEntry,
    ONLINE_BACKUP_FORMAT, RestoreConflictMode, RestorePhase, RestoreSettings, ShardBackupOptions,
    ShardBackupReport, ShardRestoreOptions, ShardRestoreReport,
};
pub use context::{
    BootstrapCatalogExport, BootstrapSequenceInfo, BootstrapTableInfo, MetastoreAdmin, ReloadAdmin,
    ReplicationAdmin, ServerContext,
};
pub use coordinator_columns::Block;
pub use coordinator_files::BackupsConfig;
pub use coordinator_functions::ObjectStorageKind;
pub use coordinator_object_store::ObjectConnectionRegistry;
pub use coordinator_storage::{
    Bm25GlobalStats, Bm25TermStats, DistributedTableProvider, EngineCacheStats, EngineRegistry,
    ExchangeSource, ReplicationBootstrapMode, RowLocator, TableStatsSnapshot,
};
pub use metrics::{
    AsyncInsertMetricsSnapshot, ClusterMetricsSnapshot, MaintenanceMetricsSnapshot,
    MemoryMetricsSnapshot, MvRefreshMetricsSnapshot, QUERY_DURATION_BUCKETS_SEC, QueryCountKey,
    QueryHistogramSnapshot, QueryMetricsSnapshot, RunningQueriesSnapshot, SpillBytesSnapshot,
    StorageMetricsSnapshot, SystemLogBufferSnapshot, SystemLogMetricsSnapshot, TableStorageMetric,
    TransactionMetricsSnapshot,
};
pub use object_storage::EngineObjectStorage;
pub use registry::{builtin_registry, builtin_registry_with_config};
pub use scheduler::{ScheduledHandle, schedule_periodic};
pub use search::{
    MAX_SEARCH_SCATTER_BRANCHES, MAX_TWO_PHASE_FETCH_COLUMNS, MAX_TWO_PHASE_FETCH_ROWS,
    SearchScatterBranchInput, SearchScatterBranchOutput, SearchScatterOutput,
};
pub use settings::{
    CoordinatorGovernance, QUERY_SETTINGS, format_options_with_settings, is_query_setting,
    parse_query_setting, parse_query_setting_http,
};
pub use system_logs::{
    CLIENT_HISTORY_TABLE, ClientHistoryConfig, DEFAULT_CLIENT_HISTORY_FLUSH_BATCH_SIZE,
    DEFAULT_CLIENT_HISTORY_FLUSH_INTERVAL_MS, DEFAULT_CLIENT_HISTORY_TTL_DAYS,
    DEFAULT_MAX_CLIENT_HISTORY_ENTRIES,
    DEFAULT_MAX_CLIENT_HISTORY_ENTRIES as MAX_CLIENT_HISTORY_ENTRIES,
    DEFAULT_QUERY_LOG_FLUSH_BATCH_SIZE, DEFAULT_QUERY_LOG_FLUSH_INTERVAL_MS,
    DEFAULT_QUERY_LOG_MAX_BUFFER_ROWS, DEFAULT_QUERY_LOG_MAX_QUERY_TEXT_BYTES,
    DEFAULT_QUERY_LOG_MIN_DURATION_MS, DEFAULT_QUERY_LOG_TTL_DAYS,
    MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS, MIN_QUERY_LOG_FLUSH_INTERVAL_MS, QUERY_LOG_TABLE,
    QueryLogConfig,
};

// The owned component seams the engine routes through, re-exported so the whole
// route is nameable from one place. A concrete engine constructed in `open` /
// `open_in_memory` wires concrete implementations of these behind the `Engine`
// trait without changing the public surface.
pub use coordinator_catalog::access::{
    AccessMutation, AccessStore, AccountStatus, AuthMode, EffectiveProfile, EffectiveSettingRule,
    GrantTarget, GranteeKind, PasswordCredential, ProfileSettingEntry, ProfileSettingValue,
    QuotaInterval, QuotaIntervalMode, QuotaKeyType, QuotaLimits, QuotaRecord, RESERVED_NODE_USER,
    RowPolicyCommand, RowPolicyKey, RowPolicyMode, RowPolicyRecord, SettingWritability,
    SettingsProfileRecord, SqlAccessState, SubjectFilter, hash_password,
};
pub use coordinator_catalog::{Catalog, TableDef};
pub use coordinator_exec::{Executor, RowCursor};
pub use coordinator_plan::{
    ActiveRoleSet, ClusterStats, DEFAULT_DAG_BROADCAST_THRESHOLD_BYTES, DagGroupByMode,
    DagJoinMode, DagPlanConfig, DagStage, DistributedDag, ExchangeRouting, GatherSortKey,
    GrantObjectKind, OutputChannel, PlannerSettings, Privilege, SelectAccess, StageInput,
    StageOutput, StagePlacement, format_distributed_dag,
};
pub use coordinator_plan::{Plan, Planner};
pub use coordinator_sql::{
    BackupDestination, BackupStatement, Expr, RestoreStatement, Setting, Statement,
    StatementPrefix, TableFunctionArg, parse,
};
pub use coordinator_system::{
    ClientInfo, ConnectionSource, DistributedTransactionSource, INTERFACE_HTTP, INTERFACE_TCP,
    MetastoreSource, NodeSource, ProcessMetrics, QueryCancellation, QueryId, ReplicationSource,
    SystemConnection, SystemDistributedTransaction, SystemMetastore, SystemNode,
    SystemReplicationStatus, hostname, open_file_limit, process_metrics, thread_id,
};
pub use coordinator_types::{ExecutionIdentity, ParamValue, QueryParams};
pub use stream::{QueryStream, StreamBatch, StreamBlock, StreamMetadata};

/** Process maintenance, memory, part-cache, and default query-execution settings. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /** Threads in the process-wide maintenance pool. */
    pub background_threads: usize,
    /** Scheduled maintenance tasks per worker. */
    pub background_tasks_per_thread: usize,
    /** Bytes retained by each database's part-metadata cache; 0 retains none. */
    pub part_cache_bytes: usize,
    /** Bytes retained by each database's decompressed-block cache; 0 disables it. */
    pub uncompressed_cache_bytes: usize,
    /** Process-wide tracked-memory budget; 0 is unlimited. */
    pub max_server_memory: u64,
    /** Default query execution deadline in seconds; 0 is unlimited. */
    pub max_query_time: u64,
    /** Default bytes before ORDER BY spills to disk; 0 disables spilling. */
    pub max_sort_memory: u64,
    /** Default bytes before GROUP BY spills to disk; 0 disables spilling. */
    pub max_group_by_memory: u64,
    /** Named local disks, volumes, and storage policies. */
    pub storage: coordinator_files::StorageConfig,
    /** Maximum size in bytes of each `data-N.cdb` segment file (default 1 GiB). */
    pub max_segment_size: u64,
    /** Optional directory for the physical PITR recovery journal; `None` disables it. */
    pub recovery_journal: Option<std::path::PathBuf>,
    /** Configuration for the persistent `system.client_history` `ColumnStore` log table. */
    pub client_history: ClientHistoryConfig,
    /**
     * Configuration for the persistent `system.query_log` `ColumnStore` log table.
     *
     * Defaults to disabled in embedded `EngineConfig::default()` so library callers do not
     * get unexpected background log tables on disk; server mode (`coordinatordb serve`)
     * defaults to `QueryLogConfig::default()` (`enabled: true`).
     */
    pub query_log: QueryLogConfig,
    /** Configuration and default session settings for asynchronous insert buffering. */
    pub async_insert: AsyncInsertConfig,
    /** Server-level `<backups>` configuration governing online SQL `BACKUP` and `RESTORE`. */
    pub backups: coordinator_files::BackupsConfig,
    /**
     * When `true` (network server default), blocks `url()` from connecting to loopback,
     * RFC1918, CGNAT, and IPv6 ULA addresses to prevent SSRF. Link-local / cloud metadata
     * addresses are always blocked regardless of this flag.
     */
    pub block_private_url_networks: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            background_threads: 16,
            background_tasks_per_thread: 2,
            part_cache_bytes: 64 << 20,
            uncompressed_cache_bytes: 0,
            max_server_memory: 0,
            max_query_time: 0,
            max_sort_memory: 0,
            max_group_by_memory: 0,
            storage: coordinator_files::StorageConfig::default(),
            max_segment_size: coordinator_files::DEFAULT_MAX_SEGMENT_SIZE,
            recovery_journal: None,
            client_history: ClientHistoryConfig::default(),
            query_log: QueryLogConfig::disabled(),
            async_insert: AsyncInsertConfig::default(),
            backups: coordinator_files::BackupsConfig::default(),
            block_private_url_networks: false,
        }
    }
}

/**
 * The single engine interface the facade (`coordinator::Connection`) routes
 * through. Object-safe so the facade can hold `Box<dyn Engine>` and swap the
 * implementation behind this one stable seam without changing the public surface.
 *
 * The program methods parse the whole SQL text first, then run its `;`-separated
 * statements in order. Each statement commits on its own, so when a
 * statement fails the earlier ones stay committed and the later ones do not run.
 *
 * # Examples
 *
 * ```
 * use coordinator_engine::Engine;
 * use coordinator_types::{ErrorCode, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let mut db: Box<dyn Engine> = coordinator_engine::open_in_memory()?;
 * db.execute("CREATE TABLE t(id Int64 PRIMARY KEY)")?;
 * db.execute("INSERT INTO t VALUES (1), (1)")?; // sorting keys allow duplicate values
 * let err = db.execute("INSERT INTO t(missing) VALUES (1)").unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::UnknownColumn);
 *
 * // `query` returns the result set of the last statement that produced one.
 * let count = db.query("INSERT INTO t VALUES (2); SELECT count(*) FROM t")?;
 * assert_eq!(count.rows, [[Value::UInt64(3)]]); // count() is a UInt64
 * // No row-producing statement: an empty result set, not an error.
 * assert!(db.query("CREATE TABLE u(x Int64 NULL)")?.columns.is_empty());
 * # Ok(())
 * # }
 * ```
 */
pub trait Engine: Send {
    /** Return the shared state for lightweight sessions when this engine owns a server context. */
    fn server_context(&self) -> Option<ServerContext> {
        None
    }

    /**
     * Open a lightweight sibling session sharing the same [`ServerContext`], current
     * database, and access policy (used by streaming `INSERT ... SELECT` / `CTAS` when
     * source reading and local writing run concurrently).
     */
    fn open_sibling(&self) -> Result<Box<dyn Engine>> {
        Err(coordinator_types::Error::internal(
            "this engine does not support sibling sessions",
        ))
    }

    /**
     * Plan `sql` under the current snapshot (with optional `provider`) and return its
     * output `(columns, types)` without scanning table rows.
     */
    fn infer_select_schema(
        &mut self,
        _sql: &str,
        _settings: &[coordinator_sql::Setting],
        _provider: Option<Arc<dyn DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>)> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "schema inference is not supported by this engine",
        ))
    }

    /** Supply server metadata and transport cancellation until `finish_query`. */
    fn begin_query(&mut self, id: QueryId, client: ClientInfo, cancellation: QueryCancellation);

    /** Mark the response sent and remove the current process registration. */
    fn finish_query(&mut self);

    /** Request cancellation of a running query in this process. */
    fn cancel_query(&mut self, id: QueryId) -> bool;

    /** Install the SELECT authorization policy used by later statements. */
    fn set_select_access(&mut self, _access: std::sync::Arc<dyn coordinator_plan::SelectAccess>) {}

    /** Check write or administrative privileges for `statement` against the session access policy. */
    fn authorize_statement(&self, _statement: &coordinator_sql::Statement) -> Result<()> {
        Ok(())
    }

    /** Restore an independent request session over shared server state. */
    fn reset_for_request(
        &mut self,
        database: Option<&str>,
        access: Arc<dyn coordinator_plan::SelectAccess>,
    ) -> Result<()>;

    fn execute(&mut self, sql: &str) -> Result<()>;

    fn query(&mut self, sql: &str) -> Result<QueryResult>;

    fn query_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
    ) -> Result<QueryResult>;

    /** Register a prepared statement in this session under `name`. */
    fn prepare(&mut self, name: &str, sql: &str) -> Result<()>;

    /** Register a prepared statement with explicit declared parameter types. */
    fn prepare_typed(&mut self, name: &str, param_types: &[DataType], sql: &str) -> Result<()>;

    /** Execute a previously prepared statement with bound parameters. */
    fn execute_prepared(&mut self, name: &str, params: &QueryParams) -> Result<QueryResult>;

    /** Deallocate one prepared statement (`Some(name)`) or all (`None`). */
    fn deallocate_prepared(&mut self, name: Option<&str>) -> Result<()>;

    /** Execute a parameterized SQL program with bound positional/named parameters. */
    fn query_with_params(&mut self, sql: &str, params: &QueryParams) -> Result<QueryResult>;

    /** Execute a parameterized SQL program with bound parameters and request settings. */
    fn query_with_params_and_settings(
        &mut self,
        sql: &str,
        params: &QueryParams,
        settings: &[coordinator_sql::Setting],
    ) -> Result<QueryResult>;

    /** Execute one parameterized SQL statement as a typed pull stream. */
    fn query_stream_with_params<'a>(
        &'a mut self,
        sql: &str,
        params: &QueryParams,
    ) -> Result<Box<dyn QueryStream + 'a>>;

    /** Execute a validated statement prefix with bound parameters as a pull stream. */
    fn query_stream_prefix_with_params<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + 'a>>;

    /** Execute a validated statement prefix with request settings and bound parameters as a pull stream. */
    fn query_stream_prefix_with_settings_and_params<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let _ = settings;
        self.query_stream_prefix_with_params(prefix, params, read_only)
    }

    /** Execute a validated statement prefix with bound parameters and a distributed provider. */
    fn query_stream_prefix_with_params_and_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let _ = provider;
        self.query_stream_prefix_with_params(prefix, params, read_only)
    }

    /** Execute a validated statement prefix with request settings, bound parameters, and a distributed provider. */
    fn query_stream_prefix_with_settings_and_params_and_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        read_only: bool,
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let _ = provider;
        self.query_stream_prefix_with_settings_and_params(prefix, settings, params, read_only)
    }

    /**
     * Expand `EXECUTE name (args...)` into concrete SQL for distributed cluster routing.
     */
    fn expand_prepared_sql(&mut self, name: &str, args: &[coordinator_sql::Expr])
    -> Result<String>;

    /**
     * Expand a prepared statement with pre-bound `params` into concrete SQL for cluster routing.
     */
    fn expand_prepared_sql_with_params(&self, name: &str, params: &QueryParams) -> Result<String>;

    /**
     * Substitute `params` into `sql` and return concrete SQL for distributed cluster routing.
     */
    fn expand_parameterized_sql(&self, sql: &str, params: &QueryParams) -> Result<String>;

    /**
     * Execute `sql` with a statement-scoped [`DistributedTableProvider`] attached to the
     * session storage layer so user base-table scans read across cluster shards while
     * `system.*` and `TEMPORARY` tables remain strictly local.
     */
    fn query_with_distributed_provider(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<QueryResult> {
        let _ = provider;
        self.query_with_settings(sql, settings)
    }

    /** Execute a validated statement prefix as a pull stream with a distributed table provider. */
    fn query_stream_prefix_with_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let _ = provider;
        self.query_stream_prefix(prefix, read_only)
    }

    /** Execute a SQL statement as a columnar pull stream with a distributed table provider. */
    fn query_stream_with_distributed_provider<'a>(
        &'a mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let _ = provider;
        self.query_stream_with_settings(sql, settings)
    }

    /** Collect user base tables referenced by `sql` without reading local shard disk. */
    fn collect_select_user_tables(
        &mut self,
        _sql: &str,
        _settings: &[coordinator_sql::Setting],
        _params: &coordinator_types::QueryParams,
    ) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    /** Deterministically compile `sql` into a multi-stage [`DistributedDag`]. */
    fn plan_distributed_dag(
        &mut self,
        _sql: &str,
        _settings: &[coordinator_sql::Setting],
        _params: &coordinator_types::QueryParams,
        _cluster_stats: &ClusterStats,
        _dag_config: DagPlanConfig,
    ) -> Result<DistributedDag> {
        Err(coordinator_types::Error::internal(
            "plan_distributed_dag not implemented",
        ))
    }

    /** Compile `sql`, verify `expected_fingerprint`, and stream `stage_id` blocks. */
    #[allow(clippy::too_many_arguments)]
    fn execute_dag_stage_stream<'a>(
        &'a mut self,
        _sql: &str,
        _settings: &[coordinator_sql::Setting],
        _params: &coordinator_types::QueryParams,
        _cluster_stats: &ClusterStats,
        _dag_config: DagPlanConfig,
        _stage_id: u16,
        _expected_fingerprint: u64,
        _exchange_source: Option<Arc<dyn ExchangeSource>>,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        Err(coordinator_types::Error::internal(
            "execute_dag_stage_stream not implemented",
        ))
    }

    /** Look up the persistent [`TableDef`] of `db.name`, or `None` if absent. */
    fn table_def(&self, _db: &str, _name: &str) -> Option<TableDef> {
        None
    }

    /** Read local metadata-only row and byte totals for local table `db.name` without scanning disk. */
    fn table_storage_stats(
        &mut self,
        _db: &str,
        _name: &str,
    ) -> Result<Option<TableStatsSnapshot>> {
        Ok(None)
    }

    /**
     * Collect local BM25 corpus statistics `(total_docs, total_field_tokens, df(term))` for
     * `(column_name, query_text)` probes against `db.table` without scanning postings or payload
     * columns. Missing databases, tables, or full-text indexes yield `None`.
     */
    fn collect_bm25_term_stats(
        &mut self,
        _db: &str,
        _table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<Bm25TermStats>>> {
        Ok(vec![None; probes.len()])
    }

    /**
     * Execute one SQL statement with cluster-wide [`Bm25GlobalStats`] injected into query
     * execution for the duration of the call.
     */
    fn query_with_bm25_global_stats(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        _bm25_global_stats: Arc<Bm25GlobalStats>,
    ) -> Result<QueryResult> {
        self.query_with_settings(sql, settings)
    }

    /**
     * Execute one or more Phase-1 distributed search branches against a single consistent local
     * snapshot of `db.table`, optionally injecting global BM25 corpus statistics and pinning a
     * server-side snapshot lease for subsequent Phase-2 locator fetches.
     */
    #[allow(clippy::too_many_arguments)]
    fn execute_search_scatter(
        &mut self,
        _db: &str,
        _table: &str,
        _branches: &[SearchScatterBranchInput],
        _settings: &[coordinator_sql::Setting],
        _bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
        _pin_snapshot: bool,
        _snapshot_ttl_ms: u64,
    ) -> Result<SearchScatterOutput> {
        Err(coordinator_types::Error::internal(
            "execute_search_scatter not implemented",
        ))
    }

    /**
     * Materialize `columns` for `locators` in exact input order from the pinned server-side
     * search snapshot identified by `snapshot_token`.
     */
    fn fetch_rows_by_locator(
        &mut self,
        _snapshot_token: u64,
        _locators: &[RowLocator],
        _columns: &[usize],
        _release_snapshot: bool,
    ) -> Result<coordinator_columns::Block> {
        Err(coordinator_types::Error::internal(
            "fetch_rows_by_locator not implemented",
        ))
    }

    /** Idempotently release a pinned server-side search snapshot lease. */
    fn release_search_snapshot(&self, _snapshot_token: u64) -> bool {
        false
    }

    /** Active session-level cluster/shuffle `SET` overrides on this connection. */
    fn session_cluster_settings(&self) -> Vec<coordinator_sql::Setting> {
        Vec::new()
    }

    /** Active session-level `async_insert` `SET` overrides on this connection. */
    fn session_insert_settings(&self) -> Vec<coordinator_sql::Setting> {
        Vec::new()
    }

    /** Execute one statement and pull owned result batches until clean EOF. */
    fn query_stream_with_settings<'a>(
        &'a mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
    ) -> Result<Box<dyn QueryStream + 'a>>;

    /** Execute one read-only statement through the same streaming boundary. */
    fn query_stream_readonly<'a>(&'a mut self, sql: &str) -> Result<Box<dyn QueryStream + 'a>>;

    /** Execute an already parsed statement without parsing its first operator again. */
    fn query_stream_parsed<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        sql: &str,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + 'a>>;

    /** Execute a prefix whose trailing input was already validated by the transport. */
    fn query_stream_prefix<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + 'a>>;

    fn query_batch_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult>;

    /** Execute one decoded formatted batch, including an `input(...)` INSERT SELECT. */
    fn query_batch_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[String],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult>;

    /** Execute one raw-record `input(...)` batch without generating SQL text. */
    fn query_batch_raw_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[coordinator_fileformat::input::InputRecord],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult>;

    /** Execute one binary `input(...)` batch, retaining a partial record for the next call. */
    fn query_batch_bytes_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        data: &[u8],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult>;

    fn finish_batch(&mut self) -> Result<()>;

    fn abort_batch(&mut self);

    /**
     * Discard all unpublished batches of a streaming `INSERT` because of a concrete `error`,
     * recording that error into `system.query_log` without double-logging or misclassifying it
     * as `cancelled`.
     */
    fn abort_batch_with_error(
        &mut self,
        _prefix: &str,
        _format: &str,
        _error: &coordinator_types::Error,
    ) {
        self.abort_batch();
    }

    /**
     * Suppress or re-enable per-statement `system.query_log` emission on this session (used
     * by distributed coordinator paths that emit one outer query-log row for the client query).
     */
    fn set_suppress_query_log(&mut self, _suppress: bool) {}

    /**
     * Record a single completed coordinator-level query (such as Raft metastore DDL, remote
     * streaming INSERT, or multi-shard coordinator execution) into `system.query_log`.
     */
    #[allow(clippy::too_many_arguments)]
    fn record_external_query_log(
        &mut self,
        _duration: std::time::Duration,
        _sql: &str,
        _statement_kind: &'static str,
        _settings: &[coordinator_sql::Setting],
        _result_rows: u64,
        _result_bytes: u64,
        _extra_bytes_written: u64,
        _outcome: std::result::Result<(), &coordinator_types::Error>,
    ) {
    }

    /**
     * Ensure configured system log tables (such as `system.client_history`) exist and
     * start their periodic background flush schedule.
     */
    fn ensure_system_logs(&mut self) -> Result<()> {
        Ok(())
    }

    /** Flush all buffered system log tables to disk synchronously. */
    fn flush_system_logs(&self) -> Result<()> {
        Ok(())
    }

    /**
     * Record an error that failed in a transport layer before reaching SQL execution
     * (for example, a syntax error rejected during pre-routing parsing).
     */
    fn record_query_log_error(
        &mut self,
        _sql: &str,
        _statement_kind: &'static str,
        _error: &coordinator_types::Error,
    ) {
    }

    /** Total `system.query_log` rows dropped because the in-memory buffer reached `max_buffer_rows`. */
    fn query_log_dropped_rows(&self) -> u64 {
        0
    }

    /** Flush pending async inserts for `table` (`[db.]table`) or the entire queue (`None`). */
    fn flush_async_insert_queue(&mut self, _table: Option<&str>) -> Result<()> {
        Ok(())
    }

    /** Flush pending async inserts and return flushed bucket/row statistics. */
    fn flush_async_insert_queue_stats(
        &mut self,
        _table: Option<&str>,
    ) -> Result<AsyncInsertFlushStats> {
        Ok(AsyncInsertFlushStats::default())
    }

    /**
     * Load up to `limit` newest entries of `system.client_history` for `user`, oldest first.
     *
     * # Errors
     *
     * `IO_ERROR` or `FORMAT_ERROR` if stored history cannot be read.
     */
    fn load_client_history(&self, _user: &str, _limit: usize) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /**
     * Append `commands` to `system.client_history` for `user` in the session's current database.
     *
     * # Errors
     *
     * `IO_ERROR` or `FORMAT_ERROR` if stored history cannot be persisted.
     */
    fn append_client_history(
        &self,
        _user: &str,
        _commands: &[&str],
        _recorded_at: u64,
    ) -> Result<usize> {
        Ok(0)
    }

    /** The session's currently selected SQL database name. */
    fn current_database(&self) -> &str {
        "default"
    }

    /** Whether a session-local temporary table or view named `name` exists. */
    fn has_temporary_object(&self, _name: &str) -> bool {
        false
    }

    /** Whether `db.name` resolves to a persistent `VIEW` in the current catalog snapshot. */
    fn is_view(&self, _db: &str, _name: &str) -> bool {
        false
    }

    /** Whether `name` resolves to a persistent aggregate user-defined function (UDAF). */
    fn is_aggregate_udf(&self, _name: &str) -> bool {
        false
    }

    /** Whether this session currently has an open explicit transaction (`Active` or `Aborted`). */
    fn in_transaction(&self) -> bool {
        false
    }

    /** Whether this session's current transaction is in the `Aborted` state. */
    fn is_tx_aborted(&self) -> bool {
        false
    }

    /** Active distributed 2PC transaction ID bound to this session, if any. */
    fn active_dtx_id(&self) -> Option<u128> {
        None
    }

    /** Bind or clear the active distributed 2PC transaction ID on this session. */
    fn set_active_dtx_id(&mut self, _id: Option<u128>) {}

    /**
     * Phase 1 of distributed 2PC on this session: prepare local dirty storage engines and
     * persist `Prepared(gtx_id, local_tx_id)` in `tx_commit.log`. Returns `true` if dirty.
     */
    fn prepare_external_tx(
        &mut self,
        _gtx_id: u128,
        _lock_timeout: std::time::Duration,
    ) -> Result<bool> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "distributed 2PC prepare is not supported by this engine",
        ))
    }

    /** Phase 3 of distributed 2PC on this session: commit previously prepared engines. */
    fn commit_prepared_tx(&mut self) -> Result<()> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "distributed 2PC commit is not supported by this engine",
        ))
    }

    /** Abort a prepared (or active/aborted) transaction on this session. */
    fn abort_prepared_tx(&mut self) {}

    /**
     * Detach a `Prepared` distributed transaction during graceful shutdown without
     * rolling back durable on-disk prepared artifacts.
     */
    fn detach_prepared_tx(&mut self) {}

    /** Return the shared external S3/R2 connection registry for this engine. */
    fn object_connection_registry(&self) -> Option<Arc<ObjectConnectionRegistry>> {
        None
    }

    /**
     * List matched `(relative_key, size)` objects for an `s3Cluster` / `r2Cluster` call
     * using this session's authorization and `<connections>` registry.
     */
    fn list_cluster_object_keys(
        &self,
        _kind: coordinator_functions::ObjectStorageKind,
        _args: &[coordinator_sql::TableFunctionArg],
    ) -> Result<Vec<(String, u64)>> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "object storage cluster listing is not supported by this engine",
        ))
    }

    /** Execute a shard-local online backup into `<dest>/<opts.subpath>` (cluster Stage 3 hook). */
    fn execute_shard_backup(
        &mut self,
        _stmt: &coordinator_sql::BackupStatement,
        _opts: &ShardBackupOptions,
    ) -> Result<ShardBackupReport> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "shard-local online backup is not supported by this engine",
        ))
    }

    /** Execute a shard-local online restore from one or more slice subpaths (cluster Stage 3 hook). */
    fn execute_shard_restore(
        &mut self,
        _stmt: &coordinator_sql::RestoreStatement,
        _opts: &ShardRestoreOptions,
    ) -> Result<ShardRestoreReport> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "shard-local online restore is not supported by this engine",
        ))
    }

    /** Cancel a local backup/restore job by ID unconditionally (cluster Stage 3 hook). */
    fn kill_local_backup(&self, _backup_id: &str) -> Result<bool> {
        Ok(false)
    }

    /** Acquire an exclusive root `.backup.lock` at `dest` for a cluster backup job. */
    fn backup_acquire_lock(
        &self,
        _dest: &coordinator_sql::BackupDestination,
    ) -> Result<BackupDestinationLock> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "backup destination locking is not supported by this engine",
        ))
    }

    /** Atomically publish a coordinator-level manifest file (e.g. `cluster_backup.json`). */
    fn backup_write_manifest(
        &self,
        _dest: &coordinator_sql::BackupDestination,
        _rel_path: &str,
        _bytes: &[u8],
    ) -> Result<()> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "backup manifest write is not supported by this engine",
        ))
    }

    /** Read a backup manifest file from `dest`, returning `Ok(None)` if absent. */
    fn backup_read_manifest(
        &self,
        _dest: &coordinator_sql::BackupDestination,
        _rel_path: &str,
    ) -> Result<Option<Vec<u8>>> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "backup manifest read is not supported by this engine",
        ))
    }

    /** Best-effort removal of a relative prefix under `dest` (cluster abort cleanup). */
    fn backup_remove_prefix(
        &self,
        _dest: &coordinator_sql::BackupDestination,
        _rel_prefix: &str,
    ) -> Result<()> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "backup prefix removal is not supported by this engine",
        ))
    }

    /** Register a coordinator-level distributed backup/restore job in `system.backups`. */
    fn register_cluster_backup_job(
        &self,
        _reg: BackupJobRegistration,
    ) -> Result<ClusterBackupHandle> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "cluster backup job registration is not supported by this engine",
        ))
    }

    /** Authenticated username of this SQL session. */
    fn current_user(&self) -> &str {
        "default"
    }

    /** Whether this session user holds `Privilege::System` on `system.*`. */
    fn has_system_privilege(&self) -> bool {
        true
    }

    /** Return the shared [`AccessStore`] managing SQL RBAC and authentication for this engine. */
    fn access_store(&self) -> Option<Arc<AccessStore>> {
        None
    }

    /**
     * Bind the session's authenticated username (primarily for embedded callers and tests)
     * and reset active session roles to [`ActiveRoleSet::All`].
     */
    fn set_user(&mut self, _user: &str) {}

    /** Replace the session's active role set (`SET ROLE` programmatic hook). */
    fn set_active_roles(&mut self, _roles: ActiveRoleSet) {}

    /** Return the session's current [`ActiveRoleSet`]. */
    fn active_roles(&self) -> ActiveRoleSet {
        ActiveRoleSet::All
    }

    /**
     * Authorize, validate, and pre-hash a mutating SQL RBAC statement into a deterministic
     * [`AccessMutation`] for cluster Raft metastore replication.
     */
    fn prepare_access_mutation(
        &self,
        _statement: &coordinator_sql::Statement,
    ) -> Result<AccessMutation> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "SQL RBAC mutation preparation is not supported by this engine",
        ))
    }

    /**
     * Toggle whether this session skips quota and per-user concurrency accounting (set to
     * `true` on shard-forwarded inter-node requests where the coordinator already accounted
     * for the client query).
     */
    fn set_skip_quota_and_concurrency(&mut self, _skip: bool) {}

    /**
     * Acquire coordinator-level per-user concurrency and resource quota guards once for a
     * client statement routed through `coordinator-cluster`.
     */
    fn begin_coordinator_governance(
        &mut self,
        _settings: &[coordinator_sql::Setting],
        _statement: Option<&coordinator_sql::Statement>,
    ) -> Result<CoordinatorGovernance> {
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::UnsupportedFeature,
            "coordinator governance is not supported by this engine",
        ))
    }

    /** Release and record a [`CoordinatorGovernance`] acquired by [`Self::begin_coordinator_governance`]. */
    fn finish_coordinator_governance(
        &mut self,
        _guard: CoordinatorGovernance,
        _result_rows: u64,
        _error_code: Option<coordinator_types::ErrorCode>,
    ) {
    }

    /** Set the session's client-supplied `quota_key` (used by `KEYED BY CLIENT_KEY` quotas). */
    fn set_quota_key(&mut self, _quota_key: &str) {}
}

pub fn open(path: &Path) -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open(path)?))
}

/** Open `path` with process maintenance and part-cache `config`. */
pub fn open_with_config(path: &Path, config: EngineConfig) -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open_with_config(path, config)?))
}

/** Open `path` with `config` and the server registry exposed by `system.client_connections`. */
pub fn open_with_config_and_connections(
    path: &Path,
    config: EngineConfig,
    connections: Arc<dyn ConnectionSource>,
) -> Result<Box<dyn Engine>> {
    Ok(Box::new(
        engine::SqlEngine::open_with_config_and_connections(path, config, Some(connections))?,
    ))
}

pub fn open_with(path: &Path, registry: Arc<EngineRegistry>) -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open_with(path, registry)?))
}

/** Open a database over a custom [`coordinator_files::FileStore`] (e.g. a [`DiskRegistry`] with object disks). */
pub fn open_with_file_store(
    files: Arc<dyn coordinator_files::FileStore>,
    root: Option<std::path::PathBuf>,
    config: EngineConfig,
) -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open_with_file_store(
        files, root, config,
    )?))
}

pub fn open_in_memory() -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open_in_memory()?))
}

/**
 * [`open_in_memory`] with the table engines of `registry` instead of the built-in ones.
 *
 * # Errors
 *
 * Those of [`open_in_memory`].
 *
 * # Examples
 *
 * ```
 * use std::sync::Arc;
 * use coordinator_types::ErrorCode;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let mut db = coordinator_engine::open_in_memory_with(Arc::new(coordinator_engine::builtin_registry()))?;
 * let err = db.execute("CREATE TABLE t(a Int64) ENGINE = Nope").unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::UnknownStorage);
 * assert_eq!(err.message(), "unknown table engine: Nope");
 * # Ok(())
 * # }
 * ```
 */
pub fn open_in_memory_with(registry: Arc<EngineRegistry>) -> Result<Box<dyn Engine>> {
    Ok(Box::new(engine::SqlEngine::open_in_memory_with(registry)?))
}
