/*!
 * CoordinatorDB's public facade: typed query results and one connection API.
 *
 * A data directory contains several named databases. Each connection starts in
 * `default`; `CREATE DATABASE` adds a database and `USE` selects one for that connection.
 * Every statement executes independently. Table definitions persist as SQL metadata;
 * ColumnStore stores column parts and MemoryStore keeps RAM blocks with a durable journal.
 *
 * # Examples
 *
 * ```
 * use coordinator::{Connection, DataType, ErrorCode, Value};
 * # fn main() -> coordinator::Result<()> {
 * let mut db = Connection::open_in_memory()?;
 * db.execute("CREATE TABLE users(id Int64, name String) ORDER BY id;
 *             INSERT INTO users VALUES (1, 'ada'), (2, 'grace');")?;
 * let result = db.query("SELECT id, name FROM users ORDER BY id")?;
 * assert_eq!(result.columns, ["id", "name"]);
 * assert_eq!(result.types, [DataType::Int64, DataType::String]);
 * assert_eq!(result.rows[1], [Value::Int64(2), Value::string("grace")]);
 * let error = db.query("SELECT * FROM missing").unwrap_err();
 * assert_eq!(error.error_code(), ErrorCode::UnknownTable);
 * # Ok(())
 * # }
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub use coordinator_engine::{
    AccessMutation, AccessStore, AccountStatus, ActiveRoleSet, AsyncInsertConfig,
    AsyncInsertFlushStats, AsyncInsertMetricsSnapshot, AuthMode, BACKUP_MANIFEST_FILE,
    BACKUP_MANIFEST_VERSION, BackupCatalogManifest, BackupCompression, BackupDatabaseEntry,
    BackupDestination, BackupDestinationLock, BackupDictionaryEntry, BackupFileEntry,
    BackupFileStorage, BackupFunctionEntry, BackupInlineFileEntry, BackupJobHandle, BackupJobPhase,
    BackupJobRegistration, BackupManifest, BackupMaterializedViewEntry, BackupOperation,
    BackupProcedureEntry, BackupRegistry, BackupScopeManifest, BackupSequenceEntry, BackupSettings,
    BackupSnapshotFileEntry, BackupState, BackupStatement, BackupStatsManifest, BackupTableEntry,
    BackupTriggerEntry, BackupUnitEntry, BackupViewEntry, BackupsConfig, Block, Bm25GlobalStats,
    Bm25TermStats, BootstrapCatalogExport, BootstrapSequenceInfo, BootstrapTableInfo,
    CLUSTER_BACKUP_FORMAT, CLUSTER_MANIFEST_FILE, ClientHistoryConfig, ClientInfo,
    ClusterBackupHandle, ClusterBackupManifest, ClusterMetricsSnapshot, ClusterShardManifestEntry,
    ClusterStats, ConnectionSource, CoordinatorGovernance, DEFAULT_ASYNC_INSERT_HISTORY_SIZE,
    DEFAULT_ASYNC_INSERT_MAX_CONCURRENT_FLUSHES, DEFAULT_ASYNC_INSERT_MAX_QUEUE_MEMORY,
    DEFAULT_DAG_BROADCAST_THRESHOLD_BYTES, DEFAULT_QUERY_LOG_FLUSH_BATCH_SIZE,
    DEFAULT_QUERY_LOG_FLUSH_INTERVAL_MS, DEFAULT_QUERY_LOG_MAX_BUFFER_ROWS,
    DEFAULT_QUERY_LOG_MAX_QUERY_TEXT_BYTES, DEFAULT_QUERY_LOG_MIN_DURATION_MS,
    DEFAULT_QUERY_LOG_TTL_DAYS, DagGroupByMode, DagJoinMode, DagPlanConfig, DagStage,
    DistributedDag, DistributedTableProvider, DistributedTransactionSource, EffectiveProfile,
    EffectiveSettingRule, EngineCacheStats, EngineConfig, ExchangeRouting, ExchangeSource,
    ExecutionIdentity, GatherSortKey, GrantObjectKind, GrantTarget, GranteeKind, INTERFACE_HTTP,
    INTERFACE_TCP, MAX_ASYNC_INSERT_CONCURRENT_FLUSHES, MAX_CLIENT_HISTORY_ENTRIES,
    MAX_SEARCH_SCATTER_BRANCHES, MAX_TWO_PHASE_FETCH_COLUMNS, MAX_TWO_PHASE_FETCH_ROWS,
    MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS, MIN_QUERY_LOG_FLUSH_INTERVAL_MS,
    MaintenanceMetricsSnapshot, MemoryMetricsSnapshot, MetastoreAdmin, MetastoreSource,
    MvRefreshMetricsSnapshot, NodeSource, ONLINE_BACKUP_FORMAT, ObjectConnectionRegistry,
    ObjectStorageKind, OutputChannel, PasswordCredential, PlannerSettings, Privilege,
    ProcessMetrics, ProfileSettingEntry, ProfileSettingValue, QUERY_DURATION_BUCKETS_SEC,
    QUERY_LOG_TABLE, QUERY_SETTINGS, QueryCancellation, QueryCountKey, QueryHistogramSnapshot,
    QueryId, QueryLogConfig, QueryMetricsSnapshot, QueryStream, QuotaInterval, QuotaIntervalMode,
    QuotaKeyType, QuotaLimits, QuotaRecord, RESERVED_NODE_USER, ReloadAdmin, ReplicationAdmin,
    ReplicationBootstrapMode, ReplicationSource, RestoreConflictMode, RestorePhase,
    RestoreSettings, RestoreStatement, RowLocator, RowPolicyCommand, RowPolicyKey, RowPolicyMode,
    RowPolicyRecord, RunningQueriesSnapshot, ScheduledHandle, SearchScatterBranchInput,
    SearchScatterBranchOutput, SearchScatterOutput, SelectAccess, ServerContext,
    SettingWritability, SettingsProfileRecord, ShardBackupOptions, ShardBackupReport,
    ShardRestoreOptions, ShardRestoreReport, SpillBytesSnapshot, SqlAccessState, StageInput,
    StageOutput, StagePlacement, StatementPrefix, StorageMetricsSnapshot, StreamBatch, StreamBlock,
    StreamMetadata, SubjectFilter, SystemConnection, SystemDistributedTransaction,
    SystemLogBufferSnapshot, SystemLogMetricsSnapshot, SystemMetastore, SystemNode,
    SystemReplicationStatus, TableDef, TableStatsSnapshot, TableStorageMetric,
    TransactionMetricsSnapshot, format_distributed_dag, format_options_with_settings,
    hash_password, hostname, is_query_setting, open_file_limit, parse_query_setting,
    parse_query_setting_http, process_metrics, schedule_periodic, thread_id,
};
pub use coordinator_fileformat::options::{
    ArrowCompression, FormatOptions, MessagePackUuidFormat, ParquetCompression, RegexpValueFormat,
};
pub use coordinator_types::{
    BitmapValue, CONTAINER_FORMAT_WINDOW, ClusterVersion, DataType, Error, ErrorCategory,
    ErrorCode, ErrorQueryContext, FormatVersionWindow, PART_META_FORMAT_WINDOW, ParamValue,
    QueryParams, QueryResult, Result, Row, Value, WireCapabilities,
};

use coordinator_engine::Engine;
use std::path::Path;

/**
 * One SQL session over a shared data directory or an isolated in-memory catalog.
 *
 * Calls require mutable access, so a connection executes one statement at a time.
 * Connections to the same directory share its catalog and persistent table engines;
 * the current database, temporary tables and statement settings belong to the session.
 */
pub struct Connection {
    engine: Box<dyn Engine>,
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Connection>();
};

impl Connection {
    /**
     * Open or create a database directory and load its database and table metadata.
     *
     * Metadata and table data are stored inside rolling 1 GiB `data-N.cdb`
     * container files (`<db>-head.cdb` and `<db>-data-N.cdb`). The process holds
     * an exclusive OS lock on `system-head.cdb` while any connection uses the database.
     *
     * # Errors
     *
     * Returns `IO_ERROR` for filesystem failures, `DATABASE_IN_USE` when another
     * process owns the directory, or a format or definition error for corrupt metadata
     * or parts. An unknown table engine returns `UNKNOWN_STORAGE`.
     * `CONFIGURATION_ERROR` means the process maintenance pool or server-memory
     * budget was already configured with non-default settings by
     * [`open_with_config`](Connection::open_with_config).
     *
     * # Examples
     *
     * ```no_run
     * use coordinator::Connection;
     * let mut session = Connection::open(std::path::Path::new("data"))?;
     * session.execute("CREATE DATABASE IF NOT EXISTS analytics")?;
     * # Ok::<(), coordinator::Error>(())
     * ```
     */
    pub fn open(path: &Path) -> Result<Connection> {
        Ok(Connection {
            engine: coordinator_engine::open(path)?,
        })
    }

    /**
     * Open `path` with process maintenance, memory, cache, and query-default `config`.
     *
     * The first open fixes the process-wide maintenance pool and server-memory budget.
     * Later opens must use the same process settings; the part-cache capacity applies
     * to each database's cache. External thresholds and query timeout are defaults for
     * new connections and can be overridden through SQL `SET` and `SETTINGS`.
     *
     * # Errors
     *
     * Those of [`open`](Connection::open), or `CONFIGURATION_ERROR` when the pool or
     * server-memory budget was already initialized with different settings.
     */
    pub fn open_with_config(path: &Path, config: EngineConfig) -> Result<Connection> {
        Ok(Connection {
            engine: coordinator_engine::open_with_config(path, config)?,
        })
    }

    /**
     * Open `path` with `config` and expose the server's live `connections` registry
     * through `system.client_connections`. Embedded callers should use [`open_with_config`](Self::open_with_config).
     *
     * # Errors
     *
     * The same errors as [`open_with_config`](Self::open_with_config).
     */
    pub fn open_with_config_and_connections(
        path: &Path,
        config: EngineConfig,
        connections: std::sync::Arc<dyn ConnectionSource>,
    ) -> Result<Connection> {
        Ok(Connection {
            engine: coordinator_engine::open_with_config_and_connections(
                path,
                config,
                connections,
            )?,
        })
    }

    /** Return the shared server state for creating lightweight independent sessions. */
    pub fn server_context(&self) -> Result<ServerContext> {
        self.engine
            .server_context()
            .ok_or_else(|| Error::internal("this engine does not provide a shared server context"))
    }

    /** Open an isolated session over shared server state without reopening the database. */
    pub fn open_with_context(context: &ServerContext) -> Result<Connection> {
        Ok(Connection {
            engine: Box::new(context.connect()?),
        })
    }

    /**
     * Open a lightweight sibling session sharing this connection's [`ServerContext`],
     * selected database, and access policy.
     */
    pub fn open_sibling(&self) -> Result<Connection> {
        Ok(Connection {
            engine: self.engine.open_sibling()?,
        })
    }

    /**
     * Plan `sql` and return its `(columns, types)` without scanning any rows.
     */
    pub fn infer_select_schema(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        provider: Option<std::sync::Arc<dyn DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>)> {
        self.engine.infer_select_schema(sql, settings, provider)
    }

    /**
     * Create an isolated in-memory data directory, with `default` selected.
     *
     * ColumnStore remains the default engine and uses memory-backed files. Explicit
     * `ENGINE = MemoryStore` tables use the MemoryStore engine. Nothing survives the session.
     *
     * # Errors
     *
     * Returns initialization errors from the catalog or built-in engine registry, or
     * `CONFIGURATION_ERROR` when the process maintenance pool already has non-default
     * settings from [`open_with_config`](Connection::open_with_config).
     *
     * # Examples
     *
     * ```
     * let mut session = coordinator::Connection::open_in_memory()?;
     * assert_eq!(session.query("SELECT current_database()")?.rows[0][0], coordinator::Value::string("default"));
     * # Ok::<(), coordinator::Error>(())
     * ```
     */
    pub fn open_in_memory() -> Result<Connection> {
        Ok(Connection {
            engine: coordinator_engine::open_in_memory()?,
        })
    }

    /** Install the SELECT authorization policy used by later statements. */
    pub fn set_select_access(
        &mut self,
        access: std::sync::Arc<dyn coordinator_engine::SelectAccess>,
    ) {
        self.engine.set_select_access(access);
    }

    /**
     * Check write or administrative privileges for `statement` against the session access policy
     * without executing it.
     *
     * # Errors
     *
     * Returns `ACCESS_DENIED` when the session user lacks the required privilege.
     */
    pub fn authorize_statement(&self, statement: &coordinator_engine::Statement) -> Result<()> {
        self.engine.authorize_statement(statement)
    }

    /** Restore independent request state without reopening shared server state. */
    pub fn reset_for_request(
        &mut self,
        database: Option<&str>,
        access: std::sync::Arc<dyn coordinator_engine::SelectAccess>,
    ) -> Result<()> {
        self.engine.reset_for_request(database, access)
    }

    /**
     * Execute a SQL program and discard any result rows.
     *
     * The program is parsed before execution. Statements run in order and earlier
     * successful statements keep their effects if a later one fails. ColumnStore
     * and MemoryStore publish INSERT at statement completion. A failure discards the
     * unpublished statement parts or buffer, respectively.
     *
     * # Errors
     *
     * Returns the permanent code chosen where parsing, binding, constraint checking or
     * storage fails. Use `error_code()` to identify the cause; messages are descriptive.
     *
     * # Examples
     *
     * ```
     * let mut session = coordinator::Connection::open_in_memory()?;
     * session.execute("CREATE TABLE t(n Int64); INSERT INTO t VALUES (1), (2)")?;
     * let error = session.execute("INSERT INTO missing VALUES (3)").unwrap_err();
     * assert_eq!(error.error_code(), coordinator::ErrorCode::UnknownTable);
     * # Ok::<(), coordinator::Error>(())
     * ```
     */
    pub fn execute(&mut self, sql: &str) -> Result<()> {
        self.engine.execute(sql)
    }

    /**
     * Execute a SQL program and return its last query result, including column types.
     *
     * Rows have a specified order only when the query uses `ORDER BY`.
     *
     * # Returns
     *
     * The last statement that produces a query result, even if a later statement
     * produces none. A program without a query result returns empty column and row
     * vectors. Read `Value` representations using the matching type.
     *
     * # Errors
     *
     * The same parsing, binding, evaluation, constraint and storage errors as `execute`.
     *
     * # Examples
     *
     * ```
     * use coordinator::{Connection, DataType, Value};
     * # fn main() -> coordinator::Result<()> {
     * let mut session = Connection::open_in_memory()?;
     * let result = session.query("CREATE TABLE t(n Int32);
     *                             INSERT INTO t VALUES (3), (1), (2);
     *                             SELECT n FROM t ORDER BY n DESC")?;
     * assert_eq!(result.types, [DataType::Int32]);
     * assert_eq!(result.rows, [[Value::Int64(3)], [Value::Int64(2)], [Value::Int64(1)]]);
     * # Ok(())
     * # }
     * ```
     */
    pub fn query(&mut self, sql: &str) -> Result<QueryResult> {
        self.engine.query(sql)
    }

    /** Run SQL with request-level settings below the statement's own `SETTINGS`. */
    pub fn query_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
    ) -> Result<QueryResult> {
        self.engine.query_with_settings(sql, settings)
    }

    /**
     * Prepare a SQL statement in this session under `name` for repeated execution.
     *
     * # Errors
     *
     * - `PREPARED_STATEMENT_ALREADY_EXISTS` - `name` is already prepared in this session.
     * - `SYNTAX_ERROR` - `sql` is malformed or contains more than one statement.
     * - `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - invalid `{name:Type}` annotation.
     */
    pub fn prepare(&mut self, name: &str, sql: &str) -> Result<()> {
        self.engine.prepare(name, sql)
    }

    /**
     * Prepare a SQL statement with explicit declared positional parameter types.
     *
     * # Errors
     *
     * Same as [`Self::prepare`], plus `INVALID_PARAMETER_COUNT` if placeholders exceed `param_types`.
     */
    pub fn prepare_typed(&mut self, name: &str, param_types: &[DataType], sql: &str) -> Result<()> {
        self.engine.prepare_typed(name, param_types, sql)
    }

    /**
     * Execute a previously prepared statement with positional arguments.
     *
     * # Errors
     *
     * - `UNKNOWN_PREPARED_STATEMENT` - `name` is not prepared in this session.
     * - `INVALID_PARAMETER_COUNT` - wrong number of positional arguments.
     */
    pub fn execute_prepared(&mut self, name: &str, params: &[Value]) -> Result<QueryResult> {
        let bound = QueryParams::positional(params.iter().cloned());
        self.engine.execute_prepared(name, &bound)
    }

    /** Execute a previously prepared statement with full [`QueryParams`] (positional or named). */
    pub fn execute_prepared_params(
        &mut self,
        name: &str,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        self.engine.execute_prepared(name, params)
    }

    /** Remove one prepared statement from this session (`DEALLOCATE name`). */
    pub fn deallocate(&mut self, name: &str) -> Result<()> {
        self.engine.deallocate_prepared(Some(name))
    }

    /** Remove all prepared statements from this session (`DEALLOCATE ALL`). */
    pub fn deallocate_all(&mut self) -> Result<()> {
        self.engine.deallocate_prepared(None)
    }

    /**
     * Execute parameterized SQL with 1-based positional arguments (`?`, `$1`, `$2`, ...).
     *
     * # Errors
     *
     * - `UNKNOWN_QUERY_PARAMETER` - a placeholder index is missing from `params`.
     * - Any parsing, binding, authorization, or execution error.
     */
    pub fn query_with_params(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let bound = QueryParams::positional(params.iter().cloned());
        self.engine.query_with_params(sql, &bound)
    }

    /**
     * Execute parameterized SQL with named arguments (`:name`, `@name`, `{name:Type}`).
     *
     * # Errors
     *
     * - `UNKNOWN_QUERY_PARAMETER` - a named placeholder is missing from `params`.
     * - `CANNOT_CONVERT_TYPE` or a text-parse error - a `{name:Type}` coercion failed.
     */
    pub fn query_with_named_params(
        &mut self,
        sql: &str,
        params: &[(&str, Value)],
    ) -> Result<QueryResult> {
        let bound = QueryParams::named(params.iter().map(|(k, v)| ((*k).to_owned(), v.clone())));
        self.engine.query_with_params(sql, &bound)
    }

    /** Execute parameterized SQL with full [`QueryParams`] and request-level settings. */
    pub fn query_with_query_params(
        &mut self,
        sql: &str,
        params: &QueryParams,
        settings: &[coordinator_engine::Setting],
    ) -> Result<QueryResult> {
        self.engine
            .query_with_params_and_settings(sql, params, settings)
    }

    /** Execute one parameterized SQL statement with positional arguments as a typed pull stream. */
    pub fn query_stream_with_params(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Box<dyn QueryStream + '_>> {
        let bound = QueryParams::positional(params.iter().cloned());
        self.engine.query_stream_with_params(sql, &bound)
    }

    /** Execute one parameterized SQL statement with named arguments as a typed pull stream. */
    pub fn query_stream_with_named_params(
        &mut self,
        sql: &str,
        params: &[(&str, Value)],
    ) -> Result<Box<dyn QueryStream + '_>> {
        let bound = QueryParams::named(params.iter().map(|(k, v)| ((*k).to_owned(), v.clone())));
        self.engine.query_stream_with_params(sql, &bound)
    }

    /** Execute one parameterized SQL statement with full [`QueryParams`] as a pull stream. */
    pub fn query_stream_with_query_params(
        &mut self,
        sql: &str,
        params: &QueryParams,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.query_stream_with_params(sql, params)
    }

    /** Execute a validated statement prefix with bound [`QueryParams`] as a pull stream. */
    pub fn query_stream_prefix_with_params(
        &mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_prefix_with_params(prefix, params, read_only)
    }

    /** Execute a validated statement prefix with request settings and bound [`QueryParams`] as a pull stream. */
    pub fn query_stream_prefix_with_settings_and_params(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_engine::Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_prefix_with_settings_and_params(prefix, settings, params, read_only)
    }

    /** Execute a validated statement prefix with bound [`QueryParams`] and a distributed provider. */
    pub fn query_stream_prefix_with_params_and_distributed_provider(
        &mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
        provider: std::sync::Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_prefix_with_params_and_distributed_provider(
                prefix, params, read_only, provider,
            )
    }

    /** Execute a validated statement prefix with request settings, bound [`QueryParams`], and a distributed provider. */
    pub fn query_stream_prefix_with_settings_and_params_and_distributed_provider(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_engine::Setting],
        params: &QueryParams,
        read_only: bool,
        provider: std::sync::Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_prefix_with_settings_and_params_and_distributed_provider(
                prefix, settings, params, read_only, provider,
            )
    }

    /** Expand `EXECUTE name(args...)` into concrete SQL for distributed cluster routing. */
    pub fn expand_prepared_sql(
        &mut self,
        name: &str,
        args: &[coordinator_engine::Expr],
    ) -> Result<String> {
        self.engine.expand_prepared_sql(name, args)
    }

    /** Expand prepared `name` with pre-bound `params` into concrete SQL for cluster routing. */
    pub fn expand_prepared_sql_with_params(
        &self,
        name: &str,
        params: &QueryParams,
    ) -> Result<String> {
        self.engine.expand_prepared_sql_with_params(name, params)
    }

    /** Substitute `params` into `sql` and return concrete SQL for distributed cluster routing. */
    pub fn expand_parameterized_sql(&self, sql: &str, params: &QueryParams) -> Result<String> {
        self.engine.expand_parameterized_sql(sql, params)
    }

    /**
     * Run SQL with a statement-scoped [`DistributedTableProvider`] so user base-table scans
     * transparently stream from local and remote cluster shards.
     */
    pub fn query_with_distributed_provider(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        provider: std::sync::Arc<dyn DistributedTableProvider>,
    ) -> Result<QueryResult> {
        self.engine
            .query_with_distributed_provider(sql, settings, provider)
    }

    /** Execute a validated statement prefix as a pull stream with a distributed table provider. */
    pub fn query_stream_prefix_with_distributed_provider(
        &mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
        provider: std::sync::Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_prefix_with_distributed_provider(prefix, read_only, provider)
    }

    /** Execute a SQL statement as a columnar pull stream with a distributed table provider. */
    pub fn query_stream_with_distributed_provider(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        provider: std::sync::Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine
            .query_stream_with_distributed_provider(sql, settings, provider)
    }

    /** Collect every user base table `(db, table)` referenced by `sql` without reading disk. */
    pub fn collect_select_user_tables(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        params: &QueryParams,
    ) -> Result<Vec<(String, String)>> {
        self.engine
            .collect_select_user_tables(sql, settings, params)
    }

    /** Deterministically compile `sql` into a multi-stage [`DistributedDag`]. */
    pub fn plan_distributed_dag(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        params: &QueryParams,
        cluster_stats: &ClusterStats,
        dag_config: DagPlanConfig,
    ) -> Result<DistributedDag> {
        self.engine
            .plan_distributed_dag(sql, settings, params, cluster_stats, dag_config)
    }

    /** Compile `sql`, verify `expected_fingerprint`, and stream `stage_id` blocks. */
    #[allow(clippy::too_many_arguments)]
    pub fn execute_dag_stage_stream(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        params: &QueryParams,
        cluster_stats: &ClusterStats,
        dag_config: DagPlanConfig,
        stage_id: u16,
        expected_fingerprint: u64,
        exchange_source: Option<std::sync::Arc<dyn ExchangeSource>>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.execute_dag_stage_stream(
            sql,
            settings,
            params,
            cluster_stats,
            dag_config,
            stage_id,
            expected_fingerprint,
            exchange_source,
        )
    }

    /** Look up the persistent [`TableDef`] of `db.name`, or `None` if absent. */
    pub fn table_def(&self, db: &str, name: &str) -> Option<TableDef> {
        self.engine.table_def(db, name)
    }

    /** Read local metadata-only row and byte totals for `db.name` without scanning disk. */
    pub fn table_storage_stats(
        &mut self,
        db: &str,
        name: &str,
    ) -> Result<Option<TableStatsSnapshot>> {
        self.engine.table_storage_stats(db, name)
    }

    /**
     * Collect local BM25 corpus statistics `(total_docs, total_field_tokens, df(term))` for
     * `(column_name, query_text)` probes against `db.table` without scanning postings or
     * payload columns.
     *
     * # Returns
     *
     * One `Option<Bm25TermStats>` per probe in request order (`None` when the database, table,
     * or full-text index is absent on this node).
     *
     * # Errors
     *
     * Returns `INVALID_ARGUMENT` or `CANNOT_PARSE_TEXT` for malformed full-text queries, or
     * propagates deadline/cancellation and storage I/O errors.
     */
    pub fn collect_bm25_term_stats(
        &mut self,
        db: &str,
        table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<Bm25TermStats>>> {
        self.engine.collect_bm25_term_stats(db, table, probes)
    }

    /**
     * Execute one SQL statement with cluster-wide [`Bm25GlobalStats`] injected into the
     * statement runtime for global BM25 IDF scoring.
     *
     * # Errors
     *
     * Propagates all parse, planning, settings, and execution errors of
     * [`Self::query_with_settings`].
     */
    pub fn query_with_bm25_global_stats(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        bm25_global_stats: std::sync::Arc<Bm25GlobalStats>,
    ) -> Result<QueryResult> {
        self.engine
            .query_with_bm25_global_stats(sql, settings, bm25_global_stats)
    }

    /**
     * Execute one or more Phase-1 distributed search branches against a single consistent local
     * snapshot of `db.table`, optionally injecting global BM25 corpus statistics and pinning a
     * server-side snapshot lease for Phase-2 locator fetches.
     *
     * # Errors
     *
     * Returns `UNKNOWN_DATABASE` / `UNKNOWN_TABLE` if `db.table` is missing, or propagates
     * parse, planning, authorization, memory-limit, deadline, and storage errors.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn execute_search_scatter(
        &mut self,
        db: &str,
        table: &str,
        branches: &[SearchScatterBranchInput],
        settings: &[coordinator_engine::Setting],
        bm25_global_stats: Option<std::sync::Arc<Bm25GlobalStats>>,
        pin_snapshot: bool,
        snapshot_ttl_ms: u64,
    ) -> Result<SearchScatterOutput> {
        self.engine.execute_search_scatter(
            db,
            table,
            branches,
            settings,
            bm25_global_stats,
            pin_snapshot,
            snapshot_ttl_ms,
        )
    }

    /**
     * Materialize `columns` for `locators` in exact input order from a previously pinned
     * server-side search snapshot identified by `snapshot_token`.
     *
     * # Errors
     *
     * Returns `SEARCH_SNAPSHOT_EXPIRED` (`5014`) when `snapshot_token` is unknown, expired, or
     * evicted; `INVALID_ARGUMENT` for out-of-range column indices or batch sizes exceeding
     * [`MAX_TWO_PHASE_FETCH_ROWS`]; or memory/cancellation/storage errors.
     */
    pub fn fetch_rows_by_locator(
        &mut self,
        snapshot_token: u64,
        locators: &[RowLocator],
        columns: &[usize],
        release_snapshot: bool,
    ) -> Result<Block> {
        self.engine
            .fetch_rows_by_locator(snapshot_token, locators, columns, release_snapshot)
    }

    /**
     * Idempotently release a pinned server-side search snapshot lease.
     *
     * # Returns
     *
     * `true` if an active lease with `snapshot_token` was removed, `false` otherwise.
     */
    pub fn release_search_snapshot(&self, snapshot_token: u64) -> bool {
        self.engine.release_search_snapshot(snapshot_token)
    }

    /** Active session-level cluster/shuffle `SET` overrides on this connection. */
    pub fn session_cluster_settings(&self) -> Vec<coordinator_engine::Setting> {
        self.engine.session_cluster_settings()
    }

    /** Active session-level `async_insert` `SET` overrides on this connection. */
    pub fn session_insert_settings(&self) -> Vec<coordinator_engine::Setting> {
        self.engine.session_insert_settings()
    }

    /**
     * Execute one statement with default request settings and pull owned result batches.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` for empty or multi-statement input and preserves the engine's
     * code for planning, execution, memory, deadline, and cancellation failures.
     *
     * # Examples
     *
     * ```
     * let mut db = coordinator::Connection::open_in_memory()?;
     * let mut rows = db.query_stream("SELECT number FROM numbers(3)")?;
     * assert_eq!(rows.metadata().columns, ["number"]);
     * assert_eq!(rows.next_batch()?.unwrap().rows.len(), 3);
     * assert!(rows.next_batch()?.is_none());
     * # Ok::<(), coordinator::Error>(())
     * ```
     */
    pub fn query_stream(&mut self, sql: &str) -> Result<Box<dyn QueryStream + '_>> {
        self.query_stream_with_settings(sql, &[])
    }

    /**
     * Execute exactly one statement with request settings and expose its schema before
     * pulling bounded batches. A trailing `FORMAT` and its effective format options are
     * returned in the metadata. Dropping an unfinished SELECT cleans up its statement state.
     *
     * # Errors
     *
     * The same errors as [`query_stream`](Self::query_stream), plus invalid request settings.
     */
    pub fn query_stream_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.query_stream_with_settings(sql, settings)
    }

    /**
     * Execute one read-only statement and pull owned result batches.
     * The parsed statement kind enforces the restriction before dispatch.
     *
     * # Errors
     *
     * Returns `READ_ONLY` for a statement outside the read-only query surface and preserves
     * all parsing, planning, execution, deadline, and cancellation errors of `query_stream`.
     */
    pub fn query_stream_readonly(&mut self, sql: &str) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.query_stream_readonly(sql)
    }

    /** Execute an already parsed statement and pull owned result batches. */
    pub fn query_stream_parsed(
        &mut self,
        prefix: Option<StatementPrefix>,
        sql: &str,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.query_stream_parsed(prefix, sql, read_only)
    }

    /** Execute a statement prefix whose trailing input was already validated. */
    pub fn query_stream_prefix(
        &mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.engine.query_stream_prefix(prefix, read_only)
    }

    /** Execute one streaming INSERT batch and finish its statement only when asked. */
    pub fn query_batch_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_engine::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.engine.query_batch_with_settings(sql, settings, finish)
    }

    /** Execute one decoded formatted INSERT batch without assembling a temporary table. */
    pub fn query_batch_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[String],
        settings: &[coordinator_engine::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.engine
            .query_batch_records_with_settings(prefix, format, records, settings, finish)
    }

    /** Execute one raw-record INSERT batch without generating SQL text. */
    pub fn query_batch_raw_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[coordinator_fileformat::input::InputRecord],
        settings: &[coordinator_engine::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.engine
            .query_batch_raw_records_with_settings(prefix, format, records, settings, finish)
    }

    /** Execute one binary `input(...)` batch without buffering the whole payload. */
    pub fn query_batch_bytes_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        data: &[u8],
        settings: &[coordinator_engine::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.engine
            .query_batch_bytes_with_settings(prefix, format, data, settings, finish)
    }

    /**
     * Start a server query whose process row outlives execution until the response ends.
     * The transport cancellation remains effective even if it is set before statement registration.
     */
    pub fn begin_query(
        &mut self,
        id: QueryId,
        client: ClientInfo,
        cancellation: QueryCancellation,
    ) {
        self.engine.begin_query(id, client, cancellation);
    }

    /** Mark the current server response sent and remove its process row. */
    pub fn finish_query(&mut self) {
        self.engine.finish_query();
    }

    /** Request cancellation of a running query in this process. */
    pub fn cancel_query(&mut self, id: QueryId) -> bool {
        self.engine.cancel_query(id)
    }

    /** Publish all batches of the current streaming statement. */
    pub fn finish_batch(&mut self) -> Result<()> {
        self.engine.finish_batch()
    }

    /** Discard all unpublished batches of the current streaming statement. */
    pub fn abort_batch(&mut self) {
        self.engine.abort_batch();
    }

    /**
     * Discard all unpublished batches of a streaming `INSERT` because of `error`, recording
     * that error into `system.query_log` once with its real status and error code.
     */
    pub fn abort_batch_with_error(&mut self, prefix: &str, format: &str, error: &Error) {
        self.engine.abort_batch_with_error(prefix, format, error);
    }

    /**
     * Suppress or re-enable per-statement `system.query_log` emission on this session (used
     * by distributed coordinator paths that record one outer row for the client query).
     */
    pub fn set_suppress_query_log(&mut self, suppress: bool) {
        self.engine.set_suppress_query_log(suppress);
    }

    /**
     * Record a single completed coordinator-level query (such as Raft metastore DDL, remote
     * streaming INSERT, or multi-shard coordinator execution) into `system.query_log`.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn record_external_query_log(
        &mut self,
        duration: std::time::Duration,
        sql: &str,
        statement_kind: &'static str,
        settings: &[coordinator_engine::Setting],
        result_rows: u64,
        result_bytes: u64,
        extra_bytes_written: u64,
        outcome: std::result::Result<(), &Error>,
    ) {
        self.engine.record_external_query_log(
            duration,
            sql,
            statement_kind,
            settings,
            result_rows,
            result_bytes,
            extra_bytes_written,
            outcome,
        );
    }

    /**
     * Ensure configured persistent system log tables (such as `system.client_history`)
     * exist and start their periodic background flush schedule.
     */
    pub fn ensure_system_logs(&mut self) -> Result<()> {
        self.engine.ensure_system_logs()
    }

    /** Flush all buffered persistent system log tables synchronously. */
    pub fn flush_system_logs(&self) -> Result<()> {
        self.engine.flush_system_logs()
    }

    /**
     * Record a transport-level pre-execution error (such as a syntax error rejected before
     * SQL execution starts) into `system.query_log`.
     */
    pub fn record_query_log_error(
        &mut self,
        sql: &str,
        statement_kind: &'static str,
        error: &Error,
    ) {
        self.engine
            .record_query_log_error(sql, statement_kind, error);
    }

    /** Total `system.query_log` rows dropped because the in-memory buffer reached `max_buffer_rows`. */
    pub fn query_log_dropped_rows(&self) -> u64 {
        self.engine.query_log_dropped_rows()
    }

    /**
     * Synchronously flush pending asynchronous inserts for one `[db.]table` (`Some(name)`)
     * or across the entire server queue (`None`).
     *
     * # Errors
     *
     * Returns `UNKNOWN_DATABASE` or `UNKNOWN_TABLE` if `table` names a missing object.
     */
    pub fn flush_async_insert_queue(&mut self, table: Option<&str>) -> Result<()> {
        self.engine.flush_async_insert_queue(table)
    }

    /**
     * Synchronously flush pending asynchronous inserts and return the flushed bucket and
     * row counts (used by graceful server shutdown logging).
     *
     * # Errors
     *
     * Returns `UNKNOWN_DATABASE` or `UNKNOWN_TABLE` if `table` names a missing object.
     */
    pub fn flush_async_insert_queue_stats(
        &mut self,
        table: Option<&str>,
    ) -> Result<AsyncInsertFlushStats> {
        self.engine.flush_async_insert_queue_stats(table)
    }

    /**
     * Load up to `limit` newest entries of `system.client_history` for `user`, oldest first.
     *
     * # Errors
     *
     * `IO_ERROR` or `FORMAT_ERROR` if stored history cannot be read.
     */
    pub fn load_client_history(&self, user: &str, limit: usize) -> Result<Vec<String>> {
        self.engine.load_client_history(user, limit)
    }

    /**
     * Append `commands` to `system.client_history` for `user` in this connection's current database.
     *
     * # Errors
     *
     * `IO_ERROR` or `FORMAT_ERROR` if stored history cannot be persisted.
     */
    pub fn append_client_history(
        &self,
        user: &str,
        commands: &[&str],
        recorded_at: u64,
    ) -> Result<usize> {
        self.engine
            .append_client_history(user, commands, recorded_at)
    }

    /** Return the session's currently selected SQL database name. */
    pub fn current_database(&self) -> &str {
        self.engine.current_database()
    }

    /** Return whether a session-local temporary table or view named `name` exists. */
    pub fn has_temporary_object(&self, name: &str) -> bool {
        self.engine.has_temporary_object(name)
    }

    /** Return whether `db.name` resolves to a persistent `VIEW` in the current catalog snapshot. */
    pub fn is_view(&self, db: &str, name: &str) -> bool {
        self.engine.is_view(db, name)
    }

    /** Return whether `name` resolves to a persistent aggregate user-defined function (UDAF). */
    pub fn is_aggregate_udf(&self, name: &str) -> bool {
        self.engine.is_aggregate_udf(name)
    }

    /** Return whether this connection currently has an open explicit transaction (`Active` or `Aborted`). */
    pub fn in_transaction(&self) -> bool {
        self.engine.in_transaction()
    }

    /** Return whether this connection's current transaction is in the `Aborted` state. */
    pub fn is_tx_aborted(&self) -> bool {
        self.engine.is_tx_aborted()
    }

    /** Return the active distributed 2PC transaction ID bound to this connection, if any. */
    pub fn active_dtx_id(&self) -> Option<u128> {
        self.engine.active_dtx_id()
    }

    /** Bind or clear the active distributed 2PC transaction ID on this connection. */
    pub fn set_active_dtx_id(&mut self, id: Option<u128>) {
        self.engine.set_active_dtx_id(id);
    }

    /**
     * Execute Phase 1 (`PREPARE`) of a distributed 2PC transaction on this connection.
     *
     * Returns `Ok(true)` if durable prepared artifacts were written, or `Ok(false)` if
     * this shard was read-only (in which case the local transaction is released immediately).
     */
    pub fn prepare_external_tx(
        &mut self,
        gtx_id: u128,
        lock_timeout: std::time::Duration,
    ) -> Result<bool> {
        self.engine.prepare_external_tx(gtx_id, lock_timeout)
    }

    /** Execute Phase 3 (`COMMIT PREPARED`) of a distributed 2PC transaction on this connection. */
    pub fn commit_prepared_tx(&mut self) -> Result<()> {
        self.engine.commit_prepared_tx()
    }

    /** Abort a prepared (or active/aborted) distributed 2PC transaction on this connection. */
    pub fn abort_prepared_tx(&mut self) {
        self.engine.abort_prepared_tx();
    }

    /**
     * Detach a `Prepared` distributed 2PC transaction during graceful server shutdown
     * without erasing durable on-disk prepared artifacts needed for startup reconciliation.
     */
    pub fn detach_prepared_tx(&mut self) {
        self.engine.detach_prepared_tx();
    }

    /** Shared external S3/R2 connection registry (`<connections>`). */
    pub fn object_connection_registry(
        &self,
    ) -> Option<std::sync::Arc<coordinator_engine::ObjectConnectionRegistry>> {
        self.engine.object_connection_registry()
    }

    /** List matched `(key, size)` objects for an `s3Cluster` / `r2Cluster` call. */
    pub fn list_cluster_object_keys(
        &self,
        kind: coordinator_engine::ObjectStorageKind,
        args: &[coordinator_engine::TableFunctionArg],
    ) -> Result<Vec<(String, u64)>> {
        self.engine.list_cluster_object_keys(kind, args)
    }

    /** Execute a shard-local online backup into `<dest>/<opts.subpath>` (cluster Stage 3 hook). */
    pub fn execute_shard_backup(
        &mut self,
        stmt: &BackupStatement,
        opts: &ShardBackupOptions,
    ) -> Result<ShardBackupReport> {
        self.engine.execute_shard_backup(stmt, opts)
    }

    /** Execute a shard-local online restore from one or more slice subpaths (cluster Stage 3 hook). */
    pub fn execute_shard_restore(
        &mut self,
        stmt: &RestoreStatement,
        opts: &ShardRestoreOptions,
    ) -> Result<ShardRestoreReport> {
        self.engine.execute_shard_restore(stmt, opts)
    }

    /** Cancel a local backup/restore job by ID unconditionally (cluster Stage 3 hook). */
    pub fn kill_local_backup(&self, backup_id: &str) -> Result<bool> {
        self.engine.kill_local_backup(backup_id)
    }

    /** Acquire an exclusive root `.backup.lock` at `dest` for a cluster backup job. */
    pub fn backup_acquire_lock(&self, dest: &BackupDestination) -> Result<BackupDestinationLock> {
        self.engine.backup_acquire_lock(dest)
    }

    /** Atomically publish a coordinator-level manifest file (e.g. `cluster_backup.json`). */
    pub fn backup_write_manifest(
        &self,
        dest: &BackupDestination,
        rel_path: &str,
        bytes: &[u8],
    ) -> Result<()> {
        self.engine.backup_write_manifest(dest, rel_path, bytes)
    }

    /** Read a backup manifest file from `dest`, returning `Ok(None)` if absent. */
    pub fn backup_read_manifest(
        &self,
        dest: &BackupDestination,
        rel_path: &str,
    ) -> Result<Option<Vec<u8>>> {
        self.engine.backup_read_manifest(dest, rel_path)
    }

    /** Best-effort removal of a relative prefix under `dest` (cluster abort cleanup). */
    pub fn backup_remove_prefix(&self, dest: &BackupDestination, rel_prefix: &str) -> Result<()> {
        self.engine.backup_remove_prefix(dest, rel_prefix)
    }

    /** Register a coordinator-level distributed backup/restore job in `system.backups`. */
    pub fn register_cluster_backup_job(
        &self,
        reg: BackupJobRegistration,
    ) -> Result<ClusterBackupHandle> {
        self.engine.register_cluster_backup_job(reg)
    }

    /** Return the authenticated username bound to this SQL session. */
    pub fn current_user(&self) -> &str {
        self.engine.current_user()
    }

    /** Return whether this session user holds `Privilege::System` on `system.*`. */
    pub fn has_system_privilege(&self) -> bool {
        self.engine.has_system_privilege()
    }

    /** Return the shared durable [`AccessStore`] for this database. */
    pub fn access_store(&self) -> Result<std::sync::Arc<AccessStore>> {
        self.engine
            .access_store()
            .ok_or_else(|| Error::internal("this engine does not provide an access store"))
    }

    /**
     * Bind the authenticated username of this session (for embedded callers and tests)
     * and reset active session roles to [`ActiveRoleSet::All`].
     */
    pub fn set_user(&mut self, user: &str) {
        self.engine.set_user(user);
    }

    /** Replace the session's active role set (`SET ROLE` programmatic hook). */
    pub fn set_active_roles(&mut self, roles: ActiveRoleSet) {
        self.engine.set_active_roles(roles);
    }

    /** Return the session's current [`ActiveRoleSet`]. */
    pub fn active_roles(&self) -> ActiveRoleSet {
        self.engine.active_roles()
    }

    /**
     * Authorize, validate, and pre-hash a mutating SQL RBAC statement into a deterministic
     * [`AccessMutation`] for cluster Raft metastore replication.
     */
    pub fn prepare_access_mutation(
        &self,
        statement: &coordinator_engine::Statement,
    ) -> Result<AccessMutation> {
        self.engine.prepare_access_mutation(statement)
    }

    /**
     * Toggle whether this session skips quota and per-user concurrency enforcement (used on
     * shard-forwarded inter-node requests where the coordinator already accounted for the query).
     */
    pub fn set_skip_quota_and_concurrency(&mut self, skip: bool) {
        self.engine.set_skip_quota_and_concurrency(skip);
    }

    /**
     * Acquire coordinator-level per-user concurrency and resource quota guards once for a
     * client statement routed through `coordinator-cluster`.
     */
    pub fn begin_coordinator_governance(
        &mut self,
        settings: &[coordinator_engine::Setting],
        statement: Option<&coordinator_engine::Statement>,
    ) -> Result<CoordinatorGovernance> {
        self.engine
            .begin_coordinator_governance(settings, statement)
    }

    /** Release and record a [`CoordinatorGovernance`] acquired by [`Self::begin_coordinator_governance`]. */
    pub fn finish_coordinator_governance(
        &mut self,
        guard: CoordinatorGovernance,
        result_rows: u64,
        error_code: Option<ErrorCode>,
    ) {
        self.engine
            .finish_coordinator_governance(guard, result_rows, error_code);
    }

    /** Set the session's client-supplied `quota_key` (used by `KEYED BY CLIENT_KEY` quotas). */
    pub fn set_quota_key(&mut self, quota_key: &str) {
        self.engine.set_quota_key(quota_key);
    }
}
