/*! A connection over the server's shared Atomic catalog and independent table handles. */
use crate::async_insert::{
    AsyncInsertFlushStats, AsyncInsertQueue, AsyncInsertRequest, AsyncInsertService, FlushTrigger,
    WaiterSlot, concatenate_blocks, wait_on_slot,
};
use crate::background::MaintenanceUser;
use crate::context::ServerContext;
use crate::system_logs::SystemLogService;
use crate::{Engine, builtin_registry};
use coordinator_catalog::access::AccessStore;
use coordinator_catalog::{
    AtomicCatalog, Catalog, CatalogSnapshot, StorageBinder, TemporaryCatalog,
};
use coordinator_columns::{Block, BlockSchema};
use coordinator_exec::{
    Executor, PlannedFills, PlannedTtls, Reservation, Runtime, StreamingExecutor, row_bytes,
};
use coordinator_fileformat::input::InputRecord;
use coordinator_files::{DatabaseDir, DiskKind, DiskRegistry, FileStore, MemFiles, RecoveryFiles};
use coordinator_plan::{
    ActiveRoleSet, AllowAll, Plan, PlanNode, QueryPlanner, SelectAccess, StatementAccess,
};
use coordinator_sql::{StatementPrefix, parse};
use coordinator_storage::{
    EngineRegistry, FillCompilerSlot, StorageSession, StorageSet, TtlCompilerSlot,
};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, QueryParams, QueryResult, Result, Row,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/** Session state. Catalog snapshots cost one Arc clone; inserts take no catalog writer lock. */
pub struct SqlEngine {
    pub(crate) catalog: Arc<AtomicCatalog>,
    pub(crate) access_store: Arc<AccessStore>,
    pub(crate) snapshot: CatalogSnapshot,
    pub(crate) temporary: TemporaryCatalog,
    pub(crate) current: DatabaseId,
    pub(crate) current_name: Arc<str>,
    pub(crate) session: StorageSession,
    pub(crate) registry: Arc<EngineRegistry>,
    pub(crate) planner: QueryPlanner,
    pub(crate) access: Arc<dyn SelectAccess>,
    pub(crate) active_roles: ActiveRoleSet,
    pub(crate) executor: StreamingExecutor,
    pub(crate) rt: Runtime,
    pub(crate) request_defaults: coordinator_exec::QuerySettings,
    /** Live server-wide default settings shared with [`ServerContext`] for hot reload. */
    pub(crate) shared_request_defaults:
        Option<Arc<std::sync::RwLock<coordinator_exec::QuerySettings>>>,
    pub(crate) overridden_settings: HashSet<String>,
    /**
     * Saved pre-statement session `QuerySettings` while a statement-scoped settings
     * overlay (request settings or active `SETTINGS PROFILE`) is installed on `self.rt`.
     *
     * Transaction snapshots (`BEGIN`, `SAVEPOINT`) read from this slot and rollbacks
     * write back to it so temporary request/profile overlays never leak into session state
     * and failed `COMMIT` rollbacks are not overwritten when the overlay is popped.
     */
    pub(crate) statement_session_settings: Option<coordinator_exec::QuerySettings>,
    pub(crate) maintenance: Vec<MaintenanceUser>,
    input_batch: Option<InputBatch>,
    /** Keeps a SELECT plan alive while its externally pulled cursor borrows it. */
    pub(crate) stream_plan: Option<Plan>,
    /** External-input services shared by every planning probe of the running statement. */
    pub(crate) statement_input: Option<Arc<coordinator_functions::TableFunctionBindResources>>,
    /** Asynchronous insert buffering coordinator (absent on internal helper sessions). */
    pub(crate) async_inserts: Option<Arc<AsyncInsertService>>,
    /** Buffered persistent system log tables (absent on internal helper sessions). */
    pub(crate) system_logs: Option<Arc<SystemLogService>>,
    /** Periodic background driver for refreshable materialized views (absent on internal sessions). */
    pub(crate) mv_scheduler: Option<Arc<crate::mv_refresh::MaterializedViewScheduler>>,
    /** External S3/R2 `<connections>` provider shared across statements and `system.storage_connections`. */
    pub(crate) object_storage: Arc<crate::object_storage::EngineObjectStorage>,
    /** Server-level `<backups>` allowlists, concurrency, and history limits. */
    pub(crate) backups: Arc<coordinator_files::BackupsConfig>,
    /** Configured storage disks/volumes/policies (used for live object-disk prefix overlap checks). */
    pub(crate) storage_config: Arc<coordinator_files::StorageConfig>,
    /** Whether `url()` and inline object endpoints reject private/loopback networks (SSRF protection). */
    pub(crate) block_private_url_networks: bool,
    /** Late-bound server replication administration controller (absent on embedded connections). */
    pub(crate) replication_admin: Option<Arc<crate::context::SharedReplicationAdmin>>,
    /** Late-bound server Raft metastore administration controller (absent on standalone/embedded). */
    pub(crate) metastore_admin: Option<Arc<crate::context::SharedMetastoreAdmin>>,
    /** Late-bound server config/TLS hot-reload controller (absent on embedded connections). */
    pub(crate) reload_admin: Option<Arc<crate::context::SharedReloadAdmin>>,
    /** Internal server session (`apply_replicated_ddl` / system logs): bypasses replica read-only guard and log emission. */
    pub(crate) bypass_replication_guards: bool,
    /** Skip quota and per-user concurrency accounting on shard-forwarded inter-node requests. */
    pub(crate) skip_quota_and_concurrency: bool,
    /** When `true`, `run_with_statement_settings` transfers governance guards to `batch_governance`. */
    pub(crate) defer_batch_governance: bool,
    /** Governance guards held across chunks 1..N of an active multi-chunk streaming batch. */
    pub(crate) batch_governance: Option<crate::settings::BatchGovernance>,
    /** Cumulative local read rows observed while a `CoordinatorGovernance` guard is active. */
    pub(crate) coordinator_read_rows: Option<u64>,
    /** Explicit multi-statement transaction state machine (`Idle` / `Active` / `Aborted` / `Prepared`). */
    pub(crate) tx: crate::tx::SessionTxState,
    /** Active distributed transaction identifier coordinated by `coordinator-cluster`, if any. */
    pub(crate) active_dtx_id: Option<u128>,
    /** Session-local prepared statements registered via `PREPARE` or `Connection::prepare`. */
    pub(crate) prepared: HashMap<String, crate::prepared::PreparedStmt>,
    /** Active nested `CALL` / `DO` recursion depth (bounded by `MAX_CALL_DEPTH = 32`). */
    pub(crate) proc_call_depth: usize,
    /** Monotonic per-session sequence for unique internal `BEGIN ... EXCEPTION` savepoints. */
    pub(crate) proc_savepoint_seq: u64,
    /** In-flight single-statement telemetry and query-log accumulator (consumed once at statement end). */
    pub(crate) active_query_log: Option<crate::query_log::PendingQueryLog>,
    /** Explicit lifecycle state of an in-flight streaming batch's telemetry and `system.query_log` row. */
    pub(crate) batch_log: crate::query_log::BatchLogState,
    /** When `true`, suppress per-statement telemetry and `system.query_log` emission (used by coordinator fan-outs). */
    pub(crate) suppress_query_log: bool,
    /** Lock-free query telemetry registry shared across sessions of one server context. */
    pub(crate) metrics: Arc<crate::metrics::QueryMetrics>,
}

/** Explicit streaming input mode for `run_input_batch`. */
enum InputBatchMode {
    /** Standard synchronous streaming directly into `StorageSession`. */
    DirectStorage,
    /** Asynchronous buffering: validates chunks into canonical blocks and submits on `finish`. */
    AsyncBuffer(Box<AsyncBatchAccumulator>),
}

/** Captured per-statement async insert settings for a multi-chunk streaming `InputBatch`. */
#[derive(Clone, Copy)]
struct AsyncBatchSettings {
    wait_for_async_insert: bool,
    wait_timeout_sec: u64,
    max_data_size: u64,
    busy_timeout_ms: u64,
    stale_timeout_ms: u64,
}

/** Accumulator owned by [`InputBatchMode::AsyncBuffer`] across streaming chunks. */
struct AsyncBatchAccumulator {
    db_id: DatabaseId,
    db_name: String,
    table_id: u128,
    table_name: String,
    metadata_revision: u128,
    schema: Arc<BlockSchema>,
    settings: AsyncBatchSettings,
    blocks: Vec<Block>,
    total_bytes: u64,
    reservation: Reservation,
    mid_stream_waiters: Vec<Arc<WaiterSlot>>,
}

struct InputBatch {
    prefix: String,
    format: String,
    plan: Plan,
    decoder: coordinator_functions::NativeInputDecoder,
    mode: InputBatchMode,
}

enum BatchRecords<'a> {
    Text(&'a [String]),
    Raw(&'a [InputRecord]),
}

fn binary_input(format: &str) -> Result<bool> {
    Ok(coordinator_fileformat::format::InputFormat::resolve(format)?.uses_binary_input())
}

fn contains_ascii_icase(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return false;
    }
    h.windows(n.len())
        .any(|window| window.eq_ignore_ascii_case(n))
}

impl SqlEngine {
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with(Arc::new(builtin_registry()))
    }
    pub fn open_in_memory_with(registry: Arc<EngineRegistry>) -> Result<Self> {
        let config = crate::EngineConfig::default();
        Self::configure(&config)?;
        Self::open_files(Arc::new(MemFiles::new()), None, registry, config, false)
    }
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with(path, Arc::new(builtin_registry()))
    }
    pub fn open_with_config(path: &Path, config: crate::EngineConfig) -> Result<Self> {
        Self::configure(&config)?;
        Self::open_directory(
            path,
            Arc::new(crate::builtin_registry_with_config(config.clone())),
            config,
        )
    }
    pub fn open_with_config_and_connections(
        path: &Path,
        config: crate::EngineConfig,
        connections: Option<Arc<dyn coordinator_system::ConnectionSource>>,
    ) -> Result<Self> {
        let mut engine = Self::open_with_config(path, config)?;
        engine.rt.set_connection_source(connections);
        Ok(engine)
    }
    pub fn open_with(path: &Path, registry: Arc<EngineRegistry>) -> Result<Self> {
        let config = crate::EngineConfig::default();
        Self::configure(&config)?;
        Self::open_directory(path, registry, config)
    }
    /**
     * Open a database directly over a caller-constructed [`FileStore`] (for example, a
     * [`DiskRegistry`] combining local storage with an in-memory or custom object store).
     */
    pub fn open_with_file_store(
        files: Arc<dyn FileStore>,
        root: Option<std::path::PathBuf>,
        config: crate::EngineConfig,
    ) -> Result<Self> {
        Self::configure(&config)?;
        let has_root = root.is_some();
        let mut engine = Self::open_files(
            files,
            root,
            Arc::new(crate::builtin_registry()),
            config,
            true,
        )?;
        if has_root {
            engine.join_maintenance();
        }
        Ok(engine)
    }
    fn configure(config: &crate::EngineConfig) -> Result<()> {
        config.client_history.validate()?;
        config.query_log.validate()?;
        config.async_insert.validate()?;
        config.backups.validate(&config.storage)?;
        crate::background::configure_pool(
            config.background_threads,
            config.background_tasks_per_thread,
        )?;
        crate::memory::configure(config.max_server_memory)
    }
    fn open_directory(
        path: &Path,
        registry: Arc<EngineRegistry>,
        config: crate::EngineConfig,
    ) -> Result<Self> {
        config.storage.validate()?;
        let directory = Arc::new(DatabaseDir::open_with_segment_size(
            path,
            config.max_segment_size,
        )?);
        let mut additional = BTreeMap::new();
        let mut disk_paths = BTreeMap::new();
        for disk in &config.storage.disks {
            match &disk.kind {
                DiskKind::Local { path: disk_path } => {
                    std::fs::create_dir_all(disk_path).map_err(|error| {
                        Error::new(
                            ErrorCode::IoError,
                            format!(
                                "cannot create disk directory {}: {error}",
                                disk_path.display()
                            ),
                        )
                    })?;
                    disk_paths.insert(disk.name.clone(), disk_path.clone());
                    additional.insert(
                        disk.name.clone(),
                        Arc::new(DatabaseDir::open_with_segment_size(
                            disk_path,
                            config.max_segment_size,
                        )?) as Arc<dyn FileStore>,
                    );
                }
                DiskKind::S3(_) | DiskKind::R2(_) => {
                    let obj_store = coordinator_object_store::open_object_disk(
                        disk,
                        Arc::clone(directory.snapshots()),
                        Arc::clone(directory.caches()),
                        None,
                    )?;
                    additional.insert(disk.name.clone(), obj_store as Arc<dyn FileStore>);
                }
            }
        }
        let files = Arc::new(
            DiskRegistry::new(Arc::clone(&directory) as Arc<dyn FileStore>, additional)?
                .with_disk_paths(directory.dir().to_path_buf(), disk_paths)
                .with_volumes(config.storage.volumes())?
                .with_volume_thresholds(config.storage.volume_thresholds())
                .with_policies(config.storage.policies())?,
        );
        let mut engine = Self::open_files(
            files as Arc<dyn FileStore>,
            Some(directory.dir().to_path_buf()),
            registry,
            config,
            true,
        )?;
        directory.recover_once(|| {
            let scratch = coordinator_types::database_temp_dir(directory.dir(), "tmp");
            if scratch.exists() {
                std::fs::remove_dir_all(scratch)?;
            }
            crate::database::recover(&engine.snapshot, &engine.session)
        })?;
        coordinator_exec::warm_worker_pool();
        engine.join_maintenance();
        Ok(engine)
    }
    fn open_files(
        files: Arc<dyn FileStore>,
        root: Option<std::path::PathBuf>,
        registry: Arc<EngineRegistry>,
        config: crate::EngineConfig,
        persist_logs_on_shutdown: bool,
    ) -> Result<Self> {
        let planner = QueryPlanner::new();
        let files: Arc<dyn FileStore> = match config.recovery_journal.clone() {
            Some(journal_root) => {
                RecoveryFiles::new(files, Some(journal_root)) as Arc<dyn FileStore>
            }
            None => files,
        };
        files.caches().get_with(crate::memory::server_memory);
        let catalog = AtomicCatalog::open(
            Arc::clone(&files),
            root.clone(),
            Arc::clone(&registry) as Arc<dyn StorageBinder>,
            planner.column_type_inference(),
        )?;
        let access_store = AccessStore::open(Arc::clone(&files))?;
        let temporary = TemporaryCatalog::default();
        let snapshot = catalog.snapshot(DatabaseId::DEFAULT, &temporary);
        let current = snapshot
            .db_of_schema("default")?
            .unwrap_or(DatabaseId::DEFAULT);
        let current_name: Arc<str> = Arc::from("default");
        let snapshot = snapshot.in_database(current, Arc::clone(&current_name));
        let session = StorageSession::new(Arc::clone(&registry), Arc::clone(&files));
        let spill_root = root
            .as_ref()
            .map(|r| coordinator_types::database_temp_dir(r, "tmp"));
        let replication_admin = Arc::new(crate::context::SharedReplicationAdmin::default());
        let async_inserts = AsyncInsertService::new(
            config.async_insert.clone(),
            &catalog,
            &files,
            &registry,
            planner.clone(),
            spill_root.clone(),
            Arc::clone(&replication_admin),
        );
        let system_logs = SystemLogService::new(
            config.client_history.clone(),
            config.query_log.clone(),
            persist_logs_on_shutdown,
            &catalog,
            &files,
            &registry,
            planner.clone(),
        );
        let mv_scheduler = crate::mv_refresh::MaterializedViewScheduler::new(
            &catalog,
            &files,
            &registry,
            planner.clone(),
            spill_root.clone(),
        );
        mv_scheduler.ensure_scheduler_started();
        let request_defaults = coordinator_exec::QuerySettings {
            max_query_time: config.max_query_time,
            max_sort_memory: config.max_sort_memory,
            max_group_by_memory: config.max_group_by_memory,
            async_insert: config.async_insert.enabled,
            wait_for_async_insert: config.async_insert.wait_for_async_insert,
            wait_for_async_insert_timeout: config.async_insert.wait_for_async_insert_timeout_sec,
            async_insert_max_data_size: config.async_insert.max_data_size,
            async_insert_busy_timeout_ms: config.async_insert.busy_timeout_ms,
            async_insert_stale_timeout_ms: config.async_insert.stale_timeout_ms,
            ..coordinator_exec::QuerySettings::default()
        };
        let object_registry = Arc::new(
            coordinator_object_store::ObjectConnectionRegistry::from_configs(
                &config.storage.connections,
                None,
                config.block_private_url_networks,
            )?,
        );
        let object_storage = Arc::new(crate::object_storage::EngineObjectStorage::new(
            object_registry,
        ));
        let backup_registry = crate::backup::BackupRegistry::of(&*files);
        backup_registry.configure(
            config.backups.max_concurrent_jobs,
            config.backups.history_limit,
        );
        let mut rt = Runtime::with_config(crate::memory::server_memory(), request_defaults.clone());
        rt.set_sequence_files(Arc::clone(&files));
        rt.set_transaction_source(Some(crate::tx::TxRegistrySource::of(&*files)));
        rt.set_mv_refresh_source(Some(crate::mv_refresh::MvRefreshRegistry::of(&*files)));
        rt.set_async_insert_source(Some(async_inserts.queue_source()));
        rt.set_backup_source(Some(backup_registry));
        rt.set_access_source(Some(crate::access::AccessStoreSystemSource::from_store(
            Arc::clone(&access_store),
            crate::quota::QuotaTracker::of(&*files),
        )));
        rt.set_storage_connection_source(Some(
            Arc::clone(&object_storage) as Arc<dyn coordinator_system::StorageConnectionSource>
        ));
        if let Some(spill_root) = &spill_root {
            rt.set_spill_root(spill_root);
        }
        let access: Arc<dyn SelectAccess> = Arc::clone(&access_store) as Arc<dyn SelectAccess>;
        let mut engine = Self {
            catalog,
            access_store,
            snapshot,
            temporary,
            current,
            current_name,
            session,
            registry,
            planner,
            access,
            active_roles: ActiveRoleSet::All,
            executor: StreamingExecutor,
            rt,
            request_defaults,
            shared_request_defaults: None,
            overridden_settings: HashSet::new(),
            statement_session_settings: None,
            maintenance: Vec::new(),
            input_batch: None,
            stream_plan: None,
            statement_input: None,
            async_inserts: Some(async_inserts),
            system_logs,
            mv_scheduler: Some(mv_scheduler),
            object_storage,
            backups: Arc::new(config.backups),
            storage_config: Arc::new(config.storage),
            block_private_url_networks: config.block_private_url_networks,
            replication_admin: Some(replication_admin),
            metastore_admin: None,
            reload_admin: None,
            bypass_replication_guards: false,
            skip_quota_and_concurrency: false,
            defer_batch_governance: false,
            batch_governance: None,
            coordinator_read_rows: None,
            tx: crate::tx::SessionTxState::Idle,
            active_dtx_id: None,
            prepared: HashMap::new(),
            proc_call_depth: 0,
            proc_savepoint_seq: 0,
            active_query_log: None,
            batch_log: crate::query_log::BatchLogState::Idle,
            suppress_query_log: false,
            metrics: Arc::new(crate::metrics::QueryMetrics::new()),
        };
        engine.install_compilers();
        engine.sync_system_user_scope();
        if root.is_none() {
            engine.join_maintenance();
        }
        Ok(engine)
    }

    pub(crate) fn from_context(context: &ServerContext) -> Result<Self> {
        let shared = context.shared.as_ref();
        let access_store = Arc::clone(&shared.access_store);
        let temporary = TemporaryCatalog::default();
        let snapshot = shared.catalog.snapshot(DatabaseId::DEFAULT, &temporary);
        let current = snapshot
            .db_of_schema("default")?
            .unwrap_or(DatabaseId::DEFAULT);
        let current_name: Arc<str> = Arc::from("default");
        let snapshot = snapshot.in_database(current, Arc::clone(&current_name));
        let session = StorageSession::new(Arc::clone(&shared.registry), Arc::clone(&shared.files));
        let initial_defaults = shared
            .settings
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut rt = Runtime::with_config(crate::memory::server_memory(), initial_defaults.clone());
        rt.set_server_started_at(shared.started_at);
        if let Some(root) = &shared.spill_root {
            rt.set_spill_root(root);
        }
        rt.set_connection_source(shared.connections.clone());
        let nodes_source: Arc<dyn coordinator_system::NodeSource> = shared.nodes.clone();
        rt.set_node_source(Some(nodes_source));
        let repl_source: Arc<dyn coordinator_system::ReplicationSource> =
            shared.replication.clone();
        rt.set_replication_source(Some(repl_source));
        let meta_source: Arc<dyn coordinator_system::MetastoreSource> = shared.metastore.clone();
        rt.set_metastore_source(Some(meta_source));
        let dtx_source: Arc<dyn coordinator_system::DistributedTransactionSource> =
            shared.distributed_transactions.clone();
        rt.set_distributed_transaction_source(Some(dtx_source));
        rt.set_sequence_files(Arc::clone(&shared.files));
        rt.set_transaction_source(Some(crate::tx::TxRegistrySource::of(&*shared.files)));
        rt.set_mv_refresh_source(Some(crate::mv_refresh::MvRefreshRegistry::of(
            &*shared.files,
        )));
        rt.set_async_insert_source(Some(
            shared
                .async_inserts
                .as_ref()
                .map(|svc| svc.queue_source())
                .unwrap_or_else(|| {
                    AsyncInsertQueue::of_or_default(&*shared.files)
                        as Arc<dyn coordinator_system::AsyncInsertSource>
                }),
        ));
        rt.set_backup_source(Some(crate::backup::BackupRegistry::of(&*shared.files)));
        rt.set_access_source(Some(crate::access::AccessStoreSystemSource::from_store(
            Arc::clone(&access_store),
            crate::quota::QuotaTracker::of(&*shared.files),
        )));
        rt.set_storage_connection_source(Some(Arc::clone(&shared.object_storage)
            as Arc<dyn coordinator_system::StorageConnectionSource>));
        let access: Arc<dyn SelectAccess> = Arc::clone(&access_store) as Arc<dyn SelectAccess>;
        let mut engine = Self {
            catalog: Arc::clone(&shared.catalog),
            access_store,
            snapshot,
            temporary,
            current,
            current_name,
            session,
            registry: Arc::clone(&shared.registry),
            planner: shared.planner.clone(),
            access,
            active_roles: ActiveRoleSet::All,
            executor: StreamingExecutor,
            rt,
            request_defaults: initial_defaults,
            shared_request_defaults: Some(Arc::clone(&shared.settings)),
            overridden_settings: HashSet::new(),
            statement_session_settings: None,
            maintenance: Vec::new(),
            input_batch: None,
            stream_plan: None,
            statement_input: None,
            async_inserts: shared
                .async_inserts
                .as_ref()
                .map(AsyncInsertService::clone_owner),
            system_logs: shared
                .system_logs
                .as_ref()
                .map(SystemLogService::clone_owner),
            mv_scheduler: shared
                .mv_scheduler
                .as_ref()
                .map(crate::mv_refresh::MaterializedViewScheduler::clone_owner),
            object_storage: Arc::clone(&shared.object_storage),
            backups: Arc::clone(&shared.backups),
            storage_config: Arc::clone(&shared.storage_config),
            block_private_url_networks: shared.block_private_url_networks,
            replication_admin: Some(Arc::clone(&shared.replication_admin)),
            metastore_admin: Some(Arc::clone(&shared.metastore_admin)),
            reload_admin: Some(Arc::clone(&shared.reload_admin)),
            bypass_replication_guards: false,
            skip_quota_and_concurrency: false,
            defer_batch_governance: false,
            batch_governance: None,
            coordinator_read_rows: None,
            tx: crate::tx::SessionTxState::Idle,
            active_dtx_id: None,
            prepared: HashMap::new(),
            proc_call_depth: 0,
            proc_savepoint_seq: 0,
            active_query_log: None,
            batch_log: crate::query_log::BatchLogState::Idle,
            suppress_query_log: false,
            metrics: Arc::clone(&shared.metrics),
        };
        engine.sync_system_user_scope();
        Ok(engine)
    }

    /**
     * Create a lightweight internal session with full access and no maintenance or
     * scheduler ownership, used by background system log flushers and readers.
     */
    pub(crate) fn open_internal(
        catalog: Arc<AtomicCatalog>,
        files: Arc<dyn FileStore>,
        registry: Arc<EngineRegistry>,
        planner: QueryPlanner,
    ) -> Result<Self> {
        let access_store = AccessStore::open(Arc::clone(&files))?;
        let temporary = TemporaryCatalog::default();
        let snapshot = catalog.snapshot(DatabaseId::DEFAULT, &temporary);
        let current = snapshot
            .db_of_schema("default")?
            .unwrap_or(DatabaseId::DEFAULT);
        let current_name: Arc<str> = Arc::from("default");
        let snapshot = snapshot.in_database(current, Arc::clone(&current_name));
        let session = StorageSession::new(Arc::clone(&registry), Arc::clone(&files));
        let request_defaults = coordinator_exec::QuerySettings::default();
        let object_storage = Arc::new(crate::object_storage::EngineObjectStorage::new(Arc::new(
            coordinator_object_store::ObjectConnectionRegistry::empty(None, true)?,
        )));
        let mut rt = Runtime::with_config(crate::memory::server_memory(), request_defaults.clone());
        rt.set_sequence_files(Arc::clone(&files));
        rt.set_transaction_source(Some(crate::tx::TxRegistrySource::of(&*files)));
        rt.set_mv_refresh_source(Some(crate::mv_refresh::MvRefreshRegistry::of(&*files)));
        rt.set_async_insert_source(Some(AsyncInsertQueue::of_or_default(&*files)
            as Arc<dyn coordinator_system::AsyncInsertSource>));
        rt.set_backup_source(Some(crate::backup::BackupRegistry::of(&*files)));
        rt.set_access_source(Some(crate::access::AccessStoreSystemSource::from_store(
            Arc::clone(&access_store),
            crate::quota::QuotaTracker::of(&*files),
        )));
        rt.set_storage_connection_source(Some(
            Arc::clone(&object_storage) as Arc<dyn coordinator_system::StorageConnectionSource>
        ));
        let engine = Self {
            catalog,
            access_store,
            snapshot,
            temporary,
            current,
            current_name,
            session,
            registry,
            planner,
            access: Arc::new(AllowAll),
            active_roles: ActiveRoleSet::All,
            executor: StreamingExecutor,
            rt,
            request_defaults,
            shared_request_defaults: None,
            overridden_settings: HashSet::new(),
            statement_session_settings: None,
            maintenance: Vec::new(),
            input_batch: None,
            stream_plan: None,
            statement_input: None,
            async_inserts: None,
            system_logs: None,
            mv_scheduler: None,
            object_storage,
            backups: Arc::new(coordinator_files::BackupsConfig::default()),
            storage_config: Arc::new(coordinator_files::StorageConfig::default()),
            block_private_url_networks: true,
            replication_admin: None,
            metastore_admin: None,
            reload_admin: None,
            bypass_replication_guards: true,
            skip_quota_and_concurrency: true,
            defer_batch_governance: false,
            batch_governance: None,
            coordinator_read_rows: None,
            tx: crate::tx::SessionTxState::Idle,
            active_dtx_id: None,
            prepared: HashMap::new(),
            proc_call_depth: 0,
            proc_savepoint_seq: 0,
            active_query_log: None,
            batch_log: crate::query_log::BatchLogState::Idle,
            suppress_query_log: false,
            metrics: Arc::new(crate::metrics::QueryMetrics::new()),
        };
        engine.install_compilers();
        Ok(engine)
    }

    /**
     * Flush buffered rows for any persistent system log table (`client_history`, `query_log`)
     * referenced by `source` (resolving `EXECUTE <prepared>` to its prepared inner statement)
     * so authorized readers observe freshly completed entries immediately.
     */
    pub(crate) fn flush_system_logs_if_read(
        &self,
        statement: &coordinator_sql::Statement,
        source: &str,
    ) {
        if let coordinator_sql::Statement::Execute { name, .. } = statement {
            if let Some(prep) = self.prepared.get(name) {
                self.flush_system_logs_if_read(&prep.statement, &prep.source);
            }
            return;
        }
        if self.should_skip_read_flush(statement) {
            return;
        }
        let Some(logs) = self.system_logs.as_ref() else {
            return;
        };
        let user = self.rt.user();
        if logs.has_pending_client_history()
            && contains_ascii_icase(source, crate::system_logs::CLIENT_HISTORY_TABLE)
            && self.access.table_allowed_with_roles(
                user,
                &self.active_roles,
                coordinator_system::DATABASE,
                crate::system_logs::CLIENT_HISTORY_TABLE,
            )
        {
            let _ = logs.flush_with_components(
                crate::system_logs::SystemLogTarget::ClientHistory,
                &self.catalog,
                self.session.shared_files(),
                &self.registry,
                false,
            );
        }
        if logs.has_pending_query_log()
            && contains_ascii_icase(source, crate::system_logs::QUERY_LOG_TABLE)
            && self.access.table_allowed_with_roles(
                user,
                &self.active_roles,
                coordinator_system::DATABASE,
                crate::system_logs::QUERY_LOG_TABLE,
            )
        {
            let _ = logs.flush_with_components(
                crate::system_logs::SystemLogTarget::QueryLog,
                &self.catalog,
                self.session.shared_files(),
                &self.registry,
                false,
            );
        }
    }

    /** Flush all buffered system logs synchronously, optionally ensuring tables exist. */
    pub(crate) fn flush_system_logs_now(&self, ensure_empty_table: bool) -> Result<()> {
        self.flush_system_logs_target(crate::system_logs::SystemLogTarget::All, ensure_empty_table)
    }

    /** Flush one targeted system log table (or all) synchronously. */
    pub(crate) fn flush_system_logs_target(
        &self,
        target: crate::system_logs::SystemLogTarget,
        ensure_empty_table: bool,
    ) -> Result<()> {
        if let Some(logs) = self.system_logs.as_ref() {
            logs.flush_with_components(
                target,
                &self.catalog,
                self.session.shared_files(),
                &self.registry,
                ensure_empty_table,
            )?;
        }
        Ok(())
    }

    /** Synchronously flush pending async inserts targeting `table_id` (lock-free no-op when idle). */
    pub(crate) fn flush_async_insert_table(
        &self,
        table_id: u128,
        trigger: FlushTrigger,
    ) -> Result<AsyncInsertFlushStats> {
        let Some(service) = self.async_inserts.as_ref() else {
            return Ok(AsyncInsertFlushStats::default());
        };
        if !service.has_pending() {
            return Ok(AsyncInsertFlushStats::default());
        }
        service.flush_table_with_components(
            table_id,
            trigger,
            &self.catalog,
            self.session.shared_files(),
            &self.registry,
        )
    }

    /** Synchronously flush pending async inserts targeting any table in `db_id`. */
    pub(crate) fn flush_async_insert_database(
        &self,
        db_id: DatabaseId,
        trigger: FlushTrigger,
    ) -> Result<AsyncInsertFlushStats> {
        let Some(service) = self.async_inserts.as_ref() else {
            return Ok(AsyncInsertFlushStats::default());
        };
        if !service.has_pending() {
            return Ok(AsyncInsertFlushStats::default());
        }
        service.flush_database_with_components(
            db_id,
            trigger,
            &self.catalog,
            self.session.shared_files(),
            &self.registry,
        )
    }

    /** Synchronously flush all pending async inserts across all databases. */
    pub(crate) fn flush_async_insert_all(
        &self,
        trigger: FlushTrigger,
    ) -> Result<AsyncInsertFlushStats> {
        let Some(service) = self.async_inserts.as_ref() else {
            return Ok(AsyncInsertFlushStats::default());
        };
        if !service.has_pending() {
            return Ok(AsyncInsertFlushStats::default());
        }
        service.flush_all_with_components(
            trigger,
            &self.catalog,
            self.session.shared_files(),
            &self.registry,
        )
    }

    /**
     * Run a DDL/DML flush barrier for `table_id` and refresh the session's snapshot/handles
     * if any buffered or in-flight buckets were flushed outside an active transaction.
     */
    pub(crate) fn flush_async_insert_table_barrier(&mut self, table_id: u128) -> Result<()> {
        let had_pending = self
            .async_inserts
            .as_ref()
            .is_some_and(|svc| svc.has_pending());
        if !had_pending {
            return Ok(());
        }
        let _ = self.flush_async_insert_table(table_id, FlushTrigger::DdlBarrier)?;
        if !self.tx.is_active() && !self.session.has_participants() {
            self.session.end_statement();
            self.refresh_snapshot();
        }
        Ok(())
    }

    /** Run a DDL flush barrier for all tables in `db_id`. */
    pub(crate) fn flush_async_insert_database_barrier(&mut self, db_id: DatabaseId) -> Result<()> {
        let had_pending = self
            .async_inserts
            .as_ref()
            .is_some_and(|svc| svc.has_pending());
        if !had_pending {
            return Ok(());
        }
        let _ = self.flush_async_insert_database(db_id, FlushTrigger::DdlBarrier)?;
        if !self.tx.is_active() && !self.session.has_participants() {
            self.session.end_statement();
            self.refresh_snapshot();
        }
        Ok(())
    }

    /** Run a global flush barrier (e.g. before `REFRESH MATERIALIZED VIEW` / `POPULATE`). */
    pub(crate) fn flush_async_insert_all_barrier(&mut self) -> Result<()> {
        let had_pending = self
            .async_inserts
            .as_ref()
            .is_some_and(|svc| svc.has_pending());
        if !had_pending {
            return Ok(());
        }
        let _ = self.flush_async_insert_all(FlushTrigger::DdlBarrier)?;
        if !self.tx.is_active() && !self.session.has_participants() {
            self.session.end_statement();
            self.refresh_snapshot();
        }
        Ok(())
    }

    /** Best-effort DDL/DML barrier resolving `name` against the current snapshot. */
    pub(crate) fn flush_async_insert_table_by_name(
        &mut self,
        name: &coordinator_sql::QualifiedName,
    ) -> Result<()> {
        if !self
            .async_inserts
            .as_ref()
            .is_some_and(|svc| svc.has_pending())
        {
            return Ok(());
        }
        if let Ok(db) = self.alter_target_db(name)
            && db != DatabaseId::TEMPORARY
            && let Ok(Some(def)) = self.snapshot.table_in(db, &name.name)
        {
            let table_id = def.storage.table_id;
            self.flush_async_insert_table_barrier(table_id)?;
        }
        Ok(())
    }

    /**
     * Public-API flush helper backing `Connection::flush_async_insert_queue[_stats]`.
     * Accepts `None` (entire queue) or `Some("table")` / `Some("db.table")`.
     */
    pub(crate) fn flush_async_insert_queue_by_name(
        &mut self,
        table: Option<&str>,
    ) -> Result<AsyncInsertFlushStats> {
        let Some(raw) = table else {
            return self.flush_async_insert_all(FlushTrigger::ManualFlush);
        };
        let parsed = parse(&format!("SYSTEM FLUSH ASYNC INSERT QUEUE {raw}"))?;
        if parsed.statements.len() != 1 {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                format!("Invalid table name for async insert flush: {raw}"),
            ));
        }
        let Some(coordinator_sql::Statement::System {
            table: Some(qname), ..
        }) = parsed.statements.first()
        else {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                format!("Invalid table name for async insert flush: {raw}"),
            ));
        };
        self.refresh_snapshot();
        let db = self.alter_target_db(qname)?;
        let table_id = self
            .snapshot
            .table_in(db, &qname.name)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qname.name),
                )
            })?
            .storage
            .table_id;
        self.flush_async_insert_table(table_id, FlushTrigger::ManualFlush)
    }

    /**
     * Write a canonical table-schema `Block` synchronously through this session (used when
     * an oversized batch bypasses the queue under `wait_for_async_insert = 1`).
     */
    pub(crate) fn write_async_block_directly(
        &mut self,
        db_id: DatabaseId,
        table_id: u128,
        metadata_revision: u128,
        block: Block,
    ) -> Result<()> {
        let def = self
            .snapshot
            .table_by_uuid(table_id)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Table {table_id} no longer exists"),
                )
            })?;
        let mv_plan = self.planner.plan_incremental_mvs(
            &self.snapshot,
            db_id,
            &def,
            self.statement_input_resources(),
            Some(
                StorageSet {
                    session: &self.session,
                }
                .view(),
            ),
            self.planner_settings(),
        )?;
        coordinator_exec::execute_async_insert_blocks(
            db_id,
            table_id,
            metadata_revision,
            std::slice::from_ref(&block),
            &self.snapshot,
            StorageSet {
                session: &self.session,
            },
            mv_plan.as_ref(),
            &mut self.rt,
        )?;
        self.session.finish_statement()?;
        Ok(())
    }

    pub(crate) fn refresh_snapshot(&mut self) {
        let snapshot = if let Some(overlay) = self.tx.overlay() {
            overlay.snapshot(
                &self.catalog,
                self.current,
                Some(Arc::clone(&self.current_name)),
                &self.temporary,
            )
        } else {
            self.catalog.snapshot(self.current, &self.temporary)
        };
        if let Some(database) = snapshot.resolve_database(&self.current_name) {
            self.current = database;
        }
        self.snapshot = snapshot.in_database(self.current, Arc::clone(&self.current_name));
    }
    pub(crate) fn current_name(&self) -> &str {
        &self.current_name
    }

    pub(crate) fn statement_access(&self) -> StatementAccess<'_> {
        StatementAccess::with_roles(self.rt.user(), &self.active_roles, self.access.as_ref())
    }

    /** Restrict per-user and RBAC system tables and synchronize cached `current_roles()`. */
    pub(crate) fn sync_system_user_scope(&mut self) {
        let user = self.rt.user().to_owned();
        let can_view_system = self.access.statement_allowed_with_roles(
            &user,
            &self.active_roles,
            coordinator_plan::Privilege::System,
            coordinator_system::DATABASE,
            "*",
        );
        self.rt
            .set_system_user_scope((!can_view_system).then(|| user.clone()));
        let can_view_access = self.can_view_all_access();
        self.rt
            .set_access_user_scope((!can_view_access).then(|| user.clone()));
        let roles = self
            .access_store
            .active_roles_for(&user, &self.active_roles);
        self.rt.set_current_roles(roles);
    }

    /** Bind this session's authenticated username and reset active roles to `ALL`. */
    pub(crate) fn set_user(&mut self, user: &str) {
        let mut client = self.rt.client_info().clone();
        client.user = user.to_owned();
        self.rt.set_base_client_info(client);
        self.active_roles = ActiveRoleSet::All;
        self.overridden_settings.clear();
        // Keep session base at server defaults; `resolve_statement_base_settings` overlays the
        // live `EffectiveProfile` on every statement so role switches (`SET ROLE`) and profile
        // edits take effect immediately without stale defaults lingering in session state.
        let defaults = self.current_request_defaults();
        self.rt.set_query_settings(defaults);
        for entry in self.prepared.values_mut() {
            entry.cached_plan = None;
        }
        self.sync_system_user_scope();
    }

    /**
     * Return the session-level [`coordinator_exec::QuerySettings`] without any active
     * per-statement request or settings-profile overlay.
     */
    pub(crate) fn session_base_query_settings(&self) -> coordinator_exec::QuerySettings {
        self.statement_session_settings
            .as_ref()
            .unwrap_or_else(|| self.rt.query_settings())
            .clone()
    }

    /**
     * Restore session-level [`coordinator_exec::QuerySettings`] (for example on `ROLLBACK`,
     * `ROLLBACK TO SAVEPOINT`, or failed `COMMIT`), preserving any active statement overlay
     * until statement completion so nested rollbacks keep the current overlay and top-level
     * rollbacks publish the restored settings once the statement finishes.
     */
    pub(crate) fn restore_session_query_settings(
        &mut self,
        settings: coordinator_exec::QuerySettings,
    ) {
        if self.statement_session_settings.is_some() {
            self.statement_session_settings = Some(settings);
        } else {
            self.rt.set_query_settings(settings);
        }
    }

    /**
     * Format options for the current statement, with server confinement applied to
     * `protobuf_schema_root` whenever the database has a data directory.
     */
    pub(crate) fn statement_format_options(
        &self,
    ) -> coordinator_fileformat::options::FormatOptions {
        let mut options = self.rt.query_settings().format_options.clone();
        if let Some(root) = self.snapshot.data_path() {
            options.protobuf_schema_root = Some(root.join("user_files"));
        }
        options
    }

    pub(crate) fn statement_input_resources(
        &self,
    ) -> Arc<coordinator_functions::TableFunctionBindResources> {
        self.statement_input.clone().unwrap_or_else(|| {
            Arc::new(coordinator_functions::TableFunctionBindResources {
                format_options: self.statement_format_options(),
                spool_root: self.rt.temporary_root(),
                url: coordinator_functions::UrlConfig {
                    block_private_networks: self.block_private_url_networks,
                    ..Default::default()
                },
                memory: self.rt.memory().clone(),
                check: Some(self.rt.statement_check()),
                object_storage: Some(Arc::clone(&self.object_storage)
                    as Arc<dyn coordinator_functions::ObjectStorageProvider>),
                ..Default::default()
            })
        })
    }
    pub(crate) fn db_of_schema(&self, name: &str) -> Option<DatabaseId> {
        self.snapshot.db_of_schema(name).ok().flatten()
    }
    pub(crate) fn begin_statement_read(&mut self) -> Result<()> {
        self.refresh_snapshot();
        Ok(())
    }
    pub(crate) fn run_program(&mut self, sql: &str) -> Result<Option<QueryResult>> {
        self.run_program_with_settings(sql, &[])
    }

    pub(crate) fn run_program_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
    ) -> Result<Option<QueryResult>> {
        self.run_program_with_settings_and_params(sql, settings, &QueryParams::empty())
    }

    pub(crate) fn run_program_with_settings_and_params(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let ast = match parse(sql) {
            Ok(ast) => ast,
            Err(error) => {
                self.record_early_quota_error(&error);
                self.record_immediate_query_log_error(sql, "Unknown", &error);
                return Err(error);
            }
        };
        let mut last = None;
        for (statement, source) in ast.statements.iter().zip(&ast.statement_sources) {
            if let Some(result) = self.run_parsed_statement_with_settings_and_params(
                statement, source, settings, params,
            )? {
                last = Some(result);
            }
        }
        Ok(last)
    }

    pub(crate) fn run_parsed_statement_with_settings_and_params(
        &mut self,
        statement: &coordinator_sql::Statement,
        source: &str,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let session_settings = self.rt.query_settings().clone();
        let request: Vec<_> = settings
            .iter()
            .filter(|setting| !self.overridden_settings.contains(&setting.name))
            .cloned()
            .collect();
        self.active_query_log =
            crate::query_log::PendingQueryLog::start_statement(self, statement, source, &request);
        let (request_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, &request) {
                Ok(pair) => pair,
                Err(error) => {
                    self.record_early_quota_error(&error);
                    if let Some(log) = self.active_query_log.take() {
                        log.finish(
                            self.system_logs.as_ref(),
                            &self.metrics,
                            &self.rt,
                            Err(&error),
                        );
                    }
                    return Err(error);
                }
            };
        let apply_statement_base = !request.is_empty() || !effective_profile.is_empty();
        self.flush_system_logs_if_read(statement, source);
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if apply_statement_base {
            self.statement_session_settings = Some(session_settings);
            self.rt.set_query_settings(request_settings);
        }
        let ran = self.run_with_statement_settings(statement, source, &request, |engine| {
            let result = engine.run_statement_with_params(statement, source, params)?;
            engine.rt.check_deadline()?;
            Ok(result)
        });
        let mut settings_err = None;
        if apply_statement_base {
            let restored_session = self
                .statement_session_settings
                .take()
                .expect("statement_session_settings installed when apply_statement_base is true");
            match statement {
                coordinator_sql::Statement::Set(changes) if ran.is_ok() => {
                    match crate::settings::with_settings(restored_session, changes) {
                        Ok(updated) => self.rt.set_query_settings(updated),
                        Err(error) => settings_err = Some(error),
                    }
                }
                _ => self.rt.set_query_settings(restored_session),
            }
        }
        if let coordinator_sql::Statement::Set(changes) = statement
            && ran.is_ok()
            && settings_err.is_none()
        {
            self.overridden_settings
                .extend(changes.iter().map(|setting| setting.name.clone()));
        }
        if ran.is_err() || settings_err.is_some() {
            self.tx.mark_aborted(self.session.files());
        }
        self.session.abort_statement();
        if !self.tx.is_active() {
            self.settle_maintenance();
        }
        self.session.end_statement();
        self.session.unpin_snapshot();
        let cleanup = if self.tx.is_active() {
            Ok(false)
        } else {
            self.catalog.collect_dropped()
        };
        let final_result = match (ran, settings_err, cleanup) {
            (Err(error), _, _) => Err(error),
            (Ok(_), Some(error), _) => Err(error),
            (Ok(_), None, Err(error)) => Err(error),
            (Ok(result), None, Ok(_)) => Ok(result),
        };
        if let Some(mut log) = self.active_query_log.take() {
            match &final_result {
                Ok(Some(qr)) => {
                    log.add_query_result(qr);
                    log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(()));
                }
                Ok(None) => log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(())),
                Err(error) => log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                ),
            }
        }
        final_result
    }
    fn run_batch_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        let ast = match parse(sql) {
            Ok(ast) => ast,
            Err(error) => {
                self.finish_batch_log_with_error(sql, "Unknown", &error);
                return Err(error);
            }
        };
        if ast.statements.len() != 1 {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            self.finish_batch_log_with_error(sql, "Unknown", &error);
            return Err(error);
        }
        let statement = &ast.statements[0];
        let source = &ast.statement_sources[0];
        self.start_batch_log_if_needed(statement, source, settings);
        if let Err(error) = self.tx_check_allowed(statement) {
            self.finish_batch_log_with_error(
                source,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        }
        if let Err(error) = self.check_replication_writable(statement) {
            self.finish_batch_log_with_error(
                source,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        }
        let session_settings = self.rt.query_settings().clone();
        let (request_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, settings) {
                Ok(pair) => pair,
                Err(error) => {
                    self.record_early_quota_error(&error);
                    self.finish_batch_log_with_error(
                        source,
                        coordinator_sql::query_kind(statement),
                        &error,
                    );
                    return Err(error);
                }
            };
        let apply_statement_base = !settings.is_empty() || !effective_profile.is_empty();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if apply_statement_base {
            self.rt.set_query_settings(request_settings);
        }
        self.rt.defer_query_completion(!finish);
        self.defer_batch_governance = !finish;
        let ran = self.run_with_statement_settings(statement, source, settings, |engine| {
            engine.run_statement_with_finish(statement, source, finish)
        });
        self.defer_batch_governance = false;
        if ran.is_err() {
            self.tx.mark_aborted(self.session.files());
        }
        if ran.is_err() || finish {
            let extra_rows = match &ran {
                Ok(Some(qr)) => qr.rows.len() as u64,
                _ => 0,
            };
            self.finish_batch_governance(extra_rows, ran.as_ref().err().map(Error::error_code));
            self.rt.finish_batch_query();
        }
        if apply_statement_base {
            self.rt.set_query_settings(session_settings);
        }
        if ran.is_err() || finish {
            self.session.abort_statement();
            if !self.tx.is_active() {
                self.settle_maintenance();
            }
            self.session.end_statement();
        }
        self.session.unpin_snapshot();
        let cleanup = if self.tx.is_active() {
            Ok(false)
        } else {
            self.catalog.collect_dropped()
        };
        let final_result = match (ran, cleanup) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(result), Ok(_)) => Ok(result),
        };
        if let Ok(Some(qr)) = &final_result
            && let Some(log) = self.batch_log.active_mut()
        {
            log.add_query_result(qr);
        }
        if (final_result.is_err() || finish)
            && let Some(log) = self.batch_log.take_for_emit()
        {
            match &final_result {
                Ok(_) => log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(())),
                Err(error) => log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                ),
            }
        }
        let result = final_result?;
        Ok(result.unwrap_or_else(|| QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        }))
    }

    fn run_batch_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[String],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_records(
            prefix,
            format,
            BatchRecords::Text(records),
            settings,
            finish,
        )
    }

    fn run_batch_raw_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[InputRecord],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_records(prefix, format, BatchRecords::Raw(records), settings, finish)
    }

    fn run_batch_records(
        &mut self,
        prefix: &str,
        format: &str,
        records: BatchRecords<'_>,
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        let sql = format!("{prefix} FORMAT {format}");
        let ast = match parse(&sql) {
            Ok(ast) => ast,
            Err(error) => {
                self.finish_batch_log_with_error(&sql, "Unknown", &error);
                return Err(error);
            }
        };
        if ast.statements.len() != 1 {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            self.finish_batch_log_with_error(&sql, "Unknown", &error);
            return Err(error);
        }
        let statement = &ast.statements[0];
        if matches!(
            statement,
            coordinator_sql::Statement::Insert(insert)
                if matches!(&insert.source, coordinator_sql::InsertSource::SelectWithFormat(_, _))
        ) {
            self.run_input_batch(statement, prefix, format, records, None, settings, finish)
        } else {
            if format.eq_ignore_ascii_case("sql_values") {
                self.input_batch = None;
                let records = match records {
                    BatchRecords::Text(records) => records.to_vec(),
                    BatchRecords::Raw(records) => match records
                        .iter()
                        .map(|record| match record {
                            InputRecord::Text(record) => Ok(record.clone()),
                            InputRecord::Fields(_) => Err(Error::internal(
                                "delimited fields reached the sql_values protocol adapter",
                            )),
                            InputRecord::Line(_) => Err(Error::internal(
                                "line records reached the sql_values protocol adapter",
                            )),
                        })
                        .collect::<Result<Vec<_>>>()
                    {
                        Ok(records) => records,
                        Err(error) => {
                            self.finish_batch_log_with_error(
                                &sql,
                                coordinator_sql::query_kind(statement),
                                &error,
                            );
                            return Err(error);
                        }
                    },
                };
                if records.is_empty() {
                    if !finish {
                        if let Err(error) = self.tx_check_allowed(statement) {
                            self.finish_batch_log_with_error(
                                &sql,
                                coordinator_sql::query_kind(statement),
                                &error,
                            );
                            return Err(error);
                        }
                        // Pre-flight probe used by TCP/HTTP streaming INSERTs to check whether
                        // an empty `sql_values` batch starts an `input(...)` pipeline; not a
                        // failed user query (real `VALUES` chunks follow immediately).
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "sql_values streaming INSERT expects row records",
                        ));
                    }
                    return self.run_batch_with_settings(&sql, settings, finish);
                }
                let values = format!("{prefix} VALUES {}", records.join(","));
                return self.run_batch_with_settings(&values, settings, finish);
            }
            let statement = match self.native_input_statement(statement, prefix, format) {
                Ok(stmt) => stmt,
                Err(error) => {
                    self.finish_batch_log_with_error(
                        &sql,
                        coordinator_sql::query_kind(statement),
                        &error,
                    );
                    return Err(error);
                }
            };
            self.run_input_batch(&statement, prefix, format, records, None, settings, finish)
        }
    }

    fn native_input_statement(
        &mut self,
        statement: &coordinator_sql::Statement,
        prefix: &str,
        format: &str,
    ) -> Result<coordinator_sql::Statement> {
        self.refresh_snapshot();
        let coordinator_sql::Statement::Insert(insert) = statement else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Formatted batches require an INSERT statement",
            ));
        };
        let Some(insert_table) = insert.target.as_table() else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Streaming FORMAT batches with INSERT INTO FUNCTION require SELECT ... FROM input('...') FORMAT ...",
            ));
        };
        let database = match &insert_table.schema {
            Some(name) => self.snapshot.resolve_database(name).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownDatabase,
                    format!("Unknown database {name}"),
                )
            })?,
            None => self
                .snapshot
                .owner_db(&insert_table.name)?
                .unwrap_or(self.current),
        };
        let table = self
            .snapshot
            .table_in(database, &insert_table.name)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", insert_table.name),
                )
            })?;
        let columns = if let Some(columns) = &insert.columns {
            columns
                .iter()
                .map(|name| {
                    table
                        .columns
                        .iter()
                        .find(|column| column.name == *name)
                        .map(|column| (column.name.clone(), column.data_type.clone()))
                        .ok_or_else(|| {
                            Error::new(ErrorCode::UnknownColumn, format!("Unknown column {name}"))
                        })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            table
                .columns
                .iter()
                .filter(|column| column.generated.is_none())
                .map(|column| (column.name.clone(), column.data_type.clone()))
                .collect::<Vec<_>>()
        };
        let structure_raw = columns
            .iter()
            .map(|(name, ty)| format!("`{}` {ty}", name.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(", ");
        let structure = coordinator_sql::quote_string(structure_raw.as_bytes());
        let sql = format!("{prefix} SELECT * FROM input({structure}) FORMAT {format}");
        let mut ast = parse(&sql)?;
        Ok(ast.statements.remove(0))
    }

    fn run_batch_bytes_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        data: &[u8],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        let sql = format!("{prefix} FORMAT {format}");
        let ast = match parse(&sql) {
            Ok(ast) => ast,
            Err(error) => {
                self.finish_batch_log_with_error(&sql, "Unknown", &error);
                return Err(error);
            }
        };
        if ast.statements.len() != 1 {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            self.finish_batch_log_with_error(&sql, "Unknown", &error);
            return Err(error);
        }
        let statement = &ast.statements[0];
        if matches!(
            statement,
            coordinator_sql::Statement::Insert(insert)
                if matches!(&insert.source, coordinator_sql::InsertSource::SelectWithFormat(_, _))
        ) {
            self.run_input_batch(
                statement,
                prefix,
                format,
                BatchRecords::Text(&[]),
                Some(data),
                settings,
                finish,
            )
        } else {
            let statement = match self.native_input_statement(statement, prefix, format) {
                Ok(stmt) => stmt,
                Err(error) => {
                    self.finish_batch_log_with_error(
                        &sql,
                        coordinator_sql::query_kind(statement),
                        &error,
                    );
                    return Err(error);
                }
            };
            self.run_input_batch(
                &statement,
                prefix,
                format,
                BatchRecords::Text(&[]),
                Some(data),
                settings,
                finish,
            )
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_input_batch(
        &mut self,
        statement: &coordinator_sql::Statement,
        prefix: &str,
        format: &str,
        records: BatchRecords<'_>,
        data: Option<&[u8]>,
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        let source = format!("{prefix} FORMAT {format}");
        if let Some(batch) = &self.input_batch
            && (batch.prefix != prefix || !batch.format.eq_ignore_ascii_case(format))
        {
            let error = Error::new(
                ErrorCode::InvalidArgument,
                "Cannot change the statement or format during a streaming INSERT",
            );
            self.finish_batch_log_with_error(
                &source,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        }
        self.start_batch_log_if_needed(statement, &source, settings);
        if let Err(error) = self.tx_check_allowed(statement) {
            self.finish_batch_log_with_error(
                &source,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        }
        if let Err(error) = self.check_replication_writable(statement) {
            self.finish_batch_log_with_error(
                &source,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        }
        let session_settings = self.rt.query_settings().clone();
        let (request_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, settings) {
                Ok(pair) => pair,
                Err(error) => {
                    self.record_early_quota_error(&error);
                    self.finish_batch_log_with_error(
                        &source,
                        coordinator_sql::query_kind(statement),
                        &error,
                    );
                    return Err(error);
                }
            };
        let apply_statement_base = !settings.is_empty() || !effective_profile.is_empty();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if apply_statement_base {
            self.rt.set_query_settings(request_settings);
        }
        let mut batch = self.input_batch.take();
        self.rt.defer_query_completion(!finish);
        self.defer_batch_governance = !finish;
        let ran = self.run_with_statement_settings(statement, &source, settings, |engine| {
            if !engine.access.is_unrestricted() {
                engine.statement_access().check_account_active()?;
            }
            engine.authorize_statement(statement)?;
            if batch.is_none() {
                engine.refresh_snapshot();
                let plan = engine.planner.plan_for_snapshot_with_settings(
                    statement,
                    &engine.snapshot,
                    engine.statement_input_resources(),
                    engine.statement_access(),
                    Some(
                        StorageSet {
                            session: &engine.session,
                        }
                        .view(),
                    ),
                    &QueryParams::empty(),
                    engine.planner_settings(),
                )?;
                if plan.input_columns().is_none() {
                    return Err(Error::new(
                        ErrorCode::FunctionMisuse,
                        "Formatted INSERT SELECT has no input source",
                    ));
                }
                if !plan.input_supports_batches() {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Streaming input currently supports row-wise INSERT SELECT only",
                    ));
                }
                engine.note_plan_tables(&plan);
                let decoder = coordinator_functions::NativeInputDecoder::with_resources(
                    format,
                    plan.input_columns().expect("input plan was checked"),
                    &engine.statement_input_resources(),
                )?;
                let mode = match (statement, &plan.root) {
                    (coordinator_sql::Statement::Insert(ins), PlanNode::Insert(plan_ins)) => {
                        match engine.is_async_insert_eligible(ins, &plan, plan_ins) {
                            Some(target) => {
                                let qs = engine.rt.query_settings();
                                InputBatchMode::AsyncBuffer(Box::new(AsyncBatchAccumulator {
                                    db_id: target.db_id,
                                    db_name: target.db_name,
                                    table_id: target.table_id,
                                    table_name: target.table_name,
                                    metadata_revision: target.metadata_revision,
                                    schema: target.schema,
                                    settings: AsyncBatchSettings {
                                        wait_for_async_insert: qs.wait_for_async_insert,
                                        wait_timeout_sec: qs.wait_for_async_insert_timeout,
                                        max_data_size: qs.async_insert_max_data_size,
                                        busy_timeout_ms: qs.async_insert_busy_timeout_ms,
                                        stale_timeout_ms: qs.async_insert_stale_timeout_ms,
                                    },
                                    blocks: Vec::new(),
                                    total_bytes: 0,
                                    reservation: Reservation::new(engine.rt.memory()),
                                    mid_stream_waiters: Vec::new(),
                                }))
                            }
                            None => InputBatchMode::DirectStorage,
                        }
                    }
                    _ => InputBatchMode::DirectStorage,
                };
                batch = Some(InputBatch {
                    prefix: prefix.to_owned(),
                    format: format.to_owned(),
                    plan,
                    decoder,
                    mode,
                });
            }
            let batch = batch.as_mut().expect("input batch was just initialized");
            let mut output_rows = Vec::new();
            let flush_acc = |engine: &mut SqlEngine,
                             acc: &mut AsyncBatchAccumulator,
                             wait_deadline: Option<Instant>|
             -> Result<()> {
                if acc.blocks.is_empty() {
                    return Ok(());
                }
                let blocks = std::mem::take(&mut acc.blocks);
                acc.total_bytes = 0;
                let block = concatenate_blocks(Arc::clone(&acc.schema), blocks)?;
                // Release statement accumulator reservation before enqueueing so queue memory
                // accounting does not double-count against the shared parent server tracker.
                acc.reservation = Reservation::new(engine.rt.memory());
                if block.is_empty() {
                    return Ok(());
                }
                let written_rows = block.rows() as u64;
                let written_bytes = block.estimated_bytes();
                let service = engine
                    .async_inserts
                    .clone()
                    .expect("async insert service present when AsyncBuffer mode is active");
                let block_bytes = block.allocated_bytes();
                if block_bytes > service.max_queue_memory() {
                    if acc.settings.wait_for_async_insert {
                        engine.write_async_block_directly(
                            acc.db_id,
                            acc.table_id,
                            acc.metadata_revision,
                            block,
                        )?;
                        if let Some(process) = engine.rt.query_status() {
                            process.add_written(written_rows, written_bytes);
                        }
                        return Ok(());
                    }
                    return Err(Error::new(
                        ErrorCode::AsyncInsertQueueFull,
                        format!(
                            "Async insert payload ({block_bytes} bytes) exceeds max_queue_memory ({} bytes)",
                            service.max_queue_memory()
                        ),
                    ));
                }
                let req = AsyncInsertRequest {
                    db_id: acc.db_id,
                    db_name: acc.db_name.clone(),
                    table_id: acc.table_id,
                    table_name: acc.table_name.clone(),
                    metadata_revision: acc.metadata_revision,
                    block,
                    wait_for_async_insert: acc.settings.wait_for_async_insert,
                    wait_timeout_sec: acc.settings.wait_timeout_sec,
                    max_data_size: acc.settings.max_data_size,
                    busy_timeout_ms: acc.settings.busy_timeout_ms,
                    stale_timeout_ms: acc.settings.stale_timeout_ms,
                };
                if let Some(waiter) = service.submit_enqueued(req, wait_deadline, &engine.rt)? {
                    acc.mid_stream_waiters.push(waiter);
                }
                if let Some(process) = engine.rt.query_status() {
                    process.add_written(written_rows, written_bytes);
                }
                Ok(())
            };
            let mut execute = |rows: Vec<Row>| -> Result<()> {
                engine.rt.check_deadline()?;
                let bytes = rows.iter().map(|row| row_bytes(row)).sum::<u64>();
                let mut held = Reservation::new(engine.rt.memory());
                held.grow(bytes)?;
                engine.rt.set_input_rows(rows);
                match &mut batch.mode {
                    InputBatchMode::DirectStorage => {
                        let result = engine.execute_plan_collect(&batch.plan);
                        engine.rt.set_input_rows(Vec::new());
                        drop(held);
                        output_rows.extend(result?);
                    }
                    InputBatchMode::AsyncBuffer(acc) => {
                        let PlanNode::Insert(plan_ins) = &batch.plan.root else {
                            engine.rt.set_input_rows(Vec::new());
                            drop(held);
                            return Err(Error::internal(
                                "AsyncBuffer input batch requires PlanNode::Insert",
                            ));
                        };
                        engine.sync_sequence_write_guard(false);
                        let materialized = coordinator_exec::materialize_insert_block(
                            plan_ins,
                            &engine.snapshot,
                            StorageSet {
                                session: &engine.session,
                            }
                            .view(),
                            &batch.plan,
                            &[],
                            &mut engine.rt,
                        );
                        engine.rt.set_input_rows(Vec::new());
                        drop(held);
                        if let Some(block) = materialized?
                            && !block.is_empty()
                        {
                            let blk_bytes = block.allocated_bytes();
                            let max_queue_memory = engine
                                .async_inserts
                                .as_ref()
                                .map_or(u64::MAX, |svc| svc.max_queue_memory());
                            let threshold = acc.settings.max_data_size.min(max_queue_memory).max(1);
                            if !acc.blocks.is_empty()
                                && acc.total_bytes.saturating_add(blk_bytes) >= threshold
                            {
                                let dl = (acc.settings.wait_for_async_insert
                                    && acc.settings.wait_timeout_sec > 0)
                                    .then(|| {
                                        Instant::now().checked_add(Duration::from_secs(
                                            acc.settings.wait_timeout_sec,
                                        ))
                                    })
                                    .flatten();
                                flush_acc(engine, acc, dl)?;
                            }
                            acc.reservation.grow(blk_bytes)?;
                            acc.total_bytes = acc.total_bytes.saturating_add(blk_bytes);
                            acc.blocks.push(block);
                        }
                    }
                }
                Ok(())
            };
            if let Some(data) = data {
                if !binary_input(format)? {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Binary batches require a registered binary input format",
                    ));
                }
                let mut remaining = data;
                while !remaining.is_empty() {
                    let (rows, consumed) = batch.decoder.push_binary(remaining)?;
                    execute(rows)?;
                    remaining = &remaining[consumed..];
                }
                if finish {
                    loop {
                        let rows = batch.decoder.finish_binary()?;
                        let done = rows.is_empty();
                        execute(rows)?;
                        if done {
                            break;
                        }
                    }
                }
            } else {
                let rows = match records {
                    BatchRecords::Text(records) => batch.decoder.decode_text_records(records)?,
                    BatchRecords::Raw(records) => batch.decoder.decode_records(records)?,
                };
                execute(rows)?;
            }
            if data.is_none() && finish {
                batch.decoder.finish_framed()?;
            }
            if batch.plan.mutates && finish {
                match &mut batch.mode {
                    InputBatchMode::DirectStorage => {
                        engine.session.finish_statement()?;
                        engine.wait_semi_sync_if_needed()?;
                        if engine.tx.is_active() {
                            if let coordinator_sql::Statement::Insert(ins) = statement
                                && let Some(target_table) = ins.target.as_table()
                                && let Ok(db) = engine.alter_target_db(target_table)
                                && let Ok(Some(def)) = engine
                                    .snapshot
                                    .table_in(db, &target_table.name)
                                    .map(|o| o.cloned())
                            {
                                engine.note_tx_dml(db, &def);
                            }
                            if let PlanNode::Insert(plan_ins) = &batch.plan.root {
                                for mv in &plan_ins.mv_plans {
                                    if let Ok(Some(def)) = engine
                                        .snapshot
                                        .table_in(mv.insert.db, &mv.insert.table)
                                        .map(|o| o.cloned())
                                    {
                                        engine.note_tx_dml(mv.insert.db, &def);
                                    }
                                }
                            }
                            engine.sync_tx_registry();
                        }
                    }
                    InputBatchMode::AsyncBuffer(acc) => {
                        let wait_deadline = (acc.settings.wait_for_async_insert
                            && acc.settings.wait_timeout_sec > 0)
                            .then(|| {
                                Instant::now().checked_add(Duration::from_secs(
                                    acc.settings.wait_timeout_sec,
                                ))
                            })
                            .flatten();
                        flush_acc(engine, acc, wait_deadline)?;
                        if acc.settings.wait_for_async_insert {
                            let waiters = std::mem::take(&mut acc.mid_stream_waiters);
                            for slot in waiters {
                                wait_on_slot(
                                    &slot,
                                    wait_deadline,
                                    acc.settings.wait_timeout_sec,
                                    &engine.rt,
                                )?;
                            }
                        }
                    }
                }
            }
            Ok(Some(QueryResult {
                columns: batch.plan.result_columns.clone(),
                types: batch.plan.result_types.clone(),
                rows: output_rows,
            }))
        });
        self.defer_batch_governance = false;
        if apply_statement_base {
            self.rt.set_query_settings(session_settings);
        }
        if ran.is_ok() && !finish {
            self.input_batch = batch;
        }
        if ran.is_err() {
            self.tx.mark_aborted(self.session.files());
        }
        if ran.is_err() || finish {
            let extra_rows = match &ran {
                Ok(Some(qr)) => qr.rows.len() as u64,
                _ => 0,
            };
            self.finish_batch_governance(extra_rows, ran.as_ref().err().map(Error::error_code));
            self.rt.finish_batch_query();
            self.session.abort_statement();
            if !self.tx.is_active() {
                self.settle_maintenance();
            }
            self.session.end_statement();
        }
        self.session.unpin_snapshot();
        let cleanup = if self.tx.is_active() {
            Ok(false)
        } else {
            self.catalog.collect_dropped()
        };
        let final_result = match (ran, cleanup) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(result), Ok(_)) => Ok(result),
        };
        if let Ok(Some(qr)) = &final_result
            && let Some(log) = self.batch_log.active_mut()
        {
            log.add_query_result(qr);
        }
        if (final_result.is_err() || finish)
            && let Some(log) = self.batch_log.take_for_emit()
        {
            match &final_result {
                Ok(_) => log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(())),
                Err(error) => log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                ),
            }
        }
        let result = final_result?;
        Ok(result.unwrap_or_else(|| QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        }))
    }

    fn start_batch_log_if_needed(
        &mut self,
        statement: &coordinator_sql::Statement,
        source: &str,
        settings: &[coordinator_sql::Setting],
    ) {
        if !self.batch_log.needs_start() {
            return;
        }
        if self.suppress_query_log
            || (self.should_suppress_query_log(statement) && !self.metrics.is_enabled())
        {
            self.batch_log = crate::query_log::BatchLogState::Suppressed;
            return;
        }
        self.batch_log = match crate::query_log::PendingQueryLog::start_statement(
            self, statement, source, settings,
        ) {
            Some(log) => crate::query_log::BatchLogState::Active(Box::new(log)),
            None => crate::query_log::BatchLogState::Idle,
        };
    }

    fn finish_batch_log_with_error(
        &mut self,
        sql: &str,
        statement_kind: &'static str,
        error: &Error,
    ) {
        if let Some(mut log) = self.batch_log.take_for_emit() {
            log.snapshot_runtime(&self.rt);
            log.finish(
                self.system_logs.as_ref(),
                &self.metrics,
                &self.rt,
                Err(error),
            );
        } else if self.batch_log.is_idle() {
            self.batch_log = crate::query_log::BatchLogState::Emitted;
            self.record_immediate_query_log_error(sql, statement_kind, error);
        }
    }

    /** Wait for semi-sync replication acknowledgments after a committed local write. */
    fn wait_semi_sync_if_needed(&self) -> Result<()> {
        if !self.tx.is_active()
            && !coordinator_files::QueryIo::current().is_some_and(|io| io.suppress_replication())
            && let Some(admin) = self.replication_admin.as_ref().and_then(|a| a.upgrade())
            && let Some(sink) =
                coordinator_replication::ReplicationHookSlot::of(self.session.files()).sink()
        {
            let (_, head_lsn) = sink.head_lsn();
            if head_lsn > 0 {
                admin.wait_semi_sync(head_lsn)?;
            }
        }
        Ok(())
    }

    fn finish_batch(&mut self) -> Result<()> {
        if let Some(batch) = &self.input_batch {
            let prefix = batch.prefix.clone();
            let format = batch.format.clone();
            if binary_input(&format)? {
                return self
                    .run_batch_bytes_with_settings(&prefix, &format, &[], &[], true)
                    .map(|_| ());
            }
            return self
                .run_batch_records_with_settings(&prefix, &format, &[], &[], true)
                .map(|_| ());
        }
        self.input_batch = None;
        let mut result = self.session.finish_statement();
        if let Some(log) = self.batch_log.active_mut() {
            log.snapshot_runtime(&self.rt);
        }
        self.finish_batch_governance(0, result.as_ref().err().map(Error::error_code));
        self.rt.finish_batch_query();
        if result.is_ok()
            && let Err(error) = self.wait_semi_sync_if_needed()
        {
            result = Err(error);
        }
        if result.is_err() {
            self.tx.mark_aborted(self.session.files());
        } else if self.tx.is_active() {
            self.sync_tx_registry();
        }
        self.session.abort_statement();
        if !self.tx.is_active() {
            self.settle_maintenance();
        }
        self.session.end_statement();
        self.session.unpin_snapshot();
        if let Some(log) = self.batch_log.take_for_emit() {
            match &result {
                Ok(()) => log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(())),
                Err(error) => log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                ),
            }
        }
        result
    }

    fn abort_batch(&mut self) {
        self.input_batch = None;
        let was_cancelled = self.rt.is_cancelled();
        if let Some(log) = self.batch_log.active_mut() {
            log.snapshot_runtime(&self.rt);
        }
        self.finish_batch_governance(0, was_cancelled.then_some(ErrorCode::QueryWasCancelled));
        self.rt.finish_batch_query();
        self.tx.mark_aborted(self.session.files());
        self.session.abort_statement();
        if !self.tx.is_active() {
            self.settle_maintenance();
        }
        self.session.end_statement();
        self.session.unpin_snapshot();
        if let Some(log) = self.batch_log.take_for_emit() {
            let msg = if was_cancelled {
                "Query was cancelled"
            } else {
                "Streaming INSERT batch aborted"
            };
            log.finish_cancelled(self.system_logs.as_ref(), &self.metrics, &self.rt, msg);
        }
        self.batch_log = crate::query_log::BatchLogState::Idle;
    }

    fn abort_batch_with_error(&mut self, prefix: &str, format: &str, error: &Error) {
        self.input_batch = None;
        if let Some(log) = self.batch_log.active_mut() {
            log.snapshot_runtime(&self.rt);
        }
        self.finish_batch_governance(0, Some(error.error_code()));
        self.rt.finish_batch_query();
        self.tx.mark_aborted(self.session.files());
        self.session.abort_statement();
        if !self.tx.is_active() {
            self.settle_maintenance();
        }
        self.session.end_statement();
        self.session.unpin_snapshot();
        match std::mem::take(&mut self.batch_log) {
            crate::query_log::BatchLogState::Active(log) => {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                );
            }
            crate::query_log::BatchLogState::Idle => {
                let sql = format!("{prefix} FORMAT {format}");
                self.record_immediate_query_log_error(&sql, "Insert", error);
            }
            crate::query_log::BatchLogState::Suppressed
            | crate::query_log::BatchLogState::Emitted => {}
        }
    }

    /** Return whether persistent sequence mutations (`nextval`/`setval`) must be blocked right now. */
    pub(crate) fn should_block_sequence_writes(&self) -> bool {
        self.tx.is_read_only()
            || (!self.bypass_replication_guards
                && coordinator_replication::ReplicationHookSlot::of(self.session.files())
                    .reject_user_writes())
    }

    /** Synchronize the runtime sequence write guard with transaction and replication state. */
    pub(crate) fn sync_sequence_write_guard(&mut self, extra_read_only: bool) {
        let blocked = extra_read_only || self.should_block_sequence_writes();
        self.rt.set_sequence_writes_blocked(blocked);
    }

    pub(crate) fn execute_plan_collect(&mut self, plan: &Plan) -> Result<Vec<Row>> {
        let prev_seq_blocked = self.rt.sequence_writes_blocked();
        self.sync_sequence_write_guard(prev_seq_blocked);
        let result = (|| -> Result<Vec<Row>> {
            let mut cursor = self.executor.execute(
                plan,
                &self.snapshot,
                StorageSet {
                    session: &self.session,
                },
            )?;
            let mut rows = Vec::new();
            let mut held = Reservation::new(self.rt.memory());
            while let Some(row) = cursor.next_row(&mut self.rt)? {
                held.grow(row_bytes(&row))?;
                rows.push(row);
                self.rt.check_result_rows(rows.len() as u64)?;
            }
            Ok(rows)
        })();
        self.rt.set_sequence_writes_blocked(prev_seq_blocked);
        result
    }
    fn install_compilers(&self) {
        let fills = Arc::new(PlannedFills::new(self.planner.clone()));
        let caches = self.session.files().caches();
        caches.get::<FillCompilerSlot>().set(fills.clone());
        caches
            .get::<coordinator_storage::SkipCompilerSlot>()
            .set(fills.clone());
        caches
            .get::<coordinator_storage::PartitionCompilerSlot>()
            .set(fills);
        self.session
            .files()
            .caches()
            .get::<TtlCompilerSlot>()
            .set(Arc::new(PlannedTtls::new(self.planner.clone())));
    }
    pub(crate) fn use_database(&mut self, name: &str) -> Result<()> {
        self.current = self.db_of_schema(name).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Unknown database {name}"),
            )
        })?;
        self.current_name = Arc::from(name);
        self.refresh_snapshot();
        Ok(())
    }
}
impl SqlEngine {
    fn clear_temporary_tables(&mut self) {
        if let Ok(tables) = self.snapshot.tables_in(DatabaseId::TEMPORARY) {
            for table in tables {
                if let Ok(engine) = self.registry.engine_of(&table.storage) {
                    engine.table_gone(self.session.files(), table.storage.table_id);
                }
                self.catalog.retire_temporary(table.storage.table_id);
                // An engine may create session files after the binding was initialized.
                let _ = self.session.files().remove_after_readers(vec![
                    coordinator_types::table_data_path(table.storage.table_id),
                ]);
            }
        }
        if let Ok(views) = self.snapshot.views_in(DatabaseId::TEMPORARY) {
            for view in views {
                self.catalog.retire_temporary(view.uuid);
            }
        }
        if let Ok(sequences) = self.snapshot.sequences_in(DatabaseId::TEMPORARY) {
            for seq in sequences {
                self.catalog.retire_temporary(seq.uuid);
            }
        }
        if let Ok(triggers) = self.snapshot.triggers_in(DatabaseId::TEMPORARY) {
            for trig in triggers {
                self.catalog.retire_temporary(trig.uuid);
            }
        }
        self.rt.reset_sequence_session();
    }

    /** Return the current live server-wide default [`QuerySettings`]. */
    pub(crate) fn current_request_defaults(&self) -> coordinator_exec::QuerySettings {
        if let Some(shared) = &self.shared_request_defaults {
            shared
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        } else {
            self.request_defaults.clone()
        }
    }

    pub(crate) fn reset_for_request(
        &mut self,
        database: Option<&str>,
        access: Arc<dyn SelectAccess>,
    ) -> Result<()> {
        self.rollback_active_tx();
        self.active_dtx_id = None;
        self.session.abort_statement();
        self.session.end_statement();
        self.session.unpin_snapshot();
        let defaults = self.current_request_defaults();
        self.request_defaults = defaults.clone();
        self.rt.reset_for_request(defaults);
        self.input_batch = None;
        self.active_query_log = None;
        self.batch_log = crate::query_log::BatchLogState::Idle;
        self.suppress_query_log = false;
        self.stream_plan = None;
        self.statement_input = None;
        self.overridden_settings.clear();
        self.prepared.clear();
        self.proc_call_depth = 0;
        self.proc_savepoint_seq = 0;
        self.clear_temporary_tables();
        self.temporary = TemporaryCatalog::default();
        self.current = DatabaseId::DEFAULT;
        self.current_name = Arc::from("default");
        self.refresh_snapshot();
        if let Some(database) = database {
            self.use_database(database)?;
        }
        self.access = access;
        self.active_roles = ActiveRoleSet::All;
        self.finish_batch_governance(0, None);
        self.defer_batch_governance = false;
        self.coordinator_read_rows = None;
        self.skip_quota_and_concurrency = false;
        self.sync_system_user_scope();
        Ok(())
    }
}

impl Drop for SqlEngine {
    fn drop(&mut self) {
        self.finish_batch_governance(0, None);
        self.active_query_log = None;
        self.batch_log = crate::query_log::BatchLogState::Idle;
        self.suppress_query_log = false;
        self.rollback_active_tx();
        self.active_dtx_id = None;
        if let Some(async_inserts) = self.async_inserts.take() {
            async_inserts.release_owner(&self.catalog, self.session.shared_files(), &self.registry);
        }
        if let Some(logs) = self.system_logs.take() {
            logs.release_owner(&self.catalog, self.session.shared_files(), &self.registry);
        }
        if let Some(sched) = self.mv_scheduler.take() {
            sched.release_owner();
        }
        self.session.abort_statement();
        self.session.end_statement();
        self.session.unpin_snapshot();
        self.prepared.clear();
        self.proc_call_depth = 0;
        self.proc_savepoint_seq = 0;
        self.clear_temporary_tables();
    }
}
impl Engine for SqlEngine {
    fn server_context(&self) -> Option<ServerContext> {
        Some(ServerContext::of(self))
    }

    fn open_sibling(&self) -> Result<Box<dyn Engine>> {
        let ctx = ServerContext::of(self);
        let mut sibling = ctx.connect()?;
        sibling.reset_for_request(Some(&self.current_name), Arc::clone(&self.access))?;
        sibling
            .rt
            .set_base_client_info(self.rt.client_info().clone());
        sibling.active_roles = self.active_roles.clone();
        sibling.sync_system_user_scope();
        Ok(Box::new(sibling))
    }

    fn infer_select_schema(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        provider: Option<Arc<dyn coordinator_storage::DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>)> {
        SqlEngine::infer_select_schema(self, sql, settings, provider)
    }

    fn set_select_access(&mut self, access: Arc<dyn SelectAccess>) {
        self.access = access;
        for entry in self.prepared.values_mut() {
            entry.cached_plan = None;
        }
        self.sync_system_user_scope();
    }

    fn authorize_statement(&self, statement: &coordinator_sql::Statement) -> Result<()> {
        SqlEngine::authorize_statement(self, statement)
    }

    fn reset_for_request(
        &mut self,
        database: Option<&str>,
        access: Arc<dyn SelectAccess>,
    ) -> Result<()> {
        let res = SqlEngine::reset_for_request(self, database, access);
        self.sync_system_user_scope();
        res
    }

    fn begin_query(
        &mut self,
        id: coordinator_system::QueryId,
        client: coordinator_system::ClientInfo,
        cancellation: coordinator_system::QueryCancellation,
    ) {
        self.batch_log = crate::query_log::BatchLogState::Idle;
        self.suppress_query_log = false;
        self.rt.set_query_context(id, client, cancellation);
        self.rt.defer_query_completion(true);
        self.sync_system_user_scope();
    }

    fn finish_query(&mut self) {
        self.finish_batch_governance(0, None);
        self.batch_log = crate::query_log::BatchLogState::Idle;
        self.suppress_query_log = false;
        self.rt.finish_query();
    }

    fn cancel_query(&mut self, id: coordinator_system::QueryId) -> bool {
        self.rt.cancel_query(id)
    }

    fn execute(&mut self, sql: &str) -> Result<()> {
        self.run_program(sql).map(|_| ())
    }
    fn query(&mut self, sql: &str) -> Result<QueryResult> {
        self.query_with_settings(sql, &[])
    }

    fn query_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
    ) -> Result<QueryResult> {
        self.run_program_with_settings(sql, settings).map(|result| {
            result.unwrap_or_else(|| QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            })
        })
    }

    fn prepare(&mut self, name: &str, sql: &str) -> Result<()> {
        self.prepare_sql(name, &[], sql)
    }

    fn prepare_typed(&mut self, name: &str, param_types: &[DataType], sql: &str) -> Result<()> {
        self.prepare_sql(name, param_types, sql)
    }

    fn execute_prepared(&mut self, name: &str, params: &QueryParams) -> Result<QueryResult> {
        self.execute_prepared_with_params(name, params)
    }

    fn deallocate_prepared(&mut self, name: Option<&str>) -> Result<()> {
        let log_sql = match name {
            Some(target) => format!("DEALLOCATE {target}"),
            None => "DEALLOCATE ALL".to_owned(),
        };
        let query_log = crate::query_log::PendingQueryLog::start_raw(self, &log_sql, "Deallocate");
        self.sync_system_user_scope();
        let res = if !self.access.is_unrestricted()
            && let Err(error) = self.statement_access().check_account_active()
        {
            Err(error)
        } else {
            self.exec_deallocate(name)
        };
        if let Some(log) = query_log {
            let outcome = match &res {
                Ok(()) => Ok(()),
                Err(error) => Err(error),
            };
            log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, outcome);
        }
        res
    }

    fn query_with_params(&mut self, sql: &str, params: &QueryParams) -> Result<QueryResult> {
        self.query_with_params_and_settings(sql, params, &[])
    }

    fn query_with_params_and_settings(
        &mut self,
        sql: &str,
        params: &QueryParams,
        settings: &[coordinator_sql::Setting],
    ) -> Result<QueryResult> {
        self.run_program_with_settings_and_params(sql, settings, params)
            .map(|result| {
                result.unwrap_or_else(|| QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
                })
            })
    }

    fn query_stream_with_params<'a>(
        &'a mut self,
        sql: &str,
        params: &QueryParams,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_with_settings_and_params(self, sql, &[], params, false)
    }

    fn query_stream_prefix_with_params<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix_with_params(self, prefix, &[], params, read_only)
    }

    fn query_stream_prefix_with_settings_and_params<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix_with_params(self, prefix, settings, params, read_only)
    }

    fn query_stream_prefix_with_params_and_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        params: &QueryParams,
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix_with_params_and_distributed_provider(
            self,
            prefix,
            &[],
            params,
            read_only,
            provider,
        )
    }

    fn query_stream_prefix_with_settings_and_params_and_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix_with_params_and_distributed_provider(
            self, prefix, settings, params, read_only, provider,
        )
    }

    fn expand_prepared_sql(
        &mut self,
        name: &str,
        args: &[coordinator_sql::Expr],
    ) -> Result<String> {
        SqlEngine::expand_prepared_sql(self, name, args)
    }

    fn expand_prepared_sql_with_params(&self, name: &str, params: &QueryParams) -> Result<String> {
        SqlEngine::expand_prepared_sql_with_params(self, name, params)
    }

    fn expand_parameterized_sql(&self, sql: &str, params: &QueryParams) -> Result<String> {
        SqlEngine::expand_parameterized_sql(self, sql, params)
    }

    fn query_with_distributed_provider(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<QueryResult> {
        struct ProviderGuard<'a>(&'a mut SqlEngine);
        impl Drop for ProviderGuard<'_> {
            fn drop(&mut self) {
                self.0.session.set_distributed_provider(None);
            }
        }
        self.session.set_distributed_provider(Some(provider));
        let guard = ProviderGuard(self);
        guard
            .0
            .run_program_with_settings(sql, settings)
            .map(|result| {
                result.unwrap_or_else(|| QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
                })
            })
    }

    fn query_stream_prefix_with_distributed_provider<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix_with_distributed_provider(
            self,
            prefix,
            &[],
            read_only,
            provider,
        )
    }

    fn query_stream_with_distributed_provider<'a>(
        &'a mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_with_distributed_provider(self, sql, settings, false, provider)
    }

    fn collect_select_user_tables(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
    ) -> Result<Vec<(String, String)>> {
        SqlEngine::collect_select_user_tables(self, sql, settings, params)
    }

    fn plan_distributed_dag(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        cluster_stats: &coordinator_plan::ClusterStats,
        dag_config: coordinator_plan::DagPlanConfig,
    ) -> Result<coordinator_plan::DistributedDag> {
        SqlEngine::plan_distributed_dag(self, sql, settings, params, cluster_stats, dag_config)
    }

    fn execute_dag_stage_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        params: &QueryParams,
        cluster_stats: &coordinator_plan::ClusterStats,
        dag_config: coordinator_plan::DagPlanConfig,
        stage_id: u16,
        expected_fingerprint: u64,
        exchange_source: Option<Arc<dyn coordinator_storage::ExchangeSource>>,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::execute_dag_stage_stream(
            self,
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

    fn table_def(&self, db: &str, name: &str) -> Option<coordinator_catalog::TableDef> {
        let snapshot = if let Some(overlay) = self.tx.overlay() {
            overlay.snapshot(
                &self.catalog,
                self.current,
                Some(Arc::clone(&self.current_name)),
                &self.temporary,
            )
        } else {
            self.catalog.snapshot(self.current, &self.temporary)
        };
        let db_id = snapshot.db_of_schema(db).ok()??;
        snapshot.table_in(db_id, name).ok().flatten().cloned()
    }

    fn table_storage_stats(
        &mut self,
        db: &str,
        name: &str,
    ) -> Result<Option<coordinator_storage::TableStatsSnapshot>> {
        self.refresh_snapshot();
        let Some(db_id) = self.snapshot.db_of_schema(db)? else {
            return Ok(None);
        };
        let Some(def) = self.snapshot.table_in(db_id, name)? else {
            return Ok(None);
        };
        let had_pin = self.tx.is_active();
        if !had_pin {
            self.session.pin_snapshot();
        }
        let stats = self.session.local_table_stats(&self.snapshot, db_id, def);
        if !had_pin {
            self.session.unpin_snapshot();
        }
        stats.map(Some)
    }

    fn collect_bm25_term_stats(
        &mut self,
        db: &str,
        table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<coordinator_storage::Bm25TermStats>>> {
        SqlEngine::collect_bm25_term_stats(self, db, table, probes)
    }

    fn query_with_bm25_global_stats(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        bm25_global_stats: Arc<coordinator_storage::Bm25GlobalStats>,
    ) -> Result<QueryResult> {
        SqlEngine::query_with_bm25_global_stats(self, sql, settings, bm25_global_stats)
    }

    fn execute_search_scatter(
        &mut self,
        db: &str,
        table: &str,
        branches: &[crate::SearchScatterBranchInput],
        settings: &[coordinator_sql::Setting],
        bm25_global_stats: Option<Arc<coordinator_storage::Bm25GlobalStats>>,
        pin_snapshot: bool,
        snapshot_ttl_ms: u64,
    ) -> Result<crate::SearchScatterOutput> {
        SqlEngine::execute_search_scatter(
            self,
            db,
            table,
            branches,
            settings,
            bm25_global_stats,
            pin_snapshot,
            snapshot_ttl_ms,
        )
    }

    fn fetch_rows_by_locator(
        &mut self,
        snapshot_token: u64,
        locators: &[coordinator_storage::RowLocator],
        columns: &[usize],
        release_snapshot: bool,
    ) -> Result<coordinator_columns::Block> {
        SqlEngine::fetch_rows_by_locator(self, snapshot_token, locators, columns, release_snapshot)
    }

    fn release_search_snapshot(&self, snapshot_token: u64) -> bool {
        SqlEngine::release_search_snapshot(self, snapshot_token)
    }

    fn session_cluster_settings(&self) -> Vec<coordinator_sql::Setting> {
        let qs = self.rt.query_settings();
        let is_overridden = |name: &str| {
            self.overridden_settings
                .iter()
                .any(|overridden| overridden.eq_ignore_ascii_case(name))
        };
        let bool_lit = |value: bool| {
            if value {
                coordinator_sql::Literal::True
            } else {
                coordinator_sql::Literal::False
            }
        };
        let mut out = Vec::new();
        if let Some(ref v) = qs.distributed_execution_mode {
            out.push(coordinator_sql::Setting {
                name: "distributed_execution_mode".to_owned(),
                value: coordinator_sql::Literal::Text(v.clone()),
            });
        }
        if let Some(ref v) = qs.distributed_join_mode {
            out.push(coordinator_sql::Setting {
                name: "distributed_join_mode".to_owned(),
                value: coordinator_sql::Literal::Text(v.clone()),
            });
        }
        if let Some(ref v) = qs.distributed_group_by_mode {
            out.push(coordinator_sql::Setting {
                name: "distributed_group_by_mode".to_owned(),
                value: coordinator_sql::Literal::Text(v.clone()),
            });
        }
        if let Some(ref v) = qs.cluster_compression {
            out.push(coordinator_sql::Setting {
                name: "cluster_compression".to_owned(),
                value: coordinator_sql::Literal::Text(v.clone()),
            });
        }
        if let Some(v) = qs.shuffle_broadcast_threshold_bytes {
            out.push(coordinator_sql::Setting {
                name: "shuffle_broadcast_threshold_bytes".to_owned(),
                value: coordinator_sql::Literal::number(v),
            });
        }
        if is_overridden("distributed_search_oversample") {
            out.push(coordinator_sql::Setting {
                name: "distributed_search_oversample".to_owned(),
                value: coordinator_sql::Literal::number(qs.distributed_search_oversample),
            });
        }
        if is_overridden("bm25_global_idf") {
            out.push(coordinator_sql::Setting {
                name: "bm25_global_idf".to_owned(),
                value: bool_lit(qs.bm25_global_idf),
            });
        }
        if is_overridden("read_merged_final") {
            out.push(coordinator_sql::Setting {
                name: "read_merged_final".to_owned(),
                value: bool_lit(qs.read_merged_final),
            });
        }
        if is_overridden("distributed_search_two_phase") {
            out.push(coordinator_sql::Setting {
                name: "distributed_search_two_phase".to_owned(),
                value: bool_lit(qs.distributed_search_two_phase),
            });
        }
        if is_overridden("hnsw_candidate_list_size_for_search") {
            out.push(coordinator_sql::Setting {
                name: "hnsw_candidate_list_size_for_search".to_owned(),
                value: coordinator_sql::Literal::number(qs.hnsw_candidate_list_size_for_search),
            });
        }
        if is_overridden("vector_search_index_fetch_multiplier") {
            out.push(coordinator_sql::Setting {
                name: "vector_search_index_fetch_multiplier".to_owned(),
                value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                    text: qs.vector_search_index_fetch_multiplier.to_string(),
                    value: coordinator_sql::NumberValue::Float64(
                        qs.vector_search_index_fetch_multiplier,
                    ),
                }),
            });
        }
        if is_overridden("max_limit_for_vector_search_queries") {
            out.push(coordinator_sql::Setting {
                name: "max_limit_for_vector_search_queries".to_owned(),
                value: coordinator_sql::Literal::number(qs.max_limit_for_vector_search_queries),
            });
        }
        if is_overridden("vector_search_filter_strategy") {
            out.push(coordinator_sql::Setting {
                name: "vector_search_filter_strategy".to_owned(),
                value: coordinator_sql::Literal::Text(
                    qs.vector_search_filter_strategy.name().to_owned(),
                ),
            });
        }
        out
    }

    fn session_insert_settings(&self) -> Vec<coordinator_sql::Setting> {
        let qs = self.rt.query_settings();
        let is_overridden = |name: &str| {
            self.overridden_settings
                .iter()
                .any(|overridden| overridden.eq_ignore_ascii_case(name))
        };
        let bool_lit = |value: bool| {
            if value {
                coordinator_sql::Literal::True
            } else {
                coordinator_sql::Literal::False
            }
        };
        let mut out = Vec::new();
        if is_overridden("async_insert") {
            out.push(coordinator_sql::Setting {
                name: "async_insert".to_owned(),
                value: bool_lit(qs.async_insert),
            });
        }
        if is_overridden("wait_for_async_insert") {
            out.push(coordinator_sql::Setting {
                name: "wait_for_async_insert".to_owned(),
                value: bool_lit(qs.wait_for_async_insert),
            });
        }
        if is_overridden("wait_for_async_insert_timeout") {
            out.push(coordinator_sql::Setting {
                name: "wait_for_async_insert_timeout".to_owned(),
                value: coordinator_sql::Literal::number(qs.wait_for_async_insert_timeout),
            });
        }
        if is_overridden("async_insert_max_data_size") {
            out.push(coordinator_sql::Setting {
                name: "async_insert_max_data_size".to_owned(),
                value: coordinator_sql::Literal::number(qs.async_insert_max_data_size),
            });
        }
        if is_overridden("async_insert_busy_timeout_ms") {
            out.push(coordinator_sql::Setting {
                name: "async_insert_busy_timeout_ms".to_owned(),
                value: coordinator_sql::Literal::number(qs.async_insert_busy_timeout_ms),
            });
        }
        if is_overridden("async_insert_stale_timeout_ms") {
            out.push(coordinator_sql::Setting {
                name: "async_insert_stale_timeout_ms".to_owned(),
                value: coordinator_sql::Literal::number(qs.async_insert_stale_timeout_ms),
            });
        }
        out
    }

    fn query_stream_with_settings<'a>(
        &'a mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_with_settings(self, sql, settings, false)
    }

    fn query_stream_readonly<'a>(
        &'a mut self,
        sql: &str,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_with_settings(self, sql, &[], true)
    }

    fn query_stream_parsed<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        sql: &str,
        read_only: bool,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_parsed(self, prefix, sql, &[], read_only)
    }

    fn query_stream_prefix<'a>(
        &'a mut self,
        prefix: Option<StatementPrefix>,
        read_only: bool,
    ) -> Result<Box<dyn crate::QueryStream + 'a>> {
        SqlEngine::query_stream_prefix(self, prefix, &[], read_only)
    }

    fn query_batch_with_settings(
        &mut self,
        sql: &str,
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_with_settings(sql, settings, finish)
    }

    fn query_batch_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[String],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_records_with_settings(prefix, format, records, settings, finish)
    }

    fn query_batch_raw_records_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        records: &[InputRecord],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_raw_records_with_settings(prefix, format, records, settings, finish)
    }

    fn query_batch_bytes_with_settings(
        &mut self,
        prefix: &str,
        format: &str,
        data: &[u8],
        settings: &[coordinator_sql::Setting],
        finish: bool,
    ) -> Result<QueryResult> {
        self.run_batch_bytes_with_settings(prefix, format, data, settings, finish)
    }

    fn finish_batch(&mut self) -> Result<()> {
        self.finish_batch()
    }

    fn abort_batch(&mut self) {
        self.abort_batch();
    }

    fn abort_batch_with_error(&mut self, prefix: &str, format: &str, error: &Error) {
        self.abort_batch_with_error(prefix, format, error);
    }

    fn set_suppress_query_log(&mut self, suppress: bool) {
        self.suppress_query_log = suppress;
    }

    fn record_external_query_log(
        &mut self,
        duration: Duration,
        sql: &str,
        statement_kind: &'static str,
        settings: &[coordinator_sql::Setting],
        result_rows: u64,
        result_bytes: u64,
        extra_bytes_written: u64,
        outcome: std::result::Result<(), &Error>,
    ) {
        let duration_ms = duration.as_millis().min(u128::from(u64::MAX)) as u64;
        let started_at_ms = crate::query_log::now_unix_ms()
            .saturating_sub(i64::try_from(duration_ms).unwrap_or(i64::MAX));
        SqlEngine::record_external_query_log(
            self,
            started_at_ms,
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

    fn ensure_system_logs(&mut self) -> Result<()> {
        if let Some(logs) = self.system_logs.clone() {
            logs.ensure_tables(self)?;
        }
        Ok(())
    }

    fn flush_system_logs(&self) -> Result<()> {
        self.flush_system_logs_now(false)
    }

    fn record_query_log_error(&mut self, sql: &str, statement_kind: &'static str, error: &Error) {
        self.record_immediate_query_log_error(sql, statement_kind, error);
    }

    fn query_log_dropped_rows(&self) -> u64 {
        self.system_logs
            .as_ref()
            .map_or(0, |logs| logs.dropped_query_log_rows())
    }

    fn flush_async_insert_queue(&mut self, table: Option<&str>) -> Result<()> {
        self.flush_async_insert_queue_by_name(table).map(|_| ())
    }

    fn flush_async_insert_queue_stats(
        &mut self,
        table: Option<&str>,
    ) -> Result<AsyncInsertFlushStats> {
        self.flush_async_insert_queue_by_name(table)
    }

    fn load_client_history(&self, user: &str, limit: usize) -> Result<Vec<String>> {
        match self.system_logs.as_ref() {
            Some(logs) => logs.load_client_history(self, user, limit),
            None => Ok(Vec::new()),
        }
    }

    fn append_client_history(
        &self,
        user: &str,
        commands: &[&str],
        recorded_at: u64,
    ) -> Result<usize> {
        match self.system_logs.as_ref() {
            Some(logs) => {
                logs.append_client_history(self, user, self.current_name(), recorded_at, commands)
            }
            None => Ok(0),
        }
    }

    fn current_database(&self) -> &str {
        self.current_name()
    }

    fn has_temporary_object(&self, name: &str) -> bool {
        self.temporary.contains_object(name) || self.temporary.function(name).is_some()
    }

    fn is_view(&self, db: &str, name: &str) -> bool {
        if db.eq_ignore_ascii_case(self.current_name()) {
            if self.temporary.table(name).is_some() {
                return false;
            }
            if self.temporary.view(name).is_some() {
                return true;
            }
        }
        let snapshot = self.catalog.snapshot(self.current, &self.temporary);
        if snapshot
            .user_function(name)
            .ok()
            .flatten()
            .is_some_and(coordinator_catalog::UserFunctionDef::is_table)
        {
            return true;
        }
        let Ok(Some(db_id)) = snapshot.db_of_schema(db) else {
            return false;
        };
        matches!(snapshot.view_in(db_id, name), Ok(Some(_)))
    }

    fn is_aggregate_udf(&self, name: &str) -> bool {
        let snapshot = self.catalog.snapshot(self.current, &self.temporary);
        snapshot
            .user_function(name)
            .ok()
            .flatten()
            .is_some_and(coordinator_catalog::UserFunctionDef::is_aggregate)
    }

    fn in_transaction(&self) -> bool {
        SqlEngine::in_transaction(self)
    }

    fn is_tx_aborted(&self) -> bool {
        SqlEngine::is_tx_aborted(self)
    }

    fn active_dtx_id(&self) -> Option<u128> {
        self.active_dtx_id
    }

    fn set_active_dtx_id(&mut self, id: Option<u128>) {
        self.active_dtx_id = id;
    }

    fn prepare_external_tx(
        &mut self,
        gtx_id: u128,
        lock_timeout: std::time::Duration,
    ) -> Result<bool> {
        SqlEngine::prepare_external_tx(self, gtx_id, lock_timeout)
    }

    fn commit_prepared_tx(&mut self) -> Result<()> {
        SqlEngine::commit_prepared_tx(self)
    }

    fn abort_prepared_tx(&mut self) {
        SqlEngine::abort_prepared_tx(self);
    }

    fn detach_prepared_tx(&mut self) {
        SqlEngine::detach_prepared_tx(self);
    }

    fn object_connection_registry(
        &self,
    ) -> Option<Arc<coordinator_object_store::ObjectConnectionRegistry>> {
        Some(Arc::clone(self.object_storage.registry()))
    }

    fn list_cluster_object_keys(
        &self,
        kind: coordinator_functions::ObjectStorageKind,
        args: &[coordinator_sql::TableFunctionArg],
    ) -> Result<Vec<(String, u64)>> {
        coordinator_plan::list_cluster_object_keys(
            self.planner.registry(),
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            kind,
            args,
        )
    }

    fn execute_shard_backup(
        &mut self,
        stmt: &coordinator_sql::BackupStatement,
        opts: &crate::backup::ShardBackupOptions,
    ) -> Result<crate::backup::ShardBackupReport> {
        self.execute_shard_backup_inner(stmt, opts)
    }

    fn execute_shard_restore(
        &mut self,
        stmt: &coordinator_sql::RestoreStatement,
        opts: &crate::backup::ShardRestoreOptions,
    ) -> Result<crate::backup::ShardRestoreReport> {
        self.execute_shard_restore_inner(stmt, opts)
    }

    fn kill_local_backup(&self, backup_id: &str) -> Result<bool> {
        self.kill_local_backup_inner(backup_id)
    }

    fn backup_acquire_lock(
        &self,
        dest: &coordinator_sql::BackupDestination,
    ) -> Result<crate::backup::BackupDestinationLock> {
        self.backup_acquire_lock_inner(dest)
    }

    fn backup_write_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
        bytes: &[u8],
    ) -> Result<()> {
        self.backup_write_manifest_inner(dest, rel_path, bytes)
    }

    fn backup_read_manifest(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_path: &str,
    ) -> Result<Option<Vec<u8>>> {
        self.backup_read_manifest_inner(dest, rel_path)
    }

    fn backup_remove_prefix(
        &self,
        dest: &coordinator_sql::BackupDestination,
        rel_prefix: &str,
    ) -> Result<()> {
        self.backup_remove_prefix_inner(dest, rel_prefix)
    }

    fn register_cluster_backup_job(
        &self,
        reg: crate::backup::BackupJobRegistration,
    ) -> Result<crate::backup::ClusterBackupHandle> {
        self.register_cluster_backup_job_inner(reg)
    }

    fn current_user(&self) -> &str {
        self.rt.user()
    }

    fn has_system_privilege(&self) -> bool {
        self.statement_access()
            .check_statement(
                coordinator_plan::Privilege::System,
                coordinator_system::DATABASE,
                "*",
            )
            .is_ok()
    }

    fn access_store(&self) -> Option<Arc<AccessStore>> {
        Some(Arc::clone(&self.access_store))
    }

    fn set_user(&mut self, user: &str) {
        SqlEngine::set_user(self, user);
    }

    fn set_active_roles(&mut self, roles: ActiveRoleSet) {
        self.active_roles = roles;
        for entry in self.prepared.values_mut() {
            entry.cached_plan = None;
        }
        self.sync_system_user_scope();
    }

    fn active_roles(&self) -> ActiveRoleSet {
        self.active_roles.clone()
    }

    fn prepare_access_mutation(
        &self,
        statement: &coordinator_sql::Statement,
    ) -> Result<coordinator_catalog::access::AccessMutation> {
        SqlEngine::prepare_access_mutation(self, statement)
    }

    fn set_skip_quota_and_concurrency(&mut self, skip: bool) {
        self.skip_quota_and_concurrency = skip;
    }

    fn begin_coordinator_governance(
        &mut self,
        settings: &[coordinator_sql::Setting],
        statement: Option<&coordinator_sql::Statement>,
    ) -> Result<crate::settings::CoordinatorGovernance> {
        SqlEngine::begin_coordinator_governance(self, settings, statement)
    }

    fn finish_coordinator_governance(
        &mut self,
        guard: crate::settings::CoordinatorGovernance,
        result_rows: u64,
        error_code: Option<ErrorCode>,
    ) {
        SqlEngine::finish_coordinator_governance(self, guard, result_rows, error_code);
    }

    fn set_quota_key(&mut self, quota_key: &str) {
        let mut client = self.rt.client_info().clone();
        client.quota_key = quota_key.to_owned();
        self.rt.set_base_client_info(client);
    }
}
