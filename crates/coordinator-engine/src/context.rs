/*! Immutable server-wide state shared by lightweight SQL sessions. */

use crate::async_insert::AsyncInsertService;
use crate::engine::SqlEngine;
use crate::metrics::{
    AsyncInsertMetricsSnapshot, ClusterMetricsSnapshot, EngineCacheStats,
    MaintenanceMetricsSnapshot, MemoryMetricsSnapshot, MetricErrorCategory, MetricInterface,
    MetricQueryKind, MetricQueryStatus, MvRefreshMetricsSnapshot, QueryMetrics,
    QueryMetricsSnapshot, RunningQueriesSnapshot, StorageMetricsSnapshot, SystemLogMetricsSnapshot,
    TableStorageMetric, TransactionMetricsSnapshot,
};
use crate::system_logs::SystemLogService;
use coordinator_catalog::access::AccessStore;
use coordinator_catalog::{
    AtomicCatalog, Catalog, SequenceStateStore, TableDef, encode_filename,
    table_create_with_metadata, view_create_query,
};
use coordinator_exec::QuerySettings;
use coordinator_files::{FileStore, QueryIo};
use coordinator_plan::QueryPlanner;
use coordinator_replication::{PartRef, ReplicationHookSlot};
use coordinator_sql::{Layout, format_create_table, quote_identifier};
use coordinator_storage::{EngineRegistry, ReplicationBootstrapMode, StorageSession};
use coordinator_system::{
    ConnectionSource, DistributedTransactionSource, MetastoreSource, NodeSource, ReplicationSource,
    SystemDistributedTransaction, SystemMetastore, SystemNode, SystemReplicationStatus,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock, Weak};

/** Server-owned replication administration hooks invoked by `SYSTEM` commands and `semi_sync`. */
pub trait ReplicationAdmin: Send + Sync {
    /** Wait until all configured replicas catch up to the current primary LSN (`SYSTEM SYNC REPLICA`). */
    fn sync_replica(&self) -> Result<()>;

    /** Temporarily pause outgoing primary->replica streaming (`SYSTEM PAUSE REPLICATION`). */
    fn pause_replication(&self) -> Result<()>;

    /** Resume outgoing primary->replica streaming (`SYSTEM RESUME REPLICATION`). */
    fn resume_replication(&self) -> Result<()>;

    /** Promote a read-only replica to a writable primary with `epoch + 1` (`SYSTEM PROMOTE REPLICA`). */
    fn promote_replica(&self) -> Result<()>;

    /** Wait for `semi_sync` ACKs for `target_lsn` (no-op in `async` mode or without replicas). */
    fn wait_semi_sync(&self, target_lsn: u64) -> Result<()>;
}

/** Server-owned Raft metastore administration hooks invoked by cluster `SYSTEM` commands. */
pub trait MetastoreAdmin: Send + Sync {
    /** Dynamically register a node into cluster topology and Raft membership (`SYSTEM ADD NODE`). */
    #[allow(clippy::too_many_arguments)]
    fn add_node(
        &self,
        node_id: &str,
        address: &str,
        shard_id: Option<&str>,
        role: Option<&str>,
        weight: Option<u32>,
        max_disk_usage_percent: Option<u8>,
        tls: bool,
    ) -> Result<()>;

    /** Dynamically remove a node from cluster topology and Raft membership (`SYSTEM REMOVE NODE`). */
    fn remove_node(&self, node_id: &str) -> Result<()>;

    /** Trigger planned failover of `shard_id` via Raft consensus (`SYSTEM FAILOVER SHARD`). */
    fn failover_shard(&self, shard_id: &str, target_replica_id: Option<&str>) -> Result<()>;

    /** Gracefully transfer Raft metastore leadership (`SYSTEM STEP DOWN METASTORE`). */
    fn step_down_metastore(&self) -> Result<()>;

    /**
     * Atomically finalize the cluster compatibility version via Raft consensus
     * (`SYSTEM UPGRADE CLUSTER FINALIZE [TO '<major>.<minor>']`).
     */
    fn finalize_cluster_upgrade(
        &self,
        _target: Option<coordinator_types::ClusterVersion>,
    ) -> Result<coordinator_types::ClusterVersion> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "SYSTEM UPGRADE CLUSTER FINALIZE requires cluster Raft metastore to be enabled",
        ))
    }
}

/** Server-owned live configuration and TLS reload hooks invoked by `SYSTEM RELOAD` and `SYSTEM DRAIN` statements. */
pub trait ReloadAdmin: Send + Sync {
    /** Validate and apply hot-reloadable configuration and TLS changes (`SYSTEM RELOAD CONFIG`). */
    fn reload_config(&self) -> Result<()>;

    /** Validate and hot-reload native TLS certificates and private key (`SYSTEM RELOAD TLS`). */
    fn reload_tls(&self) -> Result<()>;

    /**
     * Mark this server draining (`/readyz` -> `503`) and proactively transfer Raft/shard
     * leadership (`SYSTEM DRAIN`) in preparation for a zero-downtime rolling restart.
     */
    fn drain_node(&self) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "SYSTEM DRAIN is supported only on a running CoordinatorDB server",
        ))
    }
}

/** Shared late-bound holder for [`ReloadAdmin`] controls. */
#[derive(Default)]
pub(crate) struct SharedReloadAdmin {
    inner: RwLock<Option<Weak<dyn ReloadAdmin>>>,
}

impl SharedReloadAdmin {
    fn set(&self, admin: Option<Weak<dyn ReloadAdmin>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = admin;
    }

    pub(crate) fn upgrade(&self) -> Option<Arc<dyn ReloadAdmin>> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

/** One user table exported in a consistent Online Snapshot Bootstrap manifest. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapTableInfo {
    pub db: String,
    pub name: String,
    pub table_id: u128,
    pub engine_name: String,
    pub create_sql: String,
}

/** One user sequence exported in a consistent Online Snapshot Bootstrap manifest. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapSequenceInfo {
    pub db: String,
    pub name: String,
    pub sequence_id: u128,
    pub owned: bool,
    pub create_sql: String,
    pub last_value: i128,
    pub is_called: bool,
}

/** Complete user catalog schema exported for Online Snapshot Bootstrap. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootstrapCatalogExport {
    pub databases: Vec<String>,
    pub functions: Vec<String>,
    pub sequences: Vec<BootstrapSequenceInfo>,
    pub tables: Vec<BootstrapTableInfo>,
    pub views: Vec<(String, String)>,
    pub dictionaries: Vec<(String, String)>,
    pub triggers: Vec<(String, String)>,
    pub procedures: Vec<(String, String)>,
}

/** Shared late-bound holder for the cluster [`NodeSource`] exposed by `system.nodes`. */
#[derive(Default)]
pub(crate) struct SharedNodeSource {
    inner: RwLock<Option<Weak<dyn NodeSource>>>,
}

impl SharedNodeSource {
    fn set(&self, source: Option<Weak<dyn NodeSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl NodeSource for SharedNodeSource {
    fn snapshot(&self) -> Vec<SystemNode> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`ReplicationSource`] exposed by `system.replication_status`. */
#[derive(Default)]
pub(crate) struct SharedReplicationSource {
    inner: RwLock<Option<Weak<dyn ReplicationSource>>>,
}

impl SharedReplicationSource {
    fn set(&self, source: Option<Weak<dyn ReplicationSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl ReplicationSource for SharedReplicationSource {
    fn snapshot(&self) -> Vec<SystemReplicationStatus> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`ReplicationAdmin`] controls. */
#[derive(Default)]
pub(crate) struct SharedReplicationAdmin {
    inner: RwLock<Option<Weak<dyn ReplicationAdmin>>>,
}

impl SharedReplicationAdmin {
    fn set(&self, admin: Option<Weak<dyn ReplicationAdmin>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = admin;
    }

    pub(crate) fn upgrade(&self) -> Option<Arc<dyn ReplicationAdmin>> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

/** Shared late-bound holder for [`DistributedTransactionSource`] exposed by `system.distributed_transactions`. */
#[derive(Default)]
pub(crate) struct SharedDistributedTransactionSource {
    inner: RwLock<Option<Weak<dyn DistributedTransactionSource>>>,
}

impl SharedDistributedTransactionSource {
    fn set(&self, source: Option<Weak<dyn DistributedTransactionSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl DistributedTransactionSource for SharedDistributedTransactionSource {
    fn snapshot(&self) -> Vec<SystemDistributedTransaction> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`MetastoreSource`] exposed by `system.metastore`. */
#[derive(Default)]
pub(crate) struct SharedMetastoreSource {
    inner: RwLock<Option<Weak<dyn MetastoreSource>>>,
}

impl SharedMetastoreSource {
    fn set(&self, source: Option<Weak<dyn MetastoreSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl MetastoreSource for SharedMetastoreSource {
    fn snapshot(&self) -> Vec<SystemMetastore> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`MetastoreAdmin`] controls. */
#[derive(Default)]
pub(crate) struct SharedMetastoreAdmin {
    inner: RwLock<Option<Weak<dyn MetastoreAdmin>>>,
}

impl SharedMetastoreAdmin {
    fn set(&self, admin: Option<Weak<dyn MetastoreAdmin>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = admin;
    }

    pub(crate) fn upgrade(&self) -> Option<Arc<dyn MetastoreAdmin>> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

/** Shared catalog, storage, planner, and defaults for sessions of one server. */
#[derive(Clone)]
pub struct ServerContext {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) struct Shared {
    pub(crate) catalog: Arc<AtomicCatalog>,
    pub(crate) access_store: Arc<AccessStore>,
    pub(crate) registry: Arc<EngineRegistry>,
    pub(crate) planner: QueryPlanner,
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) spill_root: Option<PathBuf>,
    pub(crate) settings: Arc<RwLock<QuerySettings>>,
    pub(crate) connections: Option<Arc<dyn ConnectionSource>>,
    pub(crate) nodes: Arc<SharedNodeSource>,
    pub(crate) replication: Arc<SharedReplicationSource>,
    pub(crate) replication_admin: Arc<SharedReplicationAdmin>,
    pub(crate) metastore: Arc<SharedMetastoreSource>,
    pub(crate) metastore_admin: Arc<SharedMetastoreAdmin>,
    pub(crate) reload_admin: Arc<SharedReloadAdmin>,
    pub(crate) distributed_transactions: Arc<SharedDistributedTransactionSource>,
    pub(crate) async_inserts: Option<Arc<AsyncInsertService>>,
    pub(crate) system_logs: Option<Arc<SystemLogService>>,
    pub(crate) mv_scheduler: Option<Arc<crate::mv_refresh::MaterializedViewScheduler>>,
    pub(crate) object_storage: Arc<crate::object_storage::EngineObjectStorage>,
    pub(crate) backups: Arc<coordinator_files::BackupsConfig>,
    pub(crate) storage_config: Arc<coordinator_files::StorageConfig>,
    pub(crate) block_private_url_networks: bool,
    pub(crate) started_at: std::time::Instant,
    pub(crate) metrics: Arc<QueryMetrics>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        if let Some(async_inserts) = self.async_inserts.take() {
            async_inserts.release_owner(&self.catalog, &self.files, &self.registry);
        }
        if let Some(logs) = self.system_logs.take() {
            logs.release_owner(&self.catalog, &self.files, &self.registry);
        }
        if let Some(sched) = self.mv_scheduler.take() {
            sched.release_owner();
        }
    }
}

impl ServerContext {
    pub(crate) fn of(engine: &SqlEngine) -> Self {
        Self {
            shared: Arc::new(Shared {
                catalog: Arc::clone(&engine.catalog),
                access_store: Arc::clone(&engine.access_store),
                registry: Arc::clone(&engine.registry),
                planner: engine.planner.clone(),
                files: Arc::clone(engine.session.shared_files()),
                spill_root: engine.rt.temporary_root(),
                settings: Arc::new(RwLock::new(engine.current_request_defaults())),
                connections: engine.rt.connection_source_shared(),
                nodes: Arc::new(SharedNodeSource::default()),
                replication: Arc::new(SharedReplicationSource::default()),
                replication_admin: engine
                    .replication_admin
                    .clone()
                    .unwrap_or_else(|| Arc::new(SharedReplicationAdmin::default())),
                metastore: Arc::new(SharedMetastoreSource::default()),
                metastore_admin: Arc::new(SharedMetastoreAdmin::default()),
                reload_admin: Arc::new(SharedReloadAdmin::default()),
                distributed_transactions: Arc::new(SharedDistributedTransactionSource::default()),
                async_inserts: engine
                    .async_inserts
                    .as_ref()
                    .map(AsyncInsertService::clone_owner),
                system_logs: engine
                    .system_logs
                    .as_ref()
                    .map(SystemLogService::clone_owner),
                mv_scheduler: engine
                    .mv_scheduler
                    .as_ref()
                    .map(crate::mv_refresh::MaterializedViewScheduler::clone_owner),
                object_storage: Arc::clone(&engine.object_storage),
                backups: Arc::clone(&engine.backups),
                storage_config: Arc::clone(&engine.storage_config),
                block_private_url_networks: engine.block_private_url_networks,
                started_at: engine.rt.server_started_at(),
                metrics: Arc::clone(&engine.metrics),
            }),
        }
    }

    /** Create an isolated SQL session without reopening server-wide state. */
    pub fn connect(&self) -> Result<SqlEngine> {
        SqlEngine::from_context(self)
    }

    /** Shared virtual [`FileStore`] backing this server's databases. */
    pub fn files(&self) -> Arc<dyn FileStore> {
        Arc::clone(&self.shared.files)
    }

    /** Shared durable [`AccessStore`] managing SQL RBAC, users, roles, and authentication. */
    pub fn access_store(&self) -> Arc<AccessStore> {
        Arc::clone(&self.shared.access_store)
    }

    /** Shared server-level `<backups>` configuration. */
    pub fn backups_config(&self) -> Arc<coordinator_files::BackupsConfig> {
        Arc::clone(&self.shared.backups)
    }

    /** Shared per-database [`crate::backup::BackupRegistry`] backing `system.backups`. */
    pub fn backup_registry(&self) -> Arc<crate::backup::BackupRegistry> {
        crate::backup::BackupRegistry::of(self.shared.files.as_ref())
    }

    /**
     * Record a pre-execution request error (for example, an HTTP parse failure rejected
     * before acquiring a query worker) directly into runtime telemetry and `system.query_log`.
     */
    pub fn record_query_log_error(
        &self,
        id: coordinator_system::QueryId,
        client: &coordinator_system::ClientInfo,
        database_name: &str,
        sql: &str,
        statement_kind: &'static str,
        error: &coordinator_types::Error,
    ) {
        if self.shared.metrics.is_enabled() {
            self.shared.metrics.record_completed(
                MetricQueryKind::from_statement_kind(statement_kind),
                MetricInterface::from_client_interface(client.interface),
                MetricQueryStatus::from_error(error),
                Some(MetricErrorCategory::from_category(
                    error.error_code().category(),
                )),
                0,
                0,
                0,
                0,
                0,
            );
        }
        if let Some(logs) = self.shared.system_logs.as_ref() {
            crate::query_log::record_direct_error(
                logs,
                id,
                client,
                database_name,
                sql,
                statement_kind,
                error,
            );
        }
    }

    /** Enable lock-free query execution metrics recording across all sessions of this server. */
    pub fn enable_metrics(&self) {
        self.shared.metrics.enable();
    }

    /** Return whether lock-free query execution metrics recording is currently enabled. */
    pub fn metrics_enabled(&self) -> bool {
        self.shared.metrics.is_enabled()
    }

    /** Monotonic instant captured when this server context was created. */
    pub fn started_at(&self) -> std::time::Instant {
        self.shared.started_at
    }

    /** Elapsed uptime of this server context in seconds. */
    pub fn uptime_seconds(&self) -> f64 {
        self.shared.started_at.elapsed().as_secs_f64()
    }

    /** Snapshot process-wide tracked server memory usage, peak, spillable bytes, and limit. */
    pub fn memory_metrics(&self) -> MemoryMetricsSnapshot {
        let tracker = crate::memory::server_memory();
        MemoryMetricsSnapshot {
            used: tracker.used(),
            peak: tracker.peak(),
            spillable: tracker.spillable(),
            limit: tracker.limit(),
        }
    }

    /** Snapshot the number of currently executing SQL queries without cloning process details. */
    pub fn running_queries_metrics(&self) -> RunningQueriesSnapshot {
        RunningQueriesSnapshot {
            total: coordinator_system::ProcessList::global().count(),
        }
    }

    /** Snapshot completed query counters, error categories, latency histograms, and spill I/O. */
    pub fn query_metrics(&self) -> QueryMetricsSnapshot {
        self.shared.metrics.snapshot()
    }

    /**
     * Snapshot in-memory storage engine caches (such as `part_cache` and `uncompressed_cache`)
     * without lazily initializing unused caches.
     */
    pub fn engine_cache_stats(&self) -> Vec<EngineCacheStats> {
        let mut stats = Vec::new();
        for engine in self.shared.registry.engines() {
            stats.extend(engine.cache_stats(self.shared.files.as_ref()));
        }
        stats
    }

    /** Snapshot asynchronous insert queue depths, memory usage, and cumulative flush counters. */
    pub fn async_insert_metrics(&self) -> AsyncInsertMetricsSnapshot {
        self.shared
            .async_inserts
            .as_ref()
            .map_or_else(AsyncInsertMetricsSnapshot::default, |svc| {
                svc.metrics_snapshot()
            })
    }

    /** Snapshot buffered, dropped, flushed, and error counters for `query_log` and `client_history`. */
    pub fn system_log_metrics(&self) -> SystemLogMetricsSnapshot {
        self.shared
            .system_logs
            .as_ref()
            .map_or_else(SystemLogMetricsSnapshot::default, |logs| {
                logs.metrics_snapshot()
            })
    }

    /** Snapshot process maintenance pool worker/queue state and per-database maintenance slots. */
    pub fn maintenance_metrics(&self) -> MaintenanceMetricsSnapshot {
        crate::background::maintenance_metrics(self.shared.files.as_ref())
    }

    /**
     * Snapshot materialized view refresh status buckets and totals without lazily
     * initializing an absent [`crate::mv_refresh::MvRefreshRegistry`].
     */
    pub fn mv_refresh_metrics(&self) -> MvRefreshMetricsSnapshot {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        if let Some(reg) = self
            .shared
            .files
            .caches()
            .try_get::<crate::mv_refresh::MvRefreshRegistry>()
        {
            reg.metrics_snapshot(&snap)
        } else {
            crate::mv_refresh::metrics_snapshot_without_registry(&snap)
        }
    }

    /**
     * Snapshot active local MVCC transactions (count and oldest age) and distributed 2PC
     * transactions (active and in-doubt) without initializing empty caches.
     */
    pub fn transaction_metrics(&self) -> TransactionMetricsSnapshot {
        let mut out = TransactionMetricsSnapshot::default();
        if let Some(tx_reg) = self
            .shared
            .files
            .caches()
            .try_get::<coordinator_storage::TxRegistry>()
        {
            let active = tx_reg.snapshot();
            out.active_local = active.len() as u64;
            if let Some(oldest_ns) = active.iter().map(|t| t.started_at_ns).min() {
                let now_ns = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
                    .min(u128::from(u64::MAX)) as u64;
                let age_ns = now_ns.saturating_sub(oldest_ns);
                out.oldest_local_age_seconds = (age_ns as f64) / 1_000_000_000.0;
            }
        }
        out.active_distributed = self.shared.distributed_transactions.snapshot().len() as u64;
        out.in_doubt_distributed = self
            .shared
            .files
            .caches()
            .try_get::<coordinator_files::TxCommitLog>()
            .map_or(0, |log| log.in_doubt_dtx().len() as u64);
        out
    }

    /** Snapshot cluster node health, replication lag streams, Raft metastore state, and read-only status. */
    pub fn cluster_metrics(&self) -> ClusterMetricsSnapshot {
        ClusterMetricsSnapshot {
            is_readonly: self.is_readonly(),
            nodes: self.shared.nodes.snapshot(),
            replication: self.shared.replication.snapshot(),
            metastore: self.shared.metastore.snapshot(),
        }
    }

    /**
     * Idempotently release a pinned server-side search snapshot lease without opening a SQL
     * session (safe for fast-path async RPC handlers).
     *
     * # Returns
     *
     * `true` if an active lease with `snapshot_token` was present and removed, `false` otherwise.
     */
    pub fn release_search_snapshot(&self, snapshot_token: u64) -> bool {
        self.shared
            .files
            .caches()
            .get::<coordinator_storage::SearchSnapshotLeaseRegistry>()
            .release(snapshot_token)
    }

    /**
     * Sweep all expired pinned search snapshot leases held by this node and return the count
     * removed.
     */
    pub fn sweep_expired_search_snapshots(&self) -> usize {
        self.shared
            .files
            .caches()
            .get::<coordinator_storage::SearchSnapshotLeaseRegistry>()
            .sweep_expired()
    }

    /**
     * Snapshot user database/table counts, active/inactive parts, total stored rows and bytes,
     * and unfinished mutation counts directly from the catalog and storage engines without SQL.
     *
     * When `include_tables` is `true`, also populates per-table `(database, table, active_parts, rows, bytes)`
     * entries in deterministic `(database, table)` order.
     *
     * # Errors
     *
     * Returns catalog or storage engine read errors if table metadata cannot be inspected.
     */
    pub fn storage_metrics(&self, include_tables: bool) -> Result<StorageMetricsSnapshot> {
        struct PinnedSession(StorageSession);
        impl Drop for PinnedSession {
            fn drop(&mut self) {
                self.0.end_statement();
                self.0.unpin_snapshot();
            }
        }

        let session = PinnedSession(StorageSession::new(
            Arc::clone(&self.shared.registry),
            Arc::clone(&self.shared.files),
        ));
        session.0.pin_snapshot();

        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let mut out = StorageMetricsSnapshot::default();
        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            out.databases += 1;
            let tables = snap.tables_in(db.id)?;
            for def in tables {
                out.tables += 1;
                let opened = session.0.table(&snap, db.id, def)?;
                let ctx = session.0.read();
                let table_rows = opened.total_rows(ctx)?.unwrap_or(0);
                let table_bytes = opened.total_bytes(ctx)?.unwrap_or(0);
                let mut table_active_parts = 0u64;
                if let Some(parts) = opened.parts(ctx)? {
                    for part in parts {
                        if part.active {
                            table_active_parts += 1;
                            out.active_parts += 1;
                        } else {
                            out.inactive_parts += 1;
                        }
                    }
                }
                for mutation in opened.mutations(ctx)? {
                    if !mutation.is_done {
                        out.mutations_active += 1;
                        let pending = mutation
                            .parts_to_do
                            .len()
                            .saturating_add(mutation.parts_in_progress.len())
                            as u64;
                        out.mutations_pending_parts =
                            out.mutations_pending_parts.saturating_add(pending);
                        if !mutation.latest_failed_part.is_empty()
                            || mutation.latest_fail_time > 0
                            || !mutation.latest_fail_reason.is_empty()
                        {
                            out.mutations_failed += 1;
                        }
                    }
                }
                out.total_rows = out.total_rows.saturating_add(table_rows);
                out.total_bytes = out.total_bytes.saturating_add(table_bytes);
                if include_tables {
                    out.per_table.push(TableStorageMetric {
                        database: db.name.clone(),
                        table: def.name.clone(),
                        active_parts: table_active_parts,
                        rows: table_rows,
                        bytes: table_bytes,
                    });
                }
            }
        }
        if include_tables {
            out.per_table
                .sort_by(|a, b| (&a.database, &a.table).cmp(&(&b.database, &b.table)));
        }
        Ok(out)
    }

    /** Shared external S3/R2 connection registry (`<connections>`). */
    pub fn object_connection_registry(
        &self,
    ) -> Arc<coordinator_object_store::ObjectConnectionRegistry> {
        Arc::clone(self.shared.object_storage.registry())
    }

    /** Sample available and total bytes of the database directory's filesystem. */
    pub fn disk_space(&self) -> Result<Option<coordinator_files::DiskSpace>> {
        self.shared.files.space()
    }

    /** Count non-system, non-temporary user databases and tables in the loaded catalog. */
    pub fn catalog_counts(&self) -> Result<(usize, usize)> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let mut databases = 0usize;
        let mut tables = 0usize;
        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            databases += 1;
            tables += snap.tables_in(db.id)?.len();
        }
        Ok((databases, tables))
    }

    /** Register (or clear) the live cluster [`NodeSource`] exposed through `system.nodes`. */
    pub fn set_node_source(&self, source: Option<Weak<dyn NodeSource>>) {
        self.shared.nodes.set(source);
    }

    /** Register (or clear) the live [`ReplicationSource`] exposed through `system.replication_status`. */
    pub fn set_replication_source(&self, source: Option<Weak<dyn ReplicationSource>>) {
        self.shared.replication.set(source);
    }

    /** Register (or clear) the server's [`ReplicationAdmin`] controller. */
    pub fn set_replication_admin(&self, admin: Option<Weak<dyn ReplicationAdmin>>) {
        self.shared.replication_admin.set(admin);
    }

    /** Clone the active [`ReplicationAdmin`] controller, if registered. */
    pub fn replication_admin(&self) -> Option<Arc<dyn ReplicationAdmin>> {
        self.shared.replication_admin.upgrade()
    }

    /** Register (or clear) the live [`MetastoreSource`] exposed through `system.metastore`. */
    pub fn set_metastore_source(&self, source: Option<Weak<dyn MetastoreSource>>) {
        self.shared.metastore.set(source);
    }

    /** Register (or clear) the live [`DistributedTransactionSource`] exposed through `system.distributed_transactions`. */
    pub fn set_distributed_transaction_source(
        &self,
        source: Option<Weak<dyn DistributedTransactionSource>>,
    ) {
        self.shared.distributed_transactions.set(source);
    }

    /** Register (or clear) the server's [`MetastoreAdmin`] controller. */
    pub fn set_metastore_admin(&self, admin: Option<Weak<dyn MetastoreAdmin>>) {
        self.shared.metastore_admin.set(admin);
    }

    /** Clone the active [`MetastoreAdmin`] controller, if registered. */
    pub fn metastore_admin(&self) -> Option<Arc<dyn MetastoreAdmin>> {
        self.shared.metastore_admin.upgrade()
    }

    /** Register (or clear) the server's [`ReloadAdmin`] controller. */
    pub fn set_reload_admin(&self, admin: Option<Weak<dyn ReloadAdmin>>) {
        self.shared.reload_admin.set(admin);
    }

    /** Clone the active [`ReloadAdmin`] controller, if registered. */
    pub fn reload_admin(&self) -> Option<Arc<dyn ReloadAdmin>> {
        self.shared.reload_admin.upgrade()
    }

    /**
     * Dynamically update the process-wide server tracked-memory budget (`0` = unlimited).
     *
     * Existing reservations remain valid; subsequent memory reservations immediately enforce
     * the updated limit.
     */
    pub fn update_max_server_memory(&self, limit: u64) {
        crate::memory::update_limit(limit);
    }

    /**
     * Dynamically update the server-wide default per-statement execution limits inherited by
     * new sessions and non-overridden statements (`0` = unlimited/disabled).
     */
    pub fn update_query_defaults(
        &self,
        max_query_time: u64,
        max_sort_memory: u64,
        max_group_by_memory: u64,
    ) {
        let mut guard = self
            .shared
            .settings
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        guard.max_query_time = max_query_time;
        guard.max_sort_memory = max_sort_memory;
        guard.max_group_by_memory = max_group_by_memory;
    }

    /** Snapshot the current live server-wide default [`QuerySettings`]. */
    pub fn query_defaults_snapshot(&self) -> QuerySettings {
        self.shared
            .settings
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Whether this server currently rejects user writes (read-only replica or fenced primary). */
    pub fn is_readonly(&self) -> bool {
        let slot = ReplicationHookSlot::of(self.shared.files.as_ref());
        slot.is_replica_readonly() || slot.is_fenced_readonly()
    }

    /** Resolve the non-system, non-temporary database name owning `table_id`, if any. */
    pub fn resolve_table_database(&self, table_id: u128) -> Option<String> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let def = snap.table_by_uuid(table_id)?;
        let db = def.storage.database_name.as_ref();
        if db.is_empty()
            || db.eq_ignore_ascii_case("system")
            || db.eq_ignore_ascii_case("_temporary_and_external_tables")
        {
            return None;
        }
        Some(db.to_owned())
    }

    /** Fetch the current [`TableDef`] for `table_id` from the catalog, if it exists. */
    pub fn table_def_by_uuid(&self, table_id: u128) -> Option<TableDef> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        snap.table_by_uuid(table_id).cloned()
    }

    /** Export all non-system databases, functions, topologically ordered tables, views, and dictionaries. */
    pub fn export_bootstrap_catalog(&self) -> Result<BootstrapCatalogExport> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let mut export = BootstrapCatalogExport::default();

        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            export.databases.push(db.name.clone());
        }
        export.databases.sort();

        let ordered_funcs = topo_sort_user_functions(snap.user_functions()?);
        let mut raw_views: Vec<RawViewEntry> = Vec::new();
        for func in ordered_funcs {
            let sql = format_bootstrap_function_sql(&func.sql);
            if let coordinator_catalog::UserFunctionKind::Table { body, .. } = &func.kind {
                // Table functions (UDTFs) can reference user views and be referenced by other
                // views/MVs, so include them in the joint topological sort with views and MVs.
                let mut deps = coordinator_sql::collect_select_table_refs(body, "default");
                for dep_fn in coordinator_plan::called_user_function_names(func) {
                    deps.push((String::new(), dep_fn));
                }
                raw_views.push(RawViewEntry {
                    key: (String::new(), func.name.to_ascii_lowercase()),
                    db: "default".to_string(),
                    deps,
                    sql,
                });
            } else {
                export.functions.push(sql);
            }
        }

        // Gather all user tables, views, MVs, and sequences across all user databases.
        let seq_store = SequenceStateStore::of(self.shared.files.as_ref());
        let mut raw_tables: Vec<(String, &TableDef)> = Vec::new();
        let mut raw_mvs: Vec<(String, &coordinator_catalog::MaterializedViewDef)> = Vec::new();
        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            for seq in snap.sequences_in(db.id)? {
                let state = seq_store.inspect(Some(self.shared.files.as_ref()), seq)?;
                let (last_value, is_called) = if state.is_called {
                    // Export the durable high-water mark so failover never duplicates cached values.
                    (state.logged_limit, true)
                } else {
                    (state.current, false)
                };
                let mut ast = seq.to_create_ast(Some(&db.name), false, true);
                ast.if_not_exists = true;
                let create_sql = coordinator_sql::format_create_sequence(&ast, Layout::OneLine);
                export.sequences.push(BootstrapSequenceInfo {
                    db: db.name.clone(),
                    name: seq.name.clone(),
                    sequence_id: seq.uuid,
                    owned: seq.owned_by_table_uuid.is_some(),
                    create_sql,
                    last_value,
                    is_called,
                });
            }
            for def in snap.tables_in(db.id)? {
                raw_tables.push((db.name.clone(), def));
            }
            for view in snap.views_in(db.id)? {
                let home = |_t: &str| -> Result<Option<String>> { Ok(Some(db.name.clone())) };
                let mut sql =
                    view_create_query(Some(&db.name), view, None, &home, Layout::OneLine)?;
                let mut deps = Vec::new();
                if let Ok(parsed) = coordinator_sql::parse(&sql)
                    && let Some(coordinator_sql::Statement::CreateView(cv)) =
                        parsed.statements.first()
                {
                    let mut cv = (**cv).clone();
                    deps = coordinator_sql::collect_select_table_refs(&cv.select, &db.name);
                    for fn_name in coordinator_plan::select_called_function_names(&cv.select) {
                        deps.push((String::new(), fn_name));
                    }
                    cv.if_not_exists = true;
                    cv.uuid = Some(view.uuid);
                    sql = coordinator_sql::format_create_view(&cv, None, Layout::OneLine);
                }
                raw_views.push(RawViewEntry {
                    key: (db.name.to_ascii_lowercase(), view.name.to_ascii_lowercase()),
                    db: db.name.clone(),
                    deps,
                    sql,
                });
            }
            for mv in snap.materialized_views_in(db.id)? {
                raw_mvs.push((db.name.clone(), mv));
            }
            for dict in snap.dictionaries_in(db.id)? {
                let cd = coordinator_sql::CreateDictionary {
                    if_not_exists: true,
                    name: coordinator_sql::QualifiedName {
                        schema: Some(db.name.clone()),
                        name: dict.name.clone(),
                    },
                    uuid: Some(dict.uuid),
                    source: dict.source.clone(),
                    source_uuid: Some(dict.source_uuid),
                    key: dict.key.clone(),
                };
                let sql = coordinator_sql::format_create_dictionary(&cd, Layout::OneLine);
                export.dictionaries.push((db.name.clone(), sql));
            }
            for trig in snap.triggers_in(db.id)? {
                let mut ast = trig.parse_ast()?;
                ast.uuid = Some(trig.uuid);
                ast.table_uuid = Some(trig.table_uuid);
                ast.if_not_exists = true;
                ast.or_replace = false;
                ast.enabled = trig.enabled;
                ast.table = coordinator_sql::QualifiedName {
                    schema: Some(db.name.clone()),
                    name: trig.table_name.clone(),
                };
                let sql = coordinator_sql::format_create_trigger(&ast, Layout::OneLine);
                export.triggers.push((db.name.clone(), sql));
            }
            for proc_def in snap.procedures_in(db.id)? {
                let mut ast = proc_def.parse_ast()?;
                ast.uuid = Some(proc_def.uuid);
                ast.if_not_exists = true;
                ast.or_replace = false;
                ast.name = coordinator_sql::QualifiedName {
                    schema: Some(db.name.clone()),
                    name: proc_def.name.clone(),
                };
                let sql = coordinator_sql::format_create_procedure(&ast, Layout::OneLine);
                export.procedures.push((db.name.clone(), sql));
            }
        }

        // Jointly topologically sort materialized views and regular views by dependency order so
        // MVs selecting from regular views, regular views selecting from MVs, chained MVs, and
        // stacked views all replay cleanly in one pass.
        for (db_name, mv) in raw_mvs {
            let mut ast = coordinator_catalog::parse_mv(mv)?;
            ast.name = coordinator_sql::QualifiedName {
                schema: Some(db_name.clone()),
                name: mv.name.clone(),
            };
            ast.if_not_exists = true;
            ast.or_replace = false;
            ast.uuid = Some(mv.uuid);
            ast.inner_uuid = mv.owns_inner_table.then_some(mv.target_table_uuid);
            ast.populate = false;
            if ast.refresh.is_some() {
                ast.with_data = Some(false);
            }
            let mut deps = mv.dependencies.clone();
            for fn_name in coordinator_plan::select_called_function_names(&ast.select) {
                deps.push((String::new(), fn_name));
            }
            let sql = coordinator_sql::format_create_materialized_view(&ast, None, Layout::OneLine);
            raw_views.push(RawViewEntry {
                key: (db_name.to_ascii_lowercase(), mv.name.to_ascii_lowercase()),
                db: db_name,
                deps,
                sql,
            });
        }
        export.views.extend(topo_sort_views(raw_views));

        let ordered = topo_sort_tables(raw_tables);
        for (db_name, def) in ordered {
            let raw_sql = table_create_with_metadata(Some(&db_name), def, Layout::OneLine)?;
            let create_sql = inject_table_uuid_and_ine(&raw_sql, def.storage.table_id)?;
            export.tables.push(BootstrapTableInfo {
                db: db_name,
                name: def.name.clone(),
                table_id: def.storage.table_id,
                engine_name: def.storage.engine.to_string(),
                create_sql,
            });
        }

        Ok(export)
    }

    /**
     * Execute a replicated DDL statement on this replica with replication emission suppressed
     * and `wait_for_alter = 0` (so column alters never block on paused replica maintenance).
     */
    pub fn apply_replicated_ddl(&self, db: &str, sql: &str) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();

        let mut engine = SqlEngine::open_internal(
            Arc::clone(&self.shared.catalog),
            Arc::clone(&self.shared.files),
            Arc::clone(&self.shared.registry),
            self.shared.planner.clone(),
        )?;
        let _ = engine.run_program("SET wait_for_alter = 0");
        if !db.is_empty() && !db.eq_ignore_ascii_case("default") {
            let _ = engine.run_program(&format!("USE {}", quote_identifier(db)));
        }
        engine.run_program(sql)?;
        Ok(())
    }

    /** Apply a replicated `SequenceAdvance` or bootstrap sequence state directly on a replica. */
    pub fn apply_replicated_sequence_advance(
        &self,
        db: &str,
        sequence_id: u128,
        last_value: i128,
        is_called: bool,
    ) -> Result<()> {
        if !db.is_empty() {
            let dir = coordinator_types::table_data_path(sequence_id);
            self.shared
                .files
                .assign_path_owner(&dir, &encode_filename(db))?;
        }
        SequenceStateStore::of(self.shared.files.as_ref()).apply_replicated_advance(
            self.shared.files.as_ref(),
            sequence_id,
            last_value,
            is_called,
        )
    }

    /** Drop all non-system user tables/views/dictionaries/sequences/databases before applying a fresh bootstrap. */
    pub fn clear_user_databases_for_bootstrap(&self) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();

        let mut engine = SqlEngine::open_internal(
            Arc::clone(&self.shared.catalog),
            Arc::clone(&self.shared.files),
            Arc::clone(&self.shared.registry),
            self.shared.planner.clone(),
        )?;

        let export = self.export_bootstrap_catalog()?;
        // Drop stored procedures in every non-system database (including `default`) before
        // dropping functions, tables, and databases so re-bootstrap never leaves stale bodies.
        {
            let temp = coordinator_catalog::TemporaryCatalog::default();
            let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            for db in &export.databases {
                if let Some(db_id) = snap.db_of_schema(db)? {
                    for proc_def in snap.procedures_in(db_id)? {
                        let _ = engine.run_program(&format!(
                            "DROP PROCEDURE IF EXISTS {}.{}",
                            quote_identifier(db),
                            quote_identifier(&proc_def.name)
                        ));
                    }
                }
            }
        }
        // Drop persistent user functions in reverse dependency order before tables/views/databases.
        {
            let temp = coordinator_catalog::TemporaryCatalog::default();
            let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            let ordered_funcs = topo_sort_user_functions(snap.user_functions()?);
            for func in ordered_funcs.into_iter().rev() {
                let _ = engine.run_program(&format!(
                    "DROP FUNCTION IF EXISTS {}",
                    quote_identifier(&func.name)
                ));
            }
        }
        // Drop regular views, then materialized views in reverse dependency order, then dictionaries.
        {
            let temp = coordinator_catalog::TemporaryCatalog::default();
            let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            let mut all_mvs: Vec<(String, &coordinator_catalog::MaterializedViewDef)> = Vec::new();
            let mut all_views: Vec<(String, String)> = Vec::new();
            let mut all_dicts: Vec<(String, String)> = Vec::new();
            for db in &export.databases {
                if let Some(db_id) = snap.db_of_schema(db)? {
                    for view in snap.views_in(db_id)? {
                        all_views.push((db.clone(), view.name.clone()));
                    }
                    for mv in snap.materialized_views_in(db_id)? {
                        all_mvs.push((db.clone(), mv));
                    }
                    for dict in snap.dictionaries_in(db_id)? {
                        all_dicts.push((db.clone(), dict.name.clone()));
                    }
                }
            }
            for (db, name) in all_views {
                let _ = engine.run_program(&format!(
                    "DROP VIEW IF EXISTS {}.{}",
                    quote_identifier(&db),
                    quote_identifier(&name)
                ));
            }
            for (db, mv) in topo_sort_mvs(all_mvs).into_iter().rev() {
                let _ = engine.run_program(&format!(
                    "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                    quote_identifier(&db),
                    quote_identifier(&mv.name)
                ));
            }
            for (db, name) in all_dicts {
                let _ = engine.run_program(&format!(
                    "DROP DICTIONARY IF EXISTS {}.{}",
                    quote_identifier(&db),
                    quote_identifier(&name)
                ));
            }
        }
        // Drop tables in reverse topological order (FK children before parents).
        for table in export.tables.iter().rev() {
            engine.run_program(&format!(
                "DROP TABLE IF EXISTS {}.{} SYNC",
                quote_identifier(&table.db),
                quote_identifier(&table.name)
            ))?;
        }
        // Drop remaining standalone sequences after their tables have been removed.
        for seq in &export.sequences {
            if !seq.owned {
                engine.run_program(&format!(
                    "DROP SEQUENCE IF EXISTS {}.{} SYNC",
                    quote_identifier(&seq.db),
                    quote_identifier(&seq.name)
                ))?;
            }
        }
        for db in &export.databases {
            if !db.eq_ignore_ascii_case("default") {
                engine.run_program(&format!(
                    "DROP DATABASE IF EXISTS {} SYNC",
                    quote_identifier(db)
                ))?;
            }
        }
        Ok(())
    }

    /** Return the replication bootstrap mode for the named storage engine. */
    pub fn bootstrap_mode_for_engine(&self, engine_name: &str) -> ReplicationBootstrapMode {
        self.shared
            .registry
            .engine(engine_name)
            .map(|engine| engine.replication_bootstrap_mode())
            .unwrap_or(ReplicationBootstrapMode::None)
    }

    /** Stage a new temporary directory for an incoming replicated part. */
    pub fn columnstore_stage_part_dir(
        &self,
        table_id: u128,
        part_name: &str,
    ) -> Result<(String, String)> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .stage_replicated_part_dir(self.shared.files.as_ref(), table_id, part_name)
    }

    /** Atomically validate and publish a staged replicated part. */
    pub fn apply_replicated_part(
        &self,
        table_id: u128,
        tmp_dir: &str,
        part_name: &str,
        sync: bool,
    ) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .publish_replicated_part(
                self.shared.files.as_ref(),
                table_id,
                tmp_dir,
                part_name,
                sync,
            )
    }

    /** Apply a replicated truncation for a part-based table. */
    pub fn apply_replicated_truncate(&self, table_id: u128) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .truncate_replicated_table(self.shared.files.as_ref(), table_id)
    }

    /** Apply a single replicated delta frame. */
    pub fn apply_replicated_memorystore_frame(
        &self,
        table_id: u128,
        sequence: u64,
        frame_bytes: &[u8],
    ) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .apply_replicated_frame(self.shared.files.as_ref(), table_id, sequence, frame_bytes)
    }

    /** Apply an atomic multi-table replicated frame-group commit. */
    pub fn apply_replicated_memorystore_group(
        &self,
        frames: &[(u128, u64, Vec<u8>)],
    ) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .apply_replicated_group(self.shared.files.as_ref(), frames)
    }

    /** Export a self-contained snapshot blob for Online Bootstrap. */
    pub fn export_memorystore_snapshot(&self, table_id: u128) -> Result<Vec<u8>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .export_replicated_snapshot(self.shared.files.as_ref(), table_id)
    }

    /** Load a bootstrapped snapshot blob onto this replica. */
    pub fn import_memorystore_snapshot(&self, table_id: u128, snapshot_bytes: &[u8]) -> Result<()> {
        let Some(def) = self.table_def_by_uuid(table_id) else {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("table UUID {table_id} not found during snapshot bootstrap import"),
            ));
        };
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .import_replicated_snapshot(self.shared.files.as_ref(), &def, snapshot_bytes)
    }

    /** List `(relative_path, byte_len)` for all files inside a replicated part. */
    pub fn columnstore_part_files(
        &self,
        table_id: u128,
        part_name: &str,
    ) -> Result<Vec<(String, u64)>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_part_files(self.shared.files.as_ref(), table_id, part_name)
    }

    /** Full virtual path for one file inside a replicated part. */
    pub fn columnstore_part_file_path(
        &self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
    ) -> Result<String> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_part_file_path(table_id, part_name, rel_path)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnsupportedFeature,
                    "registered part-replication engine returned no part file path",
                )
            })
    }

    /** Find the active part covering `[min_block, max_block]` within `partition_id` (Merge Coalescing). */
    pub fn columnstore_find_covering_part(
        &self,
        table_id: u128,
        partition_id: &str,
        min_block: u64,
        max_block: u64,
    ) -> Result<Option<PartRef>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .find_replicated_covering_part(
                self.shared.files.as_ref(),
                table_id,
                partition_id,
                min_block,
                max_block,
            )
    }

    /** Apply a replicated `DROP PARTITION` (or `DETACH PARTITION`) to `table_id`. */
    pub fn columnstore_drop_partition(&self, table_id: u128, partition_id: &str) -> Result<()> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .drop_replicated_partition(self.shared.files.as_ref(), table_id, partition_id)
    }

    /** Snapshot all currently active parts of `table_id`. */
    pub fn columnstore_active_parts(&self, table_id: u128) -> Result<Vec<PartRef>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_active_parts(self.shared.files.as_ref(), table_id)
    }

    /**
     * Snapshot all prepared distributed 2PC transactions (`gtx_id -> local_tx_id`) left
     * in doubt on disk across a crash, awaiting reconciliation against the Raft metastore.
     */
    pub fn in_doubt_distributed_txs(&self) -> BTreeMap<u128, u64> {
        coordinator_files::TxCommitLog::of(self.shared.files.as_ref()).in_doubt_dtx()
    }

    /**
     * Reconcile one startup-preserved in-doubt distributed 2PC transaction (`gtx_id`,
     * `local_tx_id`) according to the authoritative cluster decision (`committed`).
     *
     * # Errors
     *
     * Returns `IO_ERROR` or storage errors if finalizing `tx_commit.log` or table intents fails.
     */
    pub fn reconcile_in_doubt_tx(
        &self,
        gtx_id: u128,
        local_tx_id: u64,
        committed: bool,
    ) -> Result<()> {
        let files = self.shared.files.as_ref();
        let ctx = coordinator_storage::ReadCtx::new(&self.shared.files);
        // Apply or abort every storage engine's prepared state BEFORE marking `gtx_id`
        // resolved in `tx_commit.log`, so an error or crash mid-reconciliation keeps the
        // transaction in `in_doubt_distributed_txs()` for safe idempotent retry.
        for engine in self.shared.registry.engines() {
            let _ = engine.reconcile_prepared_tx(ctx, local_tx_id, committed)?;
        }
        let tx_log = coordinator_files::TxCommitLog::of(files);
        tx_log.resolve_in_doubt_tx(files, gtx_id, local_tx_id, committed, true)?;
        Ok(())
    }
}

fn inject_table_uuid_and_ine(sql: &str, table_id: u128) -> Result<String> {
    let parsed = coordinator_sql::parse(sql)?;
    if let Some(coordinator_sql::Statement::CreateTable(ct)) = parsed.statements.first() {
        let mut ct = (**ct).clone();
        ct.if_not_exists = true;
        ct.uuid = Some(table_id);
        return Ok(format_create_table(&ct, Layout::OneLine));
    }
    Ok(sql.to_owned())
}

pub(crate) fn topo_sort_tables<'a>(
    tables: Vec<(String, &'a TableDef)>,
) -> Vec<(String, &'a TableDef)> {
    let by_id: BTreeMap<u128, (String, &'a TableDef)> = tables
        .into_iter()
        .map(|(db, def)| (def.storage.table_id, (db, def)))
        .collect();
    let mut visited = HashSet::new();
    let mut ordered = Vec::with_capacity(by_id.len());

    fn visit<'a>(
        id: u128,
        by_id: &BTreeMap<u128, (String, &'a TableDef)>,
        visited: &mut HashSet<u128>,
        visiting: &mut HashSet<u128>,
        ordered: &mut Vec<(String, &'a TableDef)>,
    ) {
        if visited.contains(&id) || !visiting.insert(id) {
            return;
        }
        if let Some((db, def)) = by_id.get(&id) {
            for fk in &def.constraints.foreign_keys {
                if let Some(parent) = fk.parent_uuid
                    && parent != id
                {
                    visit(parent, by_id, visited, visiting, ordered);
                }
            }
            visited.insert(id);
            ordered.push((db.clone(), *def));
        }
        visiting.remove(&id);
    }

    let mut visiting = HashSet::new();
    for &id in by_id.keys() {
        visit(id, &by_id, &mut visited, &mut visiting, &mut ordered);
    }
    ordered
}

pub(crate) fn topo_sort_mvs<'a>(
    mvs: Vec<(String, &'a coordinator_catalog::MaterializedViewDef)>,
) -> Vec<(String, &'a coordinator_catalog::MaterializedViewDef)> {
    let by_name: BTreeMap<
        (String, String),
        (String, &'a coordinator_catalog::MaterializedViewDef),
    > = mvs
        .into_iter()
        .map(|(db, mv)| {
            (
                (db.to_ascii_lowercase(), mv.name.to_ascii_lowercase()),
                (db, mv),
            )
        })
        .collect();
    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
    let mut ordered = Vec::with_capacity(by_name.len());

    fn visit<'a>(
        key: &(String, String),
        by_name: &BTreeMap<
            (String, String),
            (String, &'a coordinator_catalog::MaterializedViewDef),
        >,
        visited: &mut HashSet<(String, String)>,
        visiting: &mut HashSet<(String, String)>,
        ordered: &mut Vec<(String, &'a coordinator_catalog::MaterializedViewDef)>,
    ) {
        if visited.contains(key) || !visiting.insert(key.clone()) {
            return;
        }
        if let Some((db, mv)) = by_name.get(key) {
            for (dep_db, dep_name) in &mv.dependencies {
                let dep_key = (dep_db.to_ascii_lowercase(), dep_name.to_ascii_lowercase());
                if &dep_key != key && by_name.contains_key(&dep_key) {
                    visit(&dep_key, by_name, visited, visiting, ordered);
                }
            }
            visited.insert(key.clone());
            ordered.push((db.clone(), *mv));
        }
        visiting.remove(key);
    }

    for key in by_name.keys() {
        visit(key, &by_name, &mut visited, &mut visiting, &mut ordered);
    }
    ordered
}

fn format_bootstrap_function_sql(sql: &str) -> String {
    if let Ok(parsed) = coordinator_sql::parse(sql)
        && let Some(coordinator_sql::Statement::CreateFunction(cf)) = parsed.statements.first()
    {
        let mut cf = (**cf).clone();
        cf.if_not_exists = true;
        cf.or_replace = false;
        return coordinator_sql::format_create_function(&cf, Layout::OneLine);
    }
    sql.to_owned()
}

struct RawViewEntry {
    /** Canonical dependency key: `(db_lower, name_lower)` for views/MVs, `("", name_lower)` for global UDTFs. */
    key: (String, String),
    db: String,
    deps: Vec<(String, String)>,
    sql: String,
}

fn topo_sort_views(views: Vec<RawViewEntry>) -> Vec<(String, String)> {
    let by_name: BTreeMap<(String, String), RawViewEntry> = views
        .into_iter()
        .map(|entry| (entry.key.clone(), entry))
        .collect();
    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
    let mut ordered = Vec::with_capacity(by_name.len());

    fn visit(
        key: &(String, String),
        by_name: &BTreeMap<(String, String), RawViewEntry>,
        visited: &mut HashSet<(String, String)>,
        visiting: &mut HashSet<(String, String)>,
        ordered: &mut Vec<(String, String)>,
    ) {
        if visited.contains(key) || !visiting.insert(key.clone()) {
            return;
        }
        if let Some(entry) = by_name.get(key) {
            for (dep_db, dep_name) in &entry.deps {
                let dep_key = (dep_db.to_ascii_lowercase(), dep_name.to_ascii_lowercase());
                if &dep_key != key && by_name.contains_key(&dep_key) {
                    visit(&dep_key, by_name, visited, visiting, ordered);
                }
            }
            visited.insert(key.clone());
            ordered.push((entry.db.clone(), entry.sql.clone()));
        }
        visiting.remove(key);
    }

    for key in by_name.keys() {
        visit(key, &by_name, &mut visited, &mut visiting, &mut ordered);
    }
    ordered
}

pub(crate) fn topo_sort_user_functions<'a>(
    funcs: Vec<&'a coordinator_catalog::UserFunctionDef>,
) -> Vec<&'a coordinator_catalog::UserFunctionDef> {
    let by_name: BTreeMap<String, &'a coordinator_catalog::UserFunctionDef> =
        funcs.into_iter().map(|f| (f.name.clone(), f)).collect();
    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
    let mut ordered = Vec::with_capacity(by_name.len());

    fn visit<'a>(
        name: &str,
        by_name: &BTreeMap<String, &'a coordinator_catalog::UserFunctionDef>,
        visited: &mut HashSet<String>,
        visiting: &mut HashSet<String>,
        ordered: &mut Vec<&'a coordinator_catalog::UserFunctionDef>,
    ) {
        if visited.contains(name) || !visiting.insert(name.to_string()) {
            return;
        }
        if let Some(def) = by_name.get(name) {
            for dep in coordinator_plan::called_user_function_names(def) {
                if dep != name && by_name.contains_key(&dep) {
                    visit(&dep, by_name, visited, visiting, ordered);
                }
            }
            visited.insert(name.to_string());
            ordered.push(*def);
        }
        visiting.remove(name);
    }

    for name in by_name.keys() {
        visit(name, &by_name, &mut visited, &mut visiting, &mut ordered);
    }
    ordered
}

#[cfg(test)]
mod bootstrap_catalog_tests {
    use super::*;

    #[test]
    fn bootstrap_view_sort_orders_udtf_and_dependent_views_and_formats_functions_idempotently() {
        let fn_sql = format_bootstrap_function_sql("CREATE FUNCTION double_it AS (x) -> x * 2");
        assert!(
            fn_sql.contains("CREATE FUNCTION IF NOT EXISTS"),
            "expected IF NOT EXISTS in bootstrap function SQL: {fn_sql}"
        );

        let entries = vec![
            RawViewEntry {
                key: ("default".to_owned(), "v_after_udtf".to_owned()),
                db: "default".to_owned(),
                deps: vec![(String::new(), "my_udtf".to_owned())],
                sql: "CREATE VIEW IF NOT EXISTS default.v_after_udtf AS SELECT * FROM my_udtf(1)"
                    .to_owned(),
            },
            RawViewEntry {
                key: (String::new(), "my_udtf".to_owned()),
                db: "default".to_owned(),
                deps: vec![("default".to_owned(), "v_before_udtf".to_owned())],
                sql: "CREATE FUNCTION IF NOT EXISTS my_udtf(n Int64) RETURNS TABLE (a Int64) AS $$ SELECT a FROM default.v_before_udtf $$".to_owned(),
            },
            RawViewEntry {
                key: ("default".to_owned(), "v_before_udtf".to_owned()),
                db: "default".to_owned(),
                deps: vec![],
                sql: "CREATE VIEW IF NOT EXISTS default.v_before_udtf AS SELECT 1 AS a".to_owned(),
            },
        ];
        let ordered = topo_sort_views(entries);
        let sqls: Vec<&str> = ordered.iter().map(|(_, s)| s.as_str()).collect();
        let before_pos = sqls
            .iter()
            .position(|s| s.contains("v_before_udtf"))
            .unwrap();
        let udtf_pos = sqls
            .iter()
            .position(|s| s.contains("CREATE FUNCTION"))
            .unwrap();
        let after_pos = sqls
            .iter()
            .position(|s| s.contains("v_after_udtf"))
            .unwrap();
        assert!(before_pos < udtf_pos);
        assert!(udtf_pos < after_pos);
    }
}
