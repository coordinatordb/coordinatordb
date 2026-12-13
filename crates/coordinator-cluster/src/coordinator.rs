/*!
 * Multi-node [`NodeCoordinator`]: background health monitoring, shard-aware `INSERT`
 * placement, lazy schema sync, parallel `DDL`/`DML` broadcast, `SELECT` scatter/merge
 * with automatic replica read fallback, and live [`NodeSource`] snapshots for
 * `system.nodes`.
 */

use crate::distributed_table::{ClusterTableProvider, ShardStreamOpener};
use crate::merge::MergePlan;
use crate::placement::{InsertCandidate, PlacementPolicy, build_policy};
use crate::router::{
    CacheInvalidation, RoutePlan, UnionAllBranch, classify_statement_with_udaf,
    extract_streaming_insert_target,
};
use crate::topology::{ClusterConfig, NodeRole, OnNodeError, RemoteMember, RemoteShard, Topology};
use crate::transport::{
    LocalDiskProbe, LocalExecutor, NodeTransport, RemoteInsertStream, RemoteResultStream,
    is_missing_object_error, is_transport_error,
};
use coordinator_fileformat::options::FormatOptions;
use coordinator_output::{FnBatchSource, Format, OwnedBatch, Style, render, schema};
use coordinator_replication::ReadPreference;
use coordinator_sql::{
    CreateTable, Layout, Select, Setting, format_create_table, format_select, parse,
};
use coordinator_storage::DistributedTableProvider;
use coordinator_system::{NodeSource, SystemNode};
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/** Minimum estimated byte deduction per INSERT so equal-free shards balance naturally. */
const MIN_INSERT_BYTES_ESTIMATE: u64 = 4096;

/** Log severity emitted by [`NodeCoordinator`] to the host server logger. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterLogLevel {
    Debug,
    Warning,
}

/** Optional host logger hook injected by the embedding server. */
pub type ClusterLogHook = Arc<dyn Fn(ClusterLogLevel, &str) + Send + Sync>;

/** Selected destination for a streaming formatted `INSERT` (`REQUEST_INSERT` / HTTP). */
pub enum StreamingInsertTarget {
    Local,
    Remote {
        member: Arc<RemoteMember>,
        stream: Box<dyn RemoteInsertStream>,
    },
}

/** Optional callback returning local replication metrics `(readonly, epoch, applied_lsn, lag_ms, state)`. */
pub type LocalReplicationProbe = Arc<dyn Fn() -> (bool, u64, u64, u64, String) + Send + Sync>;

/** Optional callback invoked when a same-shard peer advertises a higher epoch (fencing). */
pub type EpochFenceHook = Arc<dyn Fn(u64) + Send + Sync>;

/** Shared cluster coordinator owned by one `coordinator-db serve` process. */
pub struct NodeCoordinator {
    topology: Arc<Topology>,
    config: ClusterConfig,
    placement: Box<dyn PlacementPolicy>,
    transport: Arc<dyn NodeTransport>,
    disk_probe: Arc<dyn LocalDiskProbe>,
    log_hook: ClusterLogHook,
    local_repl_probe: RwLock<Option<LocalReplicationProbe>>,
    epoch_fence_hook: RwLock<Option<EpochFenceHook>>,
    read_rr: Arc<AtomicUsize>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    poller: Mutex<Option<JoinHandle<()>>>,
}

/** Lightweight `Send + Sync` handle used by [`ClusterTableProvider`] to open shard streams. */
struct CoordinatorShardOpener {
    topology: Arc<Topology>,
    config: ClusterConfig,
    transport: Arc<dyn NodeTransport>,
    log_hook: ClusterLogHook,
    read_rr: Arc<AtomicUsize>,
}

impl ShardStreamOpener for CoordinatorShardOpener {
    fn shard_count(&self) -> usize {
        self.topology.remote_shards.len()
    }

    fn open_shard_stream(
        &self,
        shard_index: usize,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
        let Some(shard) = self.topology.remote_shards.get(shard_index) else {
            return Ok(None);
        };
        open_shard_stream_with_replica_fallback(
            &self.config,
            &*self.transport,
            &self.log_hook,
            &self.read_rr,
            shard,
            current_db,
            sql,
            settings,
        )
    }

    fn on_node_error(&self) -> OnNodeError {
        self.config.on_node_error
    }

    fn warn(&self, message: &str) {
        (self.log_hook)(ClusterLogLevel::Warning, message);
    }
}

impl NodeCoordinator {
    /**
     * Start a [`NodeCoordinator`] for `config`, sample local disk capacity, and launch
     * the background health-and-capacity poller thread for all configured shards and
     * replicas.
     */
    pub fn start(
        config: ClusterConfig,
        local_version: &str,
        transport: Arc<dyn NodeTransport>,
        disk_probe: Arc<dyn LocalDiskProbe>,
        log_hook: ClusterLogHook,
    ) -> Arc<Self> {
        let topology = Arc::new(Topology::from_config(&config, local_version));
        let placement = build_policy(config.placement);
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let coordinator = Arc::new(Self {
            topology,
            config,
            placement,
            transport,
            disk_probe,
            log_hook,
            local_repl_probe: RwLock::new(None),
            epoch_fence_hook: RwLock::new(None),
            read_rr: Arc::new(AtomicUsize::new(0)),
            stop,
            poller: Mutex::new(None),
        });

        coordinator.refresh_local_disk();

        if !coordinator.topology.all_remote_members.is_empty() {
            let weak = Arc::downgrade(&coordinator);
            let interval = Duration::from_millis(coordinator.config.health_interval_ms);
            let stop_signal = Arc::clone(&coordinator.stop);
            if let Ok(handle) = thread::Builder::new()
                .name("coordinator-nodes-health".to_owned())
                .spawn(move || {
                    loop {
                        let Some(coord) = weak.upgrade() else {
                            break;
                        };
                        coord.probe_all_nodes();
                        drop(coord);

                        let (lock, cvar) = &*stop_signal;
                        let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
                        if *guard {
                            break;
                        }
                        let (guard, _) = cvar
                            .wait_timeout(guard, interval)
                            .unwrap_or_else(PoisonError::into_inner);
                        if *guard {
                            break;
                        }
                    }
                })
            {
                *coordinator
                    .poller
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(handle);
            }
        }

        coordinator
    }

    /** Register a live local replication probe for `system.nodes` snapshots. */
    pub fn set_local_replication_probe(&self, probe: Option<LocalReplicationProbe>) {
        *self
            .local_repl_probe
            .write()
            .unwrap_or_else(PoisonError::into_inner) = probe;
    }

    /** Register a callback invoked when a peer in the local shard reports a higher epoch. */
    pub fn set_epoch_fence_hook(&self, hook: Option<EpochFenceHook>) {
        *self
            .epoch_fence_hook
            .write()
            .unwrap_or_else(PoisonError::into_inner) = hook;
    }

    /** Immutable view of the parsed [`ClusterConfig`]. */
    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    /** Refresh cached local filesystem disk-space snapshot. */
    pub fn refresh_local_disk(&self) {
        if let Ok(Some(space)) = self.disk_probe.disk_space() {
            self.topology.update_local_disk(space.free, space.total);
        }
    }

    /** Subtract estimated written bytes from the local free-space snapshot. */
    pub fn note_local_written_bytes(&self, bytes: u64) {
        self.topology
            .note_local_written_bytes(bytes.max(MIN_INSERT_BYTES_ESTIMATE));
    }

    /** Subtract estimated written bytes from a remote member's cached free-space snapshot. */
    pub fn note_remote_written_bytes(&self, member: &RemoteMember, bytes: u64) {
        member.note_written_bytes(bytes.max(MIN_INSERT_BYTES_ESTIMATE));
    }

    /** Mark a remote member offline after a streaming transport error. */
    pub fn mark_remote_offline(&self, member: &RemoteMember, err: &Error) {
        member.mark_offline(err.message().to_owned());
        self.transport.on_node_offline(&member.endpoint.id);
    }

    /** Probe local disk space and every configured remote primary and replica in parallel. */
    pub fn probe_all_nodes(&self) {
        self.refresh_local_disk();
        if let Some(probe) = self
            .local_repl_probe
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            let (readonly, epoch, applied_lsn, lag_ms, state) = probe();
            self.topology
                .update_local_replication(readonly, epoch, applied_lsn, lag_ms, state);
        }
        let local_shard_id = self.topology.local_shard_id.clone();
        let fence_hook = self
            .epoch_fence_hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        thread::scope(|scope| {
            for member in &self.topology.all_remote_members {
                let member = Arc::clone(member);
                let transport = Arc::clone(&self.transport);
                let log_hook = Arc::clone(&self.log_hook);
                let local_shard_id = local_shard_id.clone();
                let fence_hook = fence_hook.clone();
                scope.spawn(move || match transport.probe_status(&member.endpoint) {
                    Ok(info) => {
                        if member.shard_id == local_shard_id
                            && info.epoch > 0
                            && let Some(hook) = fence_hook
                        {
                            hook(info.epoch);
                        }
                        member.mark_alive_with_replication(
                            info.free_bytes,
                            info.total_bytes,
                            info.readonly,
                            info.server_version,
                            info.epoch,
                            info.applied_lsn,
                            info.lag_ms,
                            info.replication_state,
                        );
                    }
                    Err(err) => {
                        member.mark_offline(err.message().to_owned());
                        transport.on_node_offline(&member.endpoint.id);
                        (log_hook)(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Health probe for node '{}' ({}) failed: {err}",
                                member.endpoint.id, member.endpoint.address
                            ),
                        );
                    }
                });
            }
        });
    }

    /**
     * Select ordered candidate shards eligible to receive an `INSERT`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::IoError`] if neither the local node nor any live remote shard
     * primary is writable below its `max_disk_usage_percent`.
     */
    pub fn select_insert_targets(&self) -> Result<Vec<InsertCandidate>, Error> {
        if !self.topology.local_health().probed {
            self.refresh_local_disk();
        }
        if self
            .topology
            .remote_shards
            .iter()
            .any(|s| !s.primary.health().probed)
        {
            self.probe_all_nodes();
        }

        let mut ranked = self.placement.select_candidates(&self.topology);
        if ranked.is_empty() {
            self.probe_all_nodes();
            ranked = self.placement.select_candidates(&self.topology);
        }
        if ranked.is_empty() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "no local or remote node has disk usage below max_disk_usage_percent ({}%)",
                    self.config.max_disk_usage_percent
                ),
            ));
        }
        Ok(ranked)
    }

    /**
     * Build a statement-scoped [`DistributedTableProvider`] bound to this cluster's shard
     * topology, replica fallback rules, and streaming transport.
     */
    pub fn distributed_table_provider(
        &self,
        current_db: &str,
        settings: &[Setting],
    ) -> Arc<dyn DistributedTableProvider> {
        let opener = Arc::new(CoordinatorShardOpener {
            topology: Arc::clone(&self.topology),
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            log_hook: Arc::clone(&self.log_hook),
            read_rr: Arc::clone(&self.read_rr),
        });
        Arc::new(ClusterTableProvider::new(
            opener,
            current_db.to_owned(),
            settings.to_vec(),
        ))
    }

    /**
     * Whether `sql` is a single Level-2 distributed `SELECT` (`JOIN`, CTE, subquery,
     * window, compound `SELECT`, `VIEW`, or non-algebraic aggregate) that HTTP can execute
     * as a native streaming `QueryStream` with [`Self::distributed_table_provider`].
     */
    pub fn is_distributed_stream_query(&self, local: &dyn LocalExecutor, sql: &str) -> bool {
        if self.topology.remote_shards.is_empty() {
            return false;
        }
        let Ok(ast) = parse(sql) else {
            return false;
        };
        if ast.statements.len() != 1 {
            return false;
        }
        let current_db = local.current_database();
        matches!(
            classify_statement_with_udaf(
                &ast.statements[0],
                current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            ),
            Ok(RoutePlan::SelectDistributed)
        )
    }

    /**
     * Whether `sql` can bypass distributed coordination and stay on the local fast path
     * (used by HTTP to keep native streaming output for local-only queries).
     */
    pub fn is_local_only_query(&self, local: &dyn LocalExecutor, sql: &str) -> bool {
        if self.topology.remote_shards.is_empty() {
            return true;
        }
        let Ok(ast) = parse(sql) else {
            return true;
        };
        if ast.statements.is_empty() {
            return true;
        }
        let current_db = local.current_database();
        ast.statements.iter().all(|stmt| {
            !matches!(stmt, coordinator_sql::Statement::Begin { .. })
                && matches!(
                    classify_statement_with_udaf(
                        stmt,
                        current_db,
                        |name| local.has_temporary_object(name),
                        |db, name| local.is_view(db, name),
                        |name| local.is_aggregate_udf(name),
                    ),
                    Ok(RoutePlan::LocalOnly)
                )
        })
    }

    /** Execute a SQL query string across the local node and all configured remote shards. */
    pub fn execute_query(
        &self,
        local: &mut dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if self.topology.remote_shards.is_empty() {
            return local.query_local(sql, settings);
        }
        let ast = match parse(sql) {
            Ok(ast) if !ast.statements.is_empty() => ast,
            _ => return local.query_local(sql, settings),
        };

        let mut last_result = QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        };

        for (stmt, stmt_sql) in ast.statements.iter().zip(ast.statement_sources.iter()) {
            if matches!(stmt, coordinator_sql::Statement::Begin { .. }) {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Transactions are not supported across distributed cluster shards.",
                ));
            }
            let current_db = local.current_database().to_owned();
            let route = classify_statement_with_udaf(
                stmt,
                &current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            )?;
            if !matches!(route, RoutePlan::LocalOnly) {
                // Enforce session RBAC before forwarding any write/DML/DDL to remote shards
                // that authenticate with the privileged inter-node secret.
                local.authorize_statement(stmt)?;
            }
            last_result = match route {
                RoutePlan::LocalOnly => local.query_local(stmt_sql, settings)?,
                RoutePlan::DdlBroadcast {
                    invalidate,
                    created_table,
                } => self.run_ddl_broadcast(
                    local,
                    &current_db,
                    stmt_sql,
                    settings,
                    invalidate,
                    created_table,
                )?,
                RoutePlan::DmlBroadcast => {
                    self.run_dml_broadcast(local, &current_db, stmt_sql, settings)?
                }
                RoutePlan::InsertValues {
                    db: target_db,
                    table,
                } => self.run_insert_values(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    stmt_sql,
                    settings,
                )?,
                RoutePlan::InsertSelect {
                    db: target_db,
                    table,
                    columns,
                    source_select,
                } => self.run_insert_select(
                    local,
                    &target_db,
                    &table,
                    columns.as_deref(),
                    &source_select,
                    settings,
                )?,
                RoutePlan::CreateTableAsSelect {
                    db: target_db,
                    table,
                    create_table,
                    source_select,
                } => self.run_ctas_distributed(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    &create_table,
                    &source_select,
                    settings,
                )?,
                RoutePlan::SelectScatter(plan) => {
                    self.run_select_scatter(local, &current_db, &plan, settings)?
                }
                RoutePlan::SelectUnionAll(branches) => {
                    self.run_select_union_all(local, &current_db, stmt_sql, &branches, settings)?
                }
                RoutePlan::SelectDistributed => {
                    self.run_select_distributed(local, &current_db, stmt_sql, settings)?
                }
                RoutePlan::ExecutePrepared { name, args } => {
                    let expanded = local.expand_prepared_statement(&name, &args)?;
                    self.execute_query(local, &expanded, settings)?
                }
            };
        }

        Ok(last_result)
    }

    /** Execute a parameterized SQL statement across local and remote shards. */
    pub fn execute_query_with_params(
        &self,
        local: &mut dyn LocalExecutor,
        sql: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if self.topology.remote_shards.is_empty() || self.is_local_only_query(local, sql) {
            return local.query_local_with_params(sql, params, settings);
        }
        let expanded = local.expand_parameterized_sql(sql, params)?;
        self.execute_query(local, &expanded, settings)
    }

    /** Execute a prepared statement by name with bound parameters across local and remote shards. */
    pub fn execute_prepared_with_params(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if self.topology.remote_shards.is_empty() {
            return local.execute_prepared_local(name, params);
        }
        let expanded = local.expand_prepared_with_params(name, params)?;
        self.execute_query(local, &expanded, settings)
    }

    /** Select and prepare the destination for a streaming formatted `INSERT`. */
    pub fn begin_streaming_insert(
        &self,
        local: &mut dyn LocalExecutor,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<StreamingInsertTarget, Error> {
        if self.topology.remote_shards.is_empty() {
            return Ok(StreamingInsertTarget::Local);
        }
        let current_db = local.current_database().to_owned();
        let Some((stmt, target_db, table)) =
            extract_streaming_insert_target(prefix, format, &current_db, |name| {
                local.has_temporary_object(name)
            })?
        else {
            return Ok(StreamingInsertTarget::Local);
        };
        // Enforce INSERT privilege before routing streaming data to a remote shard.
        local.authorize_statement(&stmt)?;

        let candidates = self.select_insert_targets()?;
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;

        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => return Ok(StreamingInsertTarget::Local),
                InsertCandidate::Remote(member) => {
                    if let Err(err) = self.ensure_schema_on_member(
                        local,
                        &member,
                        &target_db,
                        &table,
                        &mut create_sql_cache,
                    ) {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Streaming INSERT schema sync to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                            continue;
                        }
                        return Err(err);
                    }

                    match self.transport.begin_insert(
                        &member.endpoint,
                        &current_db,
                        prefix,
                        format,
                        settings,
                    ) {
                        Ok(stream) => {
                            return Ok(StreamingInsertTarget::Remote { member, stream });
                        }
                        Err(err) if is_transport_error(&err) => {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Streaming INSERT to node '{}' failed before data (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            Error::new(
                ErrorCode::IoError,
                "all candidate shards failed for streaming INSERT",
            )
        }))
    }

    fn run_ddl_broadcast(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        invalidate: CacheInvalidation,
        created_table: Option<(String, String)>,
    ) -> Result<QueryResult, Error> {
        let local_res = local.query_local(sql, settings)?;

        match &invalidate {
            CacheInvalidation::Database(d) => {
                for member in &self.topology.all_remote_members {
                    member.forget_database(d);
                    self.transport.on_database_dropped(&member.endpoint.id, d);
                }
            }
            CacheInvalidation::Table(d, t) => {
                for member in &self.topology.all_remote_members {
                    member.forget_table(d, t);
                }
            }
            CacheInvalidation::None => {}
        }

        let mut fatal_err: Option<Error> = None;
        thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.topology.remote_shards.len());
            for shard in &self.topology.remote_shards {
                let member = Arc::clone(&shard.primary);
                if self.should_skip_known_offline(&member) {
                    let err = offline_error(&member);
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Skipping DDL on offline node '{}': {}",
                            member.endpoint.id,
                            err.message()
                        ),
                    );
                    if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                        fatal_err = Some(err);
                    }
                    continue;
                }
                let transport = Arc::clone(&self.transport);
                let created_table = created_table.clone();
                handles.push(scope.spawn(move || {
                    let res = transport.query(&member.endpoint, current_db, sql, settings);
                    (member, created_table, res)
                }));
            }

            for handle in handles {
                if let Ok((member, created_table, res)) = handle.join() {
                    match res {
                        Ok(_) => {
                            if let Some((ref d, ref t)) = created_table {
                                member.mark_known_table(d, t);
                            }
                        }
                        Err(err) => {
                            if is_transport_error(&err) {
                                self.mark_remote_offline(&member, &err);
                            }
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "DDL on node '{}' failed (lazy sync will catch up): {err}",
                                    member.endpoint.id
                                ),
                            );
                            if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none()
                            {
                                fatal_err = Some(err);
                            }
                        }
                    }
                }
            }
        });

        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_res)
    }

    fn run_dml_broadcast(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let mut local_res = None;
        let mut fatal_err: Option<Error> = None;

        thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.topology.remote_shards.len());
            for shard in &self.topology.remote_shards {
                let member = Arc::clone(&shard.primary);
                if self.should_skip_known_offline(&member) {
                    let err = offline_error(&member);
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Skipping DML on offline node '{}': {}",
                            member.endpoint.id,
                            err.message()
                        ),
                    );
                    if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                        fatal_err = Some(err);
                    }
                    continue;
                }
                let transport = Arc::clone(&self.transport);
                handles.push(scope.spawn(move || {
                    let res = transport.query(&member.endpoint, current_db, sql, settings);
                    (member, res)
                }));
            }

            local_res = Some(local.query_local(sql, settings));

            for handle in handles {
                if let Ok((member, Err(err))) = handle.join() {
                    if is_transport_error(&err) {
                        self.mark_remote_offline(&member, &err);
                    }
                    let level = if is_missing_object_error(&err) {
                        ClusterLogLevel::Debug
                    } else {
                        ClusterLogLevel::Warning
                    };
                    self.log(
                        level,
                        &format!("DML on node '{}' failed: {err}", member.endpoint.id),
                    );
                    if !is_missing_object_error(&err)
                        && self.config.on_node_error == OnNodeError::Fail
                        && fatal_err.is_none()
                    {
                        fatal_err = Some(err);
                    }
                }
            }
        });

        let local_out = local_res.expect("local DML always runs")?;
        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_out)
    }

    fn run_insert_values(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let candidates = self.select_insert_targets()?;
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;
        let est_bytes = (sql.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);

        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => {
                    let res = local.query_local(sql, settings)?;
                    self.note_local_written_bytes(est_bytes);
                    return Ok(res);
                }
                InsertCandidate::Remote(member) => {
                    if let Err(err) = self.ensure_schema_on_member(
                        local,
                        &member,
                        target_db,
                        table,
                        &mut create_sql_cache,
                    ) {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "INSERT schema sync to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                            continue;
                        }
                        return Err(err);
                    }

                    match self
                        .transport
                        .query(&member.endpoint, current_db, sql, settings)
                    {
                        Ok(res) => {
                            self.note_remote_written_bytes(&member, est_bytes);
                            return Ok(res);
                        }
                        Err(err) if is_transport_error(&err) => {
                            self.mark_remote_offline(&member, &err);
                            self.log(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "INSERT to node '{}' failed (failing over): {err}",
                                    member.endpoint.id
                                ),
                            );
                            last_err = Some(err);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            Error::new(ErrorCode::IoError, "all candidate shards failed for INSERT")
        }))
    }

    fn run_insert_select(
        &self,
        local: &mut dyn LocalExecutor,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        source_select: &Select,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let select_sql = format_select(source_select, Layout::OneLine);
        let source_rows = self.execute_query(local, &select_sql, settings)?;
        self.write_rows_via_placement(local, target_db, table, columns, source_rows, settings)?;

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /**
     * Execute `CREATE TABLE [IF NOT EXISTS] target AS SELECT ...` over distributed tables:
     * evaluate `source_select`, broadcast the inferred `CREATE TABLE` DDL to all peers, and
     * place the resulting rows on a single eligible shard.
     */
    #[allow(clippy::too_many_arguments)]
    fn run_ctas_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        create_table: &CreateTable,
        source_select: &Select,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let q_db = coordinator_sql::quote_identifier(target_db);
        let q_tbl = coordinator_sql::quote_identifier(table);
        if create_table.if_not_exists {
            let exists_sql = format!("EXISTS TABLE {q_db}.{q_tbl}");
            let res = local.query_local(&exists_sql, settings)?;
            if res
                .rows
                .first()
                .and_then(|r| r.first())
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
                != 0
            {
                return Ok(QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
                });
            }
        }

        let select_sql = format_select(source_select, Layout::OneLine);
        let source_rows = self.execute_query(local, &select_sql, settings)?;
        if source_rows.columns.is_empty() || source_rows.columns.len() != source_rows.types.len() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "CREATE TABLE ... AS SELECT requires a query with at least one column",
            ));
        }

        let mut col_defs = Vec::with_capacity(source_rows.columns.len());
        for (name, ty) in source_rows.columns.iter().zip(source_rows.types.iter()) {
            col_defs.push(format!(
                "{} {}",
                coordinator_sql::quote_identifier(name),
                ty
            ));
        }
        let if_not_exists = if create_table.if_not_exists {
            "IF NOT EXISTS "
        } else {
            ""
        };
        let storage_clause = create_table
            .storage
            .as_ref()
            .map(|s| s.source.trim())
            .filter(|s| !s.is_empty());
        let create_sql = match storage_clause {
            Some(clause) => format!(
                "CREATE TABLE {if_not_exists}{q_db}.{q_tbl} ({}) {clause}",
                col_defs.join(", ")
            ),
            None => format!(
                "CREATE TABLE {if_not_exists}{q_db}.{q_tbl} ({})",
                col_defs.join(", ")
            ),
        };

        self.run_ddl_broadcast(
            local,
            current_db,
            &create_sql,
            settings,
            CacheInvalidation::None,
            Some((target_db.to_owned(), table.to_owned())),
        )?;

        self.write_rows_via_placement(local, target_db, table, None, source_rows, settings)?;

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /** Encode `source_rows` as TSV and write them to one placement-selected shard. */
    fn write_rows_via_placement(
        &self,
        local: &mut dyn LocalExecutor,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        source_rows: QueryResult,
        settings: &[Setting],
    ) -> Result<(), Error> {
        if source_rows.rows.is_empty() {
            return Ok(());
        }

        let mut tsv_bytes = Vec::new();
        let batch_schema = schema(&source_rows.columns, &source_rows.types);
        let mut batch = Some(OwnedBatch {
            first_row: 0,
            rows: source_rows.rows,
        });
        let mut source = FnBatchSource::new(batch_schema, || Ok(batch.take()));
        render(
            &mut source,
            Format::TSV,
            Style::Plain,
            &FormatOptions::default(),
            &mut tsv_bytes,
        )?;

        let mut prefix = format!(
            "INSERT INTO {}.{}",
            coordinator_sql::quote_identifier(target_db),
            coordinator_sql::quote_identifier(table)
        );
        if let Some(cols) = columns {
            prefix.push_str(" (");
            for (i, col) in cols.iter().enumerate() {
                if i > 0 {
                    prefix.push_str(", ");
                }
                prefix.push_str(&coordinator_sql::quote_identifier(col));
            }
            prefix.push(')');
        }

        let est_bytes = (tsv_bytes.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);
        match self.begin_streaming_insert(local, &prefix, "TSV", settings)? {
            StreamingInsertTarget::Local => {
                local.insert_local_tsv(&prefix, &tsv_bytes, settings)?;
                self.note_local_written_bytes(est_bytes);
            }
            StreamingInsertTarget::Remote { member, mut stream } => {
                let res = stream.send_chunk(&tsv_bytes).and_then(|()| stream.finish());
                match res {
                    Ok(()) => self.note_remote_written_bytes(&member, est_bytes),
                    Err(err) => {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                        }
                        return Err(err);
                    }
                }
            }
        }
        Ok(())
    }

    /** Execute a Level-2 distributed `SELECT` via the coordinator's vectorized engine. */
    fn run_select_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let provider = self.distributed_table_provider(current_db, settings);
        local.query_distributed(sql, settings, provider)
    }

    /**
     * Execute a Level-1 `UNION ALL` fast path across arms. If arm output types differ (so
     * SQL supertype coercion is needed), falls back cleanly to Level-2 `SelectDistributed`.
     */
    fn run_select_union_all(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        full_sql: &str,
        branches: &[UnionAllBranch],
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let mut results = Vec::with_capacity(branches.len());
        for branch in branches {
            let res = match branch {
                UnionAllBranch::Local(arm_sql) => local.query_local(arm_sql, settings)?,
                UnionAllBranch::Scatter(plan) => {
                    self.run_select_scatter(local, current_db, plan, settings)?
                }
            };
            results.push(res);
        }
        let Some(first) = results.first() else {
            return Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            });
        };
        let expected_types = &first.types;
        if results.iter().skip(1).any(|r| &r.types != expected_types) {
            // Heterogeneous arm types require SQL supertype casting handled by Level 2.
            return self.run_select_distributed(local, current_db, full_sql, settings);
        }
        let mut iter = results.into_iter();
        let mut combined = iter.next().expect("non-empty branches");
        for arm in iter {
            combined.rows.extend(arm.rows);
        }
        Ok(combined)
    }

    /**
     * Scatter `plan.node_sql` to the local node and every remote shard in parallel.
     *
     * For each remote shard, tries the primary first; if the primary is offline or fails
     * with a transport error, automatically falls back through the shard's configured
     * `<replicas>` in order.
     */
    fn run_select_scatter(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let mut local_res = None;
        let mut shard_results = Vec::with_capacity(self.topology.remote_shards.len());
        let mut fatal_err: Option<Error> = None;

        thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.topology.remote_shards.len());
            for shard in &self.topology.remote_shards {
                let node_sql = plan.node_sql.as_str();
                handles.push(scope.spawn(move || {
                    self.query_shard_with_replica_fallback(shard, current_db, node_sql, settings)
                }));
            }

            local_res = Some(local.query_local(&plan.node_sql, settings));

            for handle in handles {
                match handle.join() {
                    Ok(Ok(Some(partial))) => shard_results.push(partial),
                    Ok(Ok(None)) => {}
                    Ok(Err(err)) => {
                        if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                            fatal_err = Some(err);
                        }
                    }
                    Err(_) => {
                        self.log(
                            ClusterLogLevel::Warning,
                            "SELECT shard worker thread panicked (skipped)",
                        );
                    }
                }
            }
        });

        let local_out = local_res.expect("local SELECT always runs")?;
        if let Some(err) = fatal_err {
            return Err(err);
        }
        let mut all_partials = Vec::with_capacity(1 + shard_results.len());
        all_partials.push(local_out);
        all_partials.extend(shard_results);
        plan.merge(all_partials)
    }

    /**
     * Query one remote shard: try `shard.primary`, falling back through `shard.replicas`
     * on offline/transport failure. Returns `Ok(None)` when the shard simply does not
     * have the table yet (benign skip) or when skipped under `on_node_error = skip`.
     */
    fn query_shard_with_replica_fallback(
        &self,
        shard: &RemoteShard,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<QueryResult>, Error> {
        let max_lag = self.config.replication.max_replication_lag_ms;
        let replica_fresh = |rep: &Arc<RemoteMember>| -> bool {
            let h = rep.health();
            if h.probed && !h.alive {
                return false;
            }
            if max_lag > 0 && h.probed && h.lag_ms > max_lag {
                return false;
            }
            if h.replication_state == "bootstrapping" || h.replication_state == "fenced" {
                return false;
            }
            true
        };

        let mut candidates: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
        match self.config.replication.read_preference {
            ReadPreference::PrimaryFirst => {
                candidates.push(&shard.primary);
                for rep in &shard.replicas {
                    if replica_fresh(rep) {
                        candidates.push(rep);
                    }
                }
                if self.config.replication.allow_stale_fallback {
                    for rep in &shard.replicas {
                        if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                            candidates.push(rep);
                        }
                    }
                }
            }
            ReadPreference::PreferReplica => {
                for rep in &shard.replicas {
                    if replica_fresh(rep) {
                        candidates.push(rep);
                    }
                }
                candidates.push(&shard.primary);
                if self.config.replication.allow_stale_fallback {
                    for rep in &shard.replicas {
                        if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                            candidates.push(rep);
                        }
                    }
                }
            }
            ReadPreference::RoundRobin => {
                let mut pool: Vec<&Arc<RemoteMember>> =
                    Vec::with_capacity(1 + shard.replicas.len());
                pool.push(&shard.primary);
                for rep in &shard.replicas {
                    if replica_fresh(rep) {
                        pool.push(rep);
                    }
                }
                let start = self.read_rr.fetch_add(1, Ordering::Relaxed) % pool.len();
                for offset in 0..pool.len() {
                    candidates.push(pool[(start + offset) % pool.len()]);
                }
                if self.config.replication.allow_stale_fallback {
                    for rep in &shard.replicas {
                        if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                            candidates.push(rep);
                        }
                    }
                }
            }
        }

        let mut last_err: Option<Error> = None;
        for (idx, member) in candidates.iter().enumerate() {
            if self.should_skip_known_offline(member) {
                self.log(
                    ClusterLogLevel::Debug,
                    &format!(
                        "Shard '{}': skipping known-offline {} '{}'",
                        shard.id,
                        member.role.as_str(),
                        member.endpoint.id
                    ),
                );
                last_err.get_or_insert_with(|| offline_error(member));
                continue;
            }

            match self
                .transport
                .query(&member.endpoint, current_db, sql, settings)
            {
                Ok(res) => {
                    if idx > 0 {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; served SELECT from replica '{}'",
                                shard.id, shard.primary.endpoint.id, member.endpoint.id
                            ),
                        );
                    }
                    return Ok(Some(res));
                }
                Err(err) if is_missing_object_error(&err) => {
                    self.log(
                        ClusterLogLevel::Debug,
                        &format!(
                            "Shard '{}': {} '{}' does not have table yet (skipped): {err}",
                            shard.id,
                            member.role.as_str(),
                            member.endpoint.id
                        ),
                    );
                    return Ok(None);
                }
                Err(err) => {
                    if is_transport_error(&err) {
                        self.mark_remote_offline(member, &err);
                    }
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': SELECT on {} '{}' failed: {err}",
                            shard.id,
                            member.role.as_str(),
                            member.endpoint.id
                        ),
                    );
                    last_err = Some(err);
                }
            }
        }

        match self.config.on_node_error {
            OnNodeError::Skip => Ok(None),
            OnNodeError::Fail => Err(last_err.unwrap_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("all members of shard '{}' are unavailable", shard.id),
                )
            })),
        }
    }

    fn ensure_schema_on_member(
        &self,
        local: &mut dyn LocalExecutor,
        member: &RemoteMember,
        target_db: &str,
        table: &str,
        create_sql_cache: &mut Option<String>,
    ) -> Result<(), Error> {
        if member.has_known_table(target_db, table) {
            return Ok(());
        }
        let create_sql = match create_sql_cache {
            Some(cached) => cached.as_str(),
            None => {
                let fetched = fetch_local_create_table(local, target_db, table)?;
                *create_sql_cache = Some(fetched);
                create_sql_cache.as_deref().expect("just populated")
            }
        };
        if !target_db.eq_ignore_ascii_case("default") {
            let create_db_sql = format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                coordinator_sql::quote_identifier(target_db)
            );
            self.transport
                .query(&member.endpoint, "default", &create_db_sql, &[])?;
        }
        let create_table_if_not_exists =
            make_create_table_if_not_exists(create_sql, target_db, table);
        self.transport.query(
            &member.endpoint,
            target_db,
            &create_table_if_not_exists,
            &[],
        )?;
        member.mark_known_table(target_db, table);
        Ok(())
    }

    fn should_skip_known_offline(&self, member: &RemoteMember) -> bool {
        let h = member.health();
        if !h.probed || h.alive {
            return false;
        }
        let Some(last) = h.last_checked else {
            return false;
        };
        last.elapsed() < Duration::from_millis(self.config.health_interval_ms)
    }

    fn log(&self, level: ClusterLogLevel, msg: &str) {
        (self.log_hook)(level, msg);
    }
}

/**
 * Open a streaming query on one remote shard, trying candidates according to
 * `config.replication.read_preference` and automatically falling back on offline or
 * transport errors.
 */
#[allow(clippy::too_many_arguments)]
fn open_shard_stream_with_replica_fallback(
    config: &ClusterConfig,
    transport: &dyn NodeTransport,
    log_hook: &ClusterLogHook,
    read_rr: &AtomicUsize,
    shard: &RemoteShard,
    current_db: &str,
    sql: &str,
    settings: &[Setting],
) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
    let max_lag = config.replication.max_replication_lag_ms;
    let replica_fresh = |rep: &Arc<RemoteMember>| -> bool {
        let h = rep.health();
        if h.probed && !h.alive {
            return false;
        }
        if max_lag > 0 && h.probed && h.lag_ms > max_lag {
            return false;
        }
        if h.replication_state == "bootstrapping" || h.replication_state == "fenced" {
            return false;
        }
        true
    };

    let mut candidates: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
    match config.replication.read_preference {
        ReadPreference::PrimaryFirst => {
            candidates.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    candidates.push(rep);
                }
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::PreferReplica => {
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    candidates.push(rep);
                }
            }
            candidates.push(&shard.primary);
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::RoundRobin => {
            let mut pool: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
            pool.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    pool.push(rep);
                }
            }
            let start = read_rr.fetch_add(1, Ordering::Relaxed) % pool.len();
            for offset in 0..pool.len() {
                candidates.push(pool[(start + offset) % pool.len()]);
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        candidates.push(rep);
                    }
                }
            }
        }
    }

    let mut last_err: Option<Error> = None;
    for (idx, member) in candidates.iter().enumerate() {
        let h = member.health();
        let skip_known_offline = h.probed
            && !h.alive
            && h.last_checked.is_some_and(|last| {
                last.elapsed() < Duration::from_millis(config.health_interval_ms)
            });
        if skip_known_offline {
            (log_hook)(
                ClusterLogLevel::Debug,
                &format!(
                    "Shard '{}': skipping known-offline {} '{}' for distributed scan",
                    shard.id,
                    member.role.as_str(),
                    member.endpoint.id
                ),
            );
            last_err.get_or_insert_with(|| offline_error(member));
            continue;
        }

        match transport.query_stream(&member.endpoint, current_db, sql, settings) {
            Ok(stream) => {
                if idx > 0 {
                    (log_hook)(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': primary '{}' unavailable; served distributed scan from replica '{}'",
                            shard.id, shard.primary.endpoint.id, member.endpoint.id
                        ),
                    );
                }
                return Ok(Some(stream));
            }
            Err(err) if is_missing_object_error(&err) => {
                (log_hook)(
                    ClusterLogLevel::Debug,
                    &format!(
                        "Shard '{}': {} '{}' does not have table yet (skipped): {err}",
                        shard.id,
                        member.role.as_str(),
                        member.endpoint.id
                    ),
                );
                return Ok(None);
            }
            Err(err) => {
                if is_transport_error(&err) {
                    member.mark_offline(err.message().to_owned());
                    transport.on_node_offline(&member.endpoint.id);
                }
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{}': distributed scan on {} '{}' failed: {err}",
                        shard.id,
                        member.role.as_str(),
                        member.endpoint.id
                    ),
                );
                last_err = Some(err);
            }
        }
    }

    match config.on_node_error {
        OnNodeError::Skip => Ok(None),
        OnNodeError::Fail => Err(last_err.unwrap_or_else(|| {
            Error::new(
                ErrorCode::IoError,
                format!("all members of shard '{}' are unavailable", shard.id),
            )
        })),
    }
}

impl NodeSource for NodeCoordinator {
    fn snapshot(&self) -> Vec<SystemNode> {
        let mut rows = Vec::with_capacity(1 + self.topology.all_remote_members.len());
        let local_h = self.topology.local_health();
        rows.push(SystemNode {
            shard_id: self.topology.local_shard_id.clone(),
            node_id: self.topology.self_config.id.clone(),
            role: NodeRole::Local.as_str().to_owned(),
            address: String::new(),
            is_local: true,
            is_alive: local_h.alive,
            is_readonly: local_h.readonly,
            weight: self.topology.self_config.weight,
            max_disk_usage_percent: self.topology.self_config.max_disk_usage_percent,
            free_bytes: local_h.free_bytes,
            total_bytes: local_h.total_bytes,
            used_percent: local_h.used_percent(),
            server_version: local_h.server_version,
            consecutive_failures: local_h.consecutive_failures,
            last_checked_at: local_h.last_checked_unix,
            last_error: local_h.last_error,
            epoch: local_h.epoch,
            applied_lsn: local_h.applied_lsn,
            lag_ms: local_h.lag_ms,
            replication_state: local_h.replication_state,
        });

        for member in &self.topology.all_remote_members {
            let h = member.health();
            rows.push(SystemNode {
                shard_id: member.shard_id.clone(),
                node_id: member.endpoint.id.clone(),
                role: member.role.as_str().to_owned(),
                address: member.endpoint.address.clone(),
                is_local: false,
                is_alive: h.alive,
                is_readonly: h.readonly,
                weight: member.endpoint.weight,
                max_disk_usage_percent: member.endpoint.max_disk_usage_percent,
                free_bytes: h.free_bytes,
                total_bytes: h.total_bytes,
                used_percent: h.used_percent(),
                server_version: h.server_version,
                consecutive_failures: h.consecutive_failures,
                last_checked_at: h.last_checked_unix,
                last_error: h.last_error,
                epoch: h.epoch,
                applied_lsn: h.applied_lsn,
                lag_ms: h.lag_ms,
                replication_state: h.replication_state,
            });
        }
        rows
    }
}

impl Drop for NodeCoordinator {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.stop;
        *lock.lock().unwrap_or_else(PoisonError::into_inner) = true;
        cvar.notify_all();
        if let Some(handle) = self
            .poller
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            && handle.thread().id() != thread::current().id()
        {
            let _ = handle.join();
        }
    }
}

fn offline_error(member: &RemoteMember) -> Error {
    let last_error = member.health().last_error;
    if last_error.is_empty() {
        Error::new(
            ErrorCode::IoError,
            format!("node '{}' is offline", member.endpoint.id),
        )
    } else {
        Error::new(
            ErrorCode::IoError,
            format!("node '{}' is offline: {last_error}", member.endpoint.id),
        )
    }
}

fn fetch_local_create_table(
    local: &mut dyn LocalExecutor,
    target_db: &str,
    table: &str,
) -> Result<String, Error> {
    let show_sql = format!(
        "SHOW CREATE TABLE {}.{}",
        coordinator_sql::quote_identifier(target_db),
        coordinator_sql::quote_identifier(table)
    );
    let res = local.query_local(&show_sql, &[])?;
    let bytes = res
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(|v| v.as_bytes())
        .ok_or_else(|| {
            Error::internal(format!(
                "SHOW CREATE TABLE {target_db}.{table} returned no definition"
            ))
        })?;
    Ok(String::from_utf8_lossy(bytes).into_owned())
}

/** Rewrite `SHOW CREATE TABLE` output into an idempotent `CREATE TABLE IF NOT EXISTS db.table ...` without UUID. */
pub fn make_create_table_if_not_exists(raw_sql: &str, db: &str, table: &str) -> String {
    if let Ok(ast) = parse(raw_sql)
        && let [coordinator_sql::Statement::CreateTable(create)] = ast.statements.as_slice()
    {
        let mut cloned = (**create).clone();
        cloned.if_not_exists = true;
        cloned.uuid = None;
        cloned.name = coordinator_sql::QualifiedName {
            schema: Some(db.to_owned()),
            name: table.to_owned(),
        };
        return format_create_table(&cloned, Layout::OneLine);
    }
    raw_sql.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topology::{
        NodeAuth, NodeEndpoint, NodeTls, PlacementKind, RemoteShardConfig, SelfNodeConfig,
    };
    use crate::transport::NodeStatusInfo;
    use coordinator_files::DiskSpace;
    use coordinator_types::{DataType, Value};
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct MockDisk(DiskSpace);
    impl LocalDiskProbe for MockDisk {
        fn disk_space(&self) -> Result<Option<DiskSpace>, Error> {
            Ok(Some(self.0))
        }
    }

    struct MockNodeBehavior {
        status: Result<NodeStatusInfo, Error>,
        query_rows: Result<Vec<Vec<Value>>, Error>,
    }

    struct MockTransport {
        nodes: Mutex<HashMap<String, MockNodeBehavior>>,
        calls: Mutex<Vec<(String, String)>>,
    }

    impl MockTransport {
        fn new(entries: Vec<(&str, MockNodeBehavior)>) -> Arc<Self> {
            let mut map = HashMap::new();
            for (k, v) in entries {
                map.insert(k.to_owned(), v);
            }
            Arc::new(Self {
                nodes: Mutex::new(map),
                calls: Mutex::new(Vec::new()),
            })
        }
    }

    impl NodeTransport for MockTransport {
        fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
            let guard = self.nodes.lock().unwrap();
            guard
                .get(&endpoint.id)
                .map(|b| b.status.clone())
                .unwrap_or_else(|| Err(Error::new(ErrorCode::IoError, "offline")))
        }

        fn query(
            &self,
            endpoint: &NodeEndpoint,
            _current_db: &str,
            sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            self.calls
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), sql.to_owned()));
            let guard = self.nodes.lock().unwrap();
            let behavior = guard
                .get(&endpoint.id)
                .ok_or_else(|| Error::new(ErrorCode::IoError, "offline"))?;
            let rows = behavior.query_rows.clone()?;
            Ok(QueryResult {
                columns: vec!["id".into()],
                types: vec![DataType::UInt64],
                rows,
            })
        }

        fn begin_insert(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _prefix: &str,
            _format: &str,
            _settings: &[Setting],
        ) -> Result<Box<dyn RemoteInsertStream>, Error> {
            Err(Error::new(ErrorCode::UnsupportedFeature, "mock"))
        }
    }

    struct MockLocal {
        rows: Vec<Vec<Value>>,
    }

    impl LocalExecutor for MockLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, _name: &str) -> bool {
            false
        }
        fn query_local(&mut self, _sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            Ok(QueryResult {
                columns: vec!["id".into()],
                types: vec![DataType::UInt64],
                rows: self.rows.clone(),
            })
        }
        fn insert_local_tsv(
            &mut self,
            _prefix: &str,
            _tsv_bytes: &[u8],
            _settings: &[Setting],
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    fn endpoint(id: &str, max_pct: u8) -> NodeEndpoint {
        NodeEndpoint {
            id: id.to_owned(),
            address: format!("10.0.0.1:{}", 24700 + id.len()),
            auth: NodeAuth::Secret("k".to_owned()),
            tls: NodeTls::default(),
            weight: 1,
            max_disk_usage_percent: max_pct,
            timeout_ms: 1000,
        }
    }

    fn noop_log() -> ClusterLogHook {
        Arc::new(|_, _| {})
    }

    #[test]
    fn select_falls_back_to_live_replica_when_shard_primary_is_offline() {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            on_node_error: OnNodeError::Fail,
            health_interval_ms: 60_000,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 80),
                replicas: vec![endpoint("node-2-r1", 80)],
            }],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![
            (
                "node-2",
                MockNodeBehavior {
                    status: Err(Error::new(ErrorCode::IoError, "connection refused")),
                    query_rows: Err(Error::new(ErrorCode::IoError, "connection refused")),
                },
            ),
            (
                "node-2-r1",
                MockNodeBehavior {
                    status: Ok(NodeStatusInfo {
                        free_bytes: 500,
                        total_bytes: 1000,
                        readonly: false,
                        node_id: "node-2-r1".into(),
                        server_version: "0.1.7".into(),
                        ..NodeStatusInfo::default()
                    }),
                    query_rows: Ok(vec![vec![Value::UInt64(20)]]),
                },
            ),
        ]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.7",
            transport,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();

        let mut local = MockLocal {
            rows: vec![vec![Value::UInt64(10)]],
        };
        // Even with OnNodeError::Fail, the replica saves the query!
        let result = coord
            .execute_query(&mut local, "SELECT id FROM items ORDER BY id", &[])
            .unwrap();
        assert_eq!(
            result.rows,
            vec![vec![Value::UInt64(10)], vec![Value::UInt64(20)]]
        );

        // Verify system.nodes snapshot exposes local + primary (down) + replica (up).
        let snap = coord.snapshot();
        assert_eq!(snap.len(), 3);
        assert_eq!(snap[0].node_id, "node-1");
        assert!(snap[0].is_alive);
        assert_eq!(snap[1].node_id, "node-2");
        assert!(!snap[1].is_alive);
        assert_eq!(snap[2].node_id, "node-2-r1");
        assert_eq!(snap[2].role, "replica");
        assert!(snap[2].is_alive);
    }

    #[test]
    fn on_node_error_fail_errors_when_entire_shard_is_down() {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            on_node_error: OnNodeError::Fail,
            health_interval_ms: 60_000,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 80),
                replicas: Vec::new(),
            }],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![(
            "node-2",
            MockNodeBehavior {
                status: Err(Error::new(ErrorCode::IoError, "down")),
                query_rows: Err(Error::new(ErrorCode::IoError, "down")),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.7",
            transport,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();
        let mut local = MockLocal {
            rows: vec![vec![Value::UInt64(1)]],
        };
        let err = coord
            .execute_query(&mut local, "SELECT id FROM items", &[])
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);
    }

    #[test]
    fn placement_respects_per_node_max_disk_usage_percent() {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                max_disk_usage_percent: 50, // local at 60% used -> excluded
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            health_interval_ms: 60_000,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 90), // remote at 70% used < 90% -> eligible!
                replicas: Vec::new(),
            }],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![(
            "node-2",
            MockNodeBehavior {
                status: Ok(NodeStatusInfo {
                    free_bytes: 300,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: "node-2".into(),
                    server_version: "0.1.7".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.7",
            transport,
            Arc::new(MockDisk(DiskSpace {
                free: 400,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();
        let targets = coord.select_insert_targets().unwrap();
        assert_eq!(targets.len(), 1);
        assert!(matches!(&targets[0], InsertCandidate::Remote(m) if m.endpoint.id == "node-2"));
    }

    #[test]
    fn unauthorized_writes_are_rejected_before_contacting_remote_shards() {
        struct DeniedLocal;
        impl LocalExecutor for DeniedLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _name: &str) -> bool {
                false
            }
            fn authorize_statement(
                &self,
                _statement: &coordinator_sql::Statement,
            ) -> Result<(), Error> {
                Err(Error::new(ErrorCode::AccessDenied, "denied"))
            }
            fn query_local(
                &mut self,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                panic!("unauthorized statement must not execute locally or remotely")
            }
            fn insert_local_tsv(
                &mut self,
                _prefix: &str,
                _tsv_bytes: &[u8],
                _settings: &[Setting],
            ) -> Result<(), Error> {
                panic!("unauthorized statement must not execute locally or remotely")
            }
        }

        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                max_disk_usage_percent: 50, // local excluded -> remote shard would be chosen
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            health_interval_ms: 60_000,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 90),
                replicas: Vec::new(),
            }],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![(
            "node-2",
            MockNodeBehavior {
                status: Ok(NodeStatusInfo {
                    free_bytes: 800,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: "node-2".into(),
                    server_version: "0.1.8".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.8",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 400,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();

        let mut local = DeniedLocal;
        for sql in [
            "INSERT INTO items VALUES (1)",
            "DELETE FROM items WHERE id = 1",
            "UPDATE items SET id = 2 WHERE id = 1",
        ] {
            let err = coord.execute_query(&mut local, sql, &[]).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::AccessDenied, "{sql}");
        }
        let stream_err = coord
            .begin_streaming_insert(&mut local, "INSERT INTO items", "TSV", &[])
            .err()
            .expect("streaming insert must be denied");
        assert_eq!(stream_err.error_code(), ErrorCode::AccessDenied);
        assert!(
            transport.calls.lock().unwrap().is_empty(),
            "remote shards must never be contacted for unauthorized writes"
        );
    }
}
