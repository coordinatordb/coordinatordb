/*!
 * Multi-node [`NodeCoordinator`]: background health monitoring, shard-aware `INSERT`
 * placement, lazy schema sync, parallel `DDL`/`DML` broadcast, `SELECT` scatter/merge
 * with automatic replica read fallback, and live [`NodeSource`] snapshots for
 * `system.nodes`.
 */

use crate::dag_executor::{
    DistributedExecutionMode, DistributedGroupByMode, DistributedJoinMode,
    EffectiveShuffleSettings, effective_shuffle_settings,
};
use crate::distributed_table::{ClusterTableProvider, ShardStreamOpener};
use crate::dtx::{
    DEFAULT_DTX_IDLE_TIMEOUT_MS, DEFAULT_DTX_PREPARE_TIMEOUT_MS, DistributedTxManager,
    DistributedTxState, unix_now_ms,
};
use crate::exchange::ExchangeHub;
use crate::explain_analyze::{
    DistributedAnalyzeProfile, DistributedStageProfile, MeasuredLocalStream, MeasuredRemoteStream,
    ProfiledShardOpener, ShardStageMetrics, SharedShardCounters, elapsed_ns, ns_to_ms,
};
use crate::gather::{ChunkedResultStream, RemoteStreamSource};
use crate::merge::MergePlan;
use crate::placement::{InsertCandidate, PlacementPolicy, build_policy};
use crate::router::{
    CacheInvalidation, RoutePlan, UnionAllBranch, classify_statement_with_udaf,
    extract_streaming_insert_target,
};
use crate::topology::{
    ClusterConfig, NodeEndpoint, NodeRole, OnNodeError, RemoteMember, RemoteShard, Topology,
    TopologySnapshot,
};
use crate::transport::{
    DistributedTxDecisionKind, LocalBlockStream, LocalDiskProbe, LocalExecutor, MergedStreamItem,
    MultiShardStream, NodeTransport, RemoteInsertStream, RemoteResultStream, ShardFallbackRequest,
    StreamShardEvent, TxSavepointOp, collect_local_stream, is_missing_object_error,
    is_transport_error,
};
use coordinator_fileformat::options::FormatOptions;
use coordinator_output::{FnBatchSource, Format, OwnedBatch, Style, render, schema};
use coordinator_replication::ReadPreference;
use coordinator_sql::{
    AlterCommand, CreateTable, ExplainOptions, Layout, Select, Setting, Statement, TransactionMode,
    format_create_table, format_select, parse,
};
use coordinator_storage::DistributedTableProvider;
use coordinator_system::{NodeSource, SystemNode};
use coordinator_types::{Error, ErrorCode, QueryResult, new_uuid};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/** Minimum estimated byte deduction per INSERT so equal-free shards balance naturally. */
const MIN_INSERT_BYTES_ESTIMATE: u64 = 4096;

/** Flush threshold per TSV chunk during streaming distributed `INSERT ... SELECT` / `CTAS` (1 MiB). */
const INSERT_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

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

/**
 * Bridge connecting [`NodeCoordinator`] to the embedded Raft metastore without adding a
 * direct dependency on `openraft` or networking crates.
 */
pub trait MetastoreBridge: Send + Sync {
    /**
     * Propose a DDL statement through Raft consensus and wait until the local server's
     * catalog has applied it.
     */
    fn propose_and_apply_ddl(&self, current_db: &str, sql: &str) -> Result<(), Error>;

    /**
     * Propose a pre-hashed [`coordinator_catalog::access::AccessMutation`] through Raft
     * consensus and wait until the local server's `AccessStore` has applied it.
     */
    fn propose_and_apply_access(
        &self,
        _mutation: coordinator_catalog::access::AccessMutation,
    ) -> Result<u64, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "metastore SQL RBAC replication is not supported by this bridge",
        ))
    }

    /**
     * Ensure the local catalog has caught up to the latest committed metastore
     * `catalog_version` before executing a user query.
     */
    fn ensure_catalog_caught_up(&self) -> Result<(), Error>;

    /** Wait until the local catalog has applied at least `target_version`. */
    fn wait_for_catalog_version(&self, _target_version: u64) -> Result<(), Error> {
        self.ensure_catalog_caught_up()
    }

    /** Current local applied `catalog_version` (`0` when metastore is absent). */
    fn current_catalog_version(&self) -> u64 {
        0
    }

    /** Return `(metastore_role, catalog_version)` for `node_id` (populated in `system.nodes`). */
    fn node_metastore_info(&self, node_id: &str) -> (String, u64);

    /**
     * Persist the authoritative 2PC outcome (`Committed` or `Aborted`) of distributed
     * transaction `gtx_id` through Raft consensus.
     */
    fn record_dtx_decision(
        &self,
        _gtx_id: u128,
        _decision: DistributedTxDecisionKind,
        _coordinator_node_id: &str,
        _participant_shards: &[String],
        _decided_at_ms: u64,
    ) -> Result<(), Error> {
        Ok(())
    }

    /** Garbage-collect a settled 2PC decision record from Raft metastore state. */
    fn prune_dtx_decision(&self, _gtx_id: u128) -> Result<(), Error> {
        Ok(())
    }

    /** Look up the committed 2PC decision for `gtx_id` from local replicated metastore state. */
    fn lookup_dtx_decision(&self, _gtx_id: u128) -> Option<DistributedTxDecisionKind> {
        None
    }
}

/** Shared cluster coordinator owned by one `coordinatordb serve` process. */
pub struct NodeCoordinator {
    pub(crate) topology: Arc<Topology>,
    pub(crate) config: ClusterConfig,
    placement: Box<dyn PlacementPolicy>,
    pub(crate) transport: Arc<dyn NodeTransport>,
    disk_probe: Arc<dyn LocalDiskProbe>,
    exchange_hub: Arc<ExchangeHub>,
    dtx_manager: Arc<DistributedTxManager>,
    pub(crate) log_hook: ClusterLogHook,
    local_repl_probe: RwLock<Option<LocalReplicationProbe>>,
    epoch_fence_hook: RwLock<Option<EpochFenceHook>>,
    metastore: RwLock<Option<Arc<dyn MetastoreBridge>>>,
    pub(crate) read_rr: Arc<AtomicUsize>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    poller: Mutex<Option<JoinHandle<()>>>,
}

/** Lightweight `Send + Sync` handle used by [`ClusterTableProvider`] to open shard streams. */
/**
 * Pull-based [`LocalBlockStream`] wrapper that marks distributed transaction `gtx_id`
 * as `Aborted` if any mid-stream block pull returns an error.
 */
struct DtxGuardedStream<'a> {
    inner: Box<dyn LocalBlockStream + 'a>,
    manager: Arc<DistributedTxManager>,
    gtx_id: u128,
}

impl LocalBlockStream for DtxGuardedStream<'_> {
    fn columns(&self) -> &[String] {
        self.inner.columns()
    }

    fn types(&self) -> &[coordinator_types::DataType] {
        self.inner.types()
    }

    fn next_block(&mut self) -> Result<Option<coordinator_columns::Block>, Error> {
        let res = self.inner.next_block();
        if res.is_err() {
            self.manager.mark_aborted(self.gtx_id);
        }
        res
    }
}

/** Single-error [`MultiShardStream`] returned when lazy DTX enlistment fails before scan start. */
struct ErrorMergedStream(Option<Error>);

impl MultiShardStream for ErrorMergedStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.0.take().map(MergedStreamItem::Error)
    }
}

/**
 * Lazily enlist all not-yet-enlisted remote shard primaries from `targets` into distributed
 * transaction `gtx_id` (`REQUEST_TX_BEGIN` + ordered replay of any active `SAVEPOINT`s).
 *
 * Uses a lock-free fast path when every target is already enlisted, and serializes cold-path
 * enlistment per `gtx_id` via `DistributedTxRecord::enlist_lock` so parallel scan threads
 * never replay savepoints twice onto the same participant.
 */
fn ensure_remotes_enlisted(
    dtx_manager: &DistributedTxManager,
    transport: &Arc<dyn NodeTransport>,
    log_hook: &ClusterLogHook,
    gtx_id: u128,
    targets: &[Arc<RemoteMember>],
    current_db: &str,
) -> Result<(), Error> {
    if targets.is_empty() {
        return Ok(());
    }
    let enlist_lock = {
        let Some(rec) = dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state != DistributedTxState::Active {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        if targets
            .iter()
            .all(|m| rec.is_remote_enlisted(&m.endpoint.id))
        {
            return Ok(());
        }
        Arc::clone(&rec.enlist_lock)
    };

    let _guard = enlist_lock.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(rec) = dtx_manager.get(gtx_id) else {
        return Err(Error::new(
            ErrorCode::InvalidTransactionState,
            "Active distributed transaction no longer exists.",
        ));
    };
    if rec.state != DistributedTxState::Active {
        return Err(Error::new(
            ErrorCode::InvalidTransactionState,
            "Current transaction is aborted, commands ignored until end of transaction block.",
        ));
    }

    let mut seen = std::collections::HashSet::with_capacity(targets.len());
    let mut missing: Vec<Arc<RemoteMember>> = Vec::new();
    for member in targets {
        if !rec.is_remote_enlisted(&member.endpoint.id) && seen.insert(member.endpoint.id.clone()) {
            missing.push(Arc::clone(member));
        }
    }
    if missing.is_empty() {
        return Ok(());
    }

    let read_only = rec.mode == TransactionMode::ReadOnly;
    let savepoint_names = rec.savepoint_names();
    let endpoints: Vec<NodeEndpoint> = missing.iter().map(|m| m.endpoint.clone()).collect();
    let begin_results = Arc::clone(transport)
        .start_tx_begin_many(
            endpoints,
            gtx_id,
            read_only,
            current_db.to_owned(),
            DEFAULT_DTX_IDLE_TIMEOUT_MS,
        )
        .wait();

    let mut ready: Vec<Arc<RemoteMember>> = Vec::with_capacity(missing.len());
    let mut failed_after_begin: Vec<NodeEndpoint> = Vec::new();
    let mut first_err: Option<Error> = None;

    for (member, res) in missing.into_iter().zip(begin_results) {
        match res {
            Ok(()) => ready.push(member),
            Err(err) => {
                if is_transport_error(&err) {
                    member.mark_offline(err.message().to_owned());
                    transport.on_node_offline(&member.endpoint.id);
                }
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }

    // Replay any active savepoints created prior to this shard's first access so subsequent
    // `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT` work identically across all touched shards.
    for sp_name in savepoint_names {
        if ready.is_empty() {
            break;
        }
        let sp_endpoints: Vec<NodeEndpoint> = ready.iter().map(|m| m.endpoint.clone()).collect();
        let sp_results = Arc::clone(transport)
            .start_tx_savepoint_many(sp_endpoints, gtx_id, TxSavepointOp::Create, sp_name)
            .wait();
        let mut next_ready = Vec::with_capacity(ready.len());
        for (member, res) in ready.into_iter().zip(sp_results) {
            match res {
                Ok(()) => next_ready.push(member),
                Err(err) => {
                    if is_transport_error(&err) {
                        member.mark_offline(err.message().to_owned());
                        transport.on_node_offline(&member.endpoint.id);
                    }
                    log_hook(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Distributed tx {gtx_id:032x}: savepoint replay on lazily enlisted node '{}' failed: {err}",
                            member.endpoint.id
                        ),
                    );
                    failed_after_begin.push(member.endpoint.clone());
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        ready = next_ready;
    }

    // Always record shards that finished enlistment cleanly so subsequent ROLLBACK/cleanup aborts them.
    for member in ready {
        dtx_manager.mark_remote_enlisted(gtx_id, member);
    }

    // Clean up any shard that opened `REQUEST_TX_BEGIN` but failed savepoint replay.
    if !failed_after_begin.is_empty() {
        let _ = Arc::clone(transport)
            .start_tx_abort_many(failed_after_begin, gtx_id)
            .wait();
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(())
}

struct CoordinatorShardOpener {
    /** Pinned point-in-time topology snapshot so parallel morsel indices stay consistent. */
    snapshot: Arc<TopologySnapshot>,
    config: ClusterConfig,
    transport: Arc<dyn NodeTransport>,
    dtx_manager: Arc<DistributedTxManager>,
    log_hook: ClusterLogHook,
    pub(crate) read_rr: Arc<AtomicUsize>,
    /** Active distributed transaction ID, if executing inside `BEGIN ... COMMIT`. */
    gtx_id: Option<u128>,
    /** Optional end-user RBAC identity forwarded to remote shards. */
    identity: Option<coordinator_types::ExecutionIdentity>,
}

impl ShardStreamOpener for CoordinatorShardOpener {
    fn shard_count(&self) -> usize {
        self.snapshot.remote_shards.len()
    }

    fn open_shard_stream(
        &self,
        shard_index: usize,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Option<Box<dyn RemoteResultStream>>, Error> {
        let Some(shard) = self.snapshot.remote_shards.get(shard_index) else {
            return Ok(None);
        };
        if let Some(gtx_id) = self.gtx_id {
            ensure_remotes_enlisted(
                &self.dtx_manager,
                &self.transport,
                &self.log_hook,
                gtx_id,
                std::slice::from_ref(&shard.primary),
                current_db,
            )?;
            match self.transport.tx_query_stream_with_identity(
                &shard.primary.endpoint,
                gtx_id,
                current_db,
                sql,
                settings,
                self.identity.as_ref(),
            ) {
                Ok(stream) => return Ok(Some(stream)),
                Err(err) if is_missing_object_error(&err) => return Ok(None),
                Err(err) => return Err(err),
            }
        }
        open_shard_stream_with_replica_fallback(
            &self.config,
            &*self.transport,
            &self.log_hook,
            &self.read_rr,
            shard,
            current_db,
            sql,
            settings,
            self.identity.as_ref(),
        )
    }

    fn open_merged_stream(
        self: Arc<Self>,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Box<dyn MultiShardStream> {
        let snap = &self.snapshot;
        if let Some(gtx_id) = self.gtx_id {
            let primaries: Vec<Arc<RemoteMember>> = snap
                .remote_shards
                .iter()
                .map(|s| Arc::clone(&s.primary))
                .collect();
            if let Err(err) = ensure_remotes_enlisted(
                &self.dtx_manager,
                &self.transport,
                &self.log_hook,
                gtx_id,
                &primaries,
                current_db,
            ) {
                return Box::new(ErrorMergedStream(Some(err)));
            }
        }
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut member_lookup: std::collections::HashMap<String, Arc<RemoteMember>> =
            std::collections::HashMap::new();
        for shard in &snap.remote_shards {
            let mut active_endpoints = Vec::new();
            if self.gtx_id.is_some() {
                // Inside a distributed transaction, reads MUST target the enlisted primary
                // so uncommitted writes on that shard are immediately visible.
                member_lookup.insert(
                    shard.primary.endpoint.id.clone(),
                    Arc::clone(&shard.primary),
                );
                active_endpoints.push(shard.primary.endpoint.clone());
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
                    if is_member_known_offline(&self.config, member) {
                        (self.log_hook)(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Shard '{}': skipping known-offline {} '{}' for distributed scan",
                                shard.id,
                                member.role.as_str(),
                                member.endpoint.id
                            ),
                        );
                        continue;
                    }
                    member_lookup.insert(member.endpoint.id.clone(), Arc::clone(member));
                    active_endpoints.push(member.endpoint.clone());
                }
            }
            requests.push(ShardFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                current_db: current_db.to_owned(),
                sql: sql.to_owned(),
                settings: settings.to_vec(),
                gtx_id: self.gtx_id,
                identity: self.identity.clone(),
            });
        }

        let log_hook = Arc::clone(&self.log_hook);
        let members = Arc::new(member_lookup);
        let on_event = Arc::new(move |event: StreamShardEvent| match event {
            StreamShardEvent::UsedReplica {
                shard_id,
                primary_id,
                replica_id,
            } => {
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': primary '{primary_id}' unavailable; served distributed scan from replica '{replica_id}'"
                    ),
                );
            }
            StreamShardEvent::MissingObject {
                shard_id,
                member_id,
                error,
            } => {
                let role = members.get(&member_id).map_or("node", |m| m.role.as_str());
                (log_hook)(
                    ClusterLogLevel::Debug,
                    &format!(
                        "Shard '{shard_id}': {role} '{member_id}' does not have table yet (skipped): {error}"
                    ),
                );
            }
            StreamShardEvent::OpenFailed {
                shard_id,
                member_id,
                error,
            } => {
                let role = if let Some(member) = members.get(&member_id) {
                    if is_transport_error(&error) {
                        member.mark_offline(error.message().to_owned());
                    }
                    member.role.as_str()
                } else {
                    "node"
                };
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': distributed scan on {role} '{member_id}' failed: {error}"
                    ),
                );
            }
            StreamShardEvent::MidStreamFailed {
                shard_id,
                member_id,
                error,
            } => {
                if let Some(member) = members.get(&member_id)
                    && is_transport_error(&error)
                {
                    member.mark_offline(error.message().to_owned());
                }
                (log_hook)(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Shard '{shard_id}': remote stream on '{member_id}' failed mid-stream: {error}"
                    ),
                );
            }
        });

        Arc::clone(&self.transport).open_merged_stream(requests, self.on_node_error(), on_event)
    }

    fn on_node_error(&self) -> OnNodeError {
        if self.gtx_id.is_some() {
            OnNodeError::Fail
        } else {
            self.config.on_node_error
        }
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
        let dtx_manager = Arc::new(DistributedTxManager::new(config.self_node.id.clone()));
        let coordinator = Arc::new(Self {
            topology,
            config,
            placement,
            transport,
            disk_probe,
            exchange_hub: Arc::new(ExchangeHub::new()),
            dtx_manager,
            log_hook,
            local_repl_probe: RwLock::new(None),
            epoch_fence_hook: RwLock::new(None),
            metastore: RwLock::new(None),
            read_rr: Arc::new(AtomicUsize::new(0)),
            stop,
            poller: Mutex::new(None),
        });

        coordinator.refresh_local_disk();

        if !coordinator
            .topology
            .snapshot()
            .all_remote_members
            .is_empty()
            || coordinator.config.has_cluster_nodes()
            || coordinator.config.has_metastore()
        {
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
                        let bridge = coord.metastore_bridge();
                        coord
                            .dtx_manager
                            .retry_pending_phase3(&coord.transport, bridge.as_ref());
                        coord.exchange_hub.cleanup_expired();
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

    /** Attach or detach the embedded Raft [`MetastoreBridge`] for linearizable DDL and live topology. */
    pub fn set_metastore_bridge(&self, bridge: Option<Arc<dyn MetastoreBridge>>) {
        *self
            .metastore
            .write()
            .unwrap_or_else(PoisonError::into_inner) = bridge;
    }

    /** Whether an embedded Raft [`MetastoreBridge`] is currently attached to this coordinator. */
    pub fn has_metastore(&self) -> bool {
        self.metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /** Return a cloned handle to the attached Raft [`MetastoreBridge`], if any. */
    pub fn metastore_bridge(&self) -> Option<Arc<dyn MetastoreBridge>> {
        self.metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Wait until the local catalog has caught up to the latest committed metastore DDL version. */
    pub fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
        if let Some(bridge) = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            bridge.ensure_catalog_caught_up()?;
        }
        Ok(())
    }

    /** Immutable view of the parsed [`ClusterConfig`]. */
    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    /** Process-wide shuffle inbox registry owned by this server. */
    pub fn exchange_hub(&self) -> &Arc<ExchangeHub> {
        &self.exchange_hub
    }

    /** Live cluster topology view. */
    pub fn topology(&self) -> &Arc<Topology> {
        &self.topology
    }

    /** Wait until the local catalog has applied at least `target_version`. */
    pub fn wait_for_catalog_version(&self, target_version: u64) -> Result<(), Error> {
        if target_version == 0 {
            return Ok(());
        }
        let bridge = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(bridge) = bridge {
            bridge.wait_for_catalog_version(target_version)?;
        }
        Ok(())
    }

    pub(crate) fn transport(&self) -> &Arc<dyn NodeTransport> {
        &self.transport
    }

    pub(crate) fn mark_member_offline(&self, member: &RemoteMember, err: &Error) {
        self.mark_remote_offline(member, err);
    }

    pub(crate) fn live_remote_workers(&self) -> Result<Vec<Arc<RemoteMember>>, Error> {
        self.select_live_remote_workers()
    }

    pub(crate) fn local_catalog_version(&self) -> u64 {
        let bridge = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        bridge.map_or(0, |b| b.current_catalog_version())
    }

    pub(crate) fn effective_settings_for_query(
        &self,
        local: &dyn LocalExecutor,
        request_settings: &[Setting],
        stmt_settings: &[Setting],
    ) -> EffectiveShuffleSettings {
        self.effective_settings(local, request_settings, stmt_settings)
    }

    pub(crate) fn log_cluster(&self, level: ClusterLogLevel, msg: &str) {
        self.log(level, msg);
    }

    pub(crate) fn run_level2_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.run_select_distributed_stream(local, current_db, stmt_sql, settings)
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
        let snap = self.topology.snapshot();
        if snap.all_remote_members.is_empty() {
            return;
        }
        let local_shard_id = snap.local_shard_id.clone();
        let fence_hook = self
            .epoch_fence_hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let endpoints: Vec<_> = snap
            .all_remote_members
            .iter()
            .map(|m| m.endpoint.clone())
            .collect();
        let outcomes = Arc::clone(&self.transport).probe_status_many(endpoints);
        for (member, outcome) in snap.all_remote_members.iter().zip(outcomes) {
            match outcome {
                Ok(info) => {
                    if member.shard_id == local_shard_id
                        && info.epoch > 0
                        && let Some(ref hook) = fence_hook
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
                    self.transport.on_node_offline(&member.endpoint.id);
                    (self.log_hook)(
                        ClusterLogLevel::Debug,
                        &format!(
                            "Health probe for node '{}' ({}) failed: {err}",
                            member.endpoint.id, member.endpoint.address
                        ),
                    );
                }
            }
        }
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
            .snapshot()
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

    /** Shared [`DistributedTxManager`] exposed through `system.distributed_transactions`. */
    pub fn dtx_manager(&self) -> Arc<DistributedTxManager> {
        Arc::clone(&self.dtx_manager)
    }

    /** Return pinned remote primary workers from the transaction's topology snapshot. */
    pub(crate) fn dtx_pinned_workers(&self, gtx_id: u128) -> Result<Vec<Arc<RemoteMember>>, Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        Ok(rec.pinned_remote_primaries())
    }

    /** Lazily enlist one or more remote shard primaries into active distributed transaction `gtx_id`. */
    pub(crate) fn ensure_remotes_enlisted_many(
        &self,
        gtx_id: u128,
        targets: &[Arc<RemoteMember>],
        current_db: &str,
    ) -> Result<(), Error> {
        ensure_remotes_enlisted(
            &self.dtx_manager,
            &self.transport,
            &self.log_hook,
            gtx_id,
            targets,
            current_db,
        )
    }

    /** Lazily enlist a single remote shard primary into active distributed transaction `gtx_id`. */
    fn ensure_remote_enlisted(
        &self,
        gtx_id: u128,
        member: &Arc<RemoteMember>,
        current_db: &str,
    ) -> Result<(), Error> {
        self.ensure_remotes_enlisted_many(gtx_id, std::slice::from_ref(member), current_db)
    }

    /**
     * Unconditionally abort distributed transaction `gtx_id` on all lazily enlisted remote
     * participants (used on session disconnect / `Drop` or stateless HTTP cleanup).
     */
    pub fn abort_distributed_tx(&self, gtx_id: u128) {
        let Some(rec) = self.dtx_manager.take(gtx_id) else {
            return;
        };
        let endpoints = rec.enlisted_remote_endpoints();
        if !endpoints.is_empty() {
            let _ = Arc::clone(&self.transport)
                .start_tx_abort_many(endpoints, gtx_id)
                .wait();
        }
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
        self.distributed_table_provider_for_tx_with_identity(current_db, settings, None, None)
    }

    /** Identity-aware variant of [`Self::distributed_table_provider`] enforcing RLS on remote shards. */
    pub fn distributed_table_provider_with_identity(
        &self,
        current_db: &str,
        settings: &[Setting],
        identity: Option<coordinator_types::ExecutionIdentity>,
    ) -> Arc<dyn DistributedTableProvider> {
        self.distributed_table_provider_for_tx_with_identity(current_db, settings, None, identity)
    }

    /** Transaction-aware variant of [`Self::distributed_table_provider`]. */
    pub(crate) fn distributed_table_provider_for_tx_with_identity(
        &self,
        current_db: &str,
        settings: &[Setting],
        gtx_id: Option<u128>,
        identity: Option<coordinator_types::ExecutionIdentity>,
    ) -> Arc<dyn DistributedTableProvider> {
        let snapshot = gtx_id
            .and_then(|gtx| self.dtx_manager.get(gtx))
            .map(|rec| rec.topology)
            .unwrap_or_else(|| self.topology.snapshot());
        let opener = Arc::new(CoordinatorShardOpener {
            snapshot,
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            dtx_manager: Arc::clone(&self.dtx_manager),
            log_hook: Arc::clone(&self.log_hook),
            read_rr: Arc::clone(&self.read_rr),
            gtx_id,
            identity,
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
    pub fn is_distributed_stream_query(
        &self,
        local: &dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> bool {
        if self.topology.snapshot().remote_shards.is_empty() {
            return false;
        }
        // Active distributed transactions must route through `execute_query_stream` so
        // `dtx_manager` abort checks, transaction-scoped shard reads, and failure aborts apply.
        if local.active_dtx_id().is_some() {
            return false;
        }
        let Ok(ast) = parse(sql) else {
            return false;
        };
        if ast.statements.len() != 1 {
            return false;
        }
        let current_db = local.current_database();
        let allow_dag = match classify_statement_with_udaf(
            &ast.statements[0],
            current_db,
            |name| local.has_temporary_object(name),
            |db, name| local.is_view(db, name),
            |name| local.is_aggregate_udf(name),
        ) {
            Ok(RoutePlan::SelectDistributed { allow_dag }) => allow_dag,
            _ => return false,
        };
        // Route multi-stage DAG queries through `execute_query_stream` so HTTP clients get
        // both parallel distributed DAG execution and O(1) streaming. Only fall back to direct
        // Level-2 provider streaming when DAG is disallowed (session-local temp/UDF/sequence),
        // coordinator mode is forced, or shuffle is unavailable.
        if allow_dag
            && self.transport.supports_shuffle()
            && let coordinator_sql::Statement::Select(select) = &ast.statements[0]
        {
            let eff = self.effective_settings(local, settings, &select.settings);
            if eff.execution_mode != DistributedExecutionMode::Coordinator
                && eff.join_mode != DistributedJoinMode::Coordinator
                && eff.group_by_mode != DistributedGroupByMode::Coordinator
            {
                return false;
            }
        }
        true
    }

    /**
     * Whether `sql` can bypass distributed coordination and stay on the local fast path
     * (used by HTTP to keep native streaming output for local-only queries).
     */
    pub fn is_local_only_query(&self, local: &dyn LocalExecutor, sql: &str) -> bool {
        if self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore() {
            return true;
        }
        if local.active_dtx_id().is_some() {
            return false;
        }
        let Ok(ast) = parse(sql) else {
            return true;
        };
        if ast.statements.is_empty() {
            return true;
        }
        let current_db = local.current_database();
        ast.statements.iter().all(|stmt| {
            !is_dtx_control_stmt(stmt)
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
        self.ensure_catalog_caught_up()?;
        let has_remote_shards = !self.topology.snapshot().remote_shards.is_empty();
        if !has_remote_shards && !self.has_metastore() {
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
            let current_db = local.current_database().to_owned();
            if has_remote_shards
                && let Some(ctrl_res) =
                    self.try_run_dtx_control(local, &current_db, stmt, settings)?
            {
                last_result = ctrl_res;
                continue;
            }
            let active_gtx = local.active_dtx_id();
            let route = match classify_statement_with_udaf(
                stmt,
                &current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            ) {
                Ok(route) => route,
                Err(err) => {
                    if let Some(gtx) = active_gtx {
                        self.mark_dtx_aborted(local, gtx);
                    }
                    return Err(err);
                }
            };
            if let Some(gtx) = active_gtx
                && let Err(err) = self.dtx_validate_statement(gtx, stmt, &route)
            {
                if err.error_code() != ErrorCode::InvalidTransactionState {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
            if !has_remote_shards {
                match route {
                    RoutePlan::DdlBroadcast {
                        invalidate,
                        created_table,
                    } => {
                        local.authorize_statement(stmt)?;
                        last_result = self.run_ddl_broadcast(
                            local,
                            &current_db,
                            stmt_sql,
                            settings,
                            invalidate,
                            created_table,
                        )?;
                    }
                    RoutePlan::AccessDdl => {
                        local.authorize_statement(stmt)?;
                        last_result = self.run_access_ddl(local, &current_db, stmt, settings)?;
                    }
                    _ => {
                        last_result = local.query_local(stmt_sql, settings)?;
                    }
                }
                continue;
            }
            if !matches!(route, RoutePlan::LocalOnly)
                && let Err(err) = local.authorize_statement(stmt)
            {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
            let is_local_route = matches!(
                route,
                RoutePlan::LocalOnly | RoutePlan::LocalWithDistributedReads
            );
            let stmt_res = match route {
                RoutePlan::LocalOnly => local.query_local(stmt_sql, settings),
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
                ),
                RoutePlan::AccessDdl => self.run_access_ddl(local, &current_db, stmt, settings),
                RoutePlan::DmlBroadcast => {
                    self.run_dml_broadcast(local, &current_db, stmt, stmt_sql, settings)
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
                ),
                RoutePlan::InsertSelect {
                    db: target_db,
                    table,
                    columns,
                    source_select,
                } => self.run_insert_select(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    columns.as_deref(),
                    &source_select,
                    Some(stmt_sql),
                    settings,
                ),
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
                ),
                RoutePlan::SelectScatter(plan) => self
                    .run_select_scatter_or_shuffle_stream(
                        local,
                        &current_db,
                        stmt,
                        stmt_sql,
                        &plan,
                        settings,
                    )
                    .and_then(collect_local_stream),
                RoutePlan::SelectSearch(plan) => self
                    .run_distributed_search_stream(local, &current_db, &plan, settings)
                    .and_then(collect_local_stream),
                RoutePlan::SelectUnionAll(branches) => {
                    self.run_select_union_all(local, &current_db, stmt_sql, &branches, settings)
                }
                RoutePlan::SelectDistributed { allow_dag } => {
                    let stream = if allow_dag {
                        self.run_select_distributed_or_shuffle_stream(
                            local,
                            &current_db,
                            stmt,
                            stmt_sql,
                            settings,
                        )
                    } else {
                        self.run_select_distributed_stream(local, &current_db, stmt_sql, settings)
                    };
                    stream.and_then(collect_local_stream)
                }
                RoutePlan::ExecutePrepared { name, args } => {
                    match local.expand_prepared_statement(&name, &args) {
                        Ok(expanded) => self.execute_query(local, &expanded, settings),
                        Err(err) => Err(err),
                    }
                }
                RoutePlan::ExplainDistributed {
                    options,
                    select_sql,
                    select_settings,
                } => self.run_explain_distributed(
                    local,
                    options,
                    &select_sql,
                    settings,
                    &select_settings,
                ),
                RoutePlan::ExplainSearchDistributed {
                    options,
                    plan,
                    select_settings,
                } => self.run_explain_search_distributed(
                    local,
                    options,
                    &plan,
                    settings,
                    &select_settings,
                ),
                RoutePlan::ExplainAnalyzeDistributed {
                    options,
                    inner_sql,
                    inner_statement,
                    inner_route,
                    select_settings,
                } => self.run_explain_analyze_distributed(
                    local,
                    &current_db,
                    options,
                    &inner_sql,
                    &inner_statement,
                    &inner_route,
                    settings,
                    &select_settings,
                ),
                RoutePlan::SelectObjectCluster { call, select } => self
                    .run_select_object_cluster_stream(
                        local,
                        &current_db,
                        &call,
                        &select,
                        stmt_sql,
                        settings,
                    )
                    .and_then(collect_local_stream),
                RoutePlan::InsertFunctionDistributed | RoutePlan::LocalWithDistributedReads => {
                    self.run_select_distributed(local, &current_db, stmt_sql, settings)
                }
                RoutePlan::InsertObjectCluster { call, insert } => {
                    self.run_insert_object_cluster(local, &current_db, &call, &insert, settings)
                }
                RoutePlan::BackupCluster(backup) => {
                    self.run_backup_cluster(local, &current_db, &backup)
                }
                RoutePlan::RestoreCluster(restore) => {
                    self.run_restore_cluster(local, &current_db, &restore)
                }
                RoutePlan::KillBackup { id_expr } => {
                    self.run_kill_backup(local, &id_expr, stmt_sql, settings)
                }
            };
            match stmt_res {
                Ok(res) => {
                    if is_local_route
                        && let Some(gtx) = active_gtx
                        && statement_may_write_local_dtx_state(stmt)
                    {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    last_result = res;
                }
                Err(err) => {
                    if let Some(gtx) = active_gtx {
                        self.mark_dtx_aborted(local, gtx);
                    }
                    return Err(err);
                }
            }
        }

        Ok(last_result)
    }

    /**
     * Execute a single SQL statement across the local node and all configured remote shards,
     * returning a pull-based columnar [`LocalBlockStream`] without materializing the full
     * result set in coordinator RAM.
     *
     * Supports Level-1 scatter/merge, Level-1.5 MPP Shuffle (`GROUP BY` / `JOIN` / `WINDOW`
     * / `LIMIT BY` / set ops / `GROUPING SETS`), Level-2 `DistributedTableProvider` scans,
     * and non-`SELECT` statements (emitted as empty/chunked streams).
     */
    pub fn execute_query_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.ensure_catalog_caught_up()?;
        let has_remote_shards = !self.topology.snapshot().remote_shards.is_empty();
        if !has_remote_shards && !self.has_metastore() {
            return local.query_local_stream(sql, settings);
        }
        let ast = match parse(sql) {
            Ok(ast) if ast.statements.len() == 1 => ast,
            Ok(ast) if ast.statements.len() > 1 => {
                // Multi-statement scripts must still honor cluster routing, RBAC, and BEGIN checks.
                let result = self.execute_query(local, sql, settings)?;
                return Ok(Box::new(ChunkedResultStream::new(result)));
            }
            _ => return local.query_local_stream(sql, settings),
        };
        let stmt = &ast.statements[0];
        let stmt_sql = &ast.statement_sources[0];
        let current_db = local.current_database().to_owned();
        if has_remote_shards
            && let Some(ctrl_res) = self.try_run_dtx_control(local, &current_db, stmt, settings)?
        {
            return Ok(Box::new(ChunkedResultStream::new(ctrl_res)));
        }
        let active_gtx = local.active_dtx_id();
        let route = match classify_statement_with_udaf(
            stmt,
            &current_db,
            |name| local.has_temporary_object(name),
            |db, name| local.is_view(db, name),
            |name| local.is_aggregate_udf(name),
        ) {
            Ok(route) => route,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        if let Some(gtx) = active_gtx
            && let Err(err) = self.dtx_validate_statement(gtx, stmt, &route)
        {
            if err.error_code() != ErrorCode::InvalidTransactionState {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }
        if !has_remote_shards {
            match route {
                RoutePlan::DdlBroadcast {
                    invalidate,
                    created_table,
                } => {
                    local.authorize_statement(stmt)?;
                    let res = self.run_ddl_broadcast(
                        local,
                        &current_db,
                        stmt_sql,
                        settings,
                        invalidate,
                        created_table,
                    )?;
                    return Ok(Box::new(ChunkedResultStream::new(res)));
                }
                RoutePlan::AccessDdl => {
                    local.authorize_statement(stmt)?;
                    let res = self.run_access_ddl(local, &current_db, stmt, settings)?;
                    return Ok(Box::new(ChunkedResultStream::new(res)));
                }
                _ => return local.query_local_stream(stmt_sql, settings),
            }
        }
        if !matches!(route, RoutePlan::LocalOnly)
            && let Err(err) = local.authorize_statement(stmt)
        {
            if let Some(gtx) = active_gtx {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }
        let is_local_route = matches!(
            route,
            RoutePlan::LocalOnly | RoutePlan::LocalWithDistributedReads
        );
        let stream_res = match route {
            RoutePlan::LocalOnly => local.query_local_stream(stmt_sql, settings),
            RoutePlan::SelectScatter(plan) => self.run_select_scatter_or_shuffle_stream(
                local,
                &current_db,
                stmt,
                stmt_sql,
                &plan,
                settings,
            ),
            RoutePlan::SelectSearch(plan) => {
                self.run_distributed_search_stream(local, &current_db, &plan, settings)
            }
            RoutePlan::SelectUnionAll(branches) => {
                self.run_select_union_all_stream(local, &current_db, stmt_sql, &branches, settings)
            }
            RoutePlan::SelectDistributed { allow_dag } => {
                if allow_dag {
                    self.run_select_distributed_or_shuffle_stream(
                        local,
                        &current_db,
                        stmt,
                        stmt_sql,
                        settings,
                    )
                } else {
                    self.run_select_distributed_stream(local, &current_db, stmt_sql, settings)
                }
            }
            RoutePlan::ExecutePrepared { name, args } => {
                match local.expand_prepared_statement(&name, &args) {
                    Ok(expanded) => self.execute_query_stream(local, &expanded, settings),
                    Err(err) => Err(err),
                }
            }
            RoutePlan::ExplainDistributed {
                options,
                select_sql,
                select_settings,
            } => self
                .run_explain_distributed(local, options, &select_sql, settings, &select_settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::ExplainSearchDistributed {
                options,
                plan,
                select_settings,
            } => self
                .run_explain_search_distributed(local, options, &plan, settings, &select_settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::ExplainAnalyzeDistributed {
                options,
                inner_sql,
                inner_statement,
                inner_route,
                select_settings,
            } => self
                .run_explain_analyze_distributed(
                    local,
                    &current_db,
                    options,
                    &inner_sql,
                    &inner_statement,
                    &inner_route,
                    settings,
                    &select_settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::DdlBroadcast {
                invalidate,
                created_table,
            } => self
                .run_ddl_broadcast(
                    local,
                    &current_db,
                    stmt_sql,
                    settings,
                    invalidate,
                    created_table,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::AccessDdl => self
                .run_access_ddl(local, &current_db, stmt, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::DmlBroadcast => self
                .run_dml_broadcast(local, &current_db, stmt, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertValues {
                db: target_db,
                table,
            } => self
                .run_insert_values(local, &current_db, &target_db, &table, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertSelect {
                db: target_db,
                table,
                columns,
                source_select,
            } => self
                .run_insert_select(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    columns.as_deref(),
                    &source_select,
                    Some(stmt_sql),
                    settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::CreateTableAsSelect {
                db: target_db,
                table,
                create_table,
                source_select,
            } => self
                .run_ctas_distributed(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    &create_table,
                    &source_select,
                    settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::SelectObjectCluster { call, select } => self
                .run_select_object_cluster_stream(
                    local,
                    &current_db,
                    &call,
                    &select,
                    stmt_sql,
                    settings,
                ),
            RoutePlan::InsertFunctionDistributed | RoutePlan::LocalWithDistributedReads => self
                .run_select_distributed(local, &current_db, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertObjectCluster { call, insert } => self
                .run_insert_object_cluster(local, &current_db, &call, &insert, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::BackupCluster(backup) => self
                .run_backup_cluster(local, &current_db, &backup)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::RestoreCluster(restore) => self
                .run_restore_cluster(local, &current_db, &restore)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::KillBackup { id_expr } => self
                .run_kill_backup(local, &id_expr, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
        };
        match stream_res {
            Ok(stream) => {
                if let Some(gtx) = active_gtx {
                    if is_local_route && statement_may_write_local_dtx_state(stmt) {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    Ok(Box::new(DtxGuardedStream {
                        inner: stream,
                        manager: Arc::clone(&self.dtx_manager),
                        gtx_id: gtx,
                    }))
                } else {
                    Ok(stream)
                }
            }
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted_manager_only(gtx);
                }
                Err(err)
            }
        }
    }

    /** Execute a parameterized SQL statement as a columnar stream across local and remote shards. */
    pub fn execute_query_stream_with_params<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        sql: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.ensure_catalog_caught_up()?;
        if params.is_empty() {
            return self.execute_query_stream(local, sql, settings);
        }
        if (self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore())
            || (local.active_dtx_id().is_none() && self.is_local_only_query(local, sql))
        {
            let res = local.query_local_with_params(sql, params, settings)?;
            return Ok(Box::new(ChunkedResultStream::new(res)));
        }
        let expanded = local.expand_parameterized_sql(sql, params)?;
        self.execute_query_stream(local, &expanded, settings)
    }

    /** Execute a parameterized SQL statement across local and remote shards. */
    pub fn execute_query_with_params(
        &self,
        local: &mut dyn LocalExecutor,
        sql: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.ensure_catalog_caught_up()?;
        if params.is_empty() {
            return self.execute_query(local, sql, settings);
        }
        if (self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore())
            || (local.active_dtx_id().is_none() && self.is_local_only_query(local, sql))
        {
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
        self.ensure_catalog_caught_up()?;
        if self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore() {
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
        self.ensure_catalog_caught_up()?;
        if self.topology.snapshot().remote_shards.is_empty() {
            return Ok(StreamingInsertTarget::Local);
        }
        let current_db = local.current_database().to_owned();
        let active_gtx = local.active_dtx_id();
        if let Some(gtx) = active_gtx {
            let rec = self.dtx_manager.get(gtx).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Active distributed transaction no longer exists.",
                )
            })?;
            if rec.state == DistributedTxState::Aborted {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Current transaction is aborted, commands ignored until end of transaction block.",
                ));
            }
            if rec.mode == TransactionMode::ReadOnly {
                self.mark_dtx_aborted(local, gtx);
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    "Cannot execute write or DDL statement in a read-only transaction.",
                ));
            }
        }
        let target = match extract_streaming_insert_target(prefix, format, &current_db, |name| {
            local.has_temporary_object(name)
        }) {
            Ok(target) => target,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        let Some((stmt, target_db, table)) = target else {
            if let Some(gtx) = active_gtx {
                self.dtx_manager.mark_local_dirty(gtx);
            }
            return Ok(StreamingInsertTarget::Local);
        };
        // Enforce INSERT privilege before routing streaming data to a remote shard.
        if let Err(err) = local.authorize_statement(&stmt) {
            if let Some(gtx) = active_gtx {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }

        let candidates = match self.select_insert_targets() {
            Ok(candidates) => candidates,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        let effective_settings = merge_insert_settings(local.session_insert_settings(), settings);
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;

        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => {
                    if let Some(gtx) = active_gtx {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    return Ok(StreamingInsertTarget::Local);
                }
                InsertCandidate::Remote(member) => {
                    if let Some(gtx) = active_gtx {
                        let Some(pinned) = self
                            .dtx_manager
                            .get(gtx)
                            .and_then(|rec| rec.find_pinned_remote(&member.endpoint.id))
                        else {
                            continue;
                        };
                        if !self.has_metastore()
                            && let Err(err) = self.ensure_schema_on_member(
                                local,
                                &pinned,
                                &target_db,
                                &table,
                                &mut create_sql_cache,
                            )
                        {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "Streaming INSERT schema sync on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            self.mark_dtx_aborted(local, gtx);
                            return Err(err);
                        }
                        if let Err(err) = self.ensure_remote_enlisted(gtx, &pinned, &current_db) {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "Streaming INSERT lazy tx enlistment on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            self.mark_dtx_aborted(local, gtx);
                            return Err(err);
                        }
                        match self.transport.tx_begin_insert_with_identity(
                            &pinned.endpoint,
                            gtx,
                            &current_db,
                            prefix,
                            format,
                            &effective_settings,
                            local.execution_identity().as_ref(),
                        ) {
                            Ok(stream) => {
                                self.dtx_manager.mark_remote_dirty(gtx, &pinned.endpoint.id);
                                return Ok(StreamingInsertTarget::Remote {
                                    member: pinned,
                                    stream,
                                });
                            }
                            Err(err) => {
                                self.mark_dtx_aborted(local, gtx);
                                return Err(err);
                            }
                        }
                    }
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

                    match self.transport.begin_insert_with_identity(
                        &member.endpoint,
                        &current_db,
                        prefix,
                        format,
                        &effective_settings,
                        local.execution_identity().as_ref(),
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

        if let Some(gtx) = active_gtx {
            self.mark_dtx_aborted(local, gtx);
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
        let snap = self.topology.snapshot();
        // When the embedded Raft metastore is active, linearize all cluster-wide DDL through
        // Raft consensus so every node (including offline ones) applies the exact same DDL order
        // and canonical UUIDs.
        if let Some(bridge) = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            bridge.propose_and_apply_ddl(current_db, sql)?;
            match &invalidate {
                CacheInvalidation::Database(d) => {
                    for member in &snap.all_remote_members {
                        member.forget_database(d);
                        self.transport.on_database_dropped(&member.endpoint.id, d);
                    }
                }
                CacheInvalidation::Table(d, t) => {
                    for member in &snap.all_remote_members {
                        member.forget_table(d, t);
                    }
                }
                CacheInvalidation::None => {}
            }
            // Do not eagerly mark remote members as having `created_table`: Raft followers and
            // learners apply DDL asynchronously after commit, so the first remote write must still
            // verify or materialize the table on the target shard via `ensure_schema_on_member`.
            return Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            });
        }

        let local_res = local.query_local(sql, settings)?;

        match &invalidate {
            CacheInvalidation::Database(d) => {
                for member in &snap.all_remote_members {
                    member.forget_database(d);
                    self.transport.on_database_dropped(&member.endpoint.id, d);
                }
            }
            CacheInvalidation::Table(d, t) => {
                for member in &snap.all_remote_members {
                    member.forget_table(d, t);
                }
            }
            CacheInvalidation::None => {}
        }

        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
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
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                sql.to_owned(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let results = Arc::clone(&self.transport).start_query_many(tasks).wait();
        for (member, res) in active_members.into_iter().zip(results) {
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
                    if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_res)
    }

    /**
     * Execute a mutating Wave 1 SQL RBAC statement cluster-wide without ever transmitting
     * plaintext passwords over Raft or inter-node RPCs.
     *
     * 1. Authorizes, validates, and pre-hashes any plaintext password locally via
     *    [`LocalExecutor::prepare_access_mutation`].
     * 2. When the embedded Raft metastore is attached, proposes the pre-hashed mutation
     *    through Raft and waits for local `AccessStore` catch-up.
     * 3. Otherwise (no metastore), executes the canonical pre-hashed SQL locally and
     *    broadcasts it to remote shard primaries.
     */
    fn run_access_ddl(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if local.in_transaction() || local.active_dtx_id().is_some() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SQL access-control statements cannot run inside a transaction; run them outside BEGIN ... COMMIT.",
            ));
        }
        let mutation = local.prepare_access_mutation(stmt)?;
        if let Some(bridge) = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            bridge.propose_and_apply_access(mutation)?;
            return Ok(empty_query_result());
        }

        let canonical_sql = format_prehashed_access_sql(&mutation);
        let local_res = local.query_local(&canonical_sql, settings)?;
        let snap = self.topology.snapshot();
        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let member = Arc::clone(&shard.primary);
            if self.should_skip_known_offline(&member) {
                let err = offline_error(&member);
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Skipping SQL RBAC DDL on offline node '{}': {}",
                        member.endpoint.id,
                        err.message()
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
                continue;
            }
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                canonical_sql.clone(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let results = Arc::clone(&self.transport).start_query_many(tasks).wait();
        for (member, res) in active_members.into_iter().zip(results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(&member, &err);
                }
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "SQL RBAC DDL on node '{}' failed: {err}",
                        member.endpoint.id
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
            }
        }
        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_res)
    }

    fn run_dml_broadcast(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if let Some(gtx_id) = local.active_dtx_id() {
            return self.run_dml_broadcast_in_dtx(local, gtx_id, current_db, sql, settings);
        }
        let snap = self.topology.snapshot();
        // Atomic autocommit multi-shard DML: wrap transactional row-modifying statements
        // (`UPDATE`/`DELETE`/`TRUNCATE`/`ALTER TABLE ... UPDATE|DELETE`) in an implicit
        // distributed 2PC transaction when strict consistency (`on_node_error = fail`) is active.
        // Maintenance commands (`OPTIMIZE`, partition `ALTER TABLE`) stay non-transactional.
        if !is_forbidden_in_dtx(stmt)
            && self.config.on_node_error == OnNodeError::Fail
            && !snap.remote_shards.is_empty()
            && self.transport.supports_distributed_tx()
        {
            self.run_dtx_begin(local, Some(TransactionMode::ReadWrite), current_db)?;
            let Some(gtx_id) = local.active_dtx_id() else {
                return Err(Error::internal(
                    "implicit distributed transaction missing gtx_id",
                ));
            };
            match self.run_dml_broadcast_in_dtx(local, gtx_id, current_db, sql, settings) {
                Ok(res) => {
                    self.run_dtx_commit(local)?;
                    return Ok(res);
                }
                Err(err) => {
                    let _ = self.run_dtx_rollback(local);
                    return Err(err);
                }
            }
        }
        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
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
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                sql.to_owned(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let pending = Arc::clone(&self.transport)
            .start_query_many_with_identity(tasks, local.execution_identity());
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.wait();

        for (member, res) in active_members.into_iter().zip(remote_results) {
            if let Err(err) = res {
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

        let local_out = local_res?;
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
        let effective_settings = merge_insert_settings(local.session_insert_settings(), settings);
        let mut create_sql_cache: Option<String> = None;
        let mut last_err: Option<Error> = None;
        let est_bytes = (sql.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);

        let active_gtx = local.active_dtx_id();
        for candidate in candidates {
            match candidate {
                InsertCandidate::Local => {
                    let res = local.query_local(sql, settings)?;
                    if let Some(gtx) = active_gtx {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    self.note_local_written_bytes(est_bytes);
                    return Ok(res);
                }
                InsertCandidate::Remote(member) => {
                    if let Some(gtx) = active_gtx {
                        let Some(pinned) = self
                            .dtx_manager
                            .get(gtx)
                            .and_then(|rec| rec.find_pinned_remote(&member.endpoint.id))
                        else {
                            continue;
                        };
                        if !self.has_metastore()
                            && let Err(err) = self.ensure_schema_on_member(
                                local,
                                &pinned,
                                target_db,
                                table,
                                &mut create_sql_cache,
                            )
                        {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "INSERT schema sync on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            return Err(err);
                        }
                        if let Err(err) = self.ensure_remote_enlisted(gtx, &pinned, current_db) {
                            if is_transport_error(&err) {
                                self.log(
                                    ClusterLogLevel::Warning,
                                    &format!(
                                        "INSERT lazy tx enlistment on node '{}' failed (failing over): {err}",
                                        pinned.endpoint.id
                                    ),
                                );
                                last_err = Some(err);
                                continue;
                            }
                            return Err(err);
                        }
                        let res = self.transport.tx_query_with_identity(
                            &pinned.endpoint,
                            gtx,
                            current_db,
                            sql,
                            &effective_settings,
                            local.execution_identity().as_ref(),
                        )?;
                        self.dtx_manager.mark_remote_dirty(gtx, &pinned.endpoint.id);
                        self.note_remote_written_bytes(&pinned, est_bytes);
                        return Ok(res);
                    }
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

                    match self.transport.query_with_identity(
                        &member.endpoint,
                        current_db,
                        sql,
                        &effective_settings,
                        local.execution_identity().as_ref(),
                    ) {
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

    #[allow(clippy::too_many_arguments)]
    fn run_insert_select(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        source_select: &Select,
        original_sql: Option<&str>,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        // Zero-serialization fast path: when placement chooses Local and the source SELECT
        // runs on Level 2 (DistributedTableProvider), execute the whole INSERT ... SELECT
        // natively inside `InsertCursor` in O(1) memory.
        let active_gtx = local.active_dtx_id();
        let candidates = self.select_insert_targets()?;
        if let Some(orig_sql) = original_sql
            && matches!(candidates.first(), Some(InsertCandidate::Local))
        {
            if let Some(gtx) = active_gtx {
                // Inside an active distributed transaction, run INSERT ... SELECT directly on
                // `local` via the transaction-aware provider so both read and write participate
                // in the local MVCC transaction without opening a sibling connection.
                let provider = self.distributed_table_provider_for_tx_with_identity(
                    current_db,
                    settings,
                    Some(gtx),
                    local.execution_identity(),
                );
                let res = local.query_distributed(orig_sql, settings, provider)?;
                self.dtx_manager.mark_local_dirty(gtx);
                self.note_local_written_bytes(MIN_INSERT_BYTES_ESTIMATE);
                return Ok(res);
            }
            let source_stmt = coordinator_sql::Statement::Select(Box::new(source_select.clone()));
            let source_route = classify_statement_with_udaf(
                &source_stmt,
                current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            )?;
            let uses_dag = matches!(
                source_route,
                RoutePlan::SelectDistributed { allow_dag: true }
            ) && self.transport.supports_shuffle()
                && {
                    let eff = self.effective_settings(local, settings, &source_select.settings);
                    eff.execution_mode != DistributedExecutionMode::Coordinator
                        && eff.join_mode != DistributedJoinMode::Coordinator
                        && eff.group_by_mode != DistributedGroupByMode::Coordinator
                };
            if matches!(source_route, RoutePlan::SelectDistributed { .. }) && !uses_dag {
                let provider = self.distributed_table_provider_with_identity(
                    current_db,
                    settings,
                    local.execution_identity(),
                );
                let res = local.query_distributed(orig_sql, settings, provider)?;
                self.note_local_written_bytes(MIN_INSERT_BYTES_ESTIMATE);
                return Ok(res);
            }
        }

        let select_sql = format_select(source_select, Layout::OneLine);
        self.stream_select_into_table(local, target_db, table, columns, &select_sql, settings)?;

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /**
     * Execute `CREATE TABLE [IF NOT EXISTS] target AS SELECT ...` over distributed tables:
     * infer schema from the query plan without scanning rows, broadcast `CREATE TABLE` DDL
     * to all peers, and stream resulting blocks chunk-by-chunk into one placement-selected
     * shard in O(1) coordinator memory.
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
        let provider = self.distributed_table_provider_with_identity(
            current_db,
            settings,
            local.execution_identity(),
        );

        // Prefer zero-row schema inference via the query planner; fall back to evaluating
        // the source only on mock executors that do not implement `infer_select_schema`.
        let (inferred_cols, inferred_types, fallback_rows) =
            match local.infer_select_schema(&select_sql, settings, Some(provider)) {
                Ok((cols, types)) => (cols, types, None),
                Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => {
                    let res = self.execute_query(local, &select_sql, settings)?;
                    (res.columns.clone(), res.types.clone(), Some(res))
                }
                Err(err) => return Err(err),
            };

        if inferred_cols.is_empty() || inferred_cols.len() != inferred_types.len() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "CREATE TABLE ... AS SELECT requires a query with at least one column",
            ));
        }

        let mut col_defs = Vec::with_capacity(inferred_cols.len());
        for (name, ty) in inferred_cols.iter().zip(inferred_types.iter()) {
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

        if let Some(source_rows) = fallback_rows {
            self.write_rows_via_placement(local, target_db, table, None, source_rows, settings)?;
        } else {
            self.stream_select_into_table(local, target_db, table, None, &select_sql, settings)?;
        }

        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }

    /**
     * Stream columnar blocks from `select_sql` chunk-by-chunk (~1 MiB TSV chunks) into a
     * single placement-selected shard without buffering the full result in coordinator RAM.
     */
    fn stream_select_into_table(
        &self,
        local: &mut dyn LocalExecutor,
        target_db: &str,
        table: &str,
        columns: Option<&[String]>,
        select_sql: &str,
        settings: &[Setting],
    ) -> Result<(), Error> {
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

        let in_tx = local.active_dtx_id().is_some();
        if in_tx {
            // Inside a DTX, drain `source_stream` BEFORE opening a remote `REQUEST_TX_INSERT`
            // stream: otherwise a remote participant holding its per-tx mutex for `run_tx_insert`
            // would circularly deadlock when `source_stream` sends `REQUEST_TX_QUERY_STREAM` to
            // that same shard.
            let mut buffered = Vec::new();
            let mut any_rows = false;
            {
                let mut source_stream = self.execute_query_stream(local, select_sql, settings)?;
                let batch_schema = schema(source_stream.columns(), source_stream.types());
                while let Some(block) = source_stream.next_block()? {
                    if block.rows() == 0 {
                        continue;
                    }
                    any_rows = true;
                    let rows = block.to_rows()?;
                    let mut batch = Some(OwnedBatch { first_row: 0, rows });
                    let mut src = FnBatchSource::new(batch_schema.clone(), || Ok(batch.take()));
                    render(
                        &mut src,
                        Format::TSV,
                        Style::Plain,
                        &FormatOptions::default(),
                        &mut buffered,
                    )?;
                }
            }
            if !any_rows || buffered.is_empty() {
                return Ok(());
            }
            let est_bytes = (buffered.len() as u64).max(MIN_INSERT_BYTES_ESTIMATE);
            match self.begin_streaming_insert(local, &prefix, "TSV", settings)? {
                StreamingInsertTarget::Remote { member, mut stream } => {
                    for chunk in buffered.chunks(INSERT_STREAM_CHUNK_BYTES) {
                        if let Err(err) = stream.send_chunk(chunk) {
                            if is_transport_error(&err) {
                                self.mark_remote_offline(&member, &err);
                            }
                            return Err(err);
                        }
                    }
                    if let Err(err) = stream.finish() {
                        if is_transport_error(&err) {
                            self.mark_remote_offline(&member, &err);
                        }
                        return Err(err);
                    }
                    self.note_remote_written_bytes(&member, est_bytes);
                }
                StreamingInsertTarget::Local => {
                    local.insert_local_tsv(&prefix, &buffered, settings)?;
                    self.note_local_written_bytes(est_bytes);
                }
            }
            return Ok(());
        }

        // Open the target sink before borrowing `local` for `source_stream`.
        let target = self.begin_streaming_insert(local, &prefix, "TSV", settings)?;
        enum ActiveSink {
            Remote {
                member: Arc<RemoteMember>,
                stream: Box<dyn RemoteInsertStream>,
            },
            LocalStream(Box<dyn RemoteInsertStream>),
            LocalBufferedFallback(Vec<u8>),
        }

        let mut sink = match target {
            StreamingInsertTarget::Remote { member, stream } => {
                ActiveSink::Remote { member, stream }
            }
            StreamingInsertTarget::Local => {
                match local.open_local_insert_stream(&prefix, "TSV", settings) {
                    Ok(stream) => ActiveSink::LocalStream(stream),
                    Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => {
                        ActiveSink::LocalBufferedFallback(Vec::new())
                    }
                    Err(err) => return Err(err),
                }
            }
        };

        let mut total_bytes: u64 = 0;
        let mut any_rows = false;
        {
            let mut source_stream = self.execute_query_stream(local, select_sql, settings)?;
            let batch_schema = schema(source_stream.columns(), source_stream.types());
            let mut chunk_buf: Vec<u8> = Vec::with_capacity(INSERT_STREAM_CHUNK_BYTES);

            while let Some(block) = source_stream.next_block()? {
                if block.rows() == 0 {
                    continue;
                }
                any_rows = true;
                let rows = block.to_rows()?;
                let mut batch = Some(OwnedBatch { first_row: 0, rows });
                let mut src = FnBatchSource::new(batch_schema.clone(), || Ok(batch.take()));
                render(
                    &mut src,
                    Format::TSV,
                    Style::Plain,
                    &FormatOptions::default(),
                    &mut chunk_buf,
                )?;
                if chunk_buf.len() >= INSERT_STREAM_CHUNK_BYTES {
                    total_bytes = total_bytes.saturating_add(chunk_buf.len() as u64);
                    match &mut sink {
                        ActiveSink::Remote { member, stream } => {
                            if let Err(err) = stream.send_chunk(&chunk_buf) {
                                if is_transport_error(&err) {
                                    self.mark_remote_offline(member, &err);
                                }
                                return Err(err);
                            }
                        }
                        ActiveSink::LocalStream(stream) => {
                            stream.send_chunk(&chunk_buf)?;
                        }
                        ActiveSink::LocalBufferedFallback(buf) => {
                            buf.extend_from_slice(&chunk_buf);
                        }
                    }
                    chunk_buf.clear();
                }
            }

            if !chunk_buf.is_empty() {
                total_bytes = total_bytes.saturating_add(chunk_buf.len() as u64);
                match &mut sink {
                    ActiveSink::Remote { member, stream } => {
                        if let Err(err) = stream.send_chunk(&chunk_buf) {
                            if is_transport_error(&err) {
                                self.mark_remote_offline(member, &err);
                            }
                            return Err(err);
                        }
                    }
                    ActiveSink::LocalStream(stream) => {
                        stream.send_chunk(&chunk_buf)?;
                    }
                    ActiveSink::LocalBufferedFallback(buf) => {
                        buf.extend_from_slice(&chunk_buf);
                    }
                }
                chunk_buf.clear();
            }
        }

        let est_bytes = total_bytes.max(MIN_INSERT_BYTES_ESTIMATE);
        match sink {
            ActiveSink::Remote { member, stream } => {
                if let Err(err) = stream.finish() {
                    if is_transport_error(&err) {
                        self.mark_remote_offline(&member, &err);
                    }
                    return Err(err);
                }
                if any_rows {
                    self.note_remote_written_bytes(&member, est_bytes);
                }
            }
            ActiveSink::LocalStream(stream) => {
                if any_rows {
                    stream.finish()?;
                    self.note_local_written_bytes(est_bytes);
                } else {
                    drop(stream);
                }
            }
            ActiveSink::LocalBufferedFallback(buf) => {
                if any_rows && !buf.is_empty() {
                    local.insert_local_tsv(&prefix, &buf, settings)?;
                    self.note_local_written_bytes(est_bytes);
                }
            }
        }
        Ok(())
    }

    /** Encode `source_rows` as TSV and write them to one placement-selected shard (fallback for mock executors). */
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

    /**
     * Execute `EXPLAIN ANALYZE` on a distributed statement through the real distributed
     * execution path (Level-1 scatter-merge, multi-stage `DistributedDag`, or Level-2
     * coordinator fallback), drain and discard rows, and format real distributed telemetry.
     */
    #[allow(clippy::too_many_arguments)]
    fn run_explain_analyze_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        options: ExplainOptions,
        inner_sql: &str,
        inner_stmt: &Statement,
        inner_route: &RoutePlan,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let profile = match inner_route {
            RoutePlan::SelectSearch(plan) => {
                self.run_explain_analyze_search(local, current_db, plan, settings, select_settings)?
            }
            RoutePlan::SelectScatter(plan) => {
                let eff = self.effective_settings(local, settings, select_settings);
                let is_grouped_query = matches!(
                    inner_stmt,
                    Statement::Select(select)
                        if matches!(
                            &select.body,
                            coordinator_sql::SelectBody::Select(
                                coordinator_sql::SelectCore::Query {
                                    group_by,
                                    distinct,
                                    limit_by,
                                    ..
                                }
                            ) if !group_by.is_empty()
                                || !matches!(distinct, coordinator_sql::Distinct::All)
                                || limit_by.is_some()
                        )
                );
                if eff.execution_mode == DistributedExecutionMode::Coordinator
                    || (eff.group_by_mode == DistributedGroupByMode::Coordinator
                        && is_grouped_query)
                {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                } else if self.transport.supports_shuffle()
                    && (eff.execution_mode == DistributedExecutionMode::Dag
                        || eff.group_by_mode == DistributedGroupByMode::Shuffle)
                {
                    self.run_explain_analyze_dag(
                        local,
                        current_db,
                        inner_sql,
                        settings,
                        select_settings,
                    )?
                } else {
                    self.run_explain_analyze_level1(local, current_db, plan, settings)?
                }
            }
            RoutePlan::SelectUnionAll(branches) => {
                if branches.len() == 1 {
                    match &branches[0] {
                        UnionAllBranch::Scatter(plan) => {
                            self.run_explain_analyze_level1(local, current_db, plan, settings)?
                        }
                        UnionAllBranch::Local(arm_sql) => self.run_explain_analyze_coordinator(
                            local, current_db, arm_sql, settings,
                        )?,
                    }
                } else {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                }
            }
            RoutePlan::SelectDistributed { allow_dag } => {
                if *allow_dag && matches!(inner_stmt, Statement::Select(_)) {
                    self.run_explain_analyze_dag(
                        local,
                        current_db,
                        inner_sql,
                        settings,
                        select_settings,
                    )?
                } else {
                    self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?
                }
            }
            RoutePlan::SelectObjectCluster { call, select } => {
                let exec_start = Instant::now();
                let mut stream = self.run_select_object_cluster_stream(
                    local, current_db, call, select, inner_sql, settings,
                )?;
                let output_columns = stream.columns().to_vec();
                let mut output_rows = 0u64;
                while let Some(block) = stream.next_block()? {
                    output_rows = output_rows.saturating_add(block.rows() as u64);
                }
                let exec_ms = ns_to_ms(elapsed_ns(exec_start));
                let local_id = self.topology.snapshot().self_config.id.clone();
                let stage = DistributedStageProfile::new(
                    0,
                    0,
                    "AllShards",
                    "Gather",
                    "ObjectClusterScatter -> Merge",
                    exec_ms,
                    output_rows,
                    0,
                    vec![ShardStageMetrics {
                        shard_id: local_id,
                        wall_ms: exec_ms,
                        rows: output_rows,
                        wire_bytes: 0,
                    }],
                );
                DistributedAnalyzeProfile {
                    execution_mode: "distributed_level1",
                    planning_ms: 0.0,
                    execution_ms: exec_ms,
                    output_rows,
                    output_columns,
                    plan_fingerprint: None,
                    stages: vec![stage],
                    search_metrics: None,
                }
            }
            RoutePlan::DmlBroadcast
            | RoutePlan::InsertValues { .. }
            | RoutePlan::InsertSelect { .. }
            | RoutePlan::InsertFunctionDistributed
            | RoutePlan::LocalWithDistributedReads
            | RoutePlan::InsertObjectCluster { .. } => {
                let exec_start = Instant::now();
                let res = self.execute_query(local, inner_sql, settings)?;
                let exec_ms = ns_to_ms(elapsed_ns(exec_start));
                let output_rows = res.rows.len() as u64;
                let local_id = self.topology.snapshot().self_config.id.clone();
                let stage = DistributedStageProfile::new(
                    0,
                    0,
                    "CoordinatorOnly",
                    "Gather",
                    format!(
                        "DistributedDML({})",
                        coordinator_sql::query_kind(inner_stmt)
                    ),
                    exec_ms,
                    output_rows,
                    0,
                    vec![ShardStageMetrics {
                        shard_id: local_id,
                        wall_ms: exec_ms,
                        rows: output_rows,
                        wire_bytes: 0,
                    }],
                );
                DistributedAnalyzeProfile {
                    execution_mode: "distributed_coordinator",
                    planning_ms: 0.0,
                    execution_ms: exec_ms,
                    output_rows,
                    output_columns: res.columns,
                    plan_fingerprint: None,
                    stages: vec![stage],
                    search_metrics: None,
                }
            }
            _ => self.run_explain_analyze_coordinator(local, current_db, inner_sql, settings)?,
        };
        Ok(profile.into_query_result(options.format))
    }

    /**
     * Execute a Level-1 scatter-merge query with per-shard latency, row, and wire-byte
     * instrumentation, draining and discarding the final merged stream.
     */
    fn run_explain_analyze_level1(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let planning_start = Instant::now();
        let mut fatal_err: Option<Error> = None;

        struct ShardMeta<'b> {
            shard: &'b RemoteShard,
            members: Vec<Arc<RemoteMember>>,
            skipped_err: Option<Error>,
        }

        let active_gtx = local.active_dtx_id();
        let snap = if let Some(gtx) = active_gtx {
            let rec = self.dtx_manager.get(gtx).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Active distributed transaction no longer exists.",
                )
            })?;
            let primaries = rec.pinned_remote_primaries();
            self.ensure_remotes_enlisted_many(gtx, &primaries, current_db)?;
            rec.topology
        } else {
            self.topology.snapshot()
        };
        let local_id = snap.self_config.id.clone();
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut shard_meta: Vec<ShardMeta<'_>> = Vec::with_capacity(snap.remote_shards.len());

        for shard in &snap.remote_shards {
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            if active_gtx.is_some() {
                active_endpoints.push(shard.primary.endpoint.clone());
                active_members.push(Arc::clone(&shard.primary));
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
                    if self.should_skip_known_offline(member) {
                        skipped_err.get_or_insert_with(|| offline_error(member));
                        continue;
                    }
                    active_endpoints.push(member.endpoint.clone());
                    active_members.push(Arc::clone(member));
                }
            }
            if active_endpoints.is_empty() {
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(skipped_err.unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", shard.id),
                        )
                    }));
                }
                continue;
            }
            requests.push(ShardFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                current_db: current_db.to_owned(),
                sql: plan.node_sql.clone(),
                settings: settings.to_vec(),
                gtx_id: active_gtx,
                identity: local.execution_identity(),
            });
            shard_meta.push(ShardMeta {
                shard,
                members: active_members,
                skipped_err,
            });
        }
        let planning_ms = ns_to_ms(elapsed_ns(planning_start));

        let exec_start = Instant::now();
        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams_timed(requests);
        let mut remote_streams: Vec<Box<dyn LocalBlockStream>> = Vec::with_capacity(outcomes.len());
        let mut remote_counters: Vec<Arc<SharedShardCounters>> = Vec::with_capacity(outcomes.len());

        for (
            ShardMeta {
                shard,
                members,
                skipped_err,
            },
            (outcome, open_ns),
        ) in shard_meta.into_iter().zip(outcomes)
        {
            for (failed_id, err) in &outcome.failed {
                if let Some(member) = members.iter().find(|m| m.endpoint.id == *failed_id) {
                    if is_transport_error(err) {
                        self.mark_remote_offline(member, err);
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
                }
            }
            match outcome.result {
                Ok(Some(stream)) => {
                    let answered_member = outcome
                        .answered_id
                        .as_ref()
                        .and_then(|id| members.iter().find(|m| m.endpoint.id == *id))
                        .cloned();
                    if let Some(idx) = outcome.answered_index
                        && (idx > 0 || skipped_err.is_some())
                        && let Some(id) = &outcome.answered_id
                        && id != &shard.primary.endpoint.id
                    {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; served SELECT from replica '{id}'",
                                shard.id, shard.primary.endpoint.id
                            ),
                        );
                    }
                    let counters = SharedShardCounters::new(shard.id.clone(), open_ns);
                    remote_counters.push(Arc::clone(&counters));
                    let measured: Box<dyn RemoteResultStream> =
                        Box::new(MeasuredRemoteStream::new(stream, counters));
                    let transport = Arc::clone(&self.transport);
                    let log_hook = Arc::clone(&self.log_hook);
                    let shard_id = shard.id.clone();
                    let cb: Box<dyn FnMut(&Error) + Send> = Box::new(move |err: &Error| {
                        if let Some(member) = &answered_member {
                            if is_transport_error(err) {
                                member.mark_offline(err.message().to_owned());
                                transport.on_node_offline(&member.endpoint.id);
                            }
                            log_hook(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Shard '{shard_id}': mid-stream failure on '{}': {err}",
                                    member.endpoint.id
                                ),
                            );
                        }
                    });
                    let effective_on_error = if active_gtx.is_some() {
                        OnNodeError::Fail
                    } else {
                        self.config.on_node_error
                    };
                    remote_streams.push(Box::new(RemoteStreamSource::new(
                        measured,
                        effective_on_error,
                        Some(cb),
                    )));
                }
                Ok(None) => {
                    remote_counters.push(SharedShardCounters::new(shard.id.clone(), open_ns));
                }
                Err(err) => {
                    if (!is_transport_error(&err)
                        || active_gtx.is_some()
                        || self.config.on_node_error == OnNodeError::Fail)
                        && fatal_err.is_none()
                    {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let local_open_t0 = Instant::now();
        let raw_local_stream = local.query_local_stream(&plan.node_sql, settings)?;
        let local_open_ns = elapsed_ns(local_open_t0);
        let local_counters = SharedShardCounters::new(local_id, local_open_ns);
        let measured_local: Box<dyn LocalBlockStream + '_> = Box::new(MeasuredLocalStream::new(
            raw_local_stream,
            Arc::clone(&local_counters),
        ));

        let mut all_streams: Vec<Box<dyn LocalBlockStream + '_>> =
            Vec::with_capacity(1 + remote_streams.len());
        all_streams.push(measured_local);
        all_streams.extend(remote_streams);

        let mut merged = plan.merge_streams(all_streams, 0)?;
        let output_columns = merged.columns().to_vec();
        let mut output_rows = 0u64;
        while let Some(block) = merged.next_block()? {
            output_rows = output_rows.saturating_add(block.rows() as u64);
        }
        drop(merged);

        let exec_ms = ns_to_ms(elapsed_ns(exec_start));
        let mut shard_metrics = Vec::with_capacity(1 + remote_counters.len());
        shard_metrics.push(local_counters.snapshot());
        for c in &remote_counters {
            shard_metrics.push(c.snapshot());
        }
        let stage_rows: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.rows));
        let exchange_bytes: u64 = shard_metrics
            .iter()
            .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
        let stage = DistributedStageProfile::new(
            0,
            0,
            "AllShards",
            "Gather",
            plan.describe_level1(),
            exec_ms,
            stage_rows,
            exchange_bytes,
            shard_metrics,
        );

        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_level1",
            planning_ms,
            execution_ms: exec_ms,
            output_rows,
            output_columns,
            plan_fingerprint: None,
            stages: vec![stage],
            search_metrics: None,
        })
    }

    /**
     * Execute a Level-2 `DistributedTableProvider` query with per-remote-shard scan
     * instrumentation, draining and discarding the output stream.
     */
    pub(crate) fn run_explain_analyze_coordinator(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let planning_start = Instant::now();
        let gtx_id = local.active_dtx_id();
        let snapshot = gtx_id
            .and_then(|gtx| self.dtx_manager.get(gtx))
            .map(|rec| rec.topology)
            .unwrap_or_else(|| self.topology.snapshot());
        let local_id = snapshot.self_config.id.clone();
        let remote_shard_ids: Vec<String> = snapshot
            .remote_shards
            .iter()
            .map(|s| s.id.clone())
            .collect();
        let base_opener = Arc::new(CoordinatorShardOpener {
            snapshot,
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            dtx_manager: Arc::clone(&self.dtx_manager),
            log_hook: Arc::clone(&self.log_hook),
            read_rr: Arc::clone(&self.read_rr),
            gtx_id,
            identity: local.execution_identity(),
        });
        let (profiled_opener, shard_counters) =
            ProfiledShardOpener::new(base_opener, remote_shard_ids);
        let provider: Arc<dyn DistributedTableProvider> = Arc::new(ClusterTableProvider::new(
            profiled_opener,
            current_db.to_owned(),
            settings.to_vec(),
        ));
        let planning_ms = ns_to_ms(elapsed_ns(planning_start));

        let exec_start = Instant::now();
        let mut stream = local.query_distributed_stream(sql, settings, provider)?;
        let output_columns = stream.columns().to_vec();
        let mut output_rows = 0u64;
        while let Some(block) = stream.next_block()? {
            output_rows = output_rows.saturating_add(block.rows() as u64);
        }
        drop(stream);
        let exec_ms = ns_to_ms(elapsed_ns(exec_start));

        let mut stages = Vec::with_capacity(2);
        let touched_remotes: Vec<ShardStageMetrics> = shard_counters
            .iter()
            .filter(|c| c.was_touched())
            .map(|c| c.snapshot())
            .collect();
        if !touched_remotes.is_empty() {
            let remote_rows = touched_remotes
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.rows));
            let remote_bytes = touched_remotes
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
            let remote_wall_ms = touched_remotes
                .iter()
                .map(|m| m.wall_ms)
                .fold(0.0f64, f64::max);
            stages.push(DistributedStageProfile::new(
                0,
                0,
                "AllShards",
                "Gather",
                "RemoteShardScan",
                remote_wall_ms,
                remote_rows,
                remote_bytes,
                touched_remotes,
            ));
        }
        let coord_stage_id = stages.len() as u16;
        stages.push(DistributedStageProfile::new(
            coord_stage_id,
            coord_stage_id,
            "CoordinatorOnly",
            "Gather",
            "CoordinatorExecution",
            exec_ms,
            output_rows,
            0,
            vec![ShardStageMetrics {
                shard_id: local_id,
                wall_ms: exec_ms,
                rows: output_rows,
                wire_bytes: 0,
            }],
        ));

        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_coordinator",
            planning_ms,
            execution_ms: exec_ms,
            output_rows,
            output_columns,
            plan_fingerprint: None,
            stages,
            search_metrics: None,
        })
    }

    /** Execute a Level-2 distributed `SELECT` via the coordinator's vectorized engine. */
    fn run_select_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let provider = self.distributed_table_provider_for_tx_with_identity(
            current_db,
            settings,
            local.active_dtx_id(),
            local.execution_identity(),
        );
        local.query_distributed(sql, settings, provider)
    }

    /** Execute a Level-2 distributed `SELECT` as a columnar stream via `DistributedTableProvider`. */
    fn run_select_distributed_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let provider = self.distributed_table_provider_for_tx_with_identity(
            current_db,
            settings,
            local.active_dtx_id(),
            local.execution_identity(),
        );
        local.query_distributed_stream(sql, settings, provider)
    }

    /**
     * Execute `SELECT ... FROM s3Cluster/r2Cluster(...)` across all live shards:
     * list matched remote objects once on the coordinator, partition them by byte size across
     * shards, rewrite each shard's query to scan only its assigned keys, and merge partial
     * streams via [`MergePlan`].
     */
    fn run_select_object_cluster_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        call: &crate::object_cluster::ObjectClusterCall,
        select: &coordinator_sql::Select,
        original_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        use crate::object_cluster::{
            ClusterObjectScatterState, balance_keys_by_size, format_shard_select,
            rewrite_select_for_shard,
        };

        if call.cluster_name != "default" {
            return Err(Error::new(
                ErrorCode::ClusterDoesntExist,
                format!("Requested cluster '{}' not found", call.cluster_name),
            ));
        }
        let mut _state = ClusterObjectScatterState::ListingObjects;
        let snap = self.topology.snapshot();
        if snap.remote_shards.is_empty() {
            return local.query_local_stream(original_sql, settings);
        }

        let objects = local.list_cluster_object_keys(call.kind, &call.fn_args)?;
        if objects.len() <= 1 {
            return local.query_local_stream(original_sql, settings);
        }

        // Only distribute when `MergePlan` can merge partial shard results cleanly; otherwise
        // fall back to local multi-threaded `TableFunctionMorsels` execution.
        let Some(merge_plan) = MergePlan::try_plan(select)? else {
            return local.query_local_stream(original_sql, settings);
        };
        let node_ast = coordinator_sql::parse(&merge_plan.node_sql)
            .ok()
            .and_then(|mut ast| match ast.statements.pop() {
                Some(Statement::Select(sel)) => Some(*sel),
                _ => None,
            });
        let Some(node_select) = node_ast else {
            return local.query_local_stream(original_sql, settings);
        };

        let mut live_shards = Vec::new();
        for shard in &snap.remote_shards {
            let candidates: Vec<NodeEndpoint> =
                ordered_shard_candidates(&self.config, &self.read_rr, shard)
                    .into_iter()
                    .filter(|m| !self.should_skip_known_offline(m))
                    .map(|m| m.endpoint.clone())
                    .collect();
            if !candidates.is_empty() {
                live_shards.push((
                    shard.id.clone(),
                    shard.primary.endpoint.id.clone(),
                    candidates,
                ));
            }
        }
        if live_shards.is_empty() {
            return local.query_local_stream(original_sql, settings);
        }

        let bins = balance_keys_by_size(&objects, 1 + live_shards.len());
        let Some(local_rewritten) = rewrite_select_for_shard(&node_select, call.kind, &bins[0])
        else {
            return local.query_local_stream(original_sql, settings);
        };
        let local_sql = format_shard_select(&local_rewritten);

        let mut requests = Vec::new();
        for (idx, (shard_id, primary_id, candidates)) in live_shards.into_iter().enumerate() {
            let shard_keys = &bins[idx + 1];
            if shard_keys.is_empty() {
                continue;
            }
            let Some(rewritten) = rewrite_select_for_shard(&node_select, call.kind, shard_keys)
            else {
                return local.query_local_stream(original_sql, settings);
            };
            requests.push(ShardFallbackRequest {
                shard_id,
                primary_id,
                candidates,
                current_db: current_db.to_owned(),
                sql: format_shard_select(&rewritten),
                settings: settings.to_vec(),
                gtx_id: None,
                identity: local.execution_identity(),
            });
        }

        _state = ClusterObjectScatterState::DispatchingShards {
            active_shards: 1 + requests.len(),
        };
        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams(requests);
        let mut streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(1 + outcomes.len());
        for outcome in outcomes {
            match outcome.result {
                Ok(Some(stream)) => streams.push(Box::new(RemoteStreamSource::new(
                    stream,
                    self.config.on_node_error,
                    None,
                ))),
                Ok(None) => {}
                Err(err) => {
                    _state = ClusterObjectScatterState::Aborted;
                    return Err(err);
                }
            }
        }
        streams.push(local.query_local_stream(&local_sql, settings)?);
        _state = ClusterObjectScatterState::StreamingResults;
        let merged = merge_plan.merge_streams(streams, 0)?;
        _state = ClusterObjectScatterState::Completed;
        Ok(merged)
    }

    /**
     * Execute `INSERT INTO FUNCTION s3Cluster/r2Cluster(...) SELECT ...` in parallel across the
     * local shard and every live remote shard, giving each shard a distinct `{shard}` output key.
     */
    fn run_insert_object_cluster(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        call: &crate::object_cluster::ObjectClusterCall,
        insert: &coordinator_sql::Insert,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        use crate::object_cluster::rewrite_insert_for_shard;

        if call.cluster_name != "default" {
            return Err(Error::new(
                ErrorCode::ClusterDoesntExist,
                format!("Requested cluster '{}' not found", call.cluster_name),
            ));
        }
        let snap = self.topology.snapshot();
        let local_sql = rewrite_insert_for_shard(insert, call.kind, &snap.local_shard_id)?;

        let mut remote_jobs: Vec<(String, NodeEndpoint, String)> = Vec::new();
        for shard in &snap.remote_shards {
            if self.should_skip_known_offline(&shard.primary) {
                if self.config.on_node_error == OnNodeError::Fail {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "primary '{}' of shard '{}' is offline during cluster object export",
                            shard.primary.endpoint.id, shard.id
                        ),
                    ));
                }
                continue;
            }
            let shard_sql = rewrite_insert_for_shard(insert, call.kind, &shard.id)?;
            remote_jobs.push((shard.id.clone(), shard.primary.endpoint.clone(), shard_sql));
        }

        // Dispatch remote shard exports before running local export so all shards upload in parallel.
        let pending = if !remote_jobs.is_empty() {
            let identity = local.execution_identity();
            let requests: Vec<ShardFallbackRequest> = remote_jobs
                .into_iter()
                .map(|(shard_id, endpoint, sql)| ShardFallbackRequest {
                    shard_id,
                    primary_id: endpoint.id.clone(),
                    candidates: vec![endpoint],
                    current_db: current_db.to_owned(),
                    sql,
                    settings: settings.to_vec(),
                    gtx_id: None,
                    identity: identity.clone(),
                })
                .collect();
            Some(Arc::clone(&self.transport).start_query_fallback_many(requests))
        } else {
            None
        };

        let local_res = local.query_local(&local_sql, settings);
        let mut remote_err: Option<Error> = None;
        if let Some(pending) = pending {
            for outcome in pending.wait() {
                if let Err(err) = outcome.result {
                    if !is_transport_error(&err) || self.config.on_node_error == OnNodeError::Fail {
                        if remote_err.is_none() {
                            remote_err = Some(err);
                        }
                    } else {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!("Remote shard cluster object export failed (skipped): {err}"),
                        );
                    }
                }
            }
        }
        let local_ok = local_res?;
        if let Some(err) = remote_err {
            return Err(err);
        }
        Ok(local_ok)
    }

    /**
     * Stream a Level-1 `UNION ALL` query without materializing arm rows in coordinator RAM.
     *
     * Single-arm plans stream directly through Level 1; multi-arm plans stream natively
     * through `BlockUnionCursor` over `DistributedTableProvider` (which handles both
     * matching and supertype-coerced schemas in O(1) memory).
     */
    fn run_select_union_all_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        full_sql: &str,
        branches: &[UnionAllBranch],
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if branches.len() == 1 {
            return match &branches[0] {
                UnionAllBranch::Local(arm_sql) => local.query_local_stream(arm_sql, settings),
                UnionAllBranch::Scatter(plan) => {
                    self.run_select_scatter_stream(local, current_db, plan, settings)
                }
            };
        }
        self.run_select_distributed_stream(local, current_db, full_sql, settings)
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
                    let stream =
                        self.run_select_scatter_stream(local, current_db, plan, settings)?;
                    collect_local_stream(stream)?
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
     * Stream `plan.node_sql` from the local node and every live remote shard in parallel
     * without collecting `Vec<QueryResult>` in coordinator RAM.
     *
     * Non-`DISTINCT` row plans stream through [`GatherStream`] (O(1) unsorted or O(K)
     * k-way sorted merge with early `LIMIT` cancellation); `DISTINCT` and `Aggregate`
     * plans accumulate one block at a time under a [`coordinator_memory::Reservation`].
     */
    fn run_select_scatter_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let mut fatal_err: Option<Error> = None;

        struct ShardMeta<'b> {
            shard: &'b RemoteShard,
            members: Vec<Arc<RemoteMember>>,
            skipped_err: Option<Error>,
        }

        let active_gtx = local.active_dtx_id();
        let snap = if let Some(gtx) = active_gtx {
            let rec = self.dtx_manager.get(gtx).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Active distributed transaction no longer exists.",
                )
            })?;
            let primaries = rec.pinned_remote_primaries();
            self.ensure_remotes_enlisted_many(gtx, &primaries, current_db)?;
            rec.topology
        } else {
            self.topology.snapshot()
        };
        let mut requests = Vec::with_capacity(snap.remote_shards.len());
        let mut shard_meta: Vec<ShardMeta<'_>> = Vec::with_capacity(snap.remote_shards.len());

        for shard in &snap.remote_shards {
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            if active_gtx.is_some() {
                // Inside a distributed transaction, always read from the enlisted primary.
                active_endpoints.push(shard.primary.endpoint.clone());
                active_members.push(Arc::clone(&shard.primary));
            } else {
                let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
                for member in candidates {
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
                        skipped_err.get_or_insert_with(|| offline_error(member));
                        continue;
                    }
                    active_endpoints.push(member.endpoint.clone());
                    active_members.push(Arc::clone(member));
                }
            }
            if active_endpoints.is_empty() {
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(skipped_err.unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", shard.id),
                        )
                    }));
                }
                continue;
            }
            requests.push(ShardFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                current_db: current_db.to_owned(),
                sql: plan.node_sql.clone(),
                settings: settings.to_vec(),
                gtx_id: active_gtx,
                identity: local.execution_identity(),
            });
            shard_meta.push(ShardMeta {
                shard,
                members: active_members,
                skipped_err,
            });
        }

        let outcomes = Arc::clone(&self.transport).open_query_fallback_streams(requests);
        let mut remote_streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(outcomes.len());

        for (
            ShardMeta {
                shard,
                members,
                skipped_err,
            },
            outcome,
        ) in shard_meta.into_iter().zip(outcomes)
        {
            for (failed_id, err) in &outcome.failed {
                if let Some(member) = members.iter().find(|m| m.endpoint.id == *failed_id) {
                    if is_transport_error(err) {
                        self.mark_remote_offline(member, err);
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
                }
            }
            match outcome.result {
                Ok(Some(stream)) => {
                    let answered_member = outcome
                        .answered_id
                        .as_ref()
                        .and_then(|id| members.iter().find(|m| m.endpoint.id == *id))
                        .cloned();
                    if let Some(idx) = outcome.answered_index
                        && (idx > 0 || skipped_err.is_some())
                        && let Some(id) = &outcome.answered_id
                        && id != &shard.primary.endpoint.id
                    {
                        self.log(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; served SELECT from replica '{id}'",
                                shard.id, shard.primary.endpoint.id
                            ),
                        );
                    }
                    let transport = Arc::clone(&self.transport);
                    let log_hook = Arc::clone(&self.log_hook);
                    let shard_id = shard.id.clone();
                    let cb: Box<dyn FnMut(&Error) + Send> = Box::new(move |err: &Error| {
                        if let Some(member) = &answered_member {
                            if is_transport_error(err) {
                                member.mark_offline(err.message().to_owned());
                                transport.on_node_offline(&member.endpoint.id);
                            }
                            log_hook(
                                ClusterLogLevel::Warning,
                                &format!(
                                    "Shard '{shard_id}': mid-stream failure on '{}': {err}",
                                    member.endpoint.id
                                ),
                            );
                        }
                    });
                    let effective_on_error = if active_gtx.is_some() {
                        OnNodeError::Fail
                    } else {
                        self.config.on_node_error
                    };
                    remote_streams.push(Box::new(RemoteStreamSource::new(
                        stream,
                        effective_on_error,
                        Some(cb),
                    )));
                }
                Ok(None) => {
                    if let Some(id) = &outcome.answered_id
                        && let Some(member) = members.iter().find(|m| m.endpoint.id == *id)
                    {
                        self.log(
                            ClusterLogLevel::Debug,
                            &format!(
                                "Shard '{}': {} '{}' does not have table yet (skipped)",
                                shard.id,
                                member.role.as_str(),
                                member.endpoint.id
                            ),
                        );
                    }
                }
                Err(err) => {
                    if (!is_transport_error(&err)
                        || active_gtx.is_some()
                        || self.config.on_node_error == OnNodeError::Fail)
                        && fatal_err.is_none()
                    {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let local_stream = local.query_local_stream(&plan.node_sql, settings)?;
        let mut all_streams: Vec<Box<dyn LocalBlockStream + 'a>> =
            Vec::with_capacity(1 + remote_streams.len());
        all_streams.push(local_stream);
        all_streams.extend(remote_streams);
        plan.merge_streams(all_streams, 0)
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

    fn effective_settings(
        &self,
        local: &dyn LocalExecutor,
        request_settings: &[Setting],
        stmt_settings: &[Setting],
    ) -> EffectiveShuffleSettings {
        let session = local.session_cluster_settings();
        let mut combined =
            Vec::with_capacity(session.len() + request_settings.len() + stmt_settings.len());
        combined.extend(session);
        combined.extend_from_slice(request_settings);
        combined.extend_from_slice(stmt_settings);
        effective_shuffle_settings(
            &combined,
            self.config.compression,
            self.config.shuffle_broadcast_threshold_bytes,
        )
    }

    /** Route a Level-1 `SelectScatter` candidate as a columnar stream (honoring DAG/coordinator overrides). */
    fn run_select_scatter_or_shuffle_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt: &coordinator_sql::Statement,
        stmt_sql: &str,
        plan: &MergePlan,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if let coordinator_sql::Statement::Select(select) = stmt {
            let eff = self.effective_settings(local, settings, &select.settings);
            let is_grouped_query = matches!(
                &select.body,
                coordinator_sql::SelectBody::Select(coordinator_sql::SelectCore::Query {
                    group_by,
                    distinct,
                    limit_by,
                    ..
                }) if !group_by.is_empty()
                    || !matches!(distinct, coordinator_sql::Distinct::All)
                    || limit_by.is_some()
            );
            if eff.execution_mode == DistributedExecutionMode::Coordinator
                || (eff.group_by_mode == DistributedGroupByMode::Coordinator && is_grouped_query)
            {
                return self.run_select_distributed_stream(local, current_db, stmt_sql, settings);
            }
            if self.transport.supports_shuffle()
                && (eff.execution_mode == DistributedExecutionMode::Dag
                    || eff.group_by_mode == DistributedGroupByMode::Shuffle)
            {
                return self.run_distributed_dag_stream(
                    local,
                    current_db,
                    stmt_sql,
                    settings,
                    &select.settings,
                );
            }
        }
        self.run_select_scatter_stream(local, current_db, plan, settings)
    }

    /** Route a `SelectDistributed` candidate through the unified multi-stage DAG engine. */
    fn run_select_distributed_or_shuffle_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        stmt: &coordinator_sql::Statement,
        stmt_sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        if let coordinator_sql::Statement::Select(select) = stmt {
            return self.run_distributed_dag_stream(
                local,
                current_db,
                stmt_sql,
                settings,
                &select.settings,
            );
        }
        self.run_select_distributed_stream(local, current_db, stmt_sql, settings)
    }

    /** Pick one live endpoint per remote shard (primary with fresh replica fallback). */
    fn select_live_remote_workers(&self) -> Result<Vec<Arc<RemoteMember>>, Error> {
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

        let snap = self.topology.snapshot();
        let mut workers = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let mut chosen: Option<Arc<RemoteMember>> = None;
            if !self.should_skip_known_offline(&shard.primary) {
                chosen = Some(Arc::clone(&shard.primary));
            } else {
                for rep in &shard.replicas {
                    if replica_fresh(rep) && !self.should_skip_known_offline(rep) {
                        chosen = Some(Arc::clone(rep));
                        break;
                    }
                }
            }
            match chosen {
                Some(m) => workers.push(m),
                None if self.config.on_node_error == OnNodeError::Skip => {
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!("Shard '{}': offline prior to shuffle (skipped)", shard.id),
                    );
                }
                None => return Err(offline_error(&shard.primary)),
            }
        }
        Ok(workers)
    }

    /**
     * Dispatch distributed transaction control statements (`BEGIN`, `COMMIT`, `ROLLBACK`,
     * `SAVEPOINT`, `ROLLBACK TO`, `RELEASE`, `SET TRANSACTION`) in multi-shard cluster mode.
     *
     * Returns `Ok(Some(empty_result))` when `stmt` was handled as a transaction control
     * statement, or `Ok(None)` for ordinary SQL statements.
     */
    fn try_run_dtx_control(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        settings: &[Setting],
    ) -> Result<Option<QueryResult>, Error> {
        match stmt {
            Statement::Begin { mode } => {
                self.run_dtx_begin(local, *mode, current_db)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Commit => {
                self.run_dtx_commit(local)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Rollback => {
                self.run_dtx_rollback(local)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Savepoint(name) => {
                self.run_dtx_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::RollbackToSavepoint(name) => {
                self.run_dtx_rollback_to_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::ReleaseSavepoint(name) => {
                self.run_dtx_release_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::SetTransaction { mode } => {
                self.run_dtx_set_transaction(local, *mode, settings)?;
                Ok(Some(empty_query_result()))
            }
            _ => Ok(None),
        }
    }

    /**
     * Start a distributed MVCC transaction on the local shard in O(1) without remote RPCs.
     *
     * Pins an immutable [`TopologySnapshot`] at `BEGIN`; remote shard primaries are lazily
     * enlisted (`REQUEST_TX_BEGIN` + active savepoint replay) on first statement access.
     */
    fn run_dtx_begin(
        &self,
        local: &mut dyn LocalExecutor,
        mode: Option<TransactionMode>,
        _current_db: &str,
    ) -> Result<(), Error> {
        if local.active_dtx_id().is_some() || local.in_transaction() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "A transaction is already active.",
            ));
        }
        if !self.transport.supports_distributed_tx() {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Distributed transactions are not supported by this cluster transport.",
            ));
        }
        let mode = mode.unwrap_or(TransactionMode::ReadWrite);
        if mode == TransactionMode::ReadWrite && self.topology.local_health().readonly {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot start a READ WRITE distributed transaction on a read-only replica.",
            ));
        }
        let snap = self.topology.snapshot();
        let gtx_id = new_uuid()?;
        let read_only = mode == TransactionMode::ReadOnly;
        let begin_sql = if read_only {
            "BEGIN TRANSACTION READ ONLY"
        } else {
            "BEGIN TRANSACTION READ WRITE"
        };

        // Start only the local MVCC transaction; remote shard primaries enlist lazily on first access.
        local.query_local(begin_sql, &[])?;

        self.dtx_manager.register(gtx_id, mode, snap);
        local.set_active_dtx_id(Some(gtx_id));
        Ok(())
    }

    /** Execute `SET TRANSACTION READ WRITE | READ ONLY` on local + all currently enlisted shards. */
    fn run_dtx_set_transaction(
        &self,
        local: &mut dyn LocalExecutor,
        mode: TransactionMode,
        settings: &[Setting],
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SET TRANSACTION can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_set_mode(gtx_id, mode)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sql = match mode {
            TransactionMode::ReadWrite => "SET TRANSACTION READ WRITE",
            TransactionMode::ReadOnly => "SET TRANSACTION READ ONLY",
        };
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let current_db = local.current_database().to_owned();
            let tasks: Vec<_> = remote_members
                .iter()
                .map(|m| {
                    (
                        m.endpoint.clone(),
                        gtx_id,
                        current_db.clone(),
                        sql.to_owned(),
                        settings.to_vec(),
                    )
                })
                .collect();
            Some(Arc::clone(&self.transport).start_tx_query_many(tasks))
        };
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.set_mode(gtx_id, mode)?;
        Ok(())
    }

    /** Create a named savepoint on local + all currently enlisted remote shards. */
    fn run_dtx_savepoint(&self, local: &mut dyn LocalExecutor, name: &str) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_push_savepoint(gtx_id)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!("SAVEPOINT {}", coordinator_sql::quote_identifier(name));
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::Create,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.push_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Rewind local + all currently enlisted remote shards to savepoint `name`, recovering `Aborted -> Active`. */
    fn run_dtx_rollback_to_savepoint(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "ROLLBACK TO SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager
            .validate_rollback_to_savepoint(gtx_id, name)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!(
            "ROLLBACK TO SAVEPOINT {}",
            coordinator_sql::quote_identifier(name)
        );
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::RollbackTo,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.rollback_to_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Release savepoint `name` across local + all currently enlisted remote shards. */
    fn run_dtx_release_savepoint(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "RELEASE SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_release_savepoint(gtx_id, name)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!(
            "RELEASE SAVEPOINT {}",
            coordinator_sql::quote_identifier(name)
        );
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::Release,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.release_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Roll back the active distributed transaction on local + all enlisted remote shards. */
    fn run_dtx_rollback(&self, local: &mut dyn LocalExecutor) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "There is no current transaction.",
            ));
        };
        local.abort_prepared_tx();
        local.set_active_dtx_id(None);
        self.abort_distributed_tx(gtx_id);
        Ok(())
    }

    /**
     * Commit the active distributed transaction using:
     * - 0PC fast-path when no shard has writes (zero Raft I/O, zero fsyncs);
     * - 1PC fast-path when only one shard has writes (zero Raft I/O);
     * - Full Presumed-Abort 2PC anchored in Raft metastore (`record_dtx_decision`) when
     *   2+ shards have writes.
     */
    fn run_dtx_commit(&self, local: &mut dyn LocalExecutor) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "There is no current transaction.",
            ));
        };
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            local.abort_prepared_tx();
            local.set_active_dtx_id(None);
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state == DistributedTxState::Aborted {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }

        let all_remote = rec.enlisted_remote_endpoints();
        let dirty_count = rec.dirty_shard_count();

        // Fast-path 0: Read-only / no-op transaction (0PC).
        // Commit the clean local session tx (zero locks/I/O) rather than aborting it so
        // session-level `USE` / `SET` changes made inside the committed block are preserved.
        if dirty_count == 0 {
            let commit_res = local.query_local("COMMIT", &[]);
            if commit_res.is_err() {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !all_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res.map(|_| ());
        }

        // Fast-path 1a: Only the local shard is dirty (1PC, zero Raft I/O).
        if dirty_count == 1 && rec.local_dirty {
            let commit_res = local.query_local("COMMIT", &[]);
            if commit_res.is_err() {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !all_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res.map(|_| ());
        }

        // Fast-path 1b: Exactly one remote shard is dirty (1PC, zero Raft I/O).
        if dirty_count == 1 && !rec.local_dirty {
            let dirty_remote = rec.dirty_remote_endpoints();
            let clean_remote = rec.clean_remote_endpoints();
            let commit_res = if let Some(ep) = dirty_remote.first() {
                let res = self.transport.tx_commit(ep, gtx_id);
                if let Err(ref err) = res
                    && is_transport_error(err)
                    && let Some(member) = rec.find_pinned_remote(&ep.id)
                {
                    self.mark_remote_offline(&member, err);
                }
                res
            } else {
                Ok(())
            };
            if commit_res.is_ok() {
                if local.query_local("COMMIT", &[]).is_err() {
                    local.abort_prepared_tx();
                }
            } else {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !clean_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(clean_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res;
        }

        // Full 2PC (2+ dirty shards).
        self.dtx_manager
            .set_state(gtx_id, DistributedTxState::Preparing);
        let dirty_remote = rec.dirty_remote_endpoints();
        let clean_remote = rec.clean_remote_endpoints();

        // Phase 1: Parallel durable PREPARE with bounded lock timeout.
        let pending_prepare = Arc::clone(&self.transport).start_tx_prepare_many(
            dirty_remote.clone(),
            gtx_id,
            DEFAULT_DTX_PREPARE_TIMEOUT_MS,
        );
        let local_prepare = if rec.local_dirty {
            local.prepare_external_tx(
                gtx_id,
                Duration::from_millis(DEFAULT_DTX_PREPARE_TIMEOUT_MS),
            )
        } else {
            Ok(false)
        };
        let remote_prepare_results = pending_prepare.wait();

        let mut first_err: Option<Error> = None;
        let local_prepared = match local_prepare {
            Ok(dirty) => dirty,
            Err(err) => {
                first_err = Some(err);
                false
            }
        };
        let mut prepared_remote = Vec::with_capacity(dirty_remote.len());
        let mut newly_clean_remote = Vec::new();
        for (ep, res) in dirty_remote.into_iter().zip(remote_prepare_results) {
            match res {
                Ok(true) => prepared_remote.push(ep),
                Ok(false) => newly_clean_remote.push(ep),
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        // Any Phase-1 failure -> abort every enlisted participant cleanly.
        if let Some(err) = first_err {
            self.dtx_manager
                .set_state(gtx_id, DistributedTxState::Aborting);
            local.abort_prepared_tx();
            local.set_active_dtx_id(None);
            let abort_results = if all_remote.is_empty() {
                Vec::new()
            } else {
                Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote.clone(), gtx_id)
                    .wait()
            };
            let any_abort_failed = abort_results.iter().any(Result::is_err);
            if any_abort_failed
                && !prepared_remote.is_empty()
                && let Some(bridge) = self.metastore_bridge()
            {
                let mut shard_ids: Vec<String> =
                    prepared_remote.iter().map(|e| e.id.clone()).collect();
                if local_prepared {
                    shard_ids.push(self.dtx_manager.coordinator_node_id().to_owned());
                }
                let _ = bridge.record_dtx_decision(
                    gtx_id,
                    DistributedTxDecisionKind::Aborted,
                    self.dtx_manager.coordinator_node_id(),
                    &shard_ids,
                    unix_now_ms(),
                );
            }
            self.dtx_manager.take(gtx_id);
            return Err(err);
        }

        // Phase 2: Persist the single authoritative COMMIT decision in the Raft metastore.
        self.dtx_manager
            .set_state(gtx_id, DistributedTxState::Committing);
        let mut participant_shards = Vec::with_capacity(1 + prepared_remote.len());
        if local_prepared {
            participant_shards.push(self.dtx_manager.coordinator_node_id().to_owned());
        }
        for ep in &prepared_remote {
            participant_shards.push(ep.id.clone());
        }

        let bridge = self.metastore_bridge();
        if let Some(ref bridge) = bridge
            && participant_shards.len() > 1
            && let Err(err) = bridge.record_dtx_decision(
                gtx_id,
                DistributedTxDecisionKind::Committed,
                self.dtx_manager.coordinator_node_id(),
                &participant_shards,
                unix_now_ms(),
            )
        {
            // Check whether Raft actually committed the decision despite a late transport timeout.
            // If not yet visible, race a monotonic `Aborted` decision so a transient leader blip
            // resolves deterministically instead of leaving an uncertain outcome.
            let resolved = match bridge.lookup_dtx_decision(gtx_id) {
                Some(dec) => Some(dec),
                None => match bridge.record_dtx_decision(
                    gtx_id,
                    DistributedTxDecisionKind::Aborted,
                    self.dtx_manager.coordinator_node_id(),
                    &participant_shards,
                    unix_now_ms(),
                ) {
                    Ok(()) => Some(DistributedTxDecisionKind::Aborted),
                    Err(_) => bridge.lookup_dtx_decision(gtx_id),
                },
            };
            match resolved {
                Some(DistributedTxDecisionKind::Committed) => {
                    // Confirmed committed in Raft; proceed safely to Phase 3.
                }
                Some(DistributedTxDecisionKind::Aborted) => {
                    local.abort_prepared_tx();
                    local.set_active_dtx_id(None);
                    if !all_remote.is_empty() {
                        let _ = Arc::clone(&self.transport)
                            .start_tx_abort_many(all_remote, gtx_id)
                            .wait();
                    }
                    self.dtx_manager.take(gtx_id);
                    return Err(err);
                }
                None => {
                    // Outcome genuinely unknown (Raft quorum unreachable during Phase 2):
                    // preserve durable local Phase-1 prepared state for recovery rather than
                    // aborting while remote shards may have committed.
                    if local_prepared {
                        local.detach_prepared_tx();
                    } else {
                        local.abort_prepared_tx();
                    }
                    local.set_active_dtx_id(None);
                    self.dtx_manager.take(gtx_id);
                    return Err(Error::new(
                        ErrorCode::DistributedTxOutcomeUnknown,
                        format!(
                            "Distributed transaction {gtx_id:032x} commit outcome is unknown after Phase-2 metastore error: {}",
                            err.message()
                        ),
                    ));
                }
            }
        }

        // Phase 3: Commit all prepared participants (idempotent; retry failed remote shards in background).
        let pending_commit = if prepared_remote.is_empty() {
            None
        } else {
            Some(Arc::clone(&self.transport).start_tx_commit_many(prepared_remote.clone(), gtx_id))
        };
        let local_commit_res = if local_prepared {
            let res = local.commit_prepared_tx();
            if res.is_err() {
                // Keep durable prepared state intact so local recovery commits it from Raft
                // rather than letting disconnect abort a Raft-committed transaction.
                local.detach_prepared_tx();
            }
            res
        } else if !rec.local_dirty {
            // Local shard had no storage writes; commit its clean session tx so `USE`/`SET`
            // changes made during the 2PC block survive instead of being rolled back.
            if local.query_local("COMMIT", &[]).is_err() {
                local.abort_prepared_tx();
            }
            Ok(())
        } else {
            // `prepare_external_tx` returned `Ok(false)` and already finalized the clean local tx.
            local.abort_prepared_tx();
            Ok(())
        };
        let remote_commit_results = pending_commit.map(|p| p.wait()).unwrap_or_default();

        // Release remaining clean participants.
        let mut to_release = clean_remote;
        to_release.extend(newly_clean_remote);
        if !to_release.is_empty() {
            let _ = Arc::clone(&self.transport)
                .start_tx_abort_many(to_release, gtx_id)
                .wait();
        }

        let mut failed_phase3 = Vec::new();
        for (ep, res) in prepared_remote.into_iter().zip(remote_commit_results) {
            if let Err(err) = res {
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Distributed tx {gtx_id:032x}: Phase-3 COMMIT delivery to '{}' failed (queued for background retry): {err}",
                        ep.id
                    ),
                );
                failed_phase3.push(ep);
            }
        }

        if failed_phase3.is_empty() && local_commit_res.is_ok() {
            if let Some(ref bridge) = bridge
                && participant_shards.len() > 1
            {
                let _ = bridge.prune_dtx_decision(gtx_id);
            }
        } else if !failed_phase3.is_empty() {
            self.dtx_manager
                .enqueue_phase3_retry(gtx_id, failed_phase3, local_commit_res.is_ok());
        }

        local.set_active_dtx_id(None);
        self.dtx_manager.take(gtx_id);
        local_commit_res
    }

    /**
     * Validate that `stmt` (classified as `route`) is permitted in the current state and
     * access mode of distributed transaction `gtx_id`.
     */
    fn dtx_validate_statement(
        &self,
        gtx_id: u128,
        stmt: &Statement,
        route: &RoutePlan,
    ) -> Result<(), Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state == DistributedTxState::Aborted {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        if is_forbidden_in_dtx(stmt) {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "This maintenance command cannot run inside a distributed transaction.",
            ));
        }
        if matches!(
            route,
            RoutePlan::DdlBroadcast { .. }
                | RoutePlan::AccessDdl
                | RoutePlan::CreateTableAsSelect { .. }
        ) {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Cluster-wide persistent DDL is not allowed inside a distributed transaction; run DDL outside BEGIN ... COMMIT.",
            ));
        }
        if rec.mode == TransactionMode::ReadOnly && statement_writes_dtx_state(stmt) {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot execute write or DDL statement in a read-only transaction.",
            ));
        }
        Ok(())
    }

    /** Transition active distributed transaction `gtx_id` to `Aborted` on coordinator + local engine. */
    fn mark_dtx_aborted(&self, local: &mut dyn LocalExecutor, gtx_id: u128) {
        self.dtx_manager.mark_aborted(gtx_id);
        let _ = local;
    }

    fn mark_dtx_aborted_manager_only(&self, gtx_id: u128) {
        self.dtx_manager.mark_aborted(gtx_id);
    }

    /** Execute multi-shard DML (`UPDATE`/`DELETE`/`TRUNCATE`) inside active distributed transaction `gtx_id`. */
    fn run_dml_broadcast_in_dtx(
        &self,
        local: &mut dyn LocalExecutor,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let primaries = rec.pinned_remote_primaries();
        self.ensure_remotes_enlisted_many(gtx_id, &primaries, current_db)?;
        let tasks: Vec<_> = primaries
            .iter()
            .map(|m| {
                (
                    m.endpoint.clone(),
                    gtx_id,
                    current_db.to_owned(),
                    sql.to_owned(),
                    settings.to_vec(),
                )
            })
            .collect();
        let pending = Arc::clone(&self.transport)
            .start_tx_query_many_with_identity(tasks, local.execution_identity());
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.wait();

        self.dtx_manager.mark_all_enlisted_dirty(gtx_id);

        let mut first_err: Option<Error> = None;
        for (member, res) in primaries.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        let local_out = local_res?;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(local_out)
    }
}

fn empty_query_result() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        types: Vec::new(),
        rows: Vec::new(),
    }
}

/**
 * Render a pre-hashed [`coordinator_catalog::access::AccessMutation`] as canonical one-line SQL
 * using `WITH PASSWORD HASH` so plaintext credentials never cross inter-node RPC boundaries.
 */
fn format_prehashed_access_sql(mutation: &coordinator_catalog::access::AccessMutation) -> String {
    use coordinator_catalog::access::{
        AccessMutation, format_valid_until, format_wave2_mutation_sql,
    };
    use coordinator_sql::{
        AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
        GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, RevokeStmt, UserTarget,
        ValidUntilAction, format_alter_role, format_alter_user, format_create_role,
        format_create_user, format_drop_role, format_drop_user, format_grant, format_revoke,
    };
    if let Some(sql) = format_wave2_mutation_sql(mutation) {
        return sql;
    }
    match mutation {
        AccessMutation::CreateUser {
            name,
            if_not_exists,
            password_hash,
            is_admin,
            is_enabled,
            valid_until_ms,
        } => format_create_user(
            &CreateUserStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until_ms.map(format_valid_until),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterUser {
            name,
            password_hash,
            valid_until,
            is_enabled,
            is_admin,
            rename_to,
            ..
        } => format_alter_user(
            &AlterUserStmt {
                target: UserTarget::Named(name.clone()),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until.map(|opt| match opt {
                    Some(ms) => ValidUntilAction::Set(format_valid_until(ms)),
                    None => ValidUntilAction::Clear,
                }),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropUser {
            name, if_exists, ..
        } => format_drop_user(
            &DropUserStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::CreateRole {
            name,
            if_not_exists,
        } => format_create_role(
            &CreateRoleStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterRole { name, rename_to } => format_alter_role(
            &AlterRoleStmt {
                name: name.clone(),
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropRole { name, if_exists } => format_drop_role(
            &DropRoleStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantPrivileges {
            privileges,
            target,
            grantees,
            with_grant_option,
        } => format_grant(
            &GrantStmt::Privileges {
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
                with_grant_option: *with_grant_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokePrivileges {
            privileges,
            target,
            grantees,
            grant_option_only,
        } => format_revoke(
            &RevokeStmt::Privileges {
                grant_option_only: *grant_option_only,
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantRoles {
            roles,
            grantees,
            with_admin_option,
        } => format_grant(
            &GrantStmt::Roles {
                roles: roles.clone(),
                grantees: grantees.clone(),
                with_admin_option: *with_admin_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokeRoles {
            roles,
            grantees,
            admin_option_only,
        } => format_revoke(
            &RevokeStmt::Roles {
                admin_option_only: *admin_option_only,
                roles: roles.clone(),
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::CreateRowPolicy { .. }
        | AccessMutation::AlterRowPolicy { .. }
        | AccessMutation::DropRowPolicy { .. }
        | AccessMutation::CreateSettingsProfile { .. }
        | AccessMutation::AlterSettingsProfile { .. }
        | AccessMutation::DropSettingsProfile { .. }
        | AccessMutation::CreateQuota { .. }
        | AccessMutation::AlterQuota { .. }
        | AccessMutation::DropQuota { .. } => {
            unreachable!("Wave 2 mutations handled by format_wave2_mutation_sql above")
        }
    }
}

fn is_dtx_control_stmt(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Begin { .. }
            | Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint(_)
            | Statement::RollbackToSavepoint(_)
            | Statement::ReleaseSavepoint(_)
            | Statement::SetTransaction { .. }
    )
}

fn is_forbidden_in_dtx(stmt: &Statement) -> bool {
    match stmt {
        Statement::Optimize { .. }
        | Statement::System { .. }
        | Statement::KillMutation { .. }
        | Statement::Backup(_)
        | Statement::Restore(_)
        | Statement::KillBackup { .. }
        | Statement::CreateUser(_)
        | Statement::AlterUser(_)
        | Statement::DropUser(_)
        | Statement::CreateRole(_)
        | Statement::AlterRole(_)
        | Statement::DropRole(_)
        | Statement::Grant(_)
        | Statement::Revoke(_)
        | Statement::CreateRowPolicy(_)
        | Statement::AlterRowPolicy(_)
        | Statement::DropRowPolicy(_)
        | Statement::CreateSettingsProfile(_)
        | Statement::AlterSettingsProfile(_)
        | Statement::DropSettingsProfile(_)
        | Statement::CreateQuota(_)
        | Statement::AlterQuota(_)
        | Statement::DropQuota(_) => true,
        Statement::AlterTable(alter) => alter.commands.iter().any(|cmd| {
            cmd.is_partition_command()
                || matches!(
                    cmd,
                    AlterCommand::RealizeIndex { .. }
                        | AlterCommand::ClearIndex { .. }
                        | AlterCommand::RealizeProjection { .. }
                        | AlterCommand::RealizeTtl
                )
        }),
        _ => false,
    }
}

fn statement_may_write_local_dtx_state(stmt: &Statement) -> bool {
    statement_writes_dtx_state(stmt) || matches!(stmt, Statement::Call(_) | Statement::Do(_))
}

fn statement_writes_dtx_state(stmt: &Statement) -> bool {
    if let Statement::Explain {
        options,
        statement: inner,
    } = stmt
    {
        return options.analyze && statement_writes_dtx_state(inner);
    }
    matches!(
        stmt,
        Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
            | Statement::Truncate { .. }
            | Statement::AlterTable(_)
            | Statement::CreateDatabase(_)
            | Statement::DropDatabase(_)
            | Statement::CreateTable(_)
            | Statement::CreateView(_)
            | Statement::CreateMaterializedView(_)
            | Statement::RefreshMaterializedView(_)
            | Statement::CreateDictionary(_)
            | Statement::CreateFunction(_)
            | Statement::CreateSequence(_)
            | Statement::AlterSequence(_)
            | Statement::CreateTrigger(_)
            | Statement::CreateProcedure(_)
            | Statement::CreateIndex(_)
            | Statement::Drop(_)
            | Statement::RenameTable { .. }
    )
}

/**
 * Merge session-level `async_insert` `SET` overrides with per-request `settings`.
 *
 * Per-request settings win over session overrides (matching case-insensitively on name).
 */
fn merge_insert_settings(session: Vec<Setting>, request: &[Setting]) -> Vec<Setting> {
    if session.is_empty() {
        return request.to_vec();
    }
    if request.is_empty() {
        return session;
    }
    let mut merged = session;
    for req in request {
        if let Some(existing) = merged
            .iter_mut()
            .find(|s| s.name.eq_ignore_ascii_case(&req.name))
        {
            existing.value = req.value.clone();
        } else {
            merged.push(req.clone());
        }
    }
    merged
}

/** Whether `member` was recently probed offline within the current health-check window. */
fn is_member_known_offline(config: &ClusterConfig, member: &RemoteMember) -> bool {
    let h = member.health();
    if !h.probed || h.alive {
        return false;
    }
    let Some(last) = h.last_checked else {
        return false;
    };
    last.elapsed() < Duration::from_millis(config.health_interval_ms)
}

/** Order primary and fresh/fallback replicas of `shard` according to `read_preference`. */
pub(crate) fn ordered_shard_candidates<'a>(
    config: &ClusterConfig,
    read_rr: &AtomicUsize,
    shard: &'a RemoteShard,
) -> Vec<&'a Arc<RemoteMember>> {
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
    candidates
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
    identity: Option<&coordinator_types::ExecutionIdentity>,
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

        match transport.query_stream_with_identity(
            &member.endpoint,
            current_db,
            sql,
            settings,
            identity,
        ) {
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
                if !is_transport_error(&err) {
                    return Err(err);
                }
                member.mark_offline(err.message().to_owned());
                transport.on_node_offline(&member.endpoint.id);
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
        let snap = self.topology.snapshot();
        let meta = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let (local_meta_role, local_catalog_ver) = meta.as_ref().map_or_else(
            || (String::new(), 0),
            |m| m.node_metastore_info(&snap.self_config.id),
        );
        let mut rows = Vec::with_capacity(1 + snap.all_remote_members.len());
        let local_h = self.topology.local_health();
        rows.push(SystemNode {
            shard_id: snap.local_shard_id.clone(),
            node_id: snap.self_config.id.clone(),
            role: NodeRole::Local.as_str().to_owned(),
            address: snap.self_config.address.clone().unwrap_or_default(),
            is_local: true,
            is_alive: local_h.alive,
            is_readonly: local_h.readonly,
            weight: snap.self_config.weight,
            max_disk_usage_percent: snap.self_config.max_disk_usage_percent,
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
            metastore_role: local_meta_role,
            catalog_version: local_catalog_ver,
        });

        for member in &snap.all_remote_members {
            let h = member.health();
            let (m_role, m_cat_ver) = meta.as_ref().map_or_else(
                || (String::new(), 0),
                |m| m.node_metastore_info(&member.endpoint.id),
            );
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
                metastore_role: m_role,
                catalog_version: m_cat_ver,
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

pub(crate) fn offline_error(member: &RemoteMember) -> Error {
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

    struct MockDtxMetastore {
        decisions: Mutex<HashMap<u128, DistributedTxDecisionKind>>,
        record_calls: Mutex<Vec<(u128, DistributedTxDecisionKind)>>,
        prune_calls: Mutex<Vec<u128>>,
        fail_record: std::sync::atomic::AtomicBool,
    }

    impl MockDtxMetastore {
        fn new(fail_record: bool) -> Arc<Self> {
            Arc::new(Self {
                decisions: Mutex::new(HashMap::new()),
                record_calls: Mutex::new(Vec::new()),
                prune_calls: Mutex::new(Vec::new()),
                fail_record: std::sync::atomic::AtomicBool::new(fail_record),
            })
        }
    }

    impl MetastoreBridge for MockDtxMetastore {
        fn propose_and_apply_ddl(&self, _current_db: &str, _sql: &str) -> Result<(), Error> {
            Ok(())
        }
        fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
            Ok(())
        }
        fn node_metastore_info(&self, _node_id: &str) -> (String, u64) {
            ("leader".to_owned(), 1)
        }
        fn record_dtx_decision(
            &self,
            gtx_id: u128,
            decision: DistributedTxDecisionKind,
            _coordinator_node: &str,
            _participants: &[String],
            _decided_at_ms: u64,
        ) -> Result<(), Error> {
            self.record_calls.lock().unwrap().push((gtx_id, decision));
            if self.fail_record.load(Ordering::Acquire) {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    "metastore Raft quorum lost during Phase-2 commit",
                ));
            }
            let mut map = self.decisions.lock().unwrap();
            if let Some(&existing) = map.get(&gtx_id)
                && existing != decision
            {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    "conflicting distributed transaction decision",
                ));
            }
            map.insert(gtx_id, decision);
            Ok(())
        }
        fn prune_dtx_decision(&self, gtx_id: u128) -> Result<(), Error> {
            self.prune_calls.lock().unwrap().push(gtx_id);
            self.decisions.lock().unwrap().remove(&gtx_id);
            Ok(())
        }
        fn lookup_dtx_decision(&self, gtx_id: u128) -> Option<DistributedTxDecisionKind> {
            self.decisions.lock().unwrap().get(&gtx_id).copied()
        }
    }

    struct MockDtxTransport {
        events: Mutex<Vec<(String, String)>>,
        free_bytes_by_node: Mutex<HashMap<String, u64>>,
        begin_error_on: Mutex<Option<(String, Error)>>,
        savepoint_error_on: Mutex<Option<(String, Error)>>,
        prepare_error_on: Mutex<Option<(String, Error)>>,
        query_error_on: Mutex<Option<(String, Error)>>,
    }

    impl MockDtxTransport {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                events: Mutex::new(Vec::new()),
                free_bytes_by_node: Mutex::new(HashMap::new()),
                begin_error_on: Mutex::new(None),
                savepoint_error_on: Mutex::new(None),
                prepare_error_on: Mutex::new(None),
                query_error_on: Mutex::new(None),
            })
        }

        fn with_free_bytes(entries: &[(&str, u64)]) -> Arc<Self> {
            let t = Self::new();
            let mut map = t.free_bytes_by_node.lock().unwrap();
            for &(id, free) in entries {
                map.insert(id.to_owned(), free);
            }
            drop(map);
            t
        }
    }

    impl NodeTransport for MockDtxTransport {
        fn supports_distributed_tx(&self) -> bool {
            true
        }
        fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
            let free_bytes = self
                .free_bytes_by_node
                .lock()
                .unwrap()
                .get(&endpoint.id)
                .copied()
                .unwrap_or(500);
            Ok(NodeStatusInfo {
                free_bytes,
                total_bytes: 1000,
                readonly: false,
                node_id: endpoint.id.clone(),
                server_version: "0.1.15".into(),
                ..NodeStatusInfo::default()
            })
        }
        fn query(
            &self,
            endpoint: &NodeEndpoint,
            _current_db: &str,
            sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), format!("query:{sql}")));
            Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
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
        fn tx_begin(
            &self,
            endpoint: &NodeEndpoint,
            _gtx_id: u128,
            read_only: bool,
            _current_db: &str,
            _idle_timeout_ms: u64,
        ) -> Result<(), Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), format!("tx_begin(ro={read_only})")));
            if let Some((ref target, ref err)) = *self.begin_error_on.lock().unwrap()
                && target == &endpoint.id
            {
                return Err(err.clone());
            }
            Ok(())
        }
        fn tx_query(
            &self,
            endpoint: &NodeEndpoint,
            _gtx_id: u128,
            _current_db: &str,
            sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), format!("tx_query:{sql}")));
            if let Some((ref target, ref err)) = *self.query_error_on.lock().unwrap()
                && target == &endpoint.id
            {
                return Err(err.clone());
            }
            if sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") {
                return Ok(QueryResult {
                    columns: vec!["id".to_owned()],
                    types: vec![DataType::UInt64],
                    rows: Vec::new(),
                });
            }
            Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            })
        }
        fn tx_savepoint(
            &self,
            endpoint: &NodeEndpoint,
            _gtx_id: u128,
            op: TxSavepointOp,
            name: &str,
        ) -> Result<(), Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), format!("tx_sp:{op:?}:{name}")));
            if let Some((ref target, ref err)) = *self.savepoint_error_on.lock().unwrap()
                && target == &endpoint.id
            {
                return Err(err.clone());
            }
            Ok(())
        }
        fn tx_prepare(
            &self,
            endpoint: &NodeEndpoint,
            _gtx_id: u128,
            _timeout_ms: u64,
        ) -> Result<bool, Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), "tx_prepare".to_owned()));
            if let Some((ref target, ref err)) = *self.prepare_error_on.lock().unwrap()
                && target == &endpoint.id
            {
                return Err(err.clone());
            }
            Ok(true)
        }
        fn tx_commit(&self, endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), "tx_commit".to_owned()));
            Ok(())
        }
        fn tx_abort(&self, endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
            self.events
                .lock()
                .unwrap()
                .push((endpoint.id.clone(), "tx_abort".to_owned()));
            Ok(())
        }
    }

    struct MockDtxLocal {
        active_dtx: Option<u128>,
        prepared: bool,
        committed: usize,
        aborted: usize,
        local_sql: Vec<String>,
        temp_objects: Vec<String>,
    }

    impl MockDtxLocal {
        fn new() -> Self {
            Self {
                active_dtx: None,
                prepared: false,
                committed: 0,
                aborted: 0,
                local_sql: Vec::new(),
                temp_objects: Vec::new(),
            }
        }
    }

    impl LocalExecutor for MockDtxLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, name: &str) -> bool {
            self.temp_objects
                .iter()
                .any(|t| t.eq_ignore_ascii_case(name))
        }
        fn in_transaction(&self) -> bool {
            self.active_dtx.is_some()
        }
        fn active_dtx_id(&self) -> Option<u128> {
            self.active_dtx
        }
        fn set_active_dtx_id(&mut self, id: Option<u128>) {
            self.active_dtx = id;
        }
        fn prepare_external_tx(
            &mut self,
            _gtx_id: u128,
            _lock_timeout: Duration,
        ) -> Result<bool, Error> {
            self.prepared = true;
            Ok(true)
        }
        fn commit_prepared_tx(&mut self) -> Result<(), Error> {
            self.prepared = false;
            self.committed += 1;
            Ok(())
        }
        fn abort_prepared_tx(&mut self) {
            self.prepared = false;
            self.aborted += 1;
        }
        fn query_local(&mut self, sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            self.local_sql.push(sql.to_owned());
            if sql.eq_ignore_ascii_case("COMMIT") {
                self.committed += 1;
            }
            if sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") {
                return Ok(QueryResult {
                    columns: vec!["id".to_owned()],
                    types: vec![DataType::UInt64],
                    rows: Vec::new(),
                });
            }
            Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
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

    fn two_shard_dtx_coordinator(
        transport: Arc<MockDtxTransport>,
        metastore: Option<Arc<MockDtxMetastore>>,
    ) -> Arc<NodeCoordinator> {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            health_interval_ms: 60_000,
            on_node_error: OnNodeError::Fail,
            remote_shards: vec![RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 95),
                replicas: Vec::new(),
            }],
            ..ClusterConfig::default()
        };
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.14",
            transport,
            Arc::new(MockDisk(DiskSpace {
                free: 500,
                total: 1000,
            })),
            noop_log(),
        );
        if let Some(meta) = metastore {
            coord.set_metastore_bridge(Some(meta));
        }
        coord.probe_all_nodes();
        coord
    }

    #[test]
    fn distributed_tx_commit_0pc_1pc_and_2pc_fast_paths() {
        let transport = MockDtxTransport::new();
        let meta = MockDtxMetastore::new(false);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        // 0PC read-only commit: zero metastore writes.
        coord
            .execute_query(&mut local, "BEGIN READ ONLY", &[])
            .unwrap();
        assert!(local.active_dtx.is_some());
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert!(local.active_dtx.is_none());
        assert!(meta.record_calls.lock().unwrap().is_empty());

        // 1PC single-shard write commit: zero metastore writes.
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert!(meta.record_calls.lock().unwrap().is_empty());

        // 2PC multi-shard write commit (UPDATE broadcasts across both local and remote shards).
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

        let records = meta.record_calls.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1, DistributedTxDecisionKind::Committed);
        assert_eq!(meta.prune_calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn distributed_tx_savepoints_rollback_and_read_only_guards() {
        let transport = MockDtxTransport::new();
        let meta = MockDtxMetastore::new(false);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        // Persistent DDL inside a distributed transaction is rejected with InvalidTransactionState.
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        let ddl_err = coord
            .execute_query(&mut local, "CREATE TABLE t (id UInt64)", &[])
            .unwrap_err();
        assert_eq!(ddl_err.error_code(), ErrorCode::InvalidTransactionState);

        // Savepoints forward to all participants and ROLLBACK TO recovers from Aborted state.
        coord
            .execute_query(&mut local, "SAVEPOINT sp1", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "SET TRANSACTION READ ONLY", &[])
            .unwrap();
        let ro_err = coord
            .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
            .unwrap_err();
        assert_eq!(ro_err.error_code(), ErrorCode::ReadOnly);
        // Transaction is now aborted until ROLLBACK TO SAVEPOINT.
        let ignored_err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
        assert_eq!(ignored_err.error_code(), ErrorCode::InvalidTransactionState);

        coord
            .execute_query(&mut local, "ROLLBACK TO SAVEPOINT sp1", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "RELEASE SAVEPOINT sp1", &[])
            .unwrap();
        coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
        assert!(local.active_dtx.is_none());
        assert!(meta.record_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn distributed_tx_phase1_conflict_aborts_all_shards() {
        let transport = MockDtxTransport::new();
        *transport.prepare_error_on.lock().unwrap() = Some((
            "node-2".to_owned(),
            Error::new(ErrorCode::TransactionConflict, "write-write conflict"),
        ));
        let meta = MockDtxMetastore::new(false);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
            .unwrap();
        let err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TransactionConflict);
        assert!(local.active_dtx.is_none());
        assert!(local.aborted >= 1);
        assert!(
            transport
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|(n, e)| n == "node-2" && e == "tx_abort")
        );
        assert!(meta.record_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn distributed_tx_reports_outcome_unknown_when_phase2_quorum_is_lost() {
        let transport = MockDtxTransport::new();
        let meta = MockDtxMetastore::new(true);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "UPDATE items SET id = 20 WHERE id = 10", &[])
            .unwrap();
        let err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DistributedTxOutcomeUnknown);
        assert!(local.active_dtx.is_none());
    }

    #[test]
    fn distributed_tx_autocommit_dml_rolls_back_atomically_on_shard_error() {
        let transport = MockDtxTransport::new();
        *transport.query_error_on.lock().unwrap() = Some((
            "node-2".to_owned(),
            Error::new(ErrorCode::ConstraintViolation, "check constraint failed"),
        ));
        let meta = MockDtxMetastore::new(false);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        let err = coord
            .execute_query(&mut local, "UPDATE items SET id = 99 WHERE id = 1", &[])
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConstraintViolation);
        assert!(local.active_dtx.is_none());
        assert!(local.aborted >= 1);
        assert!(
            transport
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|(n, e)| n == "node-2" && e == "tx_abort")
        );
    }

    fn three_shard_dtx_coordinator(
        local_free: u64,
        transport: Arc<MockDtxTransport>,
        metastore: Option<Arc<MockDtxMetastore>>,
    ) -> Arc<NodeCoordinator> {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            health_interval_ms: 60_000,
            on_node_error: OnNodeError::Fail,
            remote_shards: vec![
                RemoteShardConfig {
                    id: "node-2".into(),
                    primary: endpoint("node-2", 95),
                    replicas: Vec::new(),
                },
                RemoteShardConfig {
                    id: "node-3".into(),
                    primary: endpoint("node-3", 95),
                    replicas: Vec::new(),
                },
            ],
            ..ClusterConfig::default()
        };
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.15",
            transport,
            Arc::new(MockDisk(DiskSpace {
                free: local_free,
                total: 1000,
            })),
            noop_log(),
        );
        if let Some(meta) = metastore {
            coord.set_metastore_bridge(Some(meta));
        }
        coord.probe_all_nodes();
        coord
    }

    #[test]
    fn distributed_tx_begin_is_lazy_zero_remote_rpcs() {
        use coordinator_system::DistributedTransactionSource;

        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        assert!(
            transport.events.lock().unwrap().is_empty(),
            "BEGIN must not send remote RPCs"
        );
        let snap = coord.dtx_manager().snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].participants, vec!["node-1".to_owned()]);
        assert!(snap[0].dirty_participants.is_empty());

        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert!(
            transport.events.lock().unwrap().is_empty(),
            "0PC COMMIT with no enlisted remote shards must send zero remote RPCs"
        );

        coord
            .execute_query(&mut local, "BEGIN READ ONLY", &[])
            .unwrap();
        coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
        assert!(transport.events.lock().unwrap().is_empty());
        assert!(meta.record_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn distributed_tx_single_shard_insert_touches_only_target_shard() {
        // Case A: local shard has the most free space -> zero remote RPCs for the whole tx.
        let transport_local =
            MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 400)]);
        let meta = MockDtxMetastore::new(false);
        let coord_local =
            three_shard_dtx_coordinator(900, Arc::clone(&transport_local), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord_local.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord_local
            .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
            .unwrap();
        coord_local
            .execute_query(&mut local, "COMMIT", &[])
            .unwrap();
        assert!(
            transport_local.events.lock().unwrap().is_empty(),
            "local-only INSERT tx must never contact remote shards"
        );
        assert!(meta.record_calls.lock().unwrap().is_empty());

        // Case B: node-2 has the most free space -> only node-2 is contacted; node-3 sees 0 RPCs.
        let transport_remote =
            MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        let coord_remote = three_shard_dtx_coordinator(
            500,
            Arc::clone(&transport_remote),
            Some(Arc::clone(&meta)),
        );
        let mut local = MockDtxLocal::new();

        coord_remote
            .execute_query(&mut local, "BEGIN", &[])
            .unwrap();
        coord_remote
            .execute_query(&mut local, "INSERT INTO items VALUES (2)", &[])
            .unwrap();
        coord_remote
            .execute_query(&mut local, "COMMIT", &[])
            .unwrap();

        let events = transport_remote.events.lock().unwrap();
        assert_eq!(
            *events,
            vec![
                ("node-2".to_owned(), "tx_begin(ro=false)".to_owned()),
                (
                    "node-2".to_owned(),
                    "tx_query:INSERT INTO items VALUES (2)".to_owned()
                ),
                ("node-2".to_owned(), "tx_commit".to_owned()),
            ]
        );
        assert!(meta.record_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn distributed_tx_lazy_enlistment_replays_savepoints_and_restores_clean_phase() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "SAVEPOINT sp1", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "SAVEPOINT sp2", &[])
            .unwrap();
        assert!(
            transport.events.lock().unwrap().is_empty(),
            "SAVEPOINT before touching any remote shard must send zero remote RPCs"
        );

        // First access to node-2 must enlist it, replay sp1 & sp2 in order, then execute INSERT.
        coord
            .execute_query(&mut local, "INSERT INTO items VALUES (10)", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "ROLLBACK TO SAVEPOINT sp1", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "RELEASE SAVEPOINT sp1", &[])
            .unwrap();
        // After rolling back node-2's write to sp1, node-2 is Clean again -> 0PC releases via tx_abort.
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

        let events = transport.events.lock().unwrap();
        assert_eq!(
            *events,
            vec![
                ("node-2".to_owned(), "tx_begin(ro=false)".to_owned()),
                ("node-2".to_owned(), "tx_sp:Create:sp1".to_owned()),
                ("node-2".to_owned(), "tx_sp:Create:sp2".to_owned()),
                (
                    "node-2".to_owned(),
                    "tx_query:INSERT INTO items VALUES (10)".to_owned()
                ),
                ("node-2".to_owned(), "tx_sp:RollbackTo:sp1".to_owned()),
                ("node-2".to_owned(), "tx_sp:Release:sp1".to_owned()),
                ("node-2".to_owned(), "tx_abort".to_owned()),
            ]
        );
        assert!(
            events.iter().all(|(n, _)| n != "node-3"),
            "untouched shard node-3 must receive zero RPCs"
        );
        assert!(
            meta.record_calls.lock().unwrap().is_empty(),
            "clean rollback-to-savepoint commit must stay on 0PC without Raft writes"
        );
    }

    #[test]
    fn distributed_tx_lazy_enlistment_applies_set_transaction_mode() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "SET TRANSACTION READ ONLY", &[])
            .unwrap();
        assert!(
            transport.events.lock().unwrap().is_empty(),
            "SET TRANSACTION before remote enlistment must send zero remote RPCs"
        );

        coord
            .execute_query(&mut local, "SELECT id FROM items", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

        let events = transport.events.lock().unwrap();
        assert!(
            events
                .iter()
                .any(|(n, e)| n == "node-2" && e == "tx_begin(ro=true)")
        );
        assert!(
            events
                .iter()
                .any(|(n, e)| n == "node-3" && e == "tx_begin(ro=true)")
        );
        assert!(
            !events.iter().any(|(_, e)| e.contains("SET TRANSACTION")),
            "newly enlisted shards receive read_only=true directly in tx_begin"
        );
    }

    #[test]
    fn distributed_tx_offline_shard_does_not_block_begin_or_failover_insert() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        *transport.begin_error_on.lock().unwrap() = Some((
            "node-2".to_owned(),
            Error::new(ErrorCode::IoError, "connection refused"),
        ));
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        // BEGIN succeeds even though node-2 is unreachable.
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        // Placement tries node-2 first -> pre-enlistment transport failure -> fails over to local.
        coord
            .execute_query(&mut local, "INSERT INTO items VALUES (42)", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

        let events = transport.events.lock().unwrap();
        assert_eq!(
            *events,
            vec![("node-2".to_owned(), "tx_begin(ro=false)".to_owned())]
        );
        assert!(local.committed >= 1);
        assert!(meta.record_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn distributed_tx_repeated_reads_and_dml_enlist_each_shard_once() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "SELECT id FROM items", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "SELECT id FROM items", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

        let events = transport.events.lock().unwrap();
        let node2_begins = events
            .iter()
            .filter(|(n, e)| n == "node-2" && e.starts_with("tx_begin"))
            .count();
        let node3_begins = events
            .iter()
            .filter(|(n, e)| n == "node-3" && e.starts_with("tx_begin"))
            .count();
        assert_eq!(node2_begins, 1);
        assert_eq!(node3_begins, 1);
        assert_eq!(meta.record_calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn distributed_tx_savepoint_replay_failure_cleans_up_partial_enlistment() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
        *transport.savepoint_error_on.lock().unwrap() = Some((
            "node-2".to_owned(),
            Error::new(ErrorCode::IoError, "savepoint replay failed"),
        ));
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "SAVEPOINT sp1", &[])
            .unwrap();
        let err = coord
            .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);

        // node-2 must already have been aborted immediately after failing savepoint replay.
        assert!(
            transport
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|(n, e)| n == "node-2" && e == "tx_abort")
        );

        // Rolling back the aborted tx must still abort node-3 (which succeeded enlistment).
        coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
        assert!(
            transport
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|(n, e)| n == "node-3" && e == "tx_abort")
        );
    }

    #[test]
    fn distributed_tx_stream_local_write_marks_local_dirty_and_commits() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();
        local.temp_objects.push("tmp".to_owned());

        let _ = coord
            .execute_query_stream(&mut local, "BEGIN", &[])
            .unwrap();
        let gtx = local.active_dtx.expect("active dtx after BEGIN");
        {
            let mut stream = coord
                .execute_query_stream(&mut local, "INSERT INTO tmp VALUES (1)", &[])
                .unwrap();
            while stream.next_block().unwrap().is_some() {}
        }
        assert!(
            coord.dtx_manager().get(gtx).unwrap().local_dirty,
            "LocalOnly write via execute_query_stream must mark local_dirty"
        );
        // Mixing a local temp-table write with a remote shard write must enter 2PC rather than
        // aborting the local transaction on 1PC-remote commit.
        {
            let mut stream = coord
                .execute_query_stream(&mut local, "INSERT INTO items VALUES (2)", &[])
                .unwrap();
            while stream.next_block().unwrap().is_some() {}
        }
        let _ = coord
            .execute_query_stream(&mut local, "COMMIT", &[])
            .unwrap();
        assert_eq!(local.committed, 1);
        assert_eq!(local.aborted, 0);
        assert_eq!(meta.record_calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn distributed_tx_streaming_insert_temp_table_enforces_state_and_marks_local_dirty() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();
        local.temp_objects.push("tmp".to_owned());

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        let gtx = local.active_dtx.expect("active dtx");
        let target = coord
            .begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[])
            .unwrap();
        assert!(matches!(target, StreamingInsertTarget::Local));
        assert!(
            coord.dtx_manager().get(gtx).unwrap().local_dirty,
            "streaming INSERT into a temporary table must mark local_dirty"
        );
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert_eq!(local.committed, 1);
        assert_eq!(local.aborted, 0);

        // In a READ ONLY transaction, streaming INSERT into a temporary table must fail with
        // ReadOnly and transition the DTX to Aborted so subsequent inserts fail with
        // InvalidTransactionState.
        coord
            .execute_query(&mut local, "BEGIN READ ONLY", &[])
            .unwrap();
        let ro_err = match coord.begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[]) {
            Ok(_) => panic!("streaming INSERT into temp table must fail in READ ONLY DTX"),
            Err(err) => err,
        };
        assert_eq!(ro_err.error_code(), ErrorCode::ReadOnly);
        let aborted_err =
            match coord.begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[]) {
                Ok(_) => panic!("streaming INSERT into temp table must fail in Aborted DTX"),
                Err(err) => err,
            };
        assert_eq!(aborted_err.error_code(), ErrorCode::InvalidTransactionState);
        coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
    }

    #[test]
    fn distributed_tx_clean_local_commit_preserves_session_state() {
        let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
        let meta = MockDtxMetastore::new(false);
        let coord =
            three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        // 0PC clean commit must commit the clean local session tx (not abort it) so USE/SET survive.
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert_eq!(local.committed, 1);
        assert_eq!(local.aborted, 0);

        // 1PC remote-only commit must also commit the clean local session tx when remote succeeds.
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "INSERT INTO items VALUES (7)", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert_eq!(local.committed, 2);
        assert_eq!(local.aborted, 0);
    }

    #[test]
    fn merge_insert_settings_lets_request_override_session() {
        let session = vec![
            Setting {
                name: "async_insert".into(),
                value: coordinator_sql::Literal::True,
            },
            Setting {
                name: "wait_for_async_insert".into(),
                value: coordinator_sql::Literal::False,
            },
        ];
        let request = vec![
            Setting {
                name: "wait_for_async_insert".into(),
                value: coordinator_sql::Literal::True,
            },
            Setting {
                name: "async_insert_busy_timeout_ms".into(),
                value: coordinator_sql::Literal::number(75),
            },
        ];
        let merged = merge_insert_settings(session, &request);
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0].name, "async_insert");
        assert_eq!(merged[0].value, coordinator_sql::Literal::True);
        assert_eq!(merged[1].name, "wait_for_async_insert");
        assert_eq!(merged[1].value, coordinator_sql::Literal::True);
        assert_eq!(merged[2].name, "async_insert_busy_timeout_ms");
        assert_eq!(merged[2].value, coordinator_sql::Literal::number(75));
    }

    #[test]
    fn system_flush_async_insert_queue_broadcasts_and_tolerates_missing_table() {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            on_node_error: OnNodeError::Fail,
            health_interval_ms: 60_000,
            remote_shards: vec![
                RemoteShardConfig {
                    id: "node-2".into(),
                    primary: endpoint("node-2", 90),
                    replicas: Vec::new(),
                },
                RemoteShardConfig {
                    id: "node-3".into(),
                    primary: endpoint("node-3", 90),
                    replicas: Vec::new(),
                },
            ],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![
            (
                "node-2",
                MockNodeBehavior {
                    status: Ok(NodeStatusInfo {
                        free_bytes: 800,
                        total_bytes: 1000,
                        readonly: false,
                        node_id: "node-2".into(),
                        server_version: "0.1.26".into(),
                        ..NodeStatusInfo::default()
                    }),
                    query_rows: Ok(Vec::new()),
                },
            ),
            (
                "node-3",
                MockNodeBehavior {
                    status: Ok(NodeStatusInfo {
                        free_bytes: 800,
                        total_bytes: 1000,
                        readonly: false,
                        node_id: "node-3".into(),
                        server_version: "0.1.26".into(),
                        ..NodeStatusInfo::default()
                    }),
                    query_rows: Err(Error::new(
                        ErrorCode::UnknownTable,
                        "Unknown table default.events",
                    )),
                },
            ),
        ]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.26",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 500,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();

        let mut local = MockLocal { rows: Vec::new() };
        coord
            .execute_query(&mut local, "SYSTEM FLUSH ASYNC INSERT QUEUE events", &[])
            .unwrap();
        let calls = transport.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|(n, sql)| n == "node-2" && sql.contains("FLUSH ASYNC INSERT QUEUE"))
        );
        assert!(
            calls
                .iter()
                .any(|(n, sql)| n == "node-3" && sql.contains("FLUSH ASYNC INSERT QUEUE"))
        );
    }

    #[test]
    fn explain_analyze_distributed_level1_emits_tree_text_and_json_across_shards() {
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            placement: PlacementKind::MostFree,
            on_node_error: OnNodeError::Fail,
            health_interval_ms: 60_000,
            remote_shards: vec![
                RemoteShardConfig {
                    id: "node-2".into(),
                    primary: endpoint("node-2", 90),
                    replicas: Vec::new(),
                },
                RemoteShardConfig {
                    id: "node-3".into(),
                    primary: endpoint("node-3", 90),
                    replicas: Vec::new(),
                },
            ],
            ..ClusterConfig::default()
        };
        let transport = MockTransport::new(vec![
            (
                "node-2",
                MockNodeBehavior {
                    status: Ok(NodeStatusInfo {
                        free_bytes: 800,
                        total_bytes: 1000,
                        readonly: false,
                        node_id: "node-2".into(),
                        server_version: "0.1.26".into(),
                        ..NodeStatusInfo::default()
                    }),
                    query_rows: Ok(vec![vec![Value::UInt64(20)], vec![Value::UInt64(21)]]),
                },
            ),
            (
                "node-3",
                MockNodeBehavior {
                    status: Ok(NodeStatusInfo {
                        free_bytes: 800,
                        total_bytes: 1000,
                        readonly: false,
                        node_id: "node-3".into(),
                        server_version: "0.1.26".into(),
                        ..NodeStatusInfo::default()
                    }),
                    query_rows: Ok(vec![vec![Value::UInt64(30)]]),
                },
            ),
        ]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.26",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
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

        // TREE format (default)
        let tree_res = coord
            .execute_query(
                &mut local,
                "EXPLAIN ANALYZE SELECT id FROM items ORDER BY id",
                &[],
            )
            .unwrap();
        assert_eq!(tree_res.columns, vec!["explain"]);
        let tree_text: String = tree_res
            .rows
            .iter()
            .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(tree_text.contains("Distributed Execution (distributed_level1)"));
        assert!(tree_text.contains("Rows: 4"));
        assert!(tree_text.contains("└─ Stage #0 [wave 0, AllShards -> Gather]"));
        assert!(tree_text.contains("Shards: 3"));
        assert!(tree_text.contains("node-1:"));
        assert!(tree_text.contains("node-2:"));
        assert!(tree_text.contains("node-3:"));

        // TEXT format (no Unicode tree glyphs)
        let text_res = coord
            .execute_query(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT id FROM items ORDER BY id",
                &[],
            )
            .unwrap();
        let plain_text: String = text_res
            .rows
            .iter()
            .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!plain_text.contains('└'));
        assert!(!plain_text.contains('├'));
        assert!(plain_text.contains("Stage #0 [wave 0, AllShards -> Gather]"));

        // JSON format (must emit a single row with complete JSON)
        let json_res = coord
            .execute_query(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items ORDER BY id",
                &[],
            )
            .unwrap();
        assert_eq!(json_res.columns, vec!["explain"]);
        assert_eq!(json_res.rows.len(), 1);
        let json = String::from_utf8(json_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(json.contains("\"version\":1"));
        assert!(json.contains("\"mode\":\"distributed\""));
        assert!(json.contains("\"execution_mode\":\"distributed_level1\""));
        assert!(json.contains("\"output_rows\":4"));
        assert!(json.contains("\"shards\":3"));
        assert!(json.contains("\"shard_id\":\"node-1\""));
        assert!(json.contains("\"shard_id\":\"node-2\""));
        assert!(json.contains("\"shard_id\":\"node-3\""));
        assert!(json.contains("\"skew_warning\":"));

        // Streaming entrypoint produces the same single-row JSON payload
        let stream_res = collect_local_stream(
            coord
                .execute_query_stream(
                    &mut local,
                    "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items ORDER BY id",
                    &[],
                )
                .unwrap(),
        )
        .unwrap();
        assert_eq!(stream_res.rows.len(), 1);
        let stream_json =
            String::from_utf8(stream_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(stream_json.contains("\"mode\":\"distributed\""));
        assert!(stream_json.contains("\"output_rows\":4"));
    }

    #[test]
    fn explain_analyze_distributed_detects_shard_skew_warning() {
        struct SkewTransport;
        impl NodeTransport for SkewTransport {
            fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo {
                    free_bytes: 800,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: endpoint.id.clone(),
                    server_version: "0.1.26".into(),
                    ..NodeStatusInfo::default()
                })
            }
            fn query(
                &self,
                endpoint: &NodeEndpoint,
                _current_db: &str,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                if endpoint.id == "node-3" {
                    // Use a margin well above CI runner scheduling jitter (up to ~25ms on busy ARM64 hosts)
                    // so max_ms reliably exceeds 2x median_ms.
                    std::thread::sleep(Duration::from_millis(120));
                }
                Ok(QueryResult {
                    columns: vec!["id".into()],
                    types: vec![DataType::UInt64],
                    rows: vec![vec![Value::UInt64(1)]],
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

        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            health_interval_ms: 60_000,
            remote_shards: vec![
                RemoteShardConfig {
                    id: "node-2".into(),
                    primary: endpoint("node-2", 90),
                    replicas: Vec::new(),
                },
                RemoteShardConfig {
                    id: "node-3".into(),
                    primary: endpoint("node-3", 90),
                    replicas: Vec::new(),
                },
            ],
            ..ClusterConfig::default()
        };
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.26",
            Arc::new(SkewTransport),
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

        let json_res = coord
            .execute_query(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items",
                &[],
            )
            .unwrap();
        let json = String::from_utf8(json_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(
            json.contains("\"skew_warning\":true"),
            "expected skew_warning=true when node-3 sleeps 120ms: {json}"
        );

        let tree_res = coord
            .execute_query(&mut local, "EXPLAIN ANALYZE SELECT id FROM items", &[])
            .unwrap();
        let tree = tree_res
            .rows
            .iter()
            .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            tree.contains("[SKEW WARNING]"),
            "expected skew badge: {tree}"
        );
    }

    #[test]
    fn explain_analyze_distributed_dag_and_static_json_work_across_waves() {
        use crate::transport::{
            DagStageScatterRequest, DagStageStreamRequest, ShufflePrepareRequest, ShufflePushSink,
        };
        use coordinator_plan::{
            ClusterStats, DagPlanConfig, DagStage, DistributedDag, ExchangeRouting, OutputChannel,
            PlanNode, StageInput, StageOutput, StagePlacement,
        };

        struct MockPushSink {
            pushed: Arc<Mutex<u64>>,
        }
        impl ShufflePushSink for MockPushSink {
            fn push_block(&mut self, wire_bytes: &[u8]) -> Result<(), Error> {
                *self.pushed.lock().unwrap() += wire_bytes.len() as u64;
                Ok(())
            }
            fn finish(self: Box<Self>) -> Result<(), Error> {
                Ok(())
            }
        }

        struct MockDagTransport {
            pushed_bytes: Arc<Mutex<u64>>,
            hub: Mutex<Option<Arc<ExchangeHub>>>,
        }
        impl NodeTransport for MockDagTransport {
            fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo {
                    free_bytes: 800,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: endpoint.id.clone(),
                    server_version: "0.1.26".into(),
                    ..NodeStatusInfo::default()
                })
            }
            fn query(
                &self,
                _endpoint: &NodeEndpoint,
                _current_db: &str,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                Ok(QueryResult {
                    columns: vec!["id".into()],
                    types: vec![DataType::UInt64],
                    rows: Vec::new(),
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
            fn supports_shuffle(&self) -> bool {
                true
            }
            fn shuffle_prepare(
                &self,
                _endpoint: &NodeEndpoint,
                _req: &ShufflePrepareRequest,
            ) -> Result<(), Error> {
                Ok(())
            }
            fn dag_stage_scatter(
                &self,
                endpoint: &NodeEndpoint,
                req: &DagStageScatterRequest,
            ) -> Result<(), Error> {
                if let Some(hub) = self.hub.lock().unwrap().as_ref() {
                    let schema = Arc::new(coordinator_columns::BlockSchema::new(vec![
                        DataType::UInt64,
                    ]));
                    let block = coordinator_columns::Block::from_rows(
                        schema,
                        vec![vec![Value::UInt64(99)]],
                    )?;
                    let mut wire = Vec::new();
                    coordinator_columns::encode_block_wire(
                        &block,
                        coordinator_columns::WireCompression::Lz4,
                        &mut wire,
                    )?;
                    for out in &req.outputs {
                        hub.push_wire(req.exchange_id, out.input_idx, wire.clone())?;
                        hub.mark_eof(req.exchange_id, out.input_idx, &endpoint.id)?;
                    }
                }
                Ok(())
            }
            fn open_shuffle_push(
                &self,
                _endpoint: &NodeEndpoint,
                _exchange_id: u128,
                _input_idx: u16,
                _sender_id: &str,
            ) -> Result<Box<dyn ShufflePushSink>, Error> {
                Ok(Box::new(MockPushSink {
                    pushed: Arc::clone(&self.pushed_bytes),
                }))
            }
            fn dag_stage_stream(
                &self,
                endpoint: &NodeEndpoint,
                _req: &DagStageStreamRequest,
            ) -> Result<Box<dyn RemoteResultStream>, Error> {
                let val = if endpoint.id == "node-2" { 200 } else { 300 };
                Ok(Box::new(crate::transport::CollectedResultStream::new(
                    QueryResult {
                        columns: vec!["id".into()],
                        types: vec![DataType::UInt64],
                        rows: vec![vec![Value::UInt64(val)]],
                    },
                )))
            }
        }

        struct MockDagLocal;
        impl LocalExecutor for MockDagLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _name: &str) -> bool {
                false
            }
            fn query_local(
                &mut self,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                Ok(QueryResult {
                    columns: vec!["id".into()],
                    types: vec![DataType::UInt64],
                    rows: vec![vec![Value::UInt64(1)]],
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
            fn plan_distributed_dag(
                &mut self,
                _sql: &str,
                _settings: &[Setting],
                _params: &coordinator_types::QueryParams,
                _cluster_stats: &ClusterStats,
                _dag_config: DagPlanConfig,
            ) -> Result<DistributedDag, Error> {
                let stage0 = DagStage {
                    id: 0,
                    wave: 0,
                    placement: StagePlacement::AllShards,
                    root: PlanNode::SingleRow,
                    inputs: Vec::new(),
                    output: StageOutput::Distribute(vec![OutputChannel {
                        input_idx: 0,
                        target_placement: StagePlacement::AllShards,
                        routing: ExchangeRouting::HashPartition {
                            key_columns: vec![0],
                            key_collations: vec![coordinator_types::Collation::Binary],
                            null_policy: coordinator_columns::NullKeyPolicy::HashNull,
                            emit_columns: None,
                        },
                        schema: vec![DataType::UInt64],
                    }]),
                    output_types: vec![DataType::UInt64],
                    output_columns: vec!["id".into()],
                };
                let stage1 = DagStage {
                    id: 1,
                    wave: 1,
                    placement: StagePlacement::AllShards,
                    root: PlanNode::ExchangeScan {
                        input_idx: 0,
                        types: vec![DataType::UInt64],
                    },
                    inputs: vec![StageInput {
                        input_idx: 0,
                        upstream_stage: 0,
                        upstream_placement: StagePlacement::AllShards,
                        types: vec![DataType::UInt64],
                    }],
                    output: StageOutput::Gather {
                        order_by: Vec::new(),
                        limit: None,
                        offset: 0,
                        with_ties: false,
                        visible_columns: 1,
                    },
                    output_types: vec![DataType::UInt64],
                    output_columns: vec!["id".into()],
                };
                Ok(DistributedDag {
                    stages: vec![stage0, stage1],
                    root_stage: 1,
                    total_waves: 2,
                    result_columns: vec!["id".into()],
                    result_types: vec![DataType::UInt64],
                    ctes: Vec::new(),
                    subqueries: Vec::new(),
                    generated: Vec::new(),
                    plan_fingerprint: 0xfeed_face_cafe_beef,
                })
            }
            fn execute_dag_stage_stream<'a>(
                &'a mut self,
                _sql: &str,
                _settings: &[Setting],
                _params: &coordinator_types::QueryParams,
                _cluster_stats: &ClusterStats,
                _dag_config: DagPlanConfig,
                stage_id: u16,
                _expected_fingerprint: u64,
                _exchange_source: Option<Arc<dyn coordinator_storage::ExchangeSource>>,
            ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
                let rows = if stage_id == 0 {
                    vec![vec![Value::UInt64(10)], vec![Value::UInt64(11)]]
                } else {
                    vec![vec![Value::UInt64(100)]]
                };
                Ok(Box::new(crate::transport::CollectedResultStream::new(
                    QueryResult {
                        columns: vec!["id".into()],
                        types: vec![DataType::UInt64],
                        rows,
                    },
                )))
            }
        }

        let transport = Arc::new(MockDagTransport {
            pushed_bytes: Arc::new(Mutex::new(0)),
            hub: Mutex::new(None),
        });
        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
            health_interval_ms: 60_000,
            remote_shards: vec![
                RemoteShardConfig {
                    id: "node-2".into(),
                    primary: endpoint("node-2", 90),
                    replicas: Vec::new(),
                },
                RemoteShardConfig {
                    id: "node-3".into(),
                    primary: endpoint("node-3", 90),
                    replicas: Vec::new(),
                },
            ],
            ..ClusterConfig::default()
        };
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.26",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );
        *transport.hub.lock().unwrap() = Some(Arc::clone(coord.exchange_hub()));
        coord.probe_all_nodes();

        let mut local = MockDagLocal;

        // Static EXPLAIN (FORMAT JSON) on distributed table
        let static_json_qr = coord
            .execute_query(
                &mut local,
                "EXPLAIN (FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id",
                &[],
            )
            .unwrap();
        assert_eq!(static_json_qr.rows.len(), 1);
        let static_json =
            String::from_utf8(static_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(static_json.contains("\"version\":1"));
        assert!(static_json.contains("\"mode\":\"explain_distributed\""));
        assert!(static_json.contains("\"plan_fingerprint\":\"feedfacecafebeef\""));
        assert!(static_json.contains("\"routing\":\"HashPartition\""));
        assert!(static_json.contains("\"routing\":\"Gather\""));

        // Multi-stage DAG EXPLAIN (ANALYZE, FORMAT JSON)
        let dag_json_qr = coord
            .execute_query(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id",
                &[],
            )
            .unwrap();
        assert_eq!(dag_json_qr.rows.len(), 1);
        let dag_json =
            String::from_utf8(dag_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(dag_json.contains("\"version\":1"));
        assert!(dag_json.contains("\"mode\":\"distributed\""));
        assert!(dag_json.contains("\"execution_mode\":\"distributed_dag\""));
        assert!(dag_json.contains("\"plan_fingerprint\":\"feedfacecafebeef\""));
        assert!(dag_json.contains("\"output_rows\":3"));
        assert!(dag_json.contains("\"routing\":\"HashPartition\""));
        assert!(dag_json.contains("\"routing\":\"Gather\""));
        assert!(dag_json.contains("\"shards\":3"));

        // Level-2 coordinator fallback via SETTINGS
        let coord_json_qr = coord
            .execute_query(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id SETTINGS distributed_execution_mode = 'coordinator'",
                &[],
            )
            .unwrap();
        assert_eq!(coord_json_qr.rows.len(), 1);
        let coord_json =
            String::from_utf8(coord_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(coord_json.contains("\"mode\":\"distributed\""));
        assert!(coord_json.contains("\"execution_mode\":\"distributed_coordinator\""));
        assert!(coord_json.contains("\"placement\":\"CoordinatorOnly\""));
    }

    #[test]
    fn explain_analyze_on_local_system_and_temp_tables_stays_local_only() {
        struct RecordingLocal {
            local_calls: Vec<String>,
        }
        impl LocalExecutor for RecordingLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, name: &str) -> bool {
                name.eq_ignore_ascii_case("tmp_events")
            }
            fn query_local(
                &mut self,
                sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                self.local_calls.push(sql.to_owned());
                Ok(QueryResult {
                    columns: vec!["explain".into()],
                    types: vec![DataType::String],
                    rows: vec![vec![Value::string("{\"version\":1,\"mode\":\"local\"}")]],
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

        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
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
                    server_version: "0.1.26".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.26",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );
        coord.probe_all_nodes();

        let mut local = RecordingLocal {
            local_calls: Vec::new(),
        };
        for sql in [
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM system.tables",
            "EXPLAIN ANALYZE SELECT * FROM tmp_events",
        ] {
            let res = coord.execute_query(&mut local, sql, &[]).unwrap();
            let row = String::from_utf8(res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
            assert!(row.contains("\"mode\":\"local\""), "{sql} => {row}");
        }
        assert_eq!(local.local_calls.len(), 3);
        assert!(
            transport.calls.lock().unwrap().is_empty(),
            "local/system/temp EXPLAIN ANALYZE must never contact remote shards"
        );
    }

    #[test]
    fn rbac_cluster_routing_metastore_prehash_and_local_show_set_role() {
        use coordinator_catalog::access::{AccessMutation, GrantTarget, hash_password};
        use coordinator_sql::{GrantPrivilegeSpec, GrantStmt, PasswordSpec, Statement};
        use coordinator_types::{GrantObjectKind, Privilege};

        struct MockRbacMetastore {
            proposed: Mutex<Vec<AccessMutation>>,
            next_version: std::sync::atomic::AtomicU64,
        }
        impl MetastoreBridge for MockRbacMetastore {
            fn propose_and_apply_ddl(&self, _current_db: &str, _sql: &str) -> Result<(), Error> {
                Ok(())
            }
            fn propose_and_apply_access(&self, mutation: AccessMutation) -> Result<u64, Error> {
                self.proposed.lock().unwrap().push(mutation);
                Ok(self.next_version.fetch_add(1, Ordering::Relaxed) + 1)
            }
            fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
                Ok(())
            }
            fn node_metastore_info(&self, _node_id: &str) -> (String, u64) {
                ("leader".to_owned(), 1)
            }
        }

        struct MockRbacLocal {
            local_calls: Vec<String>,
            prepared_count: std::sync::atomic::AtomicUsize,
        }
        impl LocalExecutor for MockRbacLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _name: &str) -> bool {
                false
            }
            fn prepare_access_mutation(&self, stmt: &Statement) -> Result<AccessMutation, Error> {
                self.prepared_count.fetch_add(1, Ordering::Relaxed);
                match stmt {
                    Statement::CreateUser(c) => {
                        let password_hash = match &c.password {
                            Some(PasswordSpec::Plaintext(pw)) => Some(hash_password(pw)?),
                            Some(PasswordSpec::Hash(h)) => Some(h.clone()),
                            None => None,
                        };
                        Ok(AccessMutation::CreateUser {
                            name: c.name.clone(),
                            if_not_exists: c.if_not_exists,
                            password_hash,
                            is_admin: c.is_admin,
                            is_enabled: c.is_enabled,
                            valid_until_ms: None,
                        })
                    }
                    Statement::Grant(g) => match g.as_ref() {
                        GrantStmt::Privileges {
                            privileges,
                            target,
                            grantees,
                            with_grant_option,
                        } => {
                            let privs = match privileges {
                                GrantPrivilegeSpec::All => vec![Privilege::Select],
                                GrantPrivilegeSpec::List(list) => list.clone(),
                            };
                            Ok(AccessMutation::GrantPrivileges {
                                privileges: privs,
                                target: GrantTarget {
                                    object_kind: target.object_kind,
                                    database: target.database.clone(),
                                    object: target.object.clone(),
                                },
                                grantees: grantees.clone(),
                                with_grant_option: *with_grant_option,
                            })
                        }
                        GrantStmt::Roles {
                            roles,
                            grantees,
                            with_admin_option,
                        } => Ok(AccessMutation::GrantRoles {
                            roles: roles.clone(),
                            grantees: grantees.clone(),
                            with_admin_option: *with_admin_option,
                        }),
                    },
                    _ => Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "unexpected statement in MockRbacLocal",
                    )),
                }
            }
            fn query_local(
                &mut self,
                sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                self.local_calls.push(sql.to_owned());
                Ok(QueryResult {
                    columns: vec!["grant".into()],
                    types: vec![DataType::String],
                    rows: Vec::new(),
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

        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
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
                    server_version: "0.1.38".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.38",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );
        let metastore = Arc::new(MockRbacMetastore {
            proposed: Mutex::new(Vec::new()),
            next_version: std::sync::atomic::AtomicU64::new(0),
        });
        coord.set_metastore_bridge(Some(Arc::clone(&metastore) as Arc<dyn MetastoreBridge>));
        coord.probe_all_nodes();

        let mut local = MockRbacLocal {
            local_calls: Vec::new(),
            prepared_count: std::sync::atomic::AtomicUsize::new(0),
        };

        // 1. With metastore attached: CREATE USER and GRANT route through prepare + metastore
        //    with pre-hashed Argon2id credentials (never plaintext).
        coord
            .execute_query(
                &mut local,
                "CREATE USER alice WITH PASSWORD 'cluster-plaintext-secret' ADMIN",
                &[],
            )
            .unwrap();
        coord
            .execute_query(&mut local, "GRANT SELECT ON default.events TO alice", &[])
            .unwrap();

        assert_eq!(local.prepared_count.load(Ordering::Relaxed), 2);
        let proposed = metastore.proposed.lock().unwrap();
        assert_eq!(proposed.len(), 2);
        match &proposed[0] {
            AccessMutation::CreateUser {
                name,
                password_hash: Some(hash),
                is_admin: true,
                ..
            } => {
                assert_eq!(name, "alice");
                assert!(hash.starts_with("$argon2id$"), "{hash}");
                assert!(!hash.contains("cluster-plaintext-secret"));
            }
            other => panic!("unexpected mutation[0]: {other:?}"),
        }
        assert!(matches!(
            &proposed[1],
            AccessMutation::GrantPrivileges {
                privileges,
                target,
                grantees,
                ..
            } if privileges == &[Privilege::Select]
                && target.object_kind == GrantObjectKind::Table
                && target.database.as_deref() == Some("default")
                && target.object.as_deref() == Some("events")
                && grantees == &["alice"]
        ));
        drop(proposed);
        assert!(
            transport.calls.lock().unwrap().is_empty(),
            "metastore-backed RBAC DDL must not directly broadcast over NodeTransport"
        );

        // 2. SHOW GRANTS and SET ROLE stay strictly LocalOnly.
        coord
            .execute_query(&mut local, "SHOW GRANTS FOR alice", &[])
            .unwrap();
        coord
            .execute_query(&mut local, "SET ROLE analyst", &[])
            .unwrap();
        assert_eq!(
            local.local_calls,
            vec!["SHOW GRANTS FOR alice", "SET ROLE analyst"]
        );
        assert!(transport.calls.lock().unwrap().is_empty());

        // 3. Without metastore (broadcast fallback): CREATE USER broadcasts pre-hashed
        //    `WITH PASSWORD HASH '$argon2id$...'` SQL to remote shards and NEVER plaintext.
        coord.set_metastore_bridge(None);
        coord
            .execute_query(
                &mut local,
                "CREATE USER bob WITH PASSWORD 'broadcast-plaintext-secret'",
                &[],
            )
            .unwrap();
        let remote_calls = transport.calls.lock().unwrap();
        assert_eq!(remote_calls.len(), 1);
        let (_, sent_sql) = &remote_calls[0];
        assert!(
            sent_sql.contains("WITH PASSWORD HASH '$argon2id$"),
            "expected pre-hashed SQL broadcast, got: {sent_sql}"
        );
        assert!(
            !sent_sql.contains("broadcast-plaintext-secret"),
            "plaintext password leaked into remote shard broadcast: {sent_sql}"
        );
    }

    #[test]
    fn dtx_marks_local_dirty_for_streamed_local_writes_and_procedural_statements() {
        let transport = MockDtxTransport::new();
        let meta = MockDtxMetastore::new(false);
        let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
        let mut local = MockDtxLocal::new();

        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        let stream = coord
            .execute_query_stream(&mut local, "CREATE TEMPORARY TABLE tmp (id Int64)", &[])
            .unwrap();
        let _ = collect_local_stream(stream).unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert_eq!(
            local.aborted, 0,
            "local write via execute_query_stream must not be aborted on COMMIT"
        );
        assert!(
            local.local_sql.iter().any(|sql| sql == "COMMIT"),
            "expected local COMMIT after streamed local write, got: {:?}",
            local.local_sql
        );

        // Non-streamed local temporary DDL inside a DTX also marks local state dirty.
        let mut local = MockDtxLocal::new();
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        coord
            .execute_query(&mut local, "CREATE TEMPORARY TABLE tmp2 (id Int64)", &[])
            .unwrap();
        coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
        assert_eq!(
            local.aborted, 0,
            "local write via execute_query must not be aborted on COMMIT"
        );
        assert!(
            local.local_sql.iter().any(|s| s == "COMMIT"),
            "expected local COMMIT after local temporary DDL, got: {:?}",
            local.local_sql
        );

        // Procedural statements are classified as potential local writers and are explicitly
        // rejected in multi-shard cluster mode.
        for (sql, use_stream) in [
            ("CALL mutating_proc()", false),
            ("DO $$ BEGIN SELECT 1; END $$", true),
        ] {
            let parsed = coordinator_sql::parse(sql).unwrap();
            assert!(
                statement_may_write_local_dtx_state(&parsed.statements[0]),
                "`{sql}` must be classified as a potential local DTX writer"
            );
            let mut local = MockDtxLocal::new();
            coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
            let err = if use_stream {
                match coord.execute_query_stream(&mut local, sql, &[]) {
                    Ok(_) => panic!("expected UnsupportedFeature for `{sql}`"),
                    Err(e) => e,
                }
            } else {
                coord.execute_query(&mut local, sql, &[]).unwrap_err()
            };
            assert_eq!(
                err.error_code(),
                ErrorCode::UnsupportedFeature,
                "`{sql}` must be rejected in multi-shard cluster mode"
            );
        }

        let mut local = MockDtxLocal::new();
        let res = coord
            .execute_query_with_params(
                &mut local,
                "SELECT id FROM items",
                &coordinator_types::QueryParams::empty(),
                &[],
            )
            .unwrap();
        assert_eq!(res.columns, vec!["id"]);
    }

    #[test]
    fn is_distributed_stream_query_returns_false_inside_active_dtx() {
        struct MockDtxStreamLocal {
            active_gtx: Option<u128>,
        }

        impl LocalExecutor for MockDtxStreamLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, name: &str) -> bool {
                name.eq_ignore_ascii_case("tmp_ids")
            }
            fn active_dtx_id(&self) -> Option<u128> {
                self.active_gtx
            }
            fn query_local(
                &mut self,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                Ok(QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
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

        let cfg = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "node-1".into(),
                ..SelfNodeConfig::default()
            },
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
                    server_version: "0.1.44".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        )]);
        let coord = NodeCoordinator::start(
            cfg,
            "0.1.44",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(MockDisk(DiskSpace {
                free: 800,
                total: 1000,
            })),
            noop_log(),
        );

        let sql = "SELECT a.id FROM events a JOIN tmp_ids b ON a.id = b.id";
        let outside_tx = MockDtxStreamLocal { active_gtx: None };
        assert!(
            coord.is_distributed_stream_query(&outside_tx, sql, &[]),
            "Level-2 join with temp table should use distributed stream outside a transaction"
        );

        let inside_tx = MockDtxStreamLocal {
            active_gtx: Some(42),
        };
        assert!(
            !coord.is_distributed_stream_query(&inside_tx, sql, &[]),
            "active distributed transactions must never bypass NodeCoordinator via non-tx provider"
        );
    }
}
