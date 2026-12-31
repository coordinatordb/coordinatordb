/*!
 * Multi-node [`NodeCoordinator`]: background health monitoring, shard-aware `INSERT`
 * placement, lazy schema sync, parallel `DDL`/`DML` broadcast, `SELECT` scatter/merge
 * with automatic replica read fallback, distributed transactions, `EXPLAIN ANALYZE`,
 * and live [`coordinator_system::NodeSource`] snapshots for `system.nodes`.
 *
 * Domain responsibilities live in cohesive submodules under `coordinator/`; this root
 * module owns the core [`NodeCoordinator`] struct, [`MetastoreBridge`] trait, lifecycle
 * management, and public re-exports.
 */

use crate::dtx::DistributedTxManager;
use crate::exchange::ExchangeHub;
use crate::placement::{PlacementPolicy, build_policy};
use crate::topology::{ClusterConfig, RemoteMember, Topology};
use crate::transport::{
    DistributedTxDecisionKind, LocalDiskProbe, NodeTransport, RemoteInsertStream,
};
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

mod ddl;
mod dml;
mod dtx;
mod explain;
mod health;
mod query;
mod select;

#[cfg(test)]
mod dtx_tests;
#[cfg(test)]
mod explain_tests;
#[cfg(test)]
mod tests;

pub use ddl::make_create_table_if_not_exists;
pub(crate) use health::{offline_error, ordered_shard_candidates};

/** Minimum estimated byte deduction per INSERT so equal-free shards balance naturally. */
pub(super) const MIN_INSERT_BYTES_ESTIMATE: u64 = 4096;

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
    dag_mixed_version_fallbacks: AtomicU64,
    stop: Arc<(Mutex<bool>, Condvar)>,
    poller: Mutex<Option<JoinHandle<()>>>,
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
            dag_mixed_version_fallbacks: AtomicU64::new(0),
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

    /** Mark the local node as draining so placement skips it and `system.nodes` reflects it. */
    pub fn set_local_draining(&self, draining: bool) {
        self.topology.set_local_draining(draining);
    }

    /** Record the local node's native protocol and cluster-compatibility version range. */
    pub fn set_local_version_info(
        &self,
        protocol_version: u32,
        min_cluster_version: String,
        max_cluster_version: String,
    ) {
        self.topology.set_local_version_info(
            protocol_version,
            min_cluster_version,
            max_cluster_version,
        );
    }

    /** Whether live probed cluster members currently report mixed binary or cluster versions. */
    pub fn has_mixed_versions(&self) -> bool {
        self.topology.has_mixed_versions()
    }

    /** Total count of multi-stage DAG queries routed to Level-2 fallback due to mixed versions. */
    pub fn dag_mixed_version_fallbacks(&self) -> u64 {
        self.dag_mixed_version_fallbacks.load(Ordering::Relaxed)
    }

    pub(crate) fn record_dag_mixed_version_fallback(&self) {
        self.dag_mixed_version_fallbacks
            .fetch_add(1, Ordering::Relaxed);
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

    pub(crate) fn log_cluster(&self, level: ClusterLogLevel, msg: &str) {
        self.log(level, msg);
    }

    pub(super) fn log(&self, level: ClusterLogLevel, msg: &str) {
        (self.log_hook)(level, msg);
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

pub(super) fn empty_query_result() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        types: Vec::new(),
        rows: Vec::new(),
    }
}
