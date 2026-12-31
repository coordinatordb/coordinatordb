/*!
 * High-level [`MetastoreService`] wrapping `openraft 0.10` with:
 * - Deterministic cluster bootstrap (first `max_voters` nodes as voters, remaining as learners);
 * - Transparent leader forwarding for all writes (`propose_ddl`, `add_node`, `remove_node`,
 *   `failover_shard`);
 * - Leader-driven automatic shard failover via [`ShardFailoverController`];
 * - Live state subscriptions (`watch::Receiver<Arc<MetastoreState>>`) and metrics for
 *   `system.metastore`.
 */

use crate::failover::ShardFailoverController;
use crate::state_machine::MetastoreStateMachine;
use crate::storage::FileLogStore;
use crate::transport::{MetastoreRpcTransport, OpenRaftNetworkFactory};
use crate::types::{
    DdlObjectKind, DdlOp, FailoverReason, MetaCommand, MetaNode, MetaNodeRecord, MetaShard,
    MetaTypeConfig, MetastoreConfig, MetastoreLifecycle, MetastoreMetricsSnapshot,
    MetastoreRpcRequest, MetastoreRpcResponse, MetastoreState, NodeHeartbeat, RaftNodeId,
    derive_raft_node_id,
};
use coordinator_types::{Error, ErrorCode, Result};
use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, InitializeError, RaftError};
use openraft::storage::Snapshot;
use openraft::{ChangeMembers, Config, Membership, Raft, ServerState, SnapshotPolicy};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Notify, watch};

/** Initial cluster topology seed passed to [`MetastoreService::start`] on first boot. */
#[derive(Debug, Clone)]
pub struct MetastoreBootstrapSeed {
    pub self_node_id: String,
    pub self_address: String,
    pub shards: Vec<MetaShard>,
    pub nodes: Vec<MetaNodeRecord>,
}

/** Handle to one running embedded Raft metastore node. */
pub struct MetastoreService {
    node_id: String,
    raft_id: RaftNodeId,
    config: MetastoreConfig,
    raft: Raft<MetaTypeConfig, MetastoreStateMachine>,
    state_machine: MetastoreStateMachine,
    transport: Arc<dyn MetastoreRpcTransport>,
    seed: MetastoreBootstrapSeed,
    failover: Arc<Mutex<ShardFailoverController>>,
    started_at: Instant,
    request_nonce: u64,
    request_seq: AtomicU64,
    applied_catalog_version: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
}

impl MetastoreService {
    /**
     * Start an embedded Raft metastore node in `<data_dir>/metastore`.
     *
     * Must be called inside a Tokio runtime context (e.g., `ServerRuntime::handle()`).
     *
     * # Errors
     *
     * Returns `IO_ERROR` or `CONFIGURATION_ERROR` if WAL/snapshot storage or OpenRaft
     * fails to initialize.
     */
    pub async fn start(
        data_dir: &Path,
        config: MetastoreConfig,
        seed: MetastoreBootstrapSeed,
        transport: Arc<dyn MetastoreRpcTransport>,
    ) -> Result<Arc<Self>> {
        let meta_dir = data_dir.join("metastore");
        let log_store = FileLogStore::open(&meta_dir).map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed to open metastore WAL in {}: {e}",
                    meta_dir.display()
                ),
            )
        })?;
        let (state_machine, _state_rx) = MetastoreStateMachine::open(&meta_dir).map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed to open metastore state machine in {}: {e}",
                    meta_dir.display()
                ),
            )
        })?;

        let raft_id = derive_raft_node_id(&seed.self_node_id);
        let max_voters = normalize_max_voters(config.max_voters);
        let mut effective_config = config.clone();
        effective_config.max_voters = max_voters;
        let election_min = effective_config.election_timeout_min_ms.max(50);
        let election_max = effective_config
            .election_timeout_max_ms
            .max(election_min.saturating_add(50));
        let heartbeat = effective_config
            .heartbeat_interval_ms
            .clamp(20, election_min / 2);
        effective_config.election_timeout_min_ms = election_min;
        effective_config.election_timeout_max_ms = election_max;
        effective_config.heartbeat_interval_ms = heartbeat;

        let openraft_cfg = Config {
            cluster_name: "coordinatordb-metastore".to_owned(),
            election_timeout_min: election_min,
            election_timeout_max: election_max,
            heartbeat_interval: heartbeat,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(
                effective_config.snapshot_threshold_logs.max(10),
            ),
            max_in_snapshot_log_to_keep: 256,
            enable_pre_vote: Some(true),
            ..Config::default()
        }
        .validate()
        .map_err(|e| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("invalid metastore Raft configuration: {e}"),
            )
        })?;

        let network = OpenRaftNetworkFactory::new(Arc::clone(&transport));
        let raft = Raft::new(
            raft_id,
            Arc::new(openraft_cfg),
            network,
            log_store,
            state_machine.clone(),
        )
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                format!("failed to initialize openraft instance: {e}"),
            )
        })?;

        let started_at = Instant::now();
        let failover = Arc::new(Mutex::new(ShardFailoverController::new(
            effective_config.failover_timeout_ms,
            effective_config.heartbeat_interval_ms,
            0,
        )));
        let request_nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
            ^ raft_id;

        let service = Arc::new(Self {
            node_id: seed.self_node_id.clone(),
            raft_id,
            config: effective_config,
            raft,
            state_machine,
            transport,
            seed,
            failover,
            started_at,
            request_nonce,
            request_seq: AtomicU64::new(1),
            applied_catalog_version: Arc::new(AtomicU64::new(0)),
            shutdown: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
        });

        // Deterministic cluster bootstrap: the lexicographically smallest voter in the seed
        // calls `raft.initialize(...)` once if storage has not yet been initialized.
        service.maybe_bootstrap_cluster().await?;

        // Spawn leader maintenance task with a Weak reference so dropping the service does not leak.
        let bg = Arc::downgrade(&service);
        tokio::spawn(async move {
            run_leader_maintenance_loop(bg).await;
        });

        Ok(service)
    }

    /** String node identifier of the local server. */
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /** Numeric Raft node identifier of the local server. */
    pub fn raft_id(&self) -> RaftNodeId {
        self.raft_id
    }

    /** Active metastore configuration. */
    pub fn config(&self) -> &MetastoreConfig {
        &self.config
    }

    /** Latest committed [`MetastoreState`] snapshot. */
    pub fn state(&self) -> Arc<MetastoreState> {
        self.state_machine.current_state()
    }

    /** Subscribe to live committed [`MetastoreState`] updates. */
    pub fn subscribe_state(&self) -> watch::Receiver<Arc<MetastoreState>> {
        self.state_machine.subscribe()
    }

    /** Record the local catalog version applied by `CatalogApplier` (exposed in `system.metastore`). */
    pub fn set_applied_catalog_version(&self, version: u64) {
        self.applied_catalog_version
            .fetch_max(version, Ordering::AcqRel);
    }

    fn monotonic_now_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    fn next_request_id(&self) -> u128 {
        let seq = self.request_seq.fetch_add(1, Ordering::Relaxed);
        (u128::from(self.request_nonce) << 64) | u128::from(seq)
    }

    /** Read the local catalog version applied by `CatalogApplier`. */
    pub fn applied_catalog_version(&self) -> u64 {
        self.applied_catalog_version.load(Ordering::Acquire)
    }

    /** Current Raft leader's numeric ID if known. */
    pub async fn current_leader(&self) -> Option<RaftNodeId> {
        self.raft.current_leader().await
    }

    /** Wait until a Raft leader is elected or `timeout` elapses. */
    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<RaftNodeId> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut rx = self.raft.metrics();
        loop {
            if let Some(leader) = rx.borrow_watched().current_leader {
                return Ok(leader);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(Error::new(
                    ErrorCode::NoMetastoreQuorum,
                    "timed out waiting for Raft metastore leader election",
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            let wait =
                tokio::time::timeout(remaining.min(Duration::from_millis(100)), rx.changed()).await;
            if let Ok(Err(_)) = wait {
                return Err(Error::new(
                    ErrorCode::NoMetastoreQuorum,
                    "metastore metrics channel closed before leader election",
                ));
            }
        }
    }

    /**
     * Wait until this node's Raft state machine reaches at least `target_version`.
     *
     * # Errors
     *
     * Returns `TIMEOUT_EXCEEDED` if `target_version` is not observed before `timeout`.
     */
    pub async fn wait_catalog_version(&self, target_version: u64, timeout: Duration) -> Result<()> {
        let mut rx = self.subscribe_state();
        if rx.borrow().catalog_version >= target_version {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!(
                        "timed out waiting for metastore catalog_version {target_version} (current={})",
                        rx.borrow().catalog_version
                    ),
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if rx.borrow().catalog_version >= target_version {
                        return Ok(());
                    }
                }
                Ok(Err(_)) => {
                    return Err(Error::new(
                        ErrorCode::NoMetastoreQuorum,
                        "metastore state channel closed",
                    ));
                }
                Err(_) => {
                    return Err(Error::new(
                        ErrorCode::TimeoutExceeded,
                        format!("timed out waiting for metastore catalog_version {target_version}"),
                    ));
                }
            }
        }
    }

    /**
     * Wait until this node's Raft state machine reaches at least `target_version` for SQL RBAC.
     *
     * # Errors
     *
     * Returns `TIMEOUT_EXCEEDED` if `target_version` is not observed before `timeout`.
     */
    pub async fn wait_access_version(&self, target_version: u64, timeout: Duration) -> Result<()> {
        let mut rx = self.subscribe_state();
        if rx.borrow().access_version >= target_version {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!(
                        "timed out waiting for metastore access_version {target_version} (current={})",
                        rx.borrow().access_version
                    ),
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if rx.borrow().access_version >= target_version {
                        return Ok(());
                    }
                }
                Ok(Err(_)) => {
                    return Err(Error::new(
                        ErrorCode::NoMetastoreQuorum,
                        "metastore state channel closed",
                    ));
                }
                Err(_) => {
                    return Err(Error::new(
                        ErrorCode::TimeoutExceeded,
                        format!("timed out waiting for metastore access_version {target_version}"),
                    ));
                }
            }
        }
    }

    /**
     * Propose a pre-hashed linearizable SQL RBAC mutation through Raft consensus.
     *
     * Transparently forwards the write to the current Raft leader when called on a follower
     * or learner.
     *
     * # Returns
     *
     * The resulting monotonic `access_version` once committed by a quorum.
     *
     * # Errors
     *
     * Returns `NO_METASTORE_QUORUM` if no leader can be reached within the RPC timeout, or
     * the exact RBAC validation error (`1136..=1142`) if the state machine rejects it.
     */
    pub async fn propose_access_change(
        &self,
        mutation: coordinator_catalog::access::AccessMutation,
        now_ms: i64,
    ) -> Result<u64> {
        let cmd = MetaCommand::ApplyAccessChange { mutation, now_ms };
        let resp = self.write_command_response(cmd).await?;
        resp.into_access_version()
    }

    /**
     * Propose a linearizable cluster-wide DDL command through Raft consensus.
     *
     * Transparently forwards the write to the current Raft leader when called on a follower
     * or learner.
     *
     * # Returns
     *
     * The assigned monotonic `catalog_version` once committed by a quorum.
     *
     * # Errors
     *
     * Returns `NO_METASTORE_QUORUM` if no leader can be reached within the RPC timeout.
     */
    #[allow(clippy::too_many_arguments)]
    pub async fn propose_ddl(
        &self,
        db: String,
        canonical_sql: String,
        object_kind: DdlObjectKind,
        object_name: String,
        op: DdlOp,
        snapshot_create_sql: Option<String>,
        rename_to: Option<(String, String)>,
    ) -> Result<u64> {
        let session_db = db.clone();
        self.propose_ddl_in_session(
            db,
            session_db,
            canonical_sql,
            object_kind,
            object_name,
            op,
            snapshot_create_sql,
            rename_to,
        )
        .await
    }

    /**
     * Propose a canonical DDL statement through Raft consensus, preserving the proposer's
     * active `session_db` separately from the owning object database `db`.
     */
    #[allow(clippy::too_many_arguments)]
    pub async fn propose_ddl_in_session(
        &self,
        db: String,
        session_db: String,
        canonical_sql: String,
        object_kind: DdlObjectKind,
        object_name: String,
        op: DdlOp,
        snapshot_create_sql: Option<String>,
        rename_to: Option<(String, String)>,
    ) -> Result<u64> {
        let cmd = MetaCommand::ApplyDdl {
            db,
            session_db,
            canonical_sql,
            object_kind,
            object_name,
            op,
            snapshot_create_sql,
            rename_to,
        };
        let (catalog_version, _, _) = self.write_command(cmd).await?;
        Ok(catalog_version)
    }

    /**
     * Record the authoritative 2PC outcome (`Committed` or `Aborted`) for distributed
     * transaction `gtx_id` through Raft consensus.
     *
     * # Errors
     *
     * * `NO_METASTORE_QUORUM` if no Raft leader/quorum can commit within the RPC timeout.
     * * `TRANSACTION_CONFLICT` if a contradictory decision was already finalized for `gtx_id`.
     */
    pub async fn record_dtx_decision(
        &self,
        gtx_id: u128,
        decision: crate::types::DistributedTxDecision,
        coordinator_node_id: String,
        participant_shards: Vec<String>,
        decided_at_ms: u64,
    ) -> Result<()> {
        let cmd = MetaCommand::RecordDistributedTxDecision {
            gtx_id,
            decision,
            coordinator_node_id,
            participant_shards,
            decided_at_ms,
        };
        let _ = self.write_command(cmd).await?;
        Ok(())
    }

    /** Garbage-collect a settled 2PC decision record from Raft metastore state. */
    pub async fn prune_dtx_decision(&self, gtx_id: u128) -> Result<()> {
        let _ = self
            .write_command(MetaCommand::PruneDistributedTxDecision { gtx_id })
            .await?;
        Ok(())
    }

    /** Look up the committed 2PC decision for `gtx_id` from the local replicated metastore state. */
    pub fn lookup_dtx_decision(&self, gtx_id: u128) -> Option<crate::types::DistributedTxDecision> {
        self.state().dtx_decisions.get(&gtx_id).map(|r| r.decision)
    }

    /**
     * Linearizably resolve the authoritative 2PC outcome for an in-doubt `gtx_id` by
     * proposing a monotonic `Aborted` decision through Raft:
     * - If Raft already recorded `Committed`, the state machine rejects `Aborted` with
     *   `TransactionConflict` and this method returns `Some(Committed)`.
     * - If Raft had no prior decision (or already recorded `Aborted`), Raft durably
     *   finalizes `Aborted` so no delayed coordinator can later commit it, and this
     *   method returns `Some(Aborted)`.
     * - If Raft quorum is currently unreachable (e.g., simultaneous cluster reboot),
     *   returns `None` so the caller can retry without risking split-brain.
     */
    pub async fn resolve_dtx_decision_or_abort(
        &self,
        gtx_id: u128,
        decided_at_ms: u64,
    ) -> Option<crate::types::DistributedTxDecision> {
        if let Some(existing) = self.lookup_dtx_decision(gtx_id) {
            return Some(existing);
        }
        match self
            .record_dtx_decision(
                gtx_id,
                crate::types::DistributedTxDecision::Aborted,
                self.node_id.clone(),
                vec![self.node_id.clone()],
                decided_at_ms,
            )
            .await
        {
            Ok(()) => Some(crate::types::DistributedTxDecision::Aborted),
            Err(err) if err.error_code() == ErrorCode::TransactionConflict => {
                Some(crate::types::DistributedTxDecision::Committed)
            }
            Err(_) => self.lookup_dtx_decision(gtx_id),
        }
    }

    /**
     * Dynamically register a new node in the metastore and add it to OpenRaft membership
     * (as a Voter when below `max_voters`, otherwise as a Learner).
     */
    pub async fn add_node(&self, mut node: MetaNodeRecord) -> Result<u64> {
        if node.raft_id == 0 {
            node.raft_id = derive_raft_node_id(&node.node_id);
        }
        let raft_id = node.raft_id;
        let meta_node = MetaNode {
            node_id: node.node_id.clone(),
            address: node.address.clone(),
        };
        let (_, topo_ver, _) = self.write_command(MetaCommand::AddNode { node }).await?;
        // Sync Raft membership when we are the leader (otherwise the leader's maintenance loop
        // reconciles membership from `MetastoreState` automatically).
        if self.raft.current_leader().await == Some(self.raft_id) {
            let _ = self
                .reconcile_membership_for_added_node(raft_id, meta_node)
                .await;
        }
        Ok(topo_ver)
    }

    /** Dynamically remove a node from the cluster topology and Raft membership. */
    pub async fn remove_node(&self, node_id: String) -> Result<u64> {
        let target_raft_id = self.state().nodes.get(&node_id).map(|n| n.raft_id);
        let (_, topo_ver, _) = self
            .write_command(MetaCommand::RemoveNode { node_id })
            .await?;
        if self.raft.current_leader().await == Some(self.raft_id)
            && let Some(rid) = target_raft_id
            && rid != self.raft_id
        {
            let _ = self.remove_raft_member(rid).await;
        }
        Ok(topo_ver)
    }

    /**
     * Execute a planned shard switchover through Raft consensus (`SYSTEM FAILOVER SHARD`).
     *
     * When `target_replica_id` is `None`, picks the healthiest replica with highest
     * `(epoch, applied_lsn)` (or the first configured replica if heartbeats have not yet arrived).
     */
    pub async fn failover_shard(
        &self,
        shard_id: String,
        target_replica_id: Option<String>,
    ) -> Result<u64> {
        // When invoked on a follower/learner without an explicit target replica, delegate to the
        // Raft leader because only the leader receives node liveness heartbeats.
        if target_replica_id.is_none() && self.raft.current_leader().await != Some(self.raft_id) {
            let deadline = tokio::time::Instant::now()
                + Duration::from_millis(self.config.rpc_timeout_ms.max(1000));
            let mut hinted_leader: Option<(RaftNodeId, MetaNode)> = None;
            for attempt in 0..4usize {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    break;
                }
                let remaining = deadline.saturating_duration_since(now);
                let target = hinted_leader.take().or_else(|| {
                    let lid = self.raft.metrics().borrow_watched().current_leader?;
                    let node = self.resolve_meta_node(lid)?;
                    Some((lid, node))
                });
                let Some((lid, lnode)) = target else {
                    if self
                        .wait_for_leader(remaining.min(Duration::from_millis(400)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                };
                if lid == self.raft_id {
                    break;
                }
                match self
                    .transport
                    .send_rpc(
                        lid,
                        &lnode,
                        MetastoreRpcRequest::FailoverShard {
                            shard_id: shard_id.clone(),
                            target_replica_id: None,
                        },
                        remaining.min(Duration::from_millis(2_500)),
                    )
                    .await
                {
                    Ok(MetastoreRpcResponse::ClientWrite(resp)) => {
                        let (_, _, new_epoch) = resp.into_result()?;
                        return Ok(new_epoch);
                    }
                    Ok(MetastoreRpcResponse::NotLeader {
                        leader_id: Some(new_lid),
                        leader_node_id: Some(new_nid),
                        leader_address: Some(new_addr),
                    }) => {
                        hinted_leader = Some((
                            new_lid,
                            MetaNode {
                                node_id: new_nid,
                                address: new_addr,
                            },
                        ));
                    }
                    Ok(MetastoreRpcResponse::Error { code, message }) => {
                        return Err(Error::new(
                            ErrorCode::from_number(code).unwrap_or(ErrorCode::NoMetastoreQuorum),
                            message,
                        ));
                    }
                    _ => {
                        tokio::time::sleep(Duration::from_millis(50 * (attempt as u64 + 1))).await;
                    }
                }
            }
        }
        let is_leader = self.raft.metrics().borrow_watched().current_leader == Some(self.raft_id);
        if target_replica_id.is_none() && !is_leader {
            return Err(Error::new(
                ErrorCode::NoMetastoreQuorum,
                format!(
                    "cannot select healthy replica for shard '{shard_id}': metastore leader is unreachable"
                ),
            ));
        }
        self.failover_shard_local(shard_id, target_replica_id).await
    }

    async fn failover_shard_local(
        &self,
        shard_id: String,
        target_replica_id: Option<String>,
    ) -> Result<u64> {
        let state = self.state();
        let Some(shard) = state.shards.get(&shard_id) else {
            return Err(Error::new(
                ErrorCode::UnknownNode,
                format!("unknown shard '{shard_id}'"),
            ));
        };
        let new_primary_id = match target_replica_id {
            Some(id) => id,
            None => {
                let now_ms = self.monotonic_now_ms();
                let from_hb = self
                    .failover
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .select_best_replica(&shard_id, &shard.replica_node_ids, now_ms);
                match from_hb.or_else(|| shard.replica_node_ids.first().cloned()) {
                    Some(id) => id,
                    None => {
                        return Err(Error::new(
                            ErrorCode::ShardFailoverInProgress,
                            format!("shard '{shard_id}' has no replica eligible for failover"),
                        ));
                    }
                }
            }
        };
        let Some(new_epoch) = shard.epoch.checked_add(1) else {
            return Err(Error::new(
                ErrorCode::ShardFailoverInProgress,
                format!("shard '{shard_id}' epoch overflow"),
            ));
        };
        let cmd = MetaCommand::PromoteShardPrimary {
            shard_id,
            new_primary_id,
            expected_epoch: shard.epoch,
            new_epoch,
            reason: FailoverReason::ManualSwitchover,
        };
        let (_, _, committed_epoch) = self.write_command(cmd).await?;
        Ok(committed_epoch)
    }

    /** Record that a fenced old primary has acknowledged demotion at `epoch`. */
    pub async fn confirm_node_demoted(
        &self,
        shard_id: String,
        node_id: String,
        epoch: u64,
    ) -> Result<()> {
        let _ = self
            .write_command(MetaCommand::ConfirmNodeDemoted {
                shard_id,
                node_id,
                epoch,
            })
            .await?;
        Ok(())
    }

    /**
     * Gracefully transfer Raft leadership to another non-draining voting member
     * (`SYSTEM STEP DOWN METASTORE`).
     */
    pub async fn step_down(&self) -> Result<()> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.current_leader != Some(self.raft_id) {
            return Err(Error::new(
                ErrorCode::NotMetastoreLeader,
                "this node is not the current metastore Raft leader",
            ));
        }
        let now_ms = self.monotonic_now_ms();
        let st = self.state();
        let voters: Vec<RaftNodeId> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .filter(|&id| id != self.raft_id)
            .collect();
        // Prefer a voter that is not currently draining; fall back to any other voter.
        let target = {
            let failover = self.failover.lock().unwrap_or_else(PoisonError::into_inner);
            voters
                .iter()
                .copied()
                .find(|&id| {
                    st.find_node_by_raft_id(id)
                        .is_none_or(|n| !failover.is_node_draining(&n.node_id, now_ms))
                })
                .or_else(|| voters.first().copied())
        };
        let Some(target_id) = target else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "cannot step down: no other voting member exists in metastore quorum",
            ));
        };
        self.raft
            .trigger()
            .transfer_leader(target_id)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    format!("failed to trigger Raft leadership transfer: {e}"),
                )
            })
    }

    /**
     * Proactively transfer Raft leadership away from this node during graceful shutdown
     * or rolling restart, waiting up to `timeout` for another voter to become leader.
     *
     * Returns `Ok(true)` when leadership was transferred, `Ok(false)` when this node was
     * not leader or no other voter exists.
     */
    pub async fn graceful_step_down(&self, timeout: Duration) -> Result<bool> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.current_leader != Some(self.raft_id) {
            return Ok(false);
        }
        let has_other_voter = metrics
            .membership_config
            .membership()
            .voter_ids()
            .any(|id| id != self.raft_id);
        if !has_other_voter {
            return Ok(false);
        }
        self.step_down().await?;
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if self.raft.current_leader().await != Some(self.raft_id) {
                return Ok(true);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(self.raft.current_leader().await != Some(self.raft_id))
    }

    /**
     * Atomically finalize the cluster compatibility version to `target` (or this binary's
     * [`ClusterVersion::BINARY_MAX_CLUSTER_VERSION`] when `None`).
     *
     * Refuses with [`ErrorCode::ClusterUpgradeBlocked`] when any peer has not negotiated
     * [`WireCapabilities::CLUSTER_VERSION_GATE`] or has not yet upgraded to `target`.
     */
    pub async fn finalize_cluster_upgrade(
        &self,
        target: Option<coordinator_types::ClusterVersion>,
    ) -> Result<coordinator_types::ClusterVersion> {
        let target =
            target.unwrap_or(coordinator_types::ClusterVersion::BINARY_MAX_CLUSTER_VERSION);
        if !target.is_supported_by_binary() {
            return Err(Error::new(
                ErrorCode::ClusterUpgradeBlocked,
                format!(
                    "target cluster version {target} is outside this binary's supported range {}..={}",
                    coordinator_types::ClusterVersion::BINARY_MIN_CLUSTER_VERSION,
                    coordinator_types::ClusterVersion::BINARY_MAX_CLUSTER_VERSION
                ),
            ));
        }
        let st = self.state();
        let peer_addrs: Vec<String> = st
            .nodes
            .values()
            .filter(|n| n.raft_id != self.raft_id)
            .map(|n| n.address.clone())
            .collect();
        if !peer_addrs.is_empty() && !self.transport.peers_support_version_gate(&peer_addrs) {
            return Err(Error::new(
                ErrorCode::ClusterUpgradeBlocked,
                format!(
                    "cannot finalize cluster upgrade to {target}: one or more cluster peers still speak legacy protocol v23"
                ),
            ));
        }
        // Best-effort sync any newly observed heartbeat versions before finalizing when leader.
        self.reconcile_node_versions_and_upgrade(false).await;
        let _ = self
            .write_command(MetaCommand::FinalizeClusterUpgrade { target })
            .await?;
        Ok(target)
    }

    /** Return the current authoritative active cluster compatibility version. */
    pub fn active_cluster_version(&self) -> coordinator_types::ClusterVersion {
        self.state().cluster_version
    }

    /** Trigger a graceful drain switchover for `shard_id` away from the draining primary. */
    pub async fn graceful_switchover_shard(
        &self,
        shard_id: String,
        target_replica_id: Option<String>,
    ) -> Result<u64> {
        let state = self.state();
        let Some(shard) = state.shards.get(&shard_id) else {
            return Err(Error::new(
                ErrorCode::UnknownNode,
                format!("unknown shard '{shard_id}'"),
            ));
        };
        if shard.replica_node_ids.is_empty() {
            return Err(Error::new(
                ErrorCode::ShardFailoverInProgress,
                format!("shard '{shard_id}' has no replica eligible for graceful switchover"),
            ));
        }
        // Delegate through `failover_shard` so non-leader primaries automatically forward to
        // the Raft leader, which picks the most caught-up non-draining replica.
        self.failover_shard(shard_id, target_replica_id).await
    }

    /** Send a local shard liveness heartbeat to the current Raft leader (or record locally if leader). */
    pub async fn send_heartbeat(&self, hb: NodeHeartbeat) -> Result<()> {
        let Some(leader_id) = self.raft.current_leader().await else {
            return Ok(());
        };
        if leader_id == self.raft_id {
            self.failover
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .record_heartbeat(hb, self.monotonic_now_ms());
            return Ok(());
        }
        let Some(leader_node) = self.resolve_meta_node(leader_id) else {
            return Ok(());
        };
        let timeout = Duration::from_millis(self.config.rpc_timeout_ms.min(2_000));
        let _ = self
            .transport
            .send_rpc(
                leader_id,
                &leader_node,
                MetastoreRpcRequest::Heartbeat(hb),
                timeout,
            )
            .await?;
        Ok(())
    }

    /** Handle one incoming [`MetastoreRpcRequest`] received over `HELLO_FLAG_METASTORE`. */
    pub async fn handle_rpc(&self, req: MetastoreRpcRequest) -> MetastoreRpcResponse {
        match req {
            MetastoreRpcRequest::Vote(rpc) => match self.raft.vote(rpc).await {
                Ok(resp) => MetastoreRpcResponse::Vote(resp),
                Err(err) => MetastoreRpcResponse::Error {
                    code: ErrorCode::InternalError.number(),
                    message: err.to_string(),
                },
            },

            MetastoreRpcRequest::PreVote(rpc) => match self.raft.pre_vote(rpc).await {
                Ok(resp) => MetastoreRpcResponse::Vote(resp),
                Err(err) => MetastoreRpcResponse::Error {
                    code: ErrorCode::InternalError.number(),
                    message: err.to_string(),
                },
            },

            MetastoreRpcRequest::AppendEntries(rpc) => match self.raft.append_entries(rpc).await {
                Ok(res) => MetastoreRpcResponse::AppendEntries(res.map_err(Into::into)),
                Err(err) => MetastoreRpcResponse::Error {
                    code: ErrorCode::InternalError.number(),
                    message: err.to_string(),
                },
            },

            MetastoreRpcRequest::InstallSnapshot(rpc) => {
                let snapshot = Snapshot {
                    meta: rpc.meta,
                    snapshot: rpc.data,
                };
                match self.raft.install_full_snapshot(rpc.vote, snapshot).await {
                    Ok(resp) => MetastoreRpcResponse::InstallSnapshot { vote: resp.vote },
                    Err(err) => MetastoreRpcResponse::Error {
                        code: ErrorCode::InternalError.number(),
                        message: err.to_string(),
                    },
                }
            }

            MetastoreRpcRequest::TransferLeader(rpc) => {
                match self.raft.handle_transfer_leader(rpc).await {
                    Ok(resp) => MetastoreRpcResponse::TransferLeader(resp),
                    Err(err) => MetastoreRpcResponse::Error {
                        code: ErrorCode::InternalError.number(),
                        message: err.to_string(),
                    },
                }
            }

            MetastoreRpcRequest::ClientWrite(cmd) => match self.raft.client_write(cmd).await {
                Ok(resp) => MetastoreRpcResponse::ClientWrite(resp.data),
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                    MetastoreRpcResponse::NotLeader {
                        leader_id: fwd.leader_id,
                        leader_node_id: fwd.leader_node.as_ref().map(|n| n.node_id.clone()),
                        leader_address: fwd.leader_node.map(|n| n.address),
                    }
                }
                Err(err) => MetastoreRpcResponse::Error {
                    code: ErrorCode::NoMetastoreQuorum.number(),
                    message: err.to_string(),
                },
            },

            MetastoreRpcRequest::FailoverShard {
                shard_id,
                target_replica_id,
            } => {
                let metrics = self.raft.metrics().borrow_watched().clone();
                if metrics.current_leader != Some(self.raft_id) {
                    let leader_node = metrics
                        .current_leader
                        .and_then(|id| self.resolve_meta_node(id));
                    return MetastoreRpcResponse::NotLeader {
                        leader_id: metrics.current_leader,
                        leader_node_id: leader_node.as_ref().map(|n| n.node_id.clone()),
                        leader_address: leader_node.map(|n| n.address),
                    };
                }
                match self.failover_shard_local(shard_id, target_replica_id).await {
                    Ok(new_epoch) => {
                        let st = self.state();
                        MetastoreRpcResponse::ClientWrite(crate::types::MetaResponse::ok(
                            st.catalog_version,
                            st.topology_version,
                            new_epoch,
                        ))
                    }
                    Err(err) => MetastoreRpcResponse::ClientWrite(crate::types::MetaResponse::err(
                        err.error_code(),
                        err.message().to_owned(),
                    )),
                }
            }

            MetastoreRpcRequest::Heartbeat(hb) => {
                let metrics = self.raft.metrics().borrow_watched().clone();
                if metrics.current_leader != Some(self.raft_id) {
                    if metrics.current_leader.is_none()
                        && self.raft.is_initialized().await.unwrap_or(false)
                    {
                        // Distinguish an already-initialized node mid-election from an
                        // uninitialized standby leaf so symmetric 2-node peers never split-brain.
                        return MetastoreRpcResponse::Error {
                            code: ErrorCode::NoMetastoreQuorum.number(),
                            message: "metastore election in progress".to_owned(),
                        };
                    }
                    let leader_node = metrics
                        .current_leader
                        .and_then(|id| self.resolve_meta_node(id));
                    return MetastoreRpcResponse::NotLeader {
                        leader_id: metrics.current_leader,
                        leader_node_id: leader_node.as_ref().map(|n| n.node_id.clone()),
                        leader_address: leader_node.map(|n| n.address),
                    };
                }
                self.failover
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .record_heartbeat(hb, self.monotonic_now_ms());
                let st = self.state();
                MetastoreRpcResponse::HeartbeatAck {
                    leader_term: metrics.current_term,
                    topology_version: st.topology_version,
                    catalog_version: st.catalog_version,
                }
            }
        }
    }

    /**
     * Lightweight, allocation-free Raft running and leader-election status for `/readyz`.
     *
     * # Returns
     *
     * `(running, has_leader)` where `running` is `true` while OpenRaft has not shut down
     * or entered a fatal error state, and `has_leader` is `true` when this node observes
     * an active Raft leader.
     */
    pub fn readiness_status(&self) -> (bool, bool) {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        (m.running_state.is_ok(), m.current_leader.is_some())
    }

    /** Point-in-time snapshot of local Raft metrics for `system.metastore` and `system.nodes`. */
    pub fn metrics_snapshot(&self) -> MetastoreMetricsSnapshot {
        let m = self.raft.metrics().borrow_watched().clone();
        let st = self.state();
        let role = match m.state {
            ServerState::Leader => MetastoreLifecycle::Leader,
            ServerState::Follower => MetastoreLifecycle::Follower,
            ServerState::Candidate => MetastoreLifecycle::Candidate,
            ServerState::Learner => MetastoreLifecycle::Learner,
            ServerState::Shutdown => MetastoreLifecycle::Standalone,
        };
        let leader_id = m
            .current_leader
            .and_then(|rid| {
                m.membership_config
                    .membership()
                    .get_node(&rid)
                    .map(|n| n.node_id.clone())
                    .or_else(|| st.find_node_by_raft_id(rid).map(|n| n.node_id.clone()))
            })
            .unwrap_or_default();
        let voter_ids: BTreeSet<RaftNodeId> =
            m.membership_config.membership().voter_ids().collect();
        let learner_ids: BTreeSet<RaftNodeId> = m
            .membership_config
            .membership()
            .non_write_voter_ids()
            .collect();
        let quorum_healthy = m.current_leader.is_some() && m.running_state.is_ok();
        let mixed_versions = st.has_mixed_versions();
        MetastoreMetricsSnapshot {
            node_id: self.node_id.clone(),
            raft_id: self.raft_id,
            role,
            leader_id,
            current_term: m.current_term,
            last_log_index: m.last_log_index.unwrap_or(0),
            committed_index: m.last_applied.map_or(0, |id| id.index()),
            applied_catalog_version: self.applied_catalog_version(),
            committed_catalog_version: st.catalog_version,
            topology_version: st.topology_version,
            voters_count: voter_ids.len() as u64,
            learners_count: learner_ids.len() as u64,
            quorum_healthy,
            voter_ids,
            learner_ids,
            cluster_version: st.cluster_version,
            upgrade_state: st.upgrade_state.clone(),
            mixed_versions,
        }
    }

    /** Current explicit [`ShardFailoverState`] for `shard_id` (meaningful on the Raft leader). */
    pub fn shard_failover_state(&self, shard_id: &str) -> crate::types::ShardFailoverState {
        self.failover
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shard_state(shard_id)
    }

    /** Gracefully shut down the Raft engine and background leader loop. */
    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.shutdown_notify.notify_waiters();
        let _ = self.raft.shutdown().await;
    }

    /** Execute a [`MetaCommand`] via local leader or transparent forwarding with idempotent retries. */
    pub async fn write_command(&self, cmd: MetaCommand) -> Result<(u64, u64, u64)> {
        self.write_command_response(cmd).await?.into_result()
    }

    async fn write_command_response(&self, cmd: MetaCommand) -> Result<crate::types::MetaResponse> {
        let cmd = match cmd {
            MetaCommand::InitCluster { .. } | MetaCommand::Deduplicated { .. } => cmd,
            other => MetaCommand::Deduplicated {
                request_id: self.next_request_id(),
                command: Box::new(other),
            },
        };
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(self.config.rpc_timeout_ms.max(1000));
        let mut last_err: Option<Error> = None;
        let mut hinted_leader: Option<(RaftNodeId, MetaNode)> = None;

        for attempt in 0..8usize {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);

            // Attempt local write when we believe we are leader and no other leader hint is active.
            if hinted_leader.is_none() && self.raft.current_leader().await == Some(self.raft_id) {
                match tokio::time::timeout(remaining, self.raft.client_write(cmd.clone())).await {
                    Ok(Ok(resp)) => return Ok(resp.data),
                    Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)))) => {
                        if let (Some(lid), Some(lnode)) = (fwd.leader_id, fwd.leader_node) {
                            hinted_leader = Some((lid, lnode));
                            continue;
                        }
                        last_err = Some(Error::new(
                            ErrorCode::NoMetastoreQuorum,
                            "metastore leadership lost during write",
                        ));
                    }
                    Ok(Err(err)) => {
                        last_err = Some(Error::new(
                            ErrorCode::NoMetastoreQuorum,
                            format!("metastore client_write failed: {err}"),
                        ));
                    }
                    Err(_) => {
                        last_err = Some(Error::new(
                            ErrorCode::NoMetastoreQuorum,
                            "metastore client_write timed out waiting for quorum",
                        ));
                        break;
                    }
                }
            } else {
                // Resolve current leader target to forward the write.
                let target = hinted_leader.take().or_else(|| {
                    let lid = self.raft.metrics().borrow_watched().current_leader?;
                    let node = self.resolve_meta_node(lid)?;
                    Some((lid, node))
                });
                let Some((lid, lnode)) = target else {
                    match self
                        .wait_for_leader(remaining.min(Duration::from_millis(400)))
                        .await
                    {
                        Ok(_) => continue,
                        Err(err) => {
                            last_err = Some(err);
                            continue;
                        }
                    }
                };
                if lid == self.raft_id {
                    continue;
                }
                match self
                    .transport
                    .send_rpc(
                        lid,
                        &lnode,
                        MetastoreRpcRequest::ClientWrite(cmd.clone()),
                        remaining.min(Duration::from_millis(2_500)),
                    )
                    .await
                {
                    Ok(MetastoreRpcResponse::ClientWrite(resp)) => return Ok(resp),
                    Ok(MetastoreRpcResponse::NotLeader {
                        leader_id: Some(new_lid),
                        leader_node_id: Some(new_nid),
                        leader_address: Some(new_addr),
                    }) => {
                        hinted_leader = Some((
                            new_lid,
                            MetaNode {
                                node_id: new_nid,
                                address: new_addr,
                            },
                        ));
                        continue;
                    }
                    Ok(MetastoreRpcResponse::NotLeader { .. }) => {
                        last_err = Some(Error::new(
                            ErrorCode::NoMetastoreQuorum,
                            "remote metastore peer is no longer leader and no new leader is elected",
                        ));
                    }
                    Ok(MetastoreRpcResponse::Error { code, message }) => {
                        last_err = Some(Error::new(
                            ErrorCode::from_number(code).unwrap_or(ErrorCode::NoMetastoreQuorum),
                            message,
                        ));
                    }
                    Ok(other) => {
                        last_err = Some(Error::new(
                            ErrorCode::ProtocolError,
                            format!("unexpected metastore ClientWrite response: {other:?}"),
                        ));
                    }
                    Err(err) => {
                        last_err = Some(Error::new(
                            ErrorCode::NoMetastoreQuorum,
                            format!(
                                "metastore leader '{}' ({}) unreachable during write: {}",
                                lnode.node_id,
                                lnode.address,
                                err.message()
                            ),
                        ));
                    }
                }
            }

            let backoff = Duration::from_millis((50 * (attempt as u64 + 1)).min(250));
            tokio::time::sleep(backoff.min(remaining)).await;
        }

        Err(last_err.unwrap_or_else(|| {
            Error::new(
                ErrorCode::NoMetastoreQuorum,
                "metastore write failed: no Raft quorum available",
            )
        }))
    }

    async fn maybe_bootstrap_cluster(self: &Arc<Self>) -> Result<()> {
        let initialized = self.raft.is_initialized().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                format!("failed to check Raft initialization state: {e}"),
            )
        })?;
        if initialized {
            return Ok(());
        }

        // Standby / joining mode: a node started with only `<cluster><self>...</self></cluster>`
        // (no remote peers in seed) waits to receive Raft AppendEntries/InstallSnapshot from
        // the existing cluster leader when joined via `SYSTEM ADD NODE` or peer bootstrap.
        if self.seed.nodes.len() <= 1 {
            return Ok(());
        }

        // Select initial voters deterministically using an odd quorum size (1 for 2 nodes,
        // 3 for 3-4 nodes, 5 for 5+ nodes up to `max_voters`) so we never create an even
        // 2-voter quorum with zero fault tolerance.
        let mut sorted_nodes = self.seed.nodes.clone();
        sorted_nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        let voter_count = desired_voter_count(sorted_nodes.len(), self.config.max_voters);
        let voters = &sorted_nodes[..voter_count];

        let voter_ids: BTreeSet<RaftNodeId> = voters.iter().map(|n| n.raft_id).collect();
        let all_seed_nodes: BTreeMap<RaftNodeId, MetaNode> = sorted_nodes
            .iter()
            .map(|n| {
                (
                    n.raft_id,
                    MetaNode {
                        node_id: n.node_id.clone(),
                        address: n.address.clone(),
                    },
                )
            })
            .collect();
        let initial_membership =
            Membership::new(vec![voter_ids], all_seed_nodes.clone()).map_err(|e| {
                Error::new(
                    ErrorCode::ConfigurationError,
                    format!("invalid initial Raft membership: {e}"),
                )
            })?;

        // If we are the first voter, initialize immediately with all seed nodes (voters + learners)
        // so learners receive AppendEntries as soon as the leader is elected.
        let is_primary_initiator = voters.first().is_some_and(|n| n.node_id == self.node_id);
        let is_single_voter_with_self = voter_count == 1 && voters[0].node_id != self.node_id;
        if is_single_voter_with_self {
            // In an asymmetric 2-node cluster where the lexicographically smaller node is a
            // standby leaf (empty `<nodes>`), we must NOT self-initialize while that peer is
            // simply offline/starting (which would cause two-leader split-brain in symmetric
            // 2-node clusters). Only promote self as initial single voter after confirming the
            // primary seed peer is reachable and running uninitialized (standby leaf).
            let weak = Arc::downgrade(self);
            let primary_peer = voters[0].clone();
            let self_entry = sorted_nodes
                .iter()
                .find(|n| n.node_id == self.node_id)
                .cloned();
            tokio::spawn(async move {
                let probe_wait = {
                    let Some(svc) = weak.upgrade() else {
                        return;
                    };
                    Duration::from_millis(svc.config.election_timeout_max_ms.max(200))
                };
                let mut standby_confirmations = 0u32;
                loop {
                    let Some(svc) = weak.upgrade() else {
                        return;
                    };
                    if svc.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    tokio::select! {
                        _ = svc.shutdown_notify.notified() => return,
                        _ = tokio::time::sleep(probe_wait) => {}
                    }
                    if svc.shutdown.load(Ordering::Acquire)
                        || svc.raft.is_initialized().await.unwrap_or(true)
                    {
                        return;
                    }
                    // Probe the primary seed peer: an unreachable peer may still be starting up
                    // symmetrically; a reachable peer replying `NotLeader { leader_id: None }`
                    // across two intervals is a standby leaf waiting for us to initialize.
                    let peer_meta = MetaNode {
                        node_id: primary_peer.node_id.clone(),
                        address: primary_peer.address.clone(),
                    };
                    let probe_hb = NodeHeartbeat {
                        node_id: svc.node_id.clone(),
                        shard_id: svc.node_id.clone(),
                        role: coordinator_replication::NodeRoleKind::Primary,
                        epoch: 1,
                        applied_lsn: 0,
                        is_fenced: false,
                        free_bytes: 0,
                        total_bytes: 0,
                        applied_catalog_version: 0,
                        binary_version: String::new(),
                        min_cluster_version:
                            coordinator_types::ClusterVersion::BINARY_MIN_CLUSTER_VERSION,
                        max_cluster_version:
                            coordinator_types::ClusterVersion::BINARY_MAX_CLUSTER_VERSION,
                        protocol_version: 24,
                        is_draining: false,
                    };
                    match svc
                        .transport
                        .send_rpc(
                            primary_peer.raft_id,
                            &peer_meta,
                            MetastoreRpcRequest::Heartbeat(probe_hb),
                            Duration::from_millis(1_000),
                        )
                        .await
                    {
                        Ok(MetastoreRpcResponse::NotLeader {
                            leader_id: None, ..
                        }) => {
                            standby_confirmations += 1;
                            if standby_confirmations >= 2
                                && !svc.raft.is_initialized().await.unwrap_or(true)
                                && let Some(ref me) = self_entry
                            {
                                if let Ok(single_membership) = Membership::new(
                                    vec![BTreeSet::from([me.raft_id])],
                                    all_seed_nodes.clone(),
                                ) {
                                    let _ = svc.raft.initialize(single_membership).await;
                                }
                                return;
                            }
                        }
                        Ok(
                            MetastoreRpcResponse::HeartbeatAck { .. }
                            | MetastoreRpcResponse::NotLeader {
                                leader_id: Some(_), ..
                            },
                        ) => {
                            // Peer already has a leader; wait passively for its AppendEntries.
                            standby_confirmations = 0;
                        }
                        _ => {
                            // Peer unreachable or error; do not split-brain.
                            standby_confirmations = 0;
                        }
                    }
                }
            });
            return Ok(());
        }

        if is_primary_initiator {
            match self.raft.initialize(initial_membership).await {
                Ok(()) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
                Err(err) => {
                    return Err(Error::new(
                        ErrorCode::InternalError,
                        format!("failed to bootstrap Raft cluster: {err}"),
                    ));
                }
            }
        } else if voters.iter().any(|n| n.node_id == self.node_id) {
            // Fallback bootstrap in case the lexicographically smallest voter is offline or
            // running in standby mode during initial startup (safe for >=3 voters because all
            // voters use the exact same `initial_membership` set and need a majority quorum).
            let weak = Arc::downgrade(self);
            tokio::spawn(async move {
                let wait = {
                    let Some(svc) = weak.upgrade() else {
                        return;
                    };
                    Duration::from_millis(svc.config.election_timeout_max_ms.clamp(250, 900))
                };
                {
                    let Some(svc) = weak.upgrade() else {
                        return;
                    };
                    tokio::select! {
                        _ = svc.shutdown_notify.notified() => return,
                        _ = tokio::time::sleep(wait) => {}
                    }
                    if svc.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    if svc.raft.is_initialized().await.unwrap_or(true) {
                        return;
                    }
                    let _ = svc.raft.initialize(initial_membership).await;
                }
            });
        }
        Ok(())
    }

    async fn run_leader_maintenance_tick(&self, was_leader: &mut bool) {
        let is_leader = self.raft.current_leader().await == Some(self.raft_id);
        if !is_leader {
            *was_leader = false;
            return;
        }
        let now_ms = self.monotonic_now_ms();
        if !*was_leader {
            *was_leader = true;
            self.failover
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .reset_for_new_leadership(now_ms);
        }

        // 1. Seed initial topology state into the Raft log once after first election.
        if !self.state().initialized && !self.seed.nodes.is_empty() {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                self.raft.client_write(MetaCommand::InitCluster {
                    shards: self.seed.shards.clone(),
                    nodes: self.seed.nodes.clone(),
                }),
            )
            .await;
        }

        // 2. Reconcile Raft membership bidirectionally with `MetastoreState::nodes`
        //    (add missing learners, remove dropped nodes, maintain odd quorum size).
        self.reconcile_membership().await;

        // 3. Evaluate automatic shard failover when enabled.
        if self.config.auto_failover {
            let state = self.state();
            let proposals = self
                .failover
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .evaluate(&state, now_ms);
            for proposal in proposals {
                let shard_id = proposal.shard_id.clone();
                let new_epoch = proposal.new_epoch;
                let cmd = MetaCommand::PromoteShardPrimary {
                    shard_id: proposal.shard_id,
                    new_primary_id: proposal.new_primary_id,
                    expected_epoch: proposal.expected_epoch,
                    new_epoch: proposal.new_epoch,
                    reason: proposal.reason,
                };
                match tokio::time::timeout(Duration::from_secs(2), self.raft.client_write(cmd))
                    .await
                {
                    Ok(Ok(resp)) if resp.data.clone().into_result().is_ok() => {
                        self.failover
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .mark_promoted(&shard_id, new_epoch, self.monotonic_now_ms());
                    }
                    _ => {
                        self.failover
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .mark_election_failed(&shard_id, self.monotonic_now_ms());
                    }
                }
            }
        }

        // 4. Sync changed node versions and optionally auto-finalize cluster upgrades once
        //    every peer speaks `CAP_CLUSTER_VERSION_GATE` (never emitting new Raft commands
        //    while any legacy v23 follower is still in the quorum).
        self.reconcile_node_versions_and_upgrade(self.config.auto_finalize_upgrade)
            .await;
    }

    async fn reconcile_node_versions_and_upgrade(&self, auto_finalize: bool) {
        if self.raft.current_leader().await != Some(self.raft_id) {
            return;
        }
        let state = self.state();
        if !state.initialized {
            return;
        }
        let peer_addrs: Vec<String> = state
            .nodes
            .values()
            .filter(|n| n.raft_id != self.raft_id)
            .map(|n| n.address.clone())
            .collect();
        if !peer_addrs.is_empty() && !self.transport.peers_support_version_gate(&peer_addrs) {
            return;
        }
        let now_ms = self.monotonic_now_ms();
        let observed = self
            .failover
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .observed_node_versions(now_ms);
        for (node_id, ver) in observed {
            if !state.nodes.contains_key(&node_id) {
                continue;
            }
            if state.node_versions.get(&node_id) != Some(&ver) {
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    self.raft.client_write(MetaCommand::UpdateNodeVersion {
                        node_id,
                        version: ver,
                    }),
                )
                .await;
            }
        }
        if auto_finalize {
            let refreshed = self.state();
            if let Some(common_max) = refreshed.min_supported_max_cluster_version()
                && common_max > refreshed.cluster_version
                && common_max.is_supported_by_binary()
            {
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    self.raft
                        .client_write(MetaCommand::FinalizeClusterUpgrade { target: common_max }),
                )
                .await;
            }
        }
    }

    async fn reconcile_membership(&self) {
        let state = self.state();
        if !state.initialized {
            return;
        }
        let rpc_limit = Duration::from_secs(2);
        let m = self.raft.metrics().borrow_watched().clone();
        let mem = m.membership_config.membership();
        let existing_nodes: BTreeMap<RaftNodeId, MetaNode> =
            mem.nodes().map(|(&id, node)| (id, node.clone())).collect();
        let mut current_voters: BTreeSet<RaftNodeId> = mem.voter_ids().collect();
        let desired_node_ids: BTreeSet<RaftNodeId> =
            state.nodes.values().map(|n| n.raft_id).collect();

        // 1. Add missing nodes as Learners and refresh metadata when a node's address changed.
        //    Note: OpenRaft's `add_learner` (`ChangeMembers::AddNodes`) intentionally refuses to
        //    overwrite an existing node's metadata, so address/node_id updates must use
        //    `ChangeMembers::SetNodes`.
        for rec in state.nodes.values() {
            let meta_node = MetaNode {
                node_id: rec.node_id.clone(),
                address: rec.address.clone(),
            };
            match existing_nodes.get(&rec.raft_id) {
                None => {
                    let _ = tokio::time::timeout(
                        rpc_limit,
                        self.raft.add_learner(rec.raft_id, meta_node, false),
                    )
                    .await;
                }
                Some(prev)
                    if prev.address != meta_node.address || prev.node_id != meta_node.node_id =>
                {
                    let _ = tokio::time::timeout(
                        rpc_limit,
                        self.raft.change_membership(
                            ChangeMembers::SetNodes(BTreeMap::from([(rec.raft_id, meta_node)])),
                            true,
                        ),
                    )
                    .await;
                }
                Some(_) => {}
            }
        }

        // 2. Remove Raft members that were dropped from `state.nodes`.
        let stale_members: Vec<RaftNodeId> = existing_nodes
            .keys()
            .copied()
            .filter(|id| !desired_node_ids.contains(id))
            .collect();
        for stale_id in stale_members {
            if stale_id == self.raft_id {
                // Transfer leadership to a remaining voter before the new leader removes us.
                if let Some(&other_voter) = current_voters
                    .iter()
                    .find(|&&id| id != self.raft_id && desired_node_ids.contains(&id))
                {
                    let _ = tokio::time::timeout(
                        rpc_limit,
                        self.raft.trigger().transfer_leader(other_voter),
                    )
                    .await;
                    return;
                }
                // No surviving node is a voter yet (e.g. removing the sole voter in a 2-node
                // cluster where the remaining node is still a Learner). Promote one surviving
                // node to voter first so leadership can transfer on the next tick.
                if let Some(replacement) = state
                    .nodes
                    .values()
                    .min_by(|a, b| a.node_id.cmp(&b.node_id))
                {
                    let mut next_voters = current_voters.clone();
                    next_voters.insert(replacement.raft_id);
                    let _ = tokio::time::timeout(
                        rpc_limit,
                        self.raft.change_membership(next_voters, true),
                    )
                    .await;
                    return;
                }
                continue;
            }
            if current_voters.contains(&stale_id) && current_voters.len() > 1 {
                let mut next_voters = current_voters.clone();
                next_voters.remove(&stale_id);
                if matches!(
                    tokio::time::timeout(
                        rpc_limit,
                        self.raft.change_membership(next_voters.clone(), false),
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    current_voters = next_voters;
                }
            } else {
                let _ = tokio::time::timeout(
                    rpc_limit,
                    self.raft.change_membership(
                        ChangeMembers::RemoveNodes(BTreeSet::from([stale_id])),
                        false,
                    ),
                )
                .await;
            }
        }

        // 3. Converge voter count to odd `target_voters` (promote learners or demote excess voters
        //    so we never stay on an even-sized 2- or 4-voter quorum after removals).
        let target_voters = desired_voter_count(state.nodes.len(), self.config.max_voters);
        if current_voters.len() < target_voters {
            let mut desired_voters = current_voters.clone();
            let mut candidates: Vec<&MetaNodeRecord> = state
                .nodes
                .values()
                .filter(|n| !desired_voters.contains(&n.raft_id))
                .collect();
            candidates.sort_by(|a, b| a.node_id.cmp(&b.node_id));
            for cand in candidates {
                if desired_voters.len() >= target_voters {
                    break;
                }
                desired_voters.insert(cand.raft_id);
            }
            if desired_voters.len() == target_voters && desired_voters.len() > current_voters.len()
            {
                let _ = tokio::time::timeout(
                    rpc_limit,
                    self.raft.change_membership(desired_voters, true),
                )
                .await;
            }
        } else if current_voters.len() > target_voters {
            // Keep ourselves as voter while demoting excess voters to Learners (`retain = true`).
            let mut desired_voters = BTreeSet::new();
            if current_voters.contains(&self.raft_id) && desired_node_ids.contains(&self.raft_id) {
                desired_voters.insert(self.raft_id);
            }
            let mut existing_voters: Vec<&MetaNodeRecord> = state
                .nodes
                .values()
                .filter(|n| current_voters.contains(&n.raft_id) && n.raft_id != self.raft_id)
                .collect();
            existing_voters.sort_by(|a, b| a.node_id.cmp(&b.node_id));
            for cand in existing_voters {
                if desired_voters.len() >= target_voters {
                    break;
                }
                desired_voters.insert(cand.raft_id);
            }
            if desired_voters.len() == target_voters && desired_voters.len() < current_voters.len()
            {
                let _ = tokio::time::timeout(
                    rpc_limit,
                    self.raft.change_membership(desired_voters, true),
                )
                .await;
            }
        }
    }

    async fn reconcile_membership_for_added_node(
        &self,
        raft_id: RaftNodeId,
        node: MetaNode,
    ) -> Result<()> {
        let rpc_limit = Duration::from_secs(2);
        let existing = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_node(&raft_id)
            .cloned();
        match existing {
            None => {
                let _ =
                    tokio::time::timeout(rpc_limit, self.raft.add_learner(raft_id, node, false))
                        .await;
            }
            Some(prev) if prev.address != node.address || prev.node_id != node.node_id => {
                let _ = tokio::time::timeout(
                    rpc_limit,
                    self.raft.change_membership(
                        ChangeMembers::SetNodes(BTreeMap::from([(raft_id, node)])),
                        true,
                    ),
                )
                .await;
            }
            Some(_) => {}
        }
        self.reconcile_membership().await;
        Ok(())
    }

    async fn remove_raft_member(&self, raft_id: RaftNodeId) -> Result<()> {
        let rpc_limit = Duration::from_secs(2);
        let m = self.raft.metrics().borrow_watched().clone();
        let mem = m.membership_config.membership();
        let voters: BTreeSet<RaftNodeId> = mem.voter_ids().collect();
        if voters.contains(&raft_id) && voters.len() > 1 {
            let mut next = voters;
            next.remove(&raft_id);
            let _ = tokio::time::timeout(rpc_limit, self.raft.change_membership(next, false)).await;
        } else {
            let _ = tokio::time::timeout(
                rpc_limit,
                self.raft.change_membership(
                    ChangeMembers::RemoveNodes(BTreeSet::from([raft_id])),
                    false,
                ),
            )
            .await;
        }
        self.reconcile_membership().await;
        Ok(())
    }

    fn resolve_meta_node(&self, raft_id: RaftNodeId) -> Option<MetaNode> {
        let m = self.raft.metrics().borrow_watched().clone();
        if let Some(n) = m.membership_config.membership().get_node(&raft_id) {
            return Some(n.clone());
        }
        let st = self.state();
        if let Some(rec) = st.find_node_by_raft_id(raft_id) {
            return Some(MetaNode {
                node_id: rec.node_id.clone(),
                address: rec.address.clone(),
            });
        }
        self.seed
            .nodes
            .iter()
            .find(|n| n.raft_id == raft_id)
            .map(|n| MetaNode {
                node_id: n.node_id.clone(),
                address: n.address.clone(),
            })
    }
}

async fn run_leader_maintenance_loop(weak: Weak<MetastoreService>) {
    let mut was_leader = false;
    loop {
        let Some(svc) = weak.upgrade() else {
            break;
        };
        if svc.shutdown.load(Ordering::Acquire) {
            break;
        }
        let tick = Duration::from_millis(svc.config.heartbeat_interval_ms.clamp(50, 500));
        tokio::select! {
            _ = svc.shutdown_notify.notified() => break,
            _ = tokio::time::sleep(tick) => {}
        }
        if svc.shutdown.load(Ordering::Acquire) {
            break;
        }
        svc.run_leader_maintenance_tick(&mut was_leader).await;
    }
}

/** Ensure `max_voters` is at least 1 and odd (for clean split-vote prevention). */
pub fn normalize_max_voters(value: usize) -> usize {
    if value <= 1 {
        1
    } else if value.is_multiple_of(2) {
        value - 1
    } else {
        value
    }
}

/**
 * Compute the optimal odd Raft voter count for `total_nodes` capped by `max_voters`:
 * - 1..=2 nodes -> 1 voter (a 2-voter quorum has zero fault tolerance; the 2nd node runs as Learner)
 * - 3..=4 nodes -> 3 voters (survives 1 node failure)
 * - 5+ nodes -> largest odd number <= min(total_nodes, normalize_max_voters(max_voters))
 */
pub fn desired_voter_count(total_nodes: usize, max_voters: usize) -> usize {
    let capped = total_nodes.min(normalize_max_voters(max_voters));
    if capped <= 1 {
        1
    } else if capped.is_multiple_of(2) {
        capped - 1
    } else {
        capped
    }
}
