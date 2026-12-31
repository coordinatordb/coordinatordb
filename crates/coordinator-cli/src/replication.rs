/*!
 * Primary->replica streaming service, Online Snapshot Bootstrap, Merge Coalescing,
 * `ReplicationApplier` protocol handler, `semi_sync` coordination, and promotion/fencing.
 */

use crate::VERSION;
use crate::cluster_transport::{NODE_AUTH_USER, connect_endpoint_stream};
use crate::log::{Level, Logger};
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, HELLO_FLAG_REPLICATION, MAX_FRAME, MIN_PROTOCOL_VERSION,
    PROTOCOL_VERSION, ReplHandshakeReply, Request, STATUS_ERROR, STATUS_OK, decode_error,
    decode_hello, decode_remote_blob_ref, decode_repl_ack, decode_repl_handshake_response,
    encode_remote_blob_ref, read_frame_with_limit, repl_ack_response, repl_handshake_response,
    write_hello_v23_with_flags, write_hello_with_flags, write_repl_blob_ref,
    write_repl_bootstrap_begin, write_repl_bootstrap_end, write_repl_bootstrap_file,
    write_repl_chunk, write_repl_commit, write_repl_entry, write_repl_handshake,
};
use crate::tls::ClientStream;
use coordinator::{
    BootstrapCatalogExport, BootstrapSequenceInfo, BootstrapTableInfo, Error, ErrorCode,
    ReplicationAdmin, ReplicationBootstrapMode, ReplicationSource, ServerContext,
    SystemReplicationStatus,
};
use coordinator_cluster::{
    AckLevel, ClusterConfig, NodeAuth, NodeEndpoint, NodeRoleKind, OnSyncTimeout,
    ReplicationConfig, ReplicationMode,
};
use coordinator_replication::{
    AckTracker, LogRecord, PartRef, ReplicaStateStore, ReplicationEntry, ReplicationHookSlot,
    ReplicationLog, ReplicationSink, ReplicationState,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const REPL_LOG: Logger = Logger::new("Replication");
/** Target payload chunk size when streaming part/bootstrap files over TCP/TLS frames. */
const STREAM_CHUNK_BYTES: usize = 512 * 1024;
/** Hard ceiling on peer-advertised frame sizes (256 MiB) to prevent 4 GiB OOM DoS. */
const MAX_PEER_FRAME_CAP: usize = 256 * 1024 * 1024;
/** Hard upper bound on a single MemoryStore table bootstrap snapshot image (2 GiB). */
const MAX_BOOTSTRAP_MEMORY_BYTES: usize = 2 * 1024 * 1024 * 1024;
/** Maximum initial pre-allocation for an incoming MemoryStore bootstrap buffer (4 MiB). */
const MAX_BOOTSTRAP_MEMORY_PREALLOC: usize = 4 * 1024 * 1024;
const BOOTSTRAP_KIND_COLUMNSTORE: u8 = 0;
const BOOTSTRAP_KIND_MEMORYSTORE: u8 = 1;
const BOOTSTRAP_KIND_COLUMNSTORE_BLOB_REF: u8 = 2;

#[derive(Debug, Default, Clone)]
struct ReplicaReceiverMetrics {
    peer_id: String,
    state: ReplicationState,
    primary_head_lsn: u64,
    bytes_received: u64,
    last_ack_at: Option<u64>,
    last_error: String,
}

/** Shared server-wide replication manager for both primary and replica roles. */
pub(crate) struct ReplicationService {
    shard_id: String,
    node_id: String,
    /**
     * Serializes role transitions (`promote_*` / `demote_to_replica`, write lock) against
     * incoming replication application (`handle_request`, read lock) so an in-flight entry
     * or bootstrap from an old primary can never publish after this node becomes primary.
     */
    role_apply_lock: RwLock<()>,
    role: RwLock<NodeRoleKind>,
    config: ReplicationConfig,
    data_dir: PathBuf,
    context: Arc<ServerContext>,
    primary_log: RwLock<Option<Arc<ReplicationLog>>>,
    replica_state: RwLock<Option<Arc<ReplicaStateStore>>>,
    acks: Arc<AckTracker>,
    paused: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    metastore_owns_ddl: Arc<AtomicBool>,
    sender_stop: Mutex<Arc<AtomicBool>>,
    sender_targets: Mutex<Vec<(String, String)>>,
    receiver_metrics: Mutex<ReplicaReceiverMetrics>,
    senders: Mutex<Vec<JoinHandle<()>>>,
}

struct PrimaryLogSink {
    log: Arc<ReplicationLog>,
    context: Arc<ServerContext>,
    sync_log: bool,
    metastore_owns_ddl: Arc<AtomicBool>,
}

impl ReplicationSink for PrimaryLogSink {
    fn append_entry(&self, entry: ReplicationEntry) -> Result<(u64, u64), Error> {
        if self.metastore_owns_ddl.load(Ordering::Acquire)
            && matches!(entry, ReplicationEntry::Ddl { .. })
        {
            return Ok(self.head_lsn());
        }
        self.log.append(entry, self.sync_log)
    }

    fn head_lsn(&self) -> (u64, u64) {
        let (epoch, head, _) = self.log.head();
        (epoch, head)
    }

    fn resolve_table_database(&self, table_id: u128) -> Option<String> {
        self.context.resolve_table_database(table_id)
    }
}

impl ReplicationService {
    /**
     * Start the per-shard replication service according to `cluster_config`.
     *
     * On a `primary` with `<self><replicas>`, opens the persistent [`ReplicationLog`], installs
     * the storage/DDL hook, and spawns one background sender thread per replica.
     * On a `replica`, opens [`ReplicaStateStore`] and puts the server into read-only replica mode.
     */
    pub(crate) fn start(
        cluster_config: &ClusterConfig,
        data_dir: &Path,
        context: Arc<ServerContext>,
    ) -> Result<Arc<Self>, Error> {
        let role = cluster_config.self_node.role;
        let node_id = cluster_config.self_node.id.clone();
        let shard_id = match role {
            NodeRoleKind::Primary => node_id.clone(),
            NodeRoleKind::Replica => cluster_config
                .self_node
                .replica_of
                .clone()
                .unwrap_or_else(|| node_id.clone()),
        };
        let replica_ids: Vec<String> = cluster_config
            .self_node
            .replicas
            .iter()
            .map(|r| r.id.clone())
            .collect();
        let acks = Arc::new(AckTracker::new(&replica_ids));
        let hook_slot = ReplicationHookSlot::of(context.files().as_ref());
        let metastore_owns_ddl = Arc::new(AtomicBool::new(false));

        let (primary_log, replica_state, initial_recv_state) = match role {
            NodeRoleKind::Primary => {
                let log = Arc::new(ReplicationLog::open(data_dir, &shard_id, 1)?);
                let replica_meta_path = data_dir.join("replication").join("replica.meta");
                if log.is_fenced() && replica_meta_path.exists() {
                    // Former primary was demoted to replica by the metastore before restart:
                    // resume cleanly in replica mode without wiping its healed `applied_lsn`.
                    let store = Arc::new(ReplicaStateStore::open(data_dir, &shard_id)?);
                    if !store.snapshot().promoted {
                        hook_slot.set_replica_readonly(true);
                        hook_slot.set_fenced_readonly(false);
                        hook_slot.set_sink(None);
                        (None, Some(store), ReplicationState::Connecting)
                    } else {
                        hook_slot.set_fenced_readonly(true);
                        let sink = Arc::new(PrimaryLogSink {
                            log: Arc::clone(&log),
                            context: Arc::clone(&context),
                            sync_log: cluster_config.replication.mode == ReplicationMode::SemiSync,
                            metastore_owns_ddl: Arc::clone(&metastore_owns_ddl),
                        });
                        hook_slot.set_replica_readonly(false);
                        hook_slot.set_sink(Some(sink));
                        (Some(log), Some(store), ReplicationState::Primary)
                    }
                } else {
                    if log.is_fenced() {
                        hook_slot.set_fenced_readonly(true);
                    }
                    let sink = Arc::new(PrimaryLogSink {
                        log: Arc::clone(&log),
                        context: Arc::clone(&context),
                        sync_log: cluster_config.replication.mode == ReplicationMode::SemiSync,
                        metastore_owns_ddl: Arc::clone(&metastore_owns_ddl),
                    });
                    hook_slot.set_replica_readonly(false);
                    hook_slot.set_sink(Some(sink));
                    (Some(log), None, ReplicationState::Primary)
                }
            }
            NodeRoleKind::Replica => {
                let store = Arc::new(ReplicaStateStore::open(data_dir, &shard_id)?);
                let snap = store.snapshot();
                if snap.promoted {
                    // Server restarted after an earlier SYSTEM PROMOTE REPLICA.
                    let log = Arc::new(ReplicationLog::open(data_dir, &shard_id, snap.epoch)?);
                    let sink = Arc::new(PrimaryLogSink {
                        log: Arc::clone(&log),
                        context: Arc::clone(&context),
                        sync_log: cluster_config.replication.mode == ReplicationMode::SemiSync,
                        metastore_owns_ddl: Arc::clone(&metastore_owns_ddl),
                    });
                    hook_slot.set_replica_readonly(false);
                    hook_slot.set_sink(Some(sink));
                    (Some(log), Some(store), ReplicationState::Primary)
                } else {
                    hook_slot.set_replica_readonly(true);
                    hook_slot.set_sink(None);
                    (None, Some(store), ReplicationState::Connecting)
                }
            }
        };

        let effective_role = if primary_log.is_some() {
            NodeRoleKind::Primary
        } else {
            NodeRoleKind::Replica
        };
        // Only the shard primary owns remote GC on shared object-storage buckets.
        context
            .files()
            .set_remote_gc_enabled(effective_role == NodeRoleKind::Primary);

        let service = Arc::new(Self {
            shard_id: shard_id.clone(),
            node_id,
            role_apply_lock: RwLock::new(()),
            role: RwLock::new(effective_role),
            config: cluster_config.replication.clone(),
            data_dir: data_dir.to_path_buf(),
            context: Arc::clone(&context),
            primary_log: RwLock::new(primary_log),
            replica_state: RwLock::new(replica_state),
            acks,
            paused: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            metastore_owns_ddl,
            sender_stop: Mutex::new(Arc::new(AtomicBool::new(false))),
            sender_targets: Mutex::new(Vec::new()),
            receiver_metrics: Mutex::new(ReplicaReceiverMetrics {
                peer_id: shard_id,
                state: initial_recv_state,
                ..ReplicaReceiverMetrics::default()
            }),
            senders: Mutex::new(Vec::new()),
        });

        context.set_replication_source(Some(
            Arc::downgrade(&service) as std::sync::Weak<dyn ReplicationSource>
        ));
        context.set_replication_admin(Some(
            Arc::downgrade(&service) as std::sync::Weak<dyn ReplicationAdmin>
        ));

        if effective_role == NodeRoleKind::Primary && !cluster_config.self_node.replicas.is_empty()
        {
            service.spawn_senders_for(&cluster_config.self_node.replicas);
        }

        Ok(service)
    }

    /** Current active replication role (`Primary` or `Replica`). */
    pub(crate) fn current_role(&self) -> NodeRoleKind {
        *self.role.read().unwrap_or_else(PoisonError::into_inner)
    }

    /** Toggle whether DDL replication is owned by the Raft metastore rather than shard logs. */
    pub(crate) fn set_metastore_owns_ddl(&self, owned: bool) {
        self.metastore_owns_ddl.store(owned, Ordering::Release);
    }

    /**
     * Promote this node to shard primary at a Raft-committed `target_epoch` and start
     * replication sender threads to `replicas` (idempotent when already primary at `>= target_epoch`).
     */
    pub(crate) fn promote_to_epoch(
        self: &Arc<Self>,
        target_epoch: u64,
        replicas: Vec<NodeEndpoint>,
    ) -> Result<(), Error> {
        let _role_guard = self
            .role_apply_lock
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let already_primary = self.current_role() == NodeRoleKind::Primary;
        let (current_epoch, is_fenced) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or((0, false), |l| (l.head().0, l.is_fenced()));
        let mut desired_targets: Vec<(String, String)> = replicas
            .iter()
            .map(|r| (r.id.clone(), r.address.clone()))
            .collect();
        desired_targets.sort();
        if already_primary && !is_fenced && current_epoch >= target_epoch {
            let needs_reconcile = {
                let cur = self
                    .sender_targets
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *cur != desired_targets
            };
            if needs_reconcile {
                self.spawn_senders_for(&replicas);
            }
            return Ok(());
        }

        let base_lsn = if let Some(store) = self
            .replica_state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            let (_, lsn) = store.promote_to_epoch(target_epoch)?;
            lsn
        } else {
            self.primary_log
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .map_or(0, |l| l.head().1)
        };

        // Open with initial_epoch=1 so `promote_to` sees the persisted epoch/fenced/head_lsn
        // and properly advances `head_lsn = head_lsn.max(base_lsn)` and clears any fence.
        let log = Arc::new(ReplicationLog::open(&self.data_dir, &self.shard_id, 1)?);
        let (cur_epoch, cur_head) = log.head_pair();
        if cur_epoch < target_epoch || log.is_fenced() || cur_head < base_lsn {
            log.promote_to(target_epoch, base_lsn)?;
        }
        let sink = Arc::new(PrimaryLogSink {
            log: Arc::clone(&log),
            context: Arc::clone(&self.context),
            sync_log: self.config.mode == ReplicationMode::SemiSync,
            metastore_owns_ddl: Arc::clone(&self.metastore_owns_ddl),
        });
        let hook_slot = ReplicationHookSlot::of(self.context.files().as_ref());
        hook_slot.set_sink(Some(sink));
        hook_slot.set_replica_readonly(false);
        hook_slot.set_fenced_readonly(false);
        self.context.files().set_remote_gc_enabled(true);

        *self
            .primary_log
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(log);
        *self.role.write().unwrap_or_else(PoisonError::into_inner) = NodeRoleKind::Primary;

        self.spawn_senders_for(&replicas);

        REPL_LOG.information(format_args!(
            "Metastore promoted node '{}' to primary for shard '{}' at epoch={target_epoch} (replicas={})",
            self.node_id,
            self.shard_id,
            replicas.len()
        ));
        Ok(())
    }

    /**
     * Self-healing demotion: fence any stale primary log, stop outgoing sender threads,
     * switch local writes to read-only, and prepare [`ReplicaStateStore`] to follow the new
     * shard primary at `committed_epoch`.
     */
    pub(crate) fn demote_to_replica(&self, committed_epoch: u64) -> Result<(), Error> {
        let _role_guard = self
            .role_apply_lock
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let was_primary = self.current_role() == NodeRoleKind::Primary;

        // 1. Stop any running sender generation from previous primary tenure.
        {
            let mut stop_gen = self
                .sender_stop
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            stop_gen.store(true, Ordering::Release);
            *stop_gen = Arc::new(AtomicBool::new(false));
        }
        {
            let mut handles = self.senders.lock().unwrap_or_else(PoisonError::into_inner);
            handles.clear();
        }
        {
            let mut targets = self
                .sender_targets
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            targets.clear();
        }
        self.acks.set_peers(&[]);

        // 2. Unconditionally fence and drop any existing primary log so no further writes
        //    can append locally and sleeping sender threads exit immediately.
        if let Some(log) = self
            .primary_log
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = log.force_fence();
        }

        // 3. Switch storage hooks to read-only replica mode.
        let hook_slot = ReplicationHookSlot::of(self.context.files().as_ref());
        hook_slot.set_sink(None);
        hook_slot.set_replica_readonly(true);
        hook_slot.set_fenced_readonly(false);
        self.context.files().set_remote_gc_enabled(false);

        // 4. Open/update `ReplicaStateStore`. Only reset `applied_lsn = 0` when demoting an
        //    actual former primary (whose local tail may have diverged); healthy sibling replicas
        //    merely advance `epoch` and keep their `applied_lsn` to avoid destructive re-bootstrap.
        let store = {
            let existing = self
                .replica_state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            match existing {
                Some(s) => s,
                None => {
                    let s = Arc::new(ReplicaStateStore::open(&self.data_dir, &self.shard_id)?);
                    *self
                        .replica_state
                        .write()
                        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&s));
                    s
                }
            }
        };
        let reset_applied_lsn = was_primary || store.snapshot().promoted;
        store.demote_to_epoch(&self.shard_id, committed_epoch, reset_applied_lsn)?;
        *self.role.write().unwrap_or_else(PoisonError::into_inner) = NodeRoleKind::Replica;
        {
            let mut m = self
                .receiver_metrics
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            m.state = ReplicationState::Connecting;
            m.last_error.clear();
        }

        REPL_LOG.write(
            Level::Warning,
            None,
            format_args!(
                "Metastore demoted node '{}' to read-only replica for shard '{}' at epoch={committed_epoch} (reset_lsn={reset_applied_lsn})",
                self.node_id, self.shard_id
            ),
        );
        Ok(())
    }

    fn spawn_senders_for(self: &Arc<Self>, replicas: &[NodeEndpoint]) {
        let gen_stop = {
            let mut stop_gen = self
                .sender_stop
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            stop_gen.store(true, Ordering::Release);
            let next = Arc::new(AtomicBool::new(false));
            *stop_gen = Arc::clone(&next);
            next
        };
        if let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            log.notify_all();
        }
        let replica_ids: Vec<String> = replicas.iter().map(|r| r.id.clone()).collect();
        self.acks.set_peers(&replica_ids);
        let mut target_pairs: Vec<(String, String)> = replicas
            .iter()
            .map(|r| (r.id.clone(), r.address.clone()))
            .collect();
        target_pairs.sort();
        *self
            .sender_targets
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = target_pairs;
        let mut handles = self.senders.lock().unwrap_or_else(PoisonError::into_inner);
        handles.clear();
        for endpoint in replicas {
            let svc = Arc::clone(self);
            let ep = endpoint.clone();
            let stop_flag = Arc::clone(&gen_stop);
            if let Ok(handle) = thread::Builder::new()
                .name(format!("repl-sender-{}", ep.id))
                .spawn(move || svc.run_sender_loop(ep, stop_flag))
            {
                handles.push(handle);
            }
        }
    }

    /** Lightweight in-memory local replication state for `/readyz` probes. */
    pub(crate) fn readiness_state(&self) -> ReplicationState {
        let role = *self.role.read().unwrap_or_else(PoisonError::into_inner);
        match role {
            NodeRoleKind::Primary => {
                if let Some(log) = self
                    .primary_log
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
                {
                    if log.is_fenced() {
                        ReplicationState::Fenced
                    } else if self.paused.load(Ordering::Acquire) {
                        ReplicationState::Paused
                    } else {
                        ReplicationState::Primary
                    }
                } else {
                    ReplicationState::Standalone
                }
            }
            NodeRoleKind::Replica => {
                self.receiver_metrics
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .state
            }
        }
    }

    /** Current local metrics `(readonly, epoch, applied_lsn, lag_ms, state)` for `REQUEST_NODE_STATUS`. */
    pub(crate) fn local_status_metrics(&self) -> (bool, u64, u64, u64, String) {
        let role = *self.role.read().unwrap_or_else(PoisonError::into_inner);
        match role {
            NodeRoleKind::Primary => {
                if let Some(log) = self
                    .primary_log
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
                {
                    let (epoch, head, _) = log.head();
                    let fenced = log.is_fenced();
                    let state = if fenced {
                        ReplicationState::Fenced
                    } else if self.paused.load(Ordering::Acquire) {
                        ReplicationState::Paused
                    } else {
                        ReplicationState::Primary
                    };
                    (fenced, epoch, head, 0, state.as_str().to_owned())
                } else {
                    (
                        false,
                        0,
                        0,
                        0,
                        ReplicationState::Standalone.as_str().to_owned(),
                    )
                }
            }
            NodeRoleKind::Replica => {
                let progress = self
                    .replica_state
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .map(|s| s.snapshot());
                let metrics = self
                    .receiver_metrics
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let (epoch, applied, lag_ms) = if let Some(p) = progress {
                    let lag =
                        if metrics.primary_head_lsn > p.applied_lsn && p.last_applied_unix_ms > 0 {
                            unix_now_ms().saturating_sub(p.last_applied_unix_ms)
                        } else {
                            0
                        };
                    (p.epoch, p.applied_lsn, lag)
                } else {
                    (0, 0, 0)
                };
                (
                    true,
                    epoch,
                    applied,
                    lag_ms,
                    metrics.state.as_str().to_owned(),
                )
            }
        }
    }

    /** Fence this primary if a same-shard peer reports a higher `peer_epoch`. */
    pub(crate) fn fence_if_stale(&self, peer_epoch: u64) {
        if let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            match log.fence_if_stale(peer_epoch) {
                Ok(true) => {
                    ReplicationHookSlot::of(self.context.files().as_ref())
                        .set_fenced_readonly(true);
                    REPL_LOG.write(
                        Level::Warning,
                        None,
                        format_args!(
                            "Primary for shard '{}' fenced by higher peer epoch {peer_epoch}; rejecting further writes",
                            self.shard_id
                        ),
                    );
                }
                Ok(false) => {}
                Err(err) => {
                    REPL_LOG.error(format_args!("Failed to persist fenced state: {err}"));
                }
            }
        }
    }

    /** Handle one replication request on a `HELLO_FLAG_REPLICATION` session. */
    pub(crate) fn handle_request(
        &self,
        session: &mut ReplicationSessionState,
        req: Request<'_>,
    ) -> Result<Vec<u8>, Error> {
        let _apply_guard = self
            .role_apply_lock
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if self.current_role() == NodeRoleKind::Primary {
            session.clear_all(&self.context);
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "node '{}' was promoted to primary for shard '{}' and refuses incoming replication",
                    self.node_id, self.shard_id
                ),
            ));
        }
        let Some(store) = self
            .replica_state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            session.clear_all(&self.context);
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "node '{}' is not configured as a replica and refuses incoming replication",
                    self.node_id
                ),
            ));
        };

        match req {
            Request::ReplHandshake {
                shard_id,
                primary_id,
                epoch,
                head_lsn,
                min_lsn,
            } => {
                let progress = store.accept_handshake(shard_id, epoch)?;
                let needs_bootstrap = (progress.applied_lsn == 0 && head_lsn > 0)
                    || (progress.applied_lsn > 0
                        && min_lsn > 1
                        && progress.applied_lsn.saturating_add(1) < min_lsn)
                    || (progress.applied_lsn > head_lsn);
                {
                    let mut m = self
                        .receiver_metrics
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    m.peer_id = primary_id.to_owned();
                    m.primary_head_lsn = head_lsn;
                    m.state = if needs_bootstrap {
                        ReplicationState::Bootstrapping
                    } else {
                        ReplicationState::Streaming
                    };
                    m.last_error.clear();
                }
                Ok(repl_handshake_response(&ReplHandshakeReply {
                    replica_id: self.node_id.clone(),
                    epoch: progress.epoch,
                    applied_lsn: progress.applied_lsn,
                    needs_bootstrap,
                }))
            }

            Request::ReplEntry {
                epoch,
                lsn,
                ack_durable,
                has_files,
                entry_bytes,
            } => {
                let current = store.snapshot();
                if current.promoted || epoch < current.epoch {
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        format!("fenced stale epoch {epoch} < {}", current.epoch),
                    ));
                }
                if !has_files {
                    if lsn > current.applied_lsn {
                        let entry = ReplicationEntry::decode(entry_bytes)?;
                        self.apply_inline_entry(&entry)?;
                        store.record_applied(epoch, lsn, ack_durable)?;
                    }
                    self.note_receiver_applied(lsn, entry_bytes.len() as u64);
                    return Ok(repl_ack_response(epoch, lsn));
                }
                let entry = ReplicationEntry::decode(entry_bytes)?;
                session.clear_in_flight_entry(&self.context);
                session.in_flight_entry = Some(InFlightEntry {
                    epoch,
                    lsn,
                    entry,
                    staged_dirs: BTreeMap::new(),
                    hasher: Sha256::new(),
                    bytes: entry_bytes.len() as u64,
                });
                Ok(vec![STATUS_OK])
            }

            Request::ReplChunk {
                table_id,
                part_name,
                rel_path,
                offset,
                total_len: _,
                data,
            } => {
                let Some(in_flight) = session.in_flight_entry.as_mut() else {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "received REQUEST_REPL_CHUNK without an active REQUEST_REPL_ENTRY",
                    ));
                };
                in_flight.hasher.update(data);
                in_flight.bytes = in_flight.bytes.saturating_add(data.len() as u64);
                let key = (table_id, part_name.to_owned());
                let (_, full_stage_dir) = match in_flight.staged_dirs.get(&key) {
                    Some(pair) => pair.clone(),
                    None => {
                        let pair = self
                            .context
                            .columnstore_stage_part_dir(table_id, part_name)?;
                        in_flight.staged_dirs.insert(key, pair.clone());
                        pair
                    }
                };
                write_staged_file_chunk(
                    self.context.files().as_ref(),
                    &full_stage_dir,
                    rel_path,
                    offset,
                    data,
                )?;
                Ok(vec![STATUS_OK])
            }

            Request::ReplBlobRef {
                table_id,
                part_name,
                rel_path,
                blob_ref,
            } => {
                validate_replicated_rel_path(rel_path)?;
                let Some(in_flight) = session.in_flight_entry.as_mut() else {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "received REQUEST_REPL_BLOB_REF without an active REQUEST_REPL_ENTRY",
                    ));
                };
                let parsed = decode_remote_blob_ref(blob_ref).ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProtocolError,
                        "malformed RemoteBlobRef payload in REQUEST_REPL_BLOB_REF",
                    )
                })?;
                let key = (table_id, part_name.to_owned());
                let (_, full_stage_dir) = match in_flight.staged_dirs.get(&key) {
                    Some(pair) => pair.clone(),
                    None => {
                        let pair = self
                            .context
                            .columnstore_stage_part_dir(table_id, part_name)?;
                        in_flight.staged_dirs.insert(key, pair.clone());
                        pair
                    }
                };
                let target_path = format!("{full_stage_dir}/{rel_path}");
                let attached = self
                    .context
                    .files()
                    .attach_remote_blob(&target_path, &parsed)?;
                if attached {
                    in_flight.hasher.update(blob_ref);
                    in_flight.bytes = in_flight.bytes.saturating_add(blob_ref.len() as u64);
                    Ok(vec![STATUS_OK, 1])
                } else {
                    Ok(vec![STATUS_OK, 0])
                }
            }

            Request::ReplCommit {
                epoch,
                lsn,
                ack_durable,
                sha256,
            } => {
                let Some(mut in_flight) = session.in_flight_entry.take() else {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "received REQUEST_REPL_COMMIT without an active REQUEST_REPL_ENTRY",
                    ));
                };
                if in_flight.epoch != epoch || in_flight.lsn != lsn {
                    cleanup_staged_dirs(self.context.files().as_ref(), &in_flight.staged_dirs);
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "REQUEST_REPL_COMMIT epoch/lsn mismatch",
                    ));
                }
                let actual: [u8; 32] = in_flight.hasher.finalize().into();
                if actual != sha256 {
                    cleanup_staged_dirs(self.context.files().as_ref(), &in_flight.staged_dirs);
                    return Err(Error::new(
                        ErrorCode::ChecksumDoesntMatch,
                        format!("replicated entry LSN {lsn} SHA-256 mismatch"),
                    ));
                }

                let current = store.snapshot();
                if current.promoted || epoch < current.epoch {
                    cleanup_staged_dirs(self.context.files().as_ref(), &in_flight.staged_dirs);
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        format!(
                            "fenced stale epoch {epoch} < replica epoch {} on ReplCommit",
                            current.epoch
                        ),
                    ));
                }
                if lsn > current.applied_lsn {
                    if let ReplicationEntry::ColumnStoreParts {
                        table_id, parts, ..
                    } = &in_flight.entry
                    {
                        for part in parts {
                            let key = (*table_id, part.name.clone());
                            if let Some((tmp_name, _)) = in_flight.staged_dirs.get(&key).cloned() {
                                if let Err(err) = self.context.apply_replicated_part(
                                    *table_id,
                                    &tmp_name,
                                    &part.name,
                                    ack_durable,
                                ) {
                                    cleanup_staged_dirs(
                                        self.context.files().as_ref(),
                                        &in_flight.staged_dirs,
                                    );
                                    return Err(err);
                                }
                                in_flight.staged_dirs.remove(&key);
                            }
                        }
                    }
                    // Clean up any leftover staged directories not referenced by the entry.
                    cleanup_staged_dirs(self.context.files().as_ref(), &in_flight.staged_dirs);
                    store.record_applied(epoch, lsn, ack_durable)?;
                } else {
                    cleanup_staged_dirs(self.context.files().as_ref(), &in_flight.staged_dirs);
                }
                self.note_receiver_applied(lsn, in_flight.bytes);
                Ok(repl_ack_response(epoch, lsn))
            }

            Request::ReplBootstrapBegin {
                shard_id,
                epoch,
                snapshot_lsn,
                catalog_blob,
            } => {
                store.accept_handshake(shard_id, epoch)?;
                let catalog = decode_bootstrap_catalog(catalog_blob)?;
                session.clear_all(&self.context);
                {
                    let mut m = self
                        .receiver_metrics
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    m.state = ReplicationState::Bootstrapping;
                    m.primary_head_lsn = snapshot_lsn;
                    m.last_error.clear();
                }
                // Durably zero `applied_lsn` BEFORE wiping local databases so any disconnect,
                // crash, or checksum failure before `ReplBootstrapEnd` never leaves empty tables
                // paired with a stale high `applied_lsn`.
                store.reset_for_bootstrap(shard_id, epoch, 0)?;
                self.context.clear_user_databases_for_bootstrap()?;
                for db in &catalog.databases {
                    if !db.eq_ignore_ascii_case("default") {
                        self.context.apply_replicated_ddl(
                            "default",
                            &format!(
                                "CREATE DATABASE IF NOT EXISTS {}",
                                coordinator_sql::quote_identifier(db)
                            ),
                        )?;
                    }
                }
                for func_sql in &catalog.functions {
                    self.context.apply_replicated_ddl("default", func_sql)?;
                }
                for seq in &catalog.sequences {
                    if !seq.owned {
                        self.context
                            .apply_replicated_ddl(&seq.db, &seq.create_sql)?;
                    }
                }
                for table in &catalog.tables {
                    self.context
                        .apply_replicated_ddl(&table.db, &table.create_sql)?;
                }
                for seq in &catalog.sequences {
                    self.context.apply_replicated_sequence_advance(
                        &seq.db,
                        seq.sequence_id,
                        seq.last_value,
                        seq.is_called,
                    )?;
                }
                for (db, view_sql) in &catalog.views {
                    self.context.apply_replicated_ddl(db, view_sql)?;
                }
                for (db, dict_sql) in &catalog.dictionaries {
                    self.context.apply_replicated_ddl(db, dict_sql)?;
                }
                for (db, trig_sql) in &catalog.triggers {
                    self.context.apply_replicated_ddl(db, trig_sql)?;
                }
                for (db, proc_sql) in &catalog.procedures {
                    self.context.apply_replicated_ddl(db, proc_sql)?;
                }

                let catalog_tables: std::collections::HashSet<u128> =
                    catalog.tables.iter().map(|t| t.table_id).collect();
                session.in_flight_bootstrap = Some(InFlightBootstrap {
                    shard_id: shard_id.to_owned(),
                    epoch,
                    snapshot_lsn,
                    catalog_tables,
                    staged_parts: BTreeMap::new(),
                    ready_parts: Vec::new(),
                    memory_buffers: BTreeMap::new(),
                    ready_memory: Vec::new(),
                    memory_buffered_bytes: 0,
                    hasher: Sha256::new(),
                    bytes: catalog_blob.len() as u64,
                });
                Ok(vec![STATUS_OK])
            }

            Request::ReplBootstrapFile {
                kind,
                table_id,
                part_name,
                rel_path,
                offset,
                total_len,
                finish_part,
                data,
            } => {
                let Some(bs) = session.in_flight_bootstrap.as_mut() else {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "received REQUEST_REPL_BOOTSTRAP_FILE without BOOTSTRAP_BEGIN",
                    ));
                };
                if !bs.catalog_tables.contains(&table_id) {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "bootstrap file references unknown table not in bootstrap catalog",
                    ));
                }
                match kind {
                    BOOTSTRAP_KIND_COLUMNSTORE => {
                        bs.hasher.update(data);
                        bs.bytes = bs.bytes.saturating_add(data.len() as u64);
                        let key = (table_id, part_name.to_owned());
                        let (tmp_name, full_stage_dir) = match bs.staged_parts.get(&key) {
                            Some(pair) => pair.clone(),
                            None => {
                                let pair = self
                                    .context
                                    .columnstore_stage_part_dir(table_id, part_name)?;
                                bs.staged_parts.insert(key.clone(), pair.clone());
                                pair
                            }
                        };
                        if !rel_path.is_empty() {
                            write_staged_file_chunk(
                                self.context.files().as_ref(),
                                &full_stage_dir,
                                rel_path,
                                offset,
                                data,
                            )?;
                        }
                        if finish_part {
                            bs.staged_parts.remove(&key);
                            bs.ready_parts.push((
                                table_id,
                                tmp_name,
                                part_name.to_owned(),
                                full_stage_dir,
                            ));
                        }
                        Ok(vec![STATUS_OK])
                    }
                    BOOTSTRAP_KIND_COLUMNSTORE_BLOB_REF => {
                        validate_replicated_rel_path(rel_path)?;
                        let parsed = decode_remote_blob_ref(data).ok_or_else(|| {
                            Error::new(
                                ErrorCode::ProtocolError,
                                "malformed RemoteBlobRef in bootstrap file",
                            )
                        })?;
                        let key = (table_id, part_name.to_owned());
                        let (tmp_name, full_stage_dir) = match bs.staged_parts.get(&key) {
                            Some(pair) => pair.clone(),
                            None => {
                                let pair = self
                                    .context
                                    .columnstore_stage_part_dir(table_id, part_name)?;
                                bs.staged_parts.insert(key.clone(), pair.clone());
                                pair
                            }
                        };
                        let target_path = format!("{full_stage_dir}/{rel_path}");
                        let attached = self
                            .context
                            .files()
                            .attach_remote_blob(&target_path, &parsed)?;
                        if !attached {
                            return Ok(vec![STATUS_OK, 0]);
                        }
                        bs.hasher.update(data);
                        bs.bytes = bs.bytes.saturating_add(data.len() as u64);
                        if finish_part {
                            bs.staged_parts.remove(&key);
                            bs.ready_parts.push((
                                table_id,
                                tmp_name,
                                part_name.to_owned(),
                                full_stage_dir,
                            ));
                        }
                        Ok(vec![STATUS_OK, 1])
                    }
                    BOOTSTRAP_KIND_MEMORYSTORE => {
                        let offset_usize = usize::try_from(offset).map_err(|_| {
                            Error::new(
                                ErrorCode::ProtocolError,
                                "memory bootstrap chunk offset overflows address space",
                            )
                        })?;
                        let end = offset_usize.checked_add(data.len()).ok_or_else(|| {
                            Error::new(
                                ErrorCode::ProtocolError,
                                "memory bootstrap chunk range overflows address space",
                            )
                        })?;
                        if end > MAX_BOOTSTRAP_MEMORY_BYTES
                            || (total_len > 0 && (end as u64) > total_len)
                        {
                            return Err(Error::new(
                                ErrorCode::ProtocolError,
                                format!(
                                    "memory bootstrap chunk end {end} exceeds allowed size (total_len={total_len}, limit={MAX_BOOTSTRAP_MEMORY_BYTES})"
                                ),
                            ));
                        }
                        let existing_len = bs.memory_buffers.get(&table_id).map_or(0, Vec::len);
                        let growth = end.saturating_sub(existing_len);
                        let new_total =
                            bs.memory_buffered_bytes
                                .checked_add(growth)
                                .ok_or_else(|| {
                                    Error::new(
                                        ErrorCode::ProtocolError,
                                        "cumulative memory bootstrap size overflows",
                                    )
                                })?;
                        if new_total > MAX_BOOTSTRAP_MEMORY_BYTES {
                            return Err(Error::new(
                                ErrorCode::ProtocolError,
                                format!(
                                    "cumulative memory bootstrap size {new_total} exceeds limit {MAX_BOOTSTRAP_MEMORY_BYTES}"
                                ),
                            ));
                        }
                        let prealloc = usize::try_from(total_len)
                            .unwrap_or(MAX_BOOTSTRAP_MEMORY_PREALLOC)
                            .min(MAX_BOOTSTRAP_MEMORY_PREALLOC)
                            .min(
                                MAX_BOOTSTRAP_MEMORY_BYTES.saturating_sub(bs.memory_buffered_bytes),
                            );
                        bs.hasher.update(data);
                        bs.bytes = bs.bytes.saturating_add(data.len() as u64);
                        let buf = bs
                            .memory_buffers
                            .entry(table_id)
                            .or_insert_with(|| Vec::with_capacity(prealloc));
                        if buf.len() < end {
                            buf.resize(end, 0);
                            bs.memory_buffered_bytes = new_total;
                        }
                        buf[offset_usize..end].copy_from_slice(data);
                        if finish_part {
                            let bytes = bs.memory_buffers.remove(&table_id).unwrap_or_default();
                            bs.ready_memory.push((table_id, bytes));
                        }
                        Ok(vec![STATUS_OK])
                    }
                    other => Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("unknown bootstrap file kind {other}"),
                    )),
                }
            }

            Request::ReplBootstrapEnd {
                epoch,
                snapshot_lsn,
                sha256,
            } => {
                let Some(mut bs) = session.in_flight_bootstrap.take() else {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "received REQUEST_REPL_BOOTSTRAP_END without BOOTSTRAP_BEGIN",
                    ));
                };
                if bs.epoch != epoch || bs.snapshot_lsn != snapshot_lsn {
                    cleanup_bootstrap_dirs(self.context.files().as_ref(), &bs);
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        "REQUEST_REPL_BOOTSTRAP_END epoch/lsn mismatch",
                    ));
                }
                let actual: [u8; 32] = bs.hasher.clone().finalize().into();
                if actual != sha256 {
                    cleanup_bootstrap_dirs(self.context.files().as_ref(), &bs);
                    return Err(Error::new(
                        ErrorCode::ChecksumDoesntMatch,
                        "bootstrap snapshot SHA-256 mismatch",
                    ));
                }
                let current = store.snapshot();
                if current.promoted || epoch < current.epoch {
                    cleanup_bootstrap_dirs(self.context.files().as_ref(), &bs);
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        format!(
                            "fenced stale epoch {epoch} < replica epoch {} on ReplBootstrapEnd",
                            current.epoch
                        ),
                    ));
                }
                // Only publish staged parts and MemoryStore snapshots AFTER the full stream SHA-256
                // and epoch fencing have been verified so stale or corrupted snapshots are never exposed.
                let ready_parts = std::mem::take(&mut bs.ready_parts);
                let mut iter = ready_parts.into_iter();
                while let Some((table_id, tmp_name, part_name, full_stage_dir)) = iter.next() {
                    if let Err(err) = self
                        .context
                        .apply_replicated_part(table_id, &tmp_name, &part_name, false)
                    {
                        let files = self.context.files();
                        let _ = files.remove_dir(&full_stage_dir);
                        for (_, _, _, remaining_dir) in iter {
                            let _ = files.remove_dir(&remaining_dir);
                        }
                        cleanup_bootstrap_dirs(files.as_ref(), &bs);
                        return Err(err);
                    }
                }
                let ready_memory = std::mem::take(&mut bs.ready_memory);
                for (table_id, bytes) in ready_memory {
                    if let Err(err) = self.context.import_memorystore_snapshot(table_id, &bytes) {
                        cleanup_bootstrap_dirs(self.context.files().as_ref(), &bs);
                        return Err(err);
                    }
                }
                cleanup_staged_dirs(self.context.files().as_ref(), &bs.staged_parts);
                store.reset_for_bootstrap(&bs.shard_id, epoch, snapshot_lsn)?;
                self.note_receiver_applied(snapshot_lsn, bs.bytes);
                Ok(repl_ack_response(epoch, snapshot_lsn))
            }

            _ => Err(Error::new(
                ErrorCode::ProtocolError,
                "unexpected request kind on replication session",
            )),
        }
    }

    fn apply_inline_entry(&self, entry: &ReplicationEntry) -> Result<(), Error> {
        match entry {
            ReplicationEntry::Ddl { db, sql } => self.context.apply_replicated_ddl(db, sql),
            ReplicationEntry::ColumnStoreParts { parts, .. } => {
                if parts.is_empty() {
                    Ok(())
                } else {
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        "non-empty ColumnStoreParts sent without file chunks",
                    ))
                }
            }
            ReplicationEntry::ColumnStoreTruncate { table_id, .. } => {
                self.context.apply_replicated_truncate(*table_id)
            }
            ReplicationEntry::ColumnStoreDropPartition {
                table_id,
                partition_id,
                ..
            } => self
                .context
                .columnstore_drop_partition(*table_id, partition_id),
            ReplicationEntry::MemoryStoreFrame {
                table_id,
                sequence,
                frame_bytes,
                ..
            } => self
                .context
                .apply_replicated_memorystore_frame(*table_id, *sequence, frame_bytes)
                .map(|_| ()),
            ReplicationEntry::MemoryStoreGroup { frames, .. } => self
                .context
                .apply_replicated_memorystore_group(frames)
                .map(|_| ()),
            ReplicationEntry::SequenceAdvance {
                db,
                sequence_id,
                last_value,
                is_called,
            } => self.context.apply_replicated_sequence_advance(
                db,
                *sequence_id,
                *last_value,
                *is_called,
            ),
        }
    }

    fn note_receiver_applied(&self, lsn: u64, bytes: u64) {
        let mut m = self
            .receiver_metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        m.state = ReplicationState::Streaming;
        m.primary_head_lsn = m.primary_head_lsn.max(lsn);
        m.bytes_received = m.bytes_received.saturating_add(bytes);
        m.last_ack_at = Some(unix_now_secs());
        m.last_error.clear();
    }

    /** Primary background loop streaming entries & snapshots to one replica endpoint. */
    fn run_sender_loop(&self, endpoint: NodeEndpoint, gen_stop: Arc<AtomicBool>) {
        let mut backoff_ms = 100u64;
        while !self.stop.load(Ordering::Acquire) && !gen_stop.load(Ordering::Acquire) {
            if self.paused.load(Ordering::Acquire) {
                self.acks
                    .set_state(&endpoint.id, ReplicationState::Paused, "");
                thread::sleep(Duration::from_millis(50));
                continue;
            }
            let Some(log) = self
                .primary_log
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
            else {
                thread::sleep(Duration::from_millis(100));
                continue;
            };
            if log.is_fenced() {
                self.acks
                    .set_state(&endpoint.id, ReplicationState::Fenced, "primary is fenced");
                thread::sleep(Duration::from_millis(200));
                continue;
            }

            self.acks
                .set_state(&endpoint.id, ReplicationState::Connecting, "");
            match self.stream_to_replica(&endpoint, &log, &gen_stop) {
                Ok(()) => {
                    backoff_ms = 100;
                }
                Err(err) => {
                    if self.stop.load(Ordering::Acquire) || gen_stop.load(Ordering::Acquire) {
                        // A newer sender generation or demotion has already retired this worker;
                        // do not clobber the active generation's `AckTracker` state.
                        break;
                    }
                    if err.error_code() == ErrorCode::ReadOnly
                        && (err.message().contains("fenced stale primary")
                            || err.message().contains("fenced stale epoch")
                            || err.message().contains("promoted to primary"))
                    {
                        let (cur_epoch, _, _) = log.head();
                        self.fence_if_stale(cur_epoch.saturating_add(1));
                        self.acks
                            .set_state(&endpoint.id, ReplicationState::Fenced, err.message());
                        thread::sleep(Duration::from_millis(500));
                        continue;
                    }
                    self.acks
                        .set_state(&endpoint.id, ReplicationState::Error, err.message());
                    REPL_LOG.write(
                        Level::Debug,
                        None,
                        format_args!(
                            "Replication stream to '{}' ({}) interrupted: {err}",
                            endpoint.id, endpoint.address
                        ),
                    );
                    let slept = backoff_ms.min(2_000);
                    backoff_ms = (backoff_ms * 2).min(2_000);
                    let deadline = Instant::now() + Duration::from_millis(slept);
                    while !self.stop.load(Ordering::Acquire)
                        && !gen_stop.load(Ordering::Acquire)
                        && Instant::now() < deadline
                    {
                        thread::sleep(Duration::from_millis(25));
                    }
                }
            }
        }
    }

    fn stream_to_replica(
        &self,
        endpoint: &NodeEndpoint,
        log: &ReplicationLog,
        gen_stop: &AtomicBool,
    ) -> Result<(), Error> {
        let mut conn = ReplClientConn::connect(endpoint)?;
        let (epoch, head_lsn, min_lsn) = log.head();
        let reply = conn.handshake(&self.shard_id, &self.node_id, epoch, head_lsn, min_lsn)?;
        if reply.epoch > epoch {
            self.fence_if_stale(reply.epoch);
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "replica '{}' reported higher epoch {} > local epoch {epoch} (fenced)",
                    endpoint.id, reply.epoch
                ),
            ));
        }

        // Also bootstrap if replica has applied_lsn=0 and primary already had user catalog
        // objects (tables, functions, sequences, views, non-default databases, etc.) before
        // the replication log started.
        let has_preexisting_catalog = if reply.applied_lsn == 0 && head_lsn == 0 {
            let cat = self.context.export_bootstrap_catalog()?;
            !cat.tables.is_empty()
                || !cat.functions.is_empty()
                || !cat.sequences.is_empty()
                || !cat.views.is_empty()
                || !cat.dictionaries.is_empty()
                || !cat.triggers.is_empty()
                || !cat.procedures.is_empty()
                || cat
                    .databases
                    .iter()
                    .any(|db| !db.eq_ignore_ascii_case("default"))
        } else {
            false
        };
        let mut cursor_lsn = if reply.needs_bootstrap || has_preexisting_catalog {
            if has_preexisting_catalog && log.head().1 == 0 {
                // Advance the primary replication log to LSN >= 1 with a no-op checkpoint record
                // before taking the bootstrap snapshot. Otherwise the replica would persist
                // `applied_lsn = 0` and every subsequent reconnect before a new write would
                // trigger a redundant full re-bootstrap loop.
                log.append(
                    ReplicationEntry::ColumnStoreParts {
                        db: String::new(),
                        table_id: 0,
                        parts: Vec::new(),
                        replace_range: None,
                    },
                    true,
                )?;
            }
            self.acks
                .set_state(&endpoint.id, ReplicationState::Bootstrapping, "");
            let snap_lsn = self.run_online_bootstrap(&mut conn, endpoint, log)?;
            self.acks.record_ack(&endpoint.id, epoch, snap_lsn, None);
            snap_lsn
        } else {
            self.acks
                .record_ack(&endpoint.id, epoch, reply.applied_lsn, None);
            reply.applied_lsn
        };

        let ack_durable = self.config.ack_level == AckLevel::Durable;
        let mut last_gc = Instant::now();

        while !self.stop.load(Ordering::Acquire)
            && !gen_stop.load(Ordering::Acquire)
            && !self.paused.load(Ordering::Acquire)
            && !log.is_fenced()
        {
            if last_gc.elapsed() >= Duration::from_secs(5) {
                let _ = log.gc(
                    self.acks.min_streaming_acked_lsn(),
                    self.config.max_log_bytes,
                    self.config.log_retention_sec,
                );
                last_gc = Instant::now();
            }

            let next = log.wait_for_next(cursor_lsn, Duration::from_millis(100), || {
                self.stop.load(Ordering::Acquire)
                    || gen_stop.load(Ordering::Acquire)
                    || self.paused.load(Ordering::Acquire)
            })?;
            let Some(rec) = next else {
                // Check if log was GC'd past cursor_lsn while paused or delayed.
                let (_, cur_head, cur_min) = log.head();
                if cur_head > cursor_lsn && cur_min > cursor_lsn.saturating_add(1) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        "replication log advanced past cursor; restarting for bootstrap",
                    ));
                }
                continue;
            };

            let (ack_epoch, ack_lsn, bytes_sent) =
                self.send_record(&mut conn, &rec, ack_durable)?;
            self.acks
                .note_sent(&endpoint.id, rec.epoch, rec.lsn, bytes_sent);
            self.acks
                .record_ack(&endpoint.id, ack_epoch, ack_lsn, Some(rec.timestamp_ms));
            cursor_lsn = rec.lsn;
        }
        Ok(())
    }

    fn send_record(
        &self,
        conn: &mut ReplClientConn,
        rec: &LogRecord,
        ack_durable: bool,
    ) -> Result<(u64, u64, u64), Error> {
        match &rec.entry {
            ReplicationEntry::ColumnStoreParts {
                db,
                table_id,
                parts,
                replace_range,
            } => {
                // Pin snapshots so active parts stay readable during file streaming.
                let _pin = self.context.files().snapshots().pin();
                let mut resolved_parts: Vec<PartRef> = Vec::new();
                let mut resolved_files: Vec<(String, Vec<(String, u64)>)> = Vec::new();
                let mut seen_names: HashSet<String> = HashSet::new();

                for part in parts {
                    if let Ok(files) = self.context.columnstore_part_files(*table_id, &part.name) {
                        if seen_names.insert(part.name.clone()) {
                            resolved_parts.push(part.clone());
                            resolved_files.push((part.name.clone(), files));
                        }
                    } else if let Some(covering) = self.context.columnstore_find_covering_part(
                        *table_id,
                        &part.partition_id,
                        part.min_block,
                        part.max_block,
                    )? {
                        // Merge Coalescing: original part was already merged; send covering part!
                        if seen_names.insert(covering.name.clone())
                            && let Ok(files) = self
                                .context
                                .columnstore_part_files(*table_id, &covering.name)
                        {
                            resolved_parts.push(covering.clone());
                            resolved_files.push((covering.name, files));
                        }
                    }
                }

                let effective_entry = ReplicationEntry::ColumnStoreParts {
                    db: db.clone(),
                    table_id: *table_id,
                    parts: resolved_parts,
                    replace_range: *replace_range,
                };
                let encoded = effective_entry.encode();
                if resolved_files.is_empty() {
                    let (e, l) =
                        conn.send_inline_entry(rec.epoch, rec.lsn, ack_durable, &encoded)?;
                    return Ok((e, l, encoded.len() as u64));
                }

                conn.begin_entry_with_files(rec.epoch, rec.lsn, ack_durable, &encoded)?;
                let mut hasher = Sha256::new();
                let mut total_bytes = encoded.len() as u64;
                let max_chunk = (conn.max_message_size / 2).clamp(4096, STREAM_CHUNK_BYTES);
                let mut buf = vec![0u8; max_chunk];

                for (part_name, files) in &resolved_files {
                    for (rel_path, total_len) in files {
                        let full = self
                            .context
                            .columnstore_part_file_path(*table_id, part_name, rel_path)?;
                        // Zero-copy shared-bucket fast path: send only the compact RemoteBlobRef
                        // (~80 bytes) when both primary and replica share the same S3/R2 bucket.
                        if let Some(blob_ref) = self.context.files().remote_blob_ref(&full)? {
                            let encoded_ref = encode_remote_blob_ref(&blob_ref);
                            if conn.send_blob_ref(*table_id, part_name, rel_path, &encoded_ref)? {
                                hasher.update(&encoded_ref);
                                total_bytes += encoded_ref.len() as u64;
                                continue;
                            }
                        }
                        let file = self.context.files().open_read(&full)?;
                        if *total_len == 0 {
                            conn.send_chunk(*table_id, part_name, rel_path, 0, 0, &[])?;
                            continue;
                        }
                        let mut offset = 0u64;
                        while offset < *total_len {
                            let to_read = ((*total_len - offset) as usize).min(buf.len());
                            file.read_exact_at(&mut buf[..to_read], offset)?;
                            let slice = &buf[..to_read];
                            hasher.update(slice);
                            conn.send_chunk(
                                *table_id, part_name, rel_path, offset, *total_len, slice,
                            )?;
                            offset += to_read as u64;
                            total_bytes += to_read as u64;
                        }
                    }
                }
                let digest: [u8; 32] = hasher.finalize().into();
                let (e, l) = conn.commit_entry(rec.epoch, rec.lsn, ack_durable, &digest)?;
                Ok((e, l, total_bytes))
            }
            _ => {
                let encoded = rec.entry.encode();
                let (e, l) = conn.send_inline_entry(rec.epoch, rec.lsn, ack_durable, &encoded)?;
                Ok((e, l, encoded.len() as u64))
            }
        }
    }

    /** Stream a consistent live snapshot (catalog + ColumnStore parts + MemoryStore images) to a replica. */
    fn run_online_bootstrap(
        &self,
        conn: &mut ReplClientConn,
        endpoint: &NodeEndpoint,
        log: &ReplicationLog,
    ) -> Result<u64, Error> {
        let _pin = self.context.files().snapshots().pin();
        let (snap_epoch, snap_lsn, _) = log.head();
        let catalog = self.context.export_bootstrap_catalog()?;
        let catalog_blob = encode_bootstrap_catalog(&catalog);

        conn.bootstrap_begin(&self.shard_id, snap_epoch, snap_lsn, &catalog_blob)?;
        let mut hasher = Sha256::new();
        let mut throttler = BandwidthThrottler::new(self.config.max_bootstrap_bytes_per_sec);
        let max_chunk = (conn.max_message_size / 2).clamp(4096, STREAM_CHUNK_BYTES);
        let mut buf = vec![0u8; max_chunk];
        let mut total_bytes = catalog_blob.len() as u64;

        for table in &catalog.tables {
            match self.context.bootstrap_mode_for_engine(&table.engine_name) {
                ReplicationBootstrapMode::PartFiles => {
                    let parts = self.context.columnstore_active_parts(table.table_id)?;
                    for part in parts {
                        let Ok(files) = self
                            .context
                            .columnstore_part_files(table.table_id, &part.name)
                        else {
                            continue;
                        };
                        if files.is_empty() {
                            continue;
                        }
                        let last_file_idx = files.len() - 1;
                        for (file_idx, (rel_path, total_len)) in files.iter().enumerate() {
                            let is_last_file = file_idx == last_file_idx;
                            let full = self.context.columnstore_part_file_path(
                                table.table_id,
                                &part.name,
                                rel_path,
                            )?;
                            // Zero-copy online bootstrap fast path for shared-bucket S3/R2 parts.
                            if let Some(blob_ref) = self.context.files().remote_blob_ref(&full)? {
                                let encoded_ref = encode_remote_blob_ref(&blob_ref);
                                if conn.bootstrap_blob_ref(
                                    table.table_id,
                                    &part.name,
                                    rel_path,
                                    *total_len,
                                    is_last_file,
                                    &encoded_ref,
                                )? {
                                    hasher.update(&encoded_ref);
                                    total_bytes += encoded_ref.len() as u64;
                                    continue;
                                }
                            }
                            let file = self.context.files().open_read(&full)?;
                            if *total_len == 0 {
                                conn.bootstrap_file(
                                    BOOTSTRAP_KIND_COLUMNSTORE,
                                    table.table_id,
                                    &part.name,
                                    rel_path,
                                    0,
                                    0,
                                    is_last_file,
                                    &[],
                                )?;
                                continue;
                            }
                            let mut offset = 0u64;
                            while offset < *total_len {
                                let to_read = ((*total_len - offset) as usize).min(buf.len());
                                file.read_exact_at(&mut buf[..to_read], offset)?;
                                let slice = &buf[..to_read];
                                let is_last_chunk = offset + to_read as u64 >= *total_len;
                                hasher.update(slice);
                                conn.bootstrap_file(
                                    BOOTSTRAP_KIND_COLUMNSTORE,
                                    table.table_id,
                                    &part.name,
                                    rel_path,
                                    offset,
                                    *total_len,
                                    is_last_file && is_last_chunk,
                                    slice,
                                )?;
                                offset += to_read as u64;
                                total_bytes += to_read as u64;
                                throttler.account(to_read as u64);
                            }
                        }
                    }
                }
                ReplicationBootstrapMode::Snapshot => {
                    let snap_bytes = self.context.export_memorystore_snapshot(table.table_id)?;
                    let total_len = snap_bytes.len() as u64;
                    let mut offset = 0usize;
                    while offset < snap_bytes.len() {
                        let end = (offset + max_chunk).min(snap_bytes.len());
                        let slice = &snap_bytes[offset..end];
                        let is_last = end >= snap_bytes.len();
                        hasher.update(slice);
                        conn.bootstrap_file(
                            BOOTSTRAP_KIND_MEMORYSTORE,
                            table.table_id,
                            "",
                            "memory.bin",
                            offset as u64,
                            total_len,
                            is_last,
                            slice,
                        )?;
                        total_bytes += slice.len() as u64;
                        throttler.account(slice.len() as u64);
                        offset = end;
                    }
                }
                ReplicationBootstrapMode::None => {}
            }
        }

        let digest: [u8; 32] = hasher.finalize().into();
        let (_ack_epoch, applied_lsn) = conn.bootstrap_end(snap_epoch, snap_lsn, &digest)?;
        self.acks
            .note_sent(&endpoint.id, snap_epoch, applied_lsn, total_bytes);
        REPL_LOG.information(format_args!(
            "Completed online bootstrap for replica '{}' at epoch={snap_epoch} lsn={applied_lsn} ({total_bytes} bytes)",
            endpoint.id
        ));
        Ok(applied_lsn)
    }
}

impl Drop for ReplicationService {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            log.notify_all();
        }
        let handles =
            std::mem::take(&mut *self.senders.lock().unwrap_or_else(PoisonError::into_inner));
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl ReplicationSource for ReplicationService {
    fn snapshot(&self) -> Vec<SystemReplicationStatus> {
        let role = *self.role.read().unwrap_or_else(PoisonError::into_inner);
        match role {
            NodeRoleKind::Primary => {
                let head_lsn = self
                    .primary_log
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .map_or(0, |l| l.head().1);
                self.acks
                    .snapshot_rows(&self.shard_id, head_lsn)
                    .into_iter()
                    .map(|r| SystemReplicationStatus {
                        shard_id: r.shard_id,
                        peer_id: r.peer_id,
                        role: r.role,
                        state: r.state.as_str().to_owned(),
                        epoch: r.epoch,
                        head_lsn: r.head_lsn,
                        sent_lsn: r.sent_lsn,
                        acked_lsn: r.acked_lsn,
                        applied_lsn: r.applied_lsn,
                        lag_lsn: r.lag_lsn,
                        lag_ms: r.lag_ms,
                        bytes_sent: r.bytes_sent,
                        last_ack_at: r.last_ack_at,
                        last_error: r.last_error,
                    })
                    .collect()
            }
            NodeRoleKind::Replica => {
                let p = self
                    .replica_state
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .map(|s| s.snapshot());
                let m = self
                    .receiver_metrics
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let (epoch, applied, lag_ms) = match p {
                    Some(p) => {
                        let lag =
                            if m.primary_head_lsn > p.applied_lsn && p.last_applied_unix_ms > 0 {
                                unix_now_ms().saturating_sub(p.last_applied_unix_ms)
                            } else {
                                0
                            };
                        (p.epoch, p.applied_lsn, lag)
                    }
                    None => (0, 0, 0),
                };
                vec![SystemReplicationStatus {
                    shard_id: self.shard_id.clone(),
                    peer_id: m.peer_id,
                    role: "replica".to_owned(),
                    state: m.state.as_str().to_owned(),
                    epoch,
                    head_lsn: m.primary_head_lsn,
                    sent_lsn: applied,
                    acked_lsn: applied,
                    applied_lsn: applied,
                    lag_lsn: m.primary_head_lsn.saturating_sub(applied),
                    lag_ms,
                    bytes_sent: m.bytes_received,
                    last_ack_at: m.last_ack_at,
                    last_error: m.last_error,
                }]
            }
        }
    }
}

impl ReplicationAdmin for ReplicationService {
    fn sync_replica(&self) -> Result<(), Error> {
        let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Ok(());
        };
        if self.acks.peer_count() == 0 {
            return Ok(());
        }
        let (epoch, head_lsn, _) = log.head();
        let timeout = Duration::from_millis(self.config.sync_timeout_ms.max(5_000));
        self.acks.wait_all_caught_up(epoch, head_lsn, timeout)
    }

    fn pause_replication(&self) -> Result<(), Error> {
        self.paused.store(true, Ordering::Release);
        if let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            log.notify_all();
        }
        Ok(())
    }

    fn resume_replication(&self) -> Result<(), Error> {
        self.paused.store(false, Ordering::Release);
        if let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            log.notify_all();
        }
        Ok(())
    }

    fn promote_replica(&self) -> Result<(), Error> {
        let _role_guard = self
            .role_apply_lock
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let current_role = *self.role.read().unwrap_or_else(PoisonError::into_inner);
        if current_role == NodeRoleKind::Primary {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "server is already a primary",
            ));
        }
        let Some(store) = self
            .replica_state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "replica state is not initialized",
            ));
        };
        let (new_epoch, base_lsn) = store.promote()?;
        let log = Arc::new(ReplicationLog::open(&self.data_dir, &self.shard_id, 1)?);
        let (cur_epoch, cur_head) = log.head_pair();
        if cur_epoch < new_epoch || log.is_fenced() || cur_head < base_lsn {
            log.promote_to(new_epoch, base_lsn)?;
        }
        let sink = Arc::new(PrimaryLogSink {
            log: Arc::clone(&log),
            context: Arc::clone(&self.context),
            sync_log: self.config.mode == ReplicationMode::SemiSync,
            metastore_owns_ddl: Arc::clone(&self.metastore_owns_ddl),
        });
        let hook_slot = ReplicationHookSlot::of(self.context.files().as_ref());
        hook_slot.set_sink(Some(sink));
        hook_slot.set_replica_readonly(false);
        hook_slot.set_fenced_readonly(false);
        self.context.files().set_remote_gc_enabled(true);

        *self
            .primary_log
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(log);
        *self.role.write().unwrap_or_else(PoisonError::into_inner) = NodeRoleKind::Primary;

        REPL_LOG.information(format_args!(
            "Promoted replica '{}' to primary for shard '{}' at epoch={new_epoch} (base_lsn={base_lsn})",
            self.node_id, self.shard_id
        ));
        Ok(())
    }

    fn wait_semi_sync(&self, target_lsn: u64) -> Result<(), Error> {
        if self.config.mode != ReplicationMode::SemiSync
            || self.config.min_sync_replicas == 0
            || self.acks.peer_count() == 0
            || target_lsn == 0
        {
            return Ok(());
        }
        let Some(log) = self
            .primary_log
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Ok(());
        };
        let (epoch, _, _) = log.head();
        let timeout = Duration::from_millis(self.config.sync_timeout_ms);
        match self
            .acks
            .wait_for_quorum(epoch, target_lsn, self.config.min_sync_replicas, timeout)
        {
            Ok(()) => Ok(()),
            Err(err) => match self.config.on_sync_timeout {
                OnSyncTimeout::Fail => Err(err),
                OnSyncTimeout::DegradeToAsync => {
                    REPL_LOG.write(
                        Level::Warning,
                        None,
                        format_args!(
                            "semi_sync wait for LSN {target_lsn} timed out; degrading to async: {err}"
                        ),
                    );
                    Ok(())
                }
            },
        }
    }
}

trait LogHeadPair {
    fn head_pair(&self) -> (u64, u64);
}
impl LogHeadPair for ReplicationLog {
    fn head_pair(&self) -> (u64, u64) {
        let (e, h, _) = self.head();
        (e, h)
    }
}

// ---------------------------------------------------------------------------
// Per-connection staging state on the Replica server
// ---------------------------------------------------------------------------

struct InFlightEntry {
    epoch: u64,
    lsn: u64,
    entry: ReplicationEntry,
    staged_dirs: BTreeMap<(u128, String), (String, String)>,
    hasher: Sha256,
    bytes: u64,
}

struct InFlightBootstrap {
    shard_id: String,
    epoch: u64,
    snapshot_lsn: u64,
    catalog_tables: std::collections::HashSet<u128>,
    staged_parts: BTreeMap<(u128, String), (String, String)>,
    ready_parts: Vec<(u128, String, String, String)>,
    memory_buffers: BTreeMap<u128, Vec<u8>>,
    ready_memory: Vec<(u128, Vec<u8>)>,
    memory_buffered_bytes: usize,
    hasher: Sha256,
    bytes: u64,
}

fn cleanup_bootstrap_dirs(files: &dyn coordinator_files::FileStore, bs: &InFlightBootstrap) {
    cleanup_staged_dirs(files, &bs.staged_parts);
    for (_, _, _, full_dir) in &bs.ready_parts {
        let _ = files.remove_dir(full_dir);
    }
}

/** Per-TCP-connection staging state held by `server.rs` for `HELLO_FLAG_REPLICATION` sessions. */
#[derive(Default)]
pub(crate) struct ReplicationSessionState {
    in_flight_entry: Option<InFlightEntry>,
    in_flight_bootstrap: Option<InFlightBootstrap>,
}

impl ReplicationSessionState {
    pub(crate) fn clear_all(&mut self, context: &ServerContext) {
        self.clear_in_flight_entry(context);
        if let Some(bs) = self.in_flight_bootstrap.take() {
            cleanup_bootstrap_dirs(context.files().as_ref(), &bs);
        }
    }

    fn clear_in_flight_entry(&mut self, context: &ServerContext) {
        if let Some(entry) = self.in_flight_entry.take() {
            cleanup_staged_dirs(context.files().as_ref(), &entry.staged_dirs);
        }
    }
}

fn cleanup_staged_dirs(
    files: &dyn coordinator_files::FileStore,
    dirs: &BTreeMap<(u128, String), (String, String)>,
) {
    for (_, full_dir) in dirs.values() {
        let _ = files.remove_dir(full_dir);
    }
}

/**
 * Validate that a replicated part file `rel_path` stays strictly inside its staged directory.
 *
 * # Errors
 *
 * Returns [`ErrorCode::ProtocolError`] if `rel_path` is empty, absolute, contains a NUL byte or
 * backslash, or includes a `.`, `..`, or empty path segment.
 */
fn validate_replicated_rel_path(rel_path: &str) -> Result<(), Error> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\\')
        || rel_path.contains('\0')
        || rel_path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("invalid replicated relative path '{rel_path}'"),
        ));
    }
    Ok(())
}

fn write_staged_file_chunk(
    files: &dyn coordinator_files::FileStore,
    full_stage_dir: &str,
    rel_path: &str,
    offset: u64,
    data: &[u8],
) -> Result<(), Error> {
    validate_replicated_rel_path(rel_path)?;
    let full_path = format!("{full_stage_dir}/{rel_path}");
    if let Some((parent, _)) = rel_path.rsplit_once('/') {
        let parent_dir = format!("{full_stage_dir}/{parent}");
        files.create_dir(&parent_dir)?;
    }
    let file = if offset == 0 {
        files.create(&full_path)?
    } else if files.exists(&full_path)? {
        files.open(&full_path)?
    } else {
        files.create(&full_path)?
    };
    if !data.is_empty() {
        file.write_all_at(data, offset)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Native TCP/TLS replication client connection (used by ReplicationSender)
// ---------------------------------------------------------------------------

struct ReplClientConn {
    stream: ClientStream,
    max_message_size: usize,
    label: String,
}

impl ReplClientConn {
    fn connect(endpoint: &NodeEndpoint) -> Result<Self, Error> {
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let (user, password): (&str, &str) = match &endpoint.auth {
            NodeAuth::Secret(secret) => (NODE_AUTH_USER, secret.as_str()),
            NodeAuth::UserPassword { user, password } => {
                (user.as_str(), password.as_deref().unwrap_or(""))
            }
            NodeAuth::Anonymous => ("default", ""),
        };
        let attempt = |use_legacy_v23: bool| -> Result<Self, Error> {
            let mut stream = connect_endpoint_stream(endpoint)?;
            let metadata = ClientMetadata {
                os_user: "",
                client_hostname: "",
                client_agent: "coordinator-replication",
                client_revision: u64::from(if use_legacy_v23 { 23 } else { PROTOCOL_VERSION }),
            };
            let write_res = if use_legacy_v23 {
                write_hello_v23_with_flags(
                    &mut stream,
                    HELLO_FLAG_LOCAL_ONLY | HELLO_FLAG_REPLICATION,
                    "coordinator-replication",
                    VERSION,
                    user,
                    password,
                    "default",
                    metadata,
                )
            } else {
                write_hello_with_flags(
                    &mut stream,
                    HELLO_FLAG_LOCAL_ONLY | HELLO_FLAG_REPLICATION,
                    "coordinator-replication",
                    VERSION,
                    user,
                    password,
                    "default",
                    metadata,
                )
            };
            write_res.map_err(|e| {
                Error::new(
                    ErrorCode::IoError,
                    format!("replica {label} HELLO write: {e}"),
                )
            })?;

            let frame = read_frame_with_limit(&mut stream, MAX_FRAME)
                .map_err(|e| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("replica {label} HELLO read: {e}"),
                    )
                })?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("replica {label} closed connection during HELLO"),
                    )
                })?;
            let body = unpack_ok(&frame, &label)?;
            let hello = decode_hello(body).ok_or_else(|| {
                Error::new(
                    ErrorCode::ProtocolError,
                    format!("replica {label} sent invalid HELLO response"),
                )
            })?;
            if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&hello.protocol) {
                return Err(Error::new(
                    ErrorCode::IncompatibleProtocolVersion,
                    format!(
                        "replica {label} speaks protocol {} (supported {MIN_PROTOCOL_VERSION}..={PROTOCOL_VERSION})",
                        hello.protocol
                    ),
                ));
            }

            let advertised = usize::try_from(hello.max_message_size).unwrap_or(MAX_PEER_FRAME_CAP);
            let max_message_size = if advertised == 0 {
                MAX_FRAME
            } else {
                advertised.min(MAX_PEER_FRAME_CAP)
            };
            Ok(Self {
                stream,
                max_message_size,
                label: label.clone(),
            })
        };

        match attempt(false) {
            Ok(conn) => Ok(conn),
            Err(err)
                if err.error_code() == ErrorCode::ProtocolError
                    && MIN_PROTOCOL_VERSION < PROTOCOL_VERSION =>
            {
                attempt(true)
            }
            Err(err) => Err(err),
        }
    }

    fn read_ok_body(&mut self, op: &str) -> Result<Vec<u8>, Error> {
        let frame = read_frame_with_limit(&mut self.stream, self.max_message_size)
            .map_err(|e| {
                Error::new(
                    ErrorCode::IoError,
                    format!("replica {} {op}: {e}", self.label),
                )
            })?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("replica {} closed connection during {op}", self.label),
                )
            })?;
        Ok(unpack_ok(&frame, &self.label)?.to_vec())
    }

    fn handshake(
        &mut self,
        shard_id: &str,
        primary_id: &str,
        epoch: u64,
        head_lsn: u64,
        min_lsn: u64,
    ) -> Result<ReplHandshakeReply, Error> {
        write_repl_handshake(
            &mut self.stream,
            shard_id,
            primary_id,
            epoch,
            head_lsn,
            min_lsn,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl handshake: {e}")))?;
        let body = self.read_ok_body("handshake")?;
        decode_repl_handshake_response(&body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("replica {} sent invalid handshake response", self.label),
            )
        })
    }

    fn send_inline_entry(
        &mut self,
        epoch: u64,
        lsn: u64,
        ack_durable: bool,
        entry_bytes: &[u8],
    ) -> Result<(u64, u64), Error> {
        write_repl_entry(
            &mut self.stream,
            epoch,
            lsn,
            ack_durable,
            false,
            entry_bytes,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl entry: {e}")))?;
        let body = self.read_ok_body("entry")?;
        decode_repl_ack(&body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("replica {} sent invalid entry ACK", self.label),
            )
        })
    }

    fn begin_entry_with_files(
        &mut self,
        epoch: u64,
        lsn: u64,
        ack_durable: bool,
        entry_bytes: &[u8],
    ) -> Result<(), Error> {
        write_repl_entry(
            &mut self.stream,
            epoch,
            lsn,
            ack_durable,
            true,
            entry_bytes,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl entry header: {e}")))?;
        let _ = self.read_ok_body("entry header")?;
        Ok(())
    }

    fn send_chunk(
        &mut self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
        offset: u64,
        total_len: u64,
        data: &[u8],
    ) -> Result<(), Error> {
        write_repl_chunk(
            &mut self.stream,
            table_id,
            part_name,
            rel_path,
            offset,
            total_len,
            data,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl chunk: {e}")))?;
        let _ = self.read_ok_body("chunk")?;
        Ok(())
    }

    fn send_blob_ref(
        &mut self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
        blob_ref: &[u8],
    ) -> Result<bool, Error> {
        write_repl_blob_ref(
            &mut self.stream,
            table_id,
            part_name,
            rel_path,
            blob_ref,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl blob ref: {e}")))?;
        let body = self.read_ok_body("blob ref")?;
        Ok(body.first().copied() == Some(1))
    }

    fn commit_entry(
        &mut self,
        epoch: u64,
        lsn: u64,
        ack_durable: bool,
        sha256: &[u8; 32],
    ) -> Result<(u64, u64), Error> {
        write_repl_commit(
            &mut self.stream,
            epoch,
            lsn,
            ack_durable,
            sha256,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send repl commit: {e}")))?;
        let body = self.read_ok_body("commit")?;
        decode_repl_ack(&body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("replica {} sent invalid commit ACK", self.label),
            )
        })
    }

    fn bootstrap_begin(
        &mut self,
        shard_id: &str,
        epoch: u64,
        snapshot_lsn: u64,
        catalog_blob: &[u8],
    ) -> Result<(), Error> {
        write_repl_bootstrap_begin(
            &mut self.stream,
            shard_id,
            epoch,
            snapshot_lsn,
            catalog_blob,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send bootstrap begin: {e}")))?;
        let _ = self.read_ok_body("bootstrap begin")?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn bootstrap_file(
        &mut self,
        kind: u8,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
        offset: u64,
        total_len: u64,
        finish_part: bool,
        data: &[u8],
    ) -> Result<(), Error> {
        write_repl_bootstrap_file(
            &mut self.stream,
            kind,
            table_id,
            part_name,
            rel_path,
            offset,
            total_len,
            finish_part,
            data,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send bootstrap file: {e}")))?;
        let _ = self.read_ok_body("bootstrap file")?;
        Ok(())
    }

    fn bootstrap_blob_ref(
        &mut self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
        total_len: u64,
        finish_part: bool,
        blob_ref: &[u8],
    ) -> Result<bool, Error> {
        write_repl_bootstrap_file(
            &mut self.stream,
            BOOTSTRAP_KIND_COLUMNSTORE_BLOB_REF,
            table_id,
            part_name,
            rel_path,
            0,
            total_len,
            finish_part,
            blob_ref,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send bootstrap blob ref: {e}")))?;
        let body = self.read_ok_body("bootstrap blob ref")?;
        Ok(body.first().copied() == Some(1))
    }

    fn bootstrap_end(
        &mut self,
        epoch: u64,
        snapshot_lsn: u64,
        sha256: &[u8; 32],
    ) -> Result<(u64, u64), Error> {
        write_repl_bootstrap_end(
            &mut self.stream,
            epoch,
            snapshot_lsn,
            sha256,
            self.max_message_size,
        )
        .map_err(|e| Error::new(ErrorCode::IoError, format!("send bootstrap end: {e}")))?;
        let body = self.read_ok_body("bootstrap end")?;
        decode_repl_ack(&body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("replica {} sent invalid bootstrap end ACK", self.label),
            )
        })
    }
}

fn unpack_ok<'a>(frame: &'a [u8], label: &str) -> Result<&'a [u8], Error> {
    let Some((&status, body)) = frame.split_first() else {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("replica {label} sent an empty frame"),
        ));
    };
    match status {
        STATUS_OK => Ok(body),
        STATUS_ERROR => {
            if let Some((code, msg)) = decode_error(body) {
                let err_code = ErrorCode::from_number(code).unwrap_or(ErrorCode::UnknownError);
                Err(Error::new(err_code, msg.to_owned()))
            } else {
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("replica {label} sent malformed error frame"),
                ))
            }
        }
        other => Err(Error::new(
            ErrorCode::ProtocolError,
            format!("replica {label} sent unknown status {other}"),
        )),
    }
}

// ---------------------------------------------------------------------------
// Bootstrap catalog binary codec & bandwidth throttler
// ---------------------------------------------------------------------------

fn encode_bootstrap_catalog(export: &BootstrapCatalogExport) -> Vec<u8> {
    let mut out = Vec::new();
    put_str_list(&mut out, &export.databases);
    put_str_list(&mut out, &export.functions);
    out.extend_from_slice(&(export.tables.len() as u32).to_be_bytes());
    for t in &export.tables {
        put_len_str(&mut out, &t.db);
        put_len_str(&mut out, &t.name);
        out.extend_from_slice(&t.table_id.to_be_bytes());
        put_len_str(&mut out, &t.engine_name);
        put_len_str(&mut out, &t.create_sql);
    }
    put_pair_list(&mut out, &export.views);
    put_pair_list(&mut out, &export.dictionaries);
    out.extend_from_slice(&(export.sequences.len() as u32).to_be_bytes());
    for s in &export.sequences {
        put_len_str(&mut out, &s.db);
        put_len_str(&mut out, &s.name);
        out.extend_from_slice(&s.sequence_id.to_be_bytes());
        out.push(u8::from(s.owned));
        put_len_str(&mut out, &s.create_sql);
        out.extend_from_slice(&s.last_value.to_be_bytes());
        out.push(u8::from(s.is_called));
    }
    put_pair_list(&mut out, &export.triggers);
    put_pair_list(&mut out, &export.procedures);
    out
}

fn decode_bootstrap_catalog(mut input: &[u8]) -> Result<BootstrapCatalogExport, Error> {
    let databases = take_str_list(&mut input)?;
    let functions = take_str_list(&mut input)?;
    let table_count = take_u32(&mut input)? as usize;
    let mut tables = Vec::with_capacity(table_count.min(4096));
    for _ in 0..table_count {
        let db = take_len_str(&mut input)?;
        let name = take_len_str(&mut input)?;
        let table_id = take_u128(&mut input)?;
        let engine_name = take_len_str(&mut input)?;
        let create_sql = take_len_str(&mut input)?;
        tables.push(BootstrapTableInfo {
            db,
            name,
            table_id,
            engine_name,
            create_sql,
        });
    }
    let views = take_pair_list(&mut input)?;
    let dictionaries = take_pair_list(&mut input)?;
    let sequences = if input.is_empty() {
        Vec::new()
    } else {
        let seq_count = take_u32(&mut input)? as usize;
        let mut seqs = Vec::with_capacity(seq_count.min(4096));
        for _ in 0..seq_count {
            let db = take_len_str(&mut input)?;
            let name = take_len_str(&mut input)?;
            let sequence_id = take_u128(&mut input)?;
            let owned = take_exact(&mut input, 1)?[0] != 0;
            let create_sql = take_len_str(&mut input)?;
            let last_value = i128::from_be_bytes(take_array(&mut input)?);
            let is_called = take_exact(&mut input, 1)?[0] != 0;
            seqs.push(BootstrapSequenceInfo {
                db,
                name,
                sequence_id,
                owned,
                create_sql,
                last_value,
                is_called,
            });
        }
        seqs
    };
    let triggers = if input.is_empty() {
        Vec::new()
    } else {
        take_pair_list(&mut input)?
    };
    let procedures = if input.is_empty() {
        Vec::new()
    } else {
        take_pair_list(&mut input)?
    };
    if !input.is_empty() {
        return Err(Error::new(
            ErrorCode::FormatError,
            "trailing bytes in bootstrap catalog payload",
        ));
    }
    Ok(BootstrapCatalogExport {
        databases,
        functions,
        sequences,
        tables,
        views,
        dictionaries,
        triggers,
        procedures,
    })
}

fn put_len_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn put_str_list(out: &mut Vec<u8>, items: &[String]) {
    out.extend_from_slice(&(items.len() as u32).to_be_bytes());
    for s in items {
        put_len_str(out, s);
    }
}

fn put_pair_list(out: &mut Vec<u8>, items: &[(String, String)]) {
    out.extend_from_slice(&(items.len() as u32).to_be_bytes());
    for (a, b) in items {
        put_len_str(out, a);
        put_len_str(out, b);
    }
}

fn take_exact<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], Error> {
    if input.len() < len {
        return Err(Error::new(
            ErrorCode::FormatError,
            "truncated bootstrap catalog payload",
        ));
    }
    let (h, t) = input.split_at(len);
    *input = t;
    Ok(h)
}

fn take_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Error> {
    let bytes = take_exact(input, N)?;
    bytes.try_into().map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "truncated bootstrap catalog payload",
        )
    })
}

fn take_u32(input: &mut &[u8]) -> Result<u32, Error> {
    Ok(u32::from_be_bytes(take_array(input)?))
}

fn take_u128(input: &mut &[u8]) -> Result<u128, Error> {
    Ok(u128::from_be_bytes(take_array(input)?))
}

fn take_len_str(input: &mut &[u8]) -> Result<String, Error> {
    let len = take_u32(input)? as usize;
    let bytes = take_exact(input, len)?;
    String::from_utf8(bytes.to_vec())
        .map_err(|_| Error::new(ErrorCode::FormatError, "bootstrap string is not UTF-8"))
}

fn take_str_list(input: &mut &[u8]) -> Result<Vec<String>, Error> {
    let n = take_u32(input)? as usize;
    let mut out = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        out.push(take_len_str(input)?);
    }
    Ok(out)
}

fn take_pair_list(input: &mut &[u8]) -> Result<Vec<(String, String)>, Error> {
    let n = take_u32(input)? as usize;
    let mut out = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        let a = take_len_str(input)?;
        let b = take_len_str(input)?;
        out.push((a, b));
    }
    Ok(out)
}

struct BandwidthThrottler {
    limit_bps: u64,
    started: Instant,
    bytes: u64,
}

impl BandwidthThrottler {
    fn new(limit_bps: u64) -> Self {
        Self {
            limit_bps,
            started: Instant::now(),
            bytes: 0,
        }
    }

    fn account(&mut self, n: u64) {
        if self.limit_bps == 0 || n == 0 {
            return;
        }
        self.bytes = self.bytes.saturating_add(n);
        let expected_ms = (u128::from(self.bytes) * 1000) / u128::from(self.limit_bps);
        let elapsed_ms = self.started.elapsed().as_millis();
        if expected_ms > elapsed_ms {
            let sleep_ms = (expected_ms - elapsed_ms).min(250) as u64;
            thread::sleep(Duration::from_millis(sleep_ms));
        }
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::ServerContext;
    use coordinator_cluster::{ClusterConfig, NodeRoleKind, SelfNodeConfig};

    fn make_replica_service(dir: &Path) -> (Arc<ServerContext>, Arc<ReplicationService>) {
        let conn = coordinator::Connection::open(dir).unwrap();
        let context = Arc::new(conn.server_context().unwrap());
        drop(conn);
        let cluster = ClusterConfig {
            self_node: SelfNodeConfig {
                id: "replica-1".to_owned(),
                role: NodeRoleKind::Replica,
                replica_of: Some("shard-1".to_owned()),
                ..SelfNodeConfig::default()
            },
            ..ClusterConfig::default()
        };
        let service = ReplicationService::start(&cluster, dir, Arc::clone(&context)).unwrap();
        (context, service)
    }

    #[test]
    fn bootstrap_begin_zeros_applied_lsn_before_wipe_and_promotion_fences_bootstrap_end() {
        let dir = tempfile::tempdir().unwrap();
        let (_ctx, svc) = make_replica_service(dir.path());
        let mut session = ReplicationSessionState::default();

        // Advance replica to epoch=1, applied_lsn=50.
        let store = svc.replica_state.read().unwrap().as_ref().unwrap().clone();
        store.accept_handshake("shard-1", 1).unwrap();
        store.record_applied(1, 50, true).unwrap();
        assert_eq!(store.snapshot().applied_lsn, 50);

        // Malformed bootstrap catalog must fail BEFORE zeroing `applied_lsn`.
        let bad = svc
            .handle_request(
                &mut session,
                Request::ReplBootstrapBegin {
                    shard_id: "shard-1",
                    epoch: 1,
                    snapshot_lsn: 100,
                    catalog_blob: b"\xff\xff",
                },
            )
            .unwrap_err();
        assert_eq!(bad.error_code(), ErrorCode::FormatError);
        assert_eq!(store.snapshot().applied_lsn, 50);

        // Valid `ReplBootstrapBegin` resets persisted `applied_lsn` to 0 immediately upon wipe,
        // so a disconnect or crash before `ReplBootstrapEnd` never leaves an empty replica
        // claiming to be caught up to LSN 50.
        let empty_catalog = encode_bootstrap_catalog(&BootstrapCatalogExport::default());
        svc.handle_request(
            &mut session,
            Request::ReplBootstrapBegin {
                shard_id: "shard-1",
                epoch: 1,
                snapshot_lsn: 100,
                catalog_blob: &empty_catalog,
            },
        )
        .unwrap();
        assert_eq!(store.snapshot().applied_lsn, 0);

        // Promoting the replica while a bootstrap is in flight must fence `ReplBootstrapEnd`,
        // keeping `promoted = true`, the promoted epoch, and clearing any staged session state.
        svc.promote_replica().unwrap();
        let digest: [u8; 32] = Sha256::new().finalize().into();
        let err = svc
            .handle_request(
                &mut session,
                Request::ReplBootstrapEnd {
                    epoch: 1,
                    snapshot_lsn: 100,
                    sha256: digest,
                },
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ReadOnly);
        assert!(session.in_flight_bootstrap.is_none());
        let snap = store.snapshot();
        assert!(snap.promoted);
        assert_eq!(snap.epoch, 2);
        assert_eq!(snap.applied_lsn, 0);
    }

    #[test]
    fn bootstrap_end_rejects_stale_epoch_before_applying_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let (_ctx, svc) = make_replica_service(dir.path());
        let mut session = ReplicationSessionState::default();

        let empty_catalog = encode_bootstrap_catalog(&BootstrapCatalogExport::default());
        svc.handle_request(
            &mut session,
            Request::ReplBootstrapBegin {
                shard_id: "shard-1",
                epoch: 1,
                snapshot_lsn: 10,
                catalog_blob: &empty_catalog,
            },
        )
        .unwrap();

        // A newer primary at epoch 2 handshakes with this replica before the stale epoch-1
        // connection sends `ReplBootstrapEnd`.
        let store = svc.replica_state.read().unwrap().as_ref().unwrap().clone();
        store.accept_handshake("shard-1", 2).unwrap();

        let digest: [u8; 32] = Sha256::new().finalize().into();
        let err = svc
            .handle_request(
                &mut session,
                Request::ReplBootstrapEnd {
                    epoch: 1,
                    snapshot_lsn: 10,
                    sha256: digest,
                },
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ReadOnly);
        assert_eq!(store.snapshot().epoch, 2);
        assert_eq!(store.snapshot().applied_lsn, 0);
    }
}
