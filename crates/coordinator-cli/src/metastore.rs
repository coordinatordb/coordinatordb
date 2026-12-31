/*!
 * Server host integration ([`MetastoreHost`]) wiring the embedded Raft metastore
 * (`coordinator-metastore`) into `coordinator-cli`:
 * - [`NativeMetastoreTransport`]: pooled async TCP/TLS peer transport over `HELLO_FLAG_METASTORE`;
 * - [`CatalogApplier`]: durable, deterministic application of committed DDL log entries and
 *   snapshot catalog reconciliation with explicit [`CatalogApplierState`];
 * - Live topology projection into [`NodeCoordinator::topology`] and automatic shard failover
 *   / self-healing demotion hooks into [`ReplicationService`];
 * - [`MetastoreBridge`], [`MetastoreSource`] (`system.metastore`), and [`MetastoreAdmin`]
 *   (`SYSTEM ADD NODE` / `REMOVE NODE` / `FAILOVER SHARD` / `STEP DOWN METASTORE`).
 */

use crate::VERSION;
use crate::cluster_transport::NODE_AUTH_USER;
use crate::health::{HandoverOutcome, ServerHealth};
use crate::log::Logger;
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, HELLO_FLAG_METASTORE, MAX_FRAME, MIN_PROTOCOL_VERSION,
    PROTOCOL_VERSION, REQUEST_RAFT_APPEND, REQUEST_RAFT_CLIENT_WRITE, REQUEST_RAFT_HEARTBEAT,
    REQUEST_RAFT_PRE_VOTE, REQUEST_RAFT_SNAPSHOT, REQUEST_RAFT_TRANSFER_LEADER, REQUEST_RAFT_VOTE,
    STATUS_ERROR, STATUS_OK, decode_error, decode_hello, read_frame_with_limit_async,
    write_frame_with_limit_async, write_hello_v23_with_flags, write_hello_with_flags,
};
use crate::replication::ReplicationService;
use crate::tls::{AsyncClientStream, TlsClientCache, connect_address_async};
use coordinator::{
    ClusterVersion, Error, ErrorCode, MetastoreAdmin, MetastoreSource, ServerContext,
    SystemMetastore, WireCapabilities,
};
use coordinator_cluster::{
    ClusterConfig, MetastoreBridge, NodeAuth, NodeCoordinator, NodeEndpoint, NodeRoleKind, NodeTls,
    RemoteShardConfig,
};
use coordinator_metastore::{
    CanonicalObjectEntry, CatalogApplierState, CatalogObjectKey, DdlObjectKind, DdlOp, MetaNode,
    MetaNodeRecord, MetaShard, MetastoreBootstrapSeed, MetastoreConfig, MetastoreRpcRequest,
    MetastoreRpcResponse, MetastoreRpcTransport, MetastoreService, MetastoreState, NodeHeartbeat,
    RaftNodeId, RpcFuture, derive_raft_node_id,
};
use coordinator_sql::{
    CreateFunctionBody, DropKind, JoinTree, Layout, QualifiedName, Select, SelectBody, SelectCore,
    Statement, TableFunctionArg, TableOrSubquery, collect_select_table_refs, format_create_table,
    format_statement, parse,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::runtime::Handle;

const META_LOG: Logger = Logger::new("Metastore");
const APPLIED_VER_MAGIC: [u8; 4] = *b"CDBA";
const MAX_POOLED_PER_PEER: usize = 4;
/** Hard ceiling on peer-advertised frame sizes (256 MiB) to prevent 4 GiB OOM DoS. */
const MAX_PEER_FRAME_CAP: usize = 256 * 1024 * 1024;

/** Convert `ClusterConfig::consensus` into [`MetastoreConfig`]. */
pub(crate) fn metastore_config_from_cluster(cfg: &ClusterConfig) -> MetastoreConfig {
    MetastoreConfig {
        election_timeout_min_ms: cfg.consensus.election_timeout_min_ms,
        election_timeout_max_ms: cfg.consensus.election_timeout_max_ms,
        heartbeat_interval_ms: cfg.consensus.heartbeat_interval_ms,
        failover_timeout_ms: cfg.consensus.failover_timeout_ms,
        max_voters: cfg.consensus.max_voters,
        auto_failover: cfg.consensus.auto_failover,
        snapshot_threshold_logs: cfg.consensus.snapshot_threshold_logs,
        rpc_timeout_ms: cfg.consensus.rpc_timeout_ms,
        auto_finalize_upgrade: cfg.consensus.auto_finalize_upgrade,
    }
}

/** Build the deterministic initial seed passed to [`MetastoreService::start`]. */
pub(crate) fn build_bootstrap_seed(
    cfg: &ClusterConfig,
    listen_addr: SocketAddr,
    self_tls_enabled: bool,
) -> MetastoreBootstrapSeed {
    let self_address = cfg
        .self_node
        .address
        .clone()
        .unwrap_or_else(|| advertise_address(listen_addr));
    let self_shard_id = match cfg.self_node.role {
        NodeRoleKind::Primary => cfg.self_node.id.clone(),
        NodeRoleKind::Replica => cfg
            .self_node
            .replica_of
            .clone()
            .unwrap_or_else(|| cfg.self_node.id.clone()),
    };

    let mut nodes: BTreeMap<String, MetaNodeRecord> = BTreeMap::new();
    let mut shards: BTreeMap<String, MetaShard> = BTreeMap::new();

    nodes.insert(
        cfg.self_node.id.clone(),
        MetaNodeRecord {
            node_id: cfg.self_node.id.clone(),
            raft_id: derive_raft_node_id(&cfg.self_node.id),
            shard_id: self_shard_id.clone(),
            role: cfg.self_node.role,
            address: self_address.clone(),
            weight: cfg.self_node.weight,
            max_disk_usage_percent: cfg.self_node.max_disk_usage_percent,
            tls_enabled: self_tls_enabled,
        },
    );

    if cfg.self_node.role == NodeRoleKind::Primary {
        let mut replica_ids = Vec::with_capacity(cfg.self_node.replicas.len());
        for rep in &cfg.self_node.replicas {
            replica_ids.push(rep.id.clone());
            nodes.insert(
                rep.id.clone(),
                MetaNodeRecord {
                    node_id: rep.id.clone(),
                    raft_id: derive_raft_node_id(&rep.id),
                    shard_id: self_shard_id.clone(),
                    role: NodeRoleKind::Replica,
                    address: rep.address.clone(),
                    weight: rep.weight,
                    max_disk_usage_percent: rep.max_disk_usage_percent,
                    tls_enabled: rep.tls.enabled,
                },
            );
        }
        shards.insert(
            self_shard_id.clone(),
            MetaShard {
                shard_id: self_shard_id,
                primary_node_id: cfg.self_node.id.clone(),
                epoch: 1,
                replica_node_ids: replica_ids,
            },
        );
    }

    for remote_shard in &cfg.remote_shards {
        let p = &remote_shard.primary;
        nodes.insert(
            p.id.clone(),
            MetaNodeRecord {
                node_id: p.id.clone(),
                raft_id: derive_raft_node_id(&p.id),
                shard_id: remote_shard.id.clone(),
                role: NodeRoleKind::Primary,
                address: p.address.clone(),
                weight: p.weight,
                max_disk_usage_percent: p.max_disk_usage_percent,
                tls_enabled: p.tls.enabled,
            },
        );
        let mut replica_ids = Vec::with_capacity(remote_shard.replicas.len());
        for rep in &remote_shard.replicas {
            replica_ids.push(rep.id.clone());
            nodes.insert(
                rep.id.clone(),
                MetaNodeRecord {
                    node_id: rep.id.clone(),
                    raft_id: derive_raft_node_id(&rep.id),
                    shard_id: remote_shard.id.clone(),
                    role: NodeRoleKind::Replica,
                    address: rep.address.clone(),
                    weight: rep.weight,
                    max_disk_usage_percent: rep.max_disk_usage_percent,
                    tls_enabled: rep.tls.enabled,
                },
            );
        }
        // If local node is configured as a replica of this remote shard, include it in the shard.
        if cfg.self_node.role == NodeRoleKind::Replica
            && cfg.self_node.replica_of.as_deref() == Some(remote_shard.id.as_str())
            && !replica_ids.contains(&cfg.self_node.id)
        {
            replica_ids.push(cfg.self_node.id.clone());
        }
        shards.insert(
            remote_shard.id.clone(),
            MetaShard {
                shard_id: remote_shard.id.clone(),
                primary_node_id: p.id.clone(),
                epoch: 1,
                replica_node_ids: replica_ids,
            },
        );
    }

    MetastoreBootstrapSeed {
        self_node_id: cfg.self_node.id.clone(),
        self_address,
        shards: shards.into_values().collect(),
        nodes: nodes.into_values().collect(),
    }
}

fn advertise_address(addr: SocketAddr) -> String {
    if addr.ip().is_unspecified() {
        format!("127.0.0.1:{}", addr.port())
    } else {
        addr.to_string()
    }
}

// ---------------------------------------------------------------------------
// Native TCP/TLS pooled async transport for OpenRaft RPCs
// ---------------------------------------------------------------------------

struct PooledMetaConn {
    stream: AsyncClientStream,
    max_message_size: usize,
}

struct PeerCredentials {
    auth: NodeAuth,
    tls: NodeTls,
}

/**
 * Pooled async TCP/TLS implementation of [`MetastoreRpcTransport`] speaking protocol v18
 * over `HELLO_FLAG_LOCAL_ONLY | HELLO_FLAG_METASTORE`.
 */
pub(crate) struct NativeMetastoreTransport {
    default_auth: NodeAuth,
    default_tls: NodeTls,
    peer_creds: RwLock<HashMap<String, PeerCredentials>>,
    /** Negotiated wire capability masks keyed by remote peer address (`host:port`). */
    peer_capabilities: RwLock<HashMap<String, WireCapabilities>>,
    tls_cache: Arc<TlsClientCache>,
    pool: tokio::sync::Mutex<HashMap<String, Vec<PooledMetaConn>>>,
}

impl NativeMetastoreTransport {
    pub(crate) fn new(cfg: &ClusterConfig) -> Self {
        let mut peer_creds = HashMap::new();
        for rep in &cfg.self_node.replicas {
            peer_creds.insert(
                rep.id.clone(),
                PeerCredentials {
                    auth: rep.auth.clone(),
                    tls: rep.tls.clone(),
                },
            );
        }
        for shard in &cfg.remote_shards {
            peer_creds.insert(
                shard.primary.id.clone(),
                PeerCredentials {
                    auth: shard.primary.auth.clone(),
                    tls: shard.primary.tls.clone(),
                },
            );
            for rep in &shard.replicas {
                peer_creds.insert(
                    rep.id.clone(),
                    PeerCredentials {
                        auth: rep.auth.clone(),
                        tls: rep.tls.clone(),
                    },
                );
            }
        }
        let default_auth = cfg
            .self_node
            .secret
            .clone()
            .map_or(NodeAuth::Anonymous, NodeAuth::Secret);
        Self {
            default_auth,
            default_tls: NodeTls::default(),
            peer_creds: RwLock::new(peer_creds),
            peer_capabilities: RwLock::new(HashMap::new()),
            tls_cache: Arc::new(TlsClientCache::default()),
            pool: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    fn update_peer_tls(&self, state: &MetastoreState) {
        let mut guard = self
            .peer_creds
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        for rec in state.nodes.values() {
            guard
                .entry(rec.node_id.clone())
                .and_modify(|c| {
                    if rec.tls_enabled {
                        c.tls.enabled = true;
                    }
                })
                .or_insert_with(|| {
                    let mut tls = self.default_tls.clone();
                    tls.enabled = rec.tls_enabled;
                    PeerCredentials {
                        auth: self.default_auth.clone(),
                        tls,
                    }
                });
        }
    }

    fn resolve_creds(&self, node_id: &str) -> (NodeAuth, NodeTls) {
        let guard = self
            .peer_creds
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(c) = guard.get(node_id) {
            (c.auth.clone(), c.tls.clone())
        } else {
            (self.default_auth.clone(), self.default_tls.clone())
        }
    }

    /** Flush cached client TLS configs so rotated CA bundles are picked up on new dials. */
    fn clear_tls_cache(&self) {
        self.tls_cache.clear();
    }

    async fn checkout_or_connect(
        &self,
        node: &MetaNode,
        deadline: tokio::time::Instant,
    ) -> Result<(PooledMetaConn, bool), Error> {
        {
            let mut pool = self.pool.lock().await;
            if let Some(list) = pool.get_mut(&node.address)
                && let Some(conn) = list.pop()
            {
                return Ok((conn, true));
            }
        }
        let conn = self.open_connection(node, deadline).await?;
        Ok((conn, false))
    }

    async fn open_connection(
        &self,
        node: &MetaNode,
        deadline: tokio::time::Instant,
    ) -> Result<PooledMetaConn, Error> {
        let (auth, tls) = self.resolve_creds(&node.node_id);
        match self
            .open_connection_with_version(node, &auth, &tls, deadline, false)
            .await
        {
            Ok(conn) => Ok(conn),
            Err(err)
                if err.error_code() == ErrorCode::ProtocolError
                    && MIN_PROTOCOL_VERSION < PROTOCOL_VERSION =>
            {
                // Transparent 1-step downgrade for legacy v23 (`0.1.49`) metastore peers.
                self.open_connection_with_version(node, &auth, &tls, deadline, true)
                    .await
            }
            Err(err) => Err(err),
        }
    }

    async fn open_connection_with_version(
        &self,
        node: &MetaNode,
        auth: &NodeAuth,
        tls: &NodeTls,
        deadline: tokio::time::Instant,
        use_legacy_v23: bool,
    ) -> Result<PooledMetaConn, Error> {
        let remaining = |phase: &str| -> Result<Duration, Error> {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!("metastore {phase} with '{}' timed out", node.node_id),
                ));
            }
            Ok(deadline.saturating_duration_since(now))
        };

        let tcp = tokio::time::timeout(remaining("connect")?, TcpStream::connect(&node.address))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!(
                        "metastore connect to '{}' ({}) timed out",
                        node.node_id, node.address
                    ),
                )
            })?
            .map_err(|e| {
                Error::from(e).with_context(format!(
                    "metastore connect to '{}' ({})",
                    node.node_id, node.address
                ))
            })?;
        let _ = tcp.set_nodelay(true);
        let mut stream = tokio::time::timeout(
            remaining("TLS handshake")?,
            connect_address_async(
                tcp,
                &node.address,
                tls.enabled,
                tls.ca_path.as_deref(),
                &self.tls_cache,
            ),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::TimeoutExceeded,
                format!("metastore TLS handshake with '{}' timed out", node.node_id),
            )
        })??;

        let (user, password) = match auth {
            NodeAuth::Anonymous => ("default", ""),
            NodeAuth::Secret(s) => (NODE_AUTH_USER, s.as_str()),
            NodeAuth::UserPassword { user, password } => {
                (user.as_str(), password.as_deref().unwrap_or(""))
            }
        };
        let meta = ClientMetadata {
            os_user: "",
            client_hostname: "",
            client_agent: "coordinator-metastore",
            client_revision: u64::from(if use_legacy_v23 { 23 } else { PROTOCOL_VERSION }),
        };
        let mut hello_buf = Vec::new();
        let write_res = if use_legacy_v23 {
            write_hello_v23_with_flags(
                &mut hello_buf,
                HELLO_FLAG_LOCAL_ONLY | HELLO_FLAG_METASTORE,
                "coordinator-metastore",
                VERSION,
                user,
                password,
                "default",
                meta,
            )
        } else {
            write_hello_with_flags(
                &mut hello_buf,
                HELLO_FLAG_LOCAL_ONLY | HELLO_FLAG_METASTORE,
                "coordinator-metastore",
                VERSION,
                user,
                password,
                "default",
                meta,
            )
        };
        write_res.map_err(Error::from)?;

        tokio::time::timeout(remaining("HELLO write")?, async {
            stream.write_all(&hello_buf).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::TimeoutExceeded,
                "metastore HELLO write timed out",
            )
        })?
        .map_err(Error::from)?;

        let reply = tokio::time::timeout(
            remaining("HELLO read")?,
            read_frame_with_limit_async(&mut stream, MAX_FRAME),
        )
        .await
        .map_err(|_| Error::new(ErrorCode::TimeoutExceeded, "metastore HELLO read timed out"))?
        .map_err(Error::from)?
        .ok_or_else(|| Error::new(ErrorCode::IoError, "metastore peer closed during HELLO"))?;

        let (&status, body) = reply
            .split_first()
            .ok_or_else(|| Error::new(ErrorCode::ProtocolError, "empty HELLO reply"))?;
        if status == STATUS_ERROR {
            return Err(decode_protocol_error(body, "malformed HELLO error reply"));
        }
        if status != STATUS_OK {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("unexpected HELLO status {status}"),
            ));
        }
        let hello = decode_hello(body)
            .ok_or_else(|| Error::new(ErrorCode::ProtocolError, "malformed server HELLO reply"))?;
        if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&hello.protocol) {
            return Err(Error::new(
                ErrorCode::IncompatibleProtocolVersion,
                format!(
                    "metastore peer '{}' speaks protocol v{}, supported v{MIN_PROTOCOL_VERSION}..=v{PROTOCOL_VERSION}",
                    node.node_id, hello.protocol
                ),
            ));
        }
        self.peer_capabilities
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node.address.clone(), hello.capabilities);
        let advertised = usize::try_from(hello.max_message_size).unwrap_or(MAX_PEER_FRAME_CAP);
        let max_message_size = if advertised == 0 {
            MAX_FRAME
        } else {
            advertised.min(MAX_PEER_FRAME_CAP)
        };
        Ok(PooledMetaConn {
            stream,
            max_message_size,
        })
    }

    async fn return_conn(&self, address: &str, conn: PooledMetaConn) {
        let mut pool = self.pool.lock().await;
        let list = pool.entry(address.to_owned()).or_default();
        if list.len() < MAX_POOLED_PER_PEER {
            list.push(conn);
        }
    }

    async fn send_once(
        &self,
        conn: &mut PooledMetaConn,
        kind: u8,
        json_payload: &[u8],
        deadline: tokio::time::Instant,
    ) -> Result<MetastoreRpcResponse, (Error, bool)> {
        let mut frame = Vec::with_capacity(1 + json_payload.len());
        frame.push(kind);
        frame.extend_from_slice(json_payload);

        let write_timeout = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .ok_or_else(|| {
                (
                    Error::new(ErrorCode::TimeoutExceeded, "metastore RPC write timed out"),
                    true,
                )
            })?;
        tokio::time::timeout(
            write_timeout,
            write_frame_with_limit_async(&mut conn.stream, &frame, conn.max_message_size),
        )
        .await
        .map_err(|_| {
            (
                Error::new(ErrorCode::TimeoutExceeded, "metastore RPC write timed out"),
                true,
            )
        })?
        .map_err(|e| (Error::from(e), true))?;

        let read_timeout = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .ok_or_else(|| {
                (
                    Error::new(ErrorCode::TimeoutExceeded, "metastore RPC read timed out"),
                    false,
                )
            })?;
        let reply = tokio::time::timeout(
            read_timeout,
            read_frame_with_limit_async(&mut conn.stream, conn.max_message_size),
        )
        .await
        .map_err(|_| {
            (
                Error::new(ErrorCode::TimeoutExceeded, "metastore RPC read timed out"),
                false,
            )
        })?
        .map_err(|e| (Error::from(e), false))?
        .ok_or_else(|| {
            (
                Error::new(ErrorCode::IoError, "metastore peer closed connection"),
                false,
            )
        })?;

        let (&status, body) = reply.split_first().ok_or_else(|| {
            (
                Error::new(ErrorCode::ProtocolError, "empty metastore RPC reply"),
                false,
            )
        })?;
        if status == STATUS_ERROR {
            return Err((
                decode_protocol_error(body, "malformed metastore error reply"),
                false,
            ));
        }
        if status != STATUS_OK {
            return Err((
                Error::new(
                    ErrorCode::ProtocolError,
                    format!("unexpected metastore RPC status {status}"),
                ),
                false,
            ));
        }
        serde_json::from_slice::<MetastoreRpcResponse>(body).map_err(|e| {
            (
                Error::new(
                    ErrorCode::ProtocolError,
                    format!("invalid metastore RPC JSON reply: {e}"),
                ),
                false,
            )
        })
    }
}

impl MetastoreRpcTransport for NativeMetastoreTransport {
    fn send_rpc<'a>(
        &'a self,
        _target_raft_id: RaftNodeId,
        target_node: &'a MetaNode,
        request: MetastoreRpcRequest,
        timeout: Duration,
    ) -> RpcFuture<'a> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            let kind = rpc_request_kind(&request);
            let is_idempotent_rpc = !matches!(
                request,
                MetastoreRpcRequest::ClientWrite(_) | MetastoreRpcRequest::FailoverShard { .. }
            );
            let payload = serde_json::to_vec(&request).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    format!("failed to encode metastore RPC: {e}"),
                )
            })?;

            let (mut conn, from_pool) = self.checkout_or_connect(target_node, deadline).await?;
            match self.send_once(&mut conn, kind, &payload, deadline).await {
                Ok(resp) => {
                    self.return_conn(&target_node.address, conn).await;
                    Ok(resp)
                }
                Err((first_err, write_failed)) => {
                    // Retry once on a fresh TCP/TLS connection only when a pooled socket went
                    // stale before/during write (or for inherently idempotent Raft RPCs).
                    if from_pool
                        && first_err.error_code() == ErrorCode::IoError
                        && (write_failed || is_idempotent_rpc)
                    {
                        let mut fresh = self.open_connection(target_node, deadline).await?;
                        let resp = self
                            .send_once(&mut fresh, kind, &payload, deadline)
                            .await
                            .map_err(|(e, _)| e)?;
                        self.return_conn(&target_node.address, fresh).await;
                        return Ok(resp);
                    }
                    Err(first_err)
                }
            }
        })
    }

    fn peers_support_version_gate(&self, peer_addresses: &[String]) -> bool {
        let caps = self
            .peer_capabilities
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        peer_addresses.iter().all(|addr| {
            caps.get(addr)
                .is_some_and(|c| c.contains(WireCapabilities::CLUSTER_VERSION_GATE))
        })
    }
}

/** Decode a wire `STATUS_ERROR` body into a typed [`Error`]. */
fn decode_protocol_error(body: &[u8], fallback: &str) -> Error {
    match decode_error(body) {
        Some((code, msg)) => Error::new(
            ErrorCode::from_number(code).unwrap_or(ErrorCode::ProtocolError),
            msg.to_owned(),
        ),
        None => Error::new(ErrorCode::ProtocolError, fallback.to_owned()),
    }
}

/** Map a [`MetastoreRpcRequest`] variant to its protocol v18 request byte. */
pub(crate) fn rpc_request_kind(req: &MetastoreRpcRequest) -> u8 {
    match req {
        MetastoreRpcRequest::Vote(_) => REQUEST_RAFT_VOTE,
        MetastoreRpcRequest::PreVote(_) => REQUEST_RAFT_PRE_VOTE,
        MetastoreRpcRequest::AppendEntries(_) => REQUEST_RAFT_APPEND,
        MetastoreRpcRequest::InstallSnapshot(_) => REQUEST_RAFT_SNAPSHOT,
        MetastoreRpcRequest::TransferLeader(_) => REQUEST_RAFT_TRANSFER_LEADER,
        MetastoreRpcRequest::ClientWrite(_) | MetastoreRpcRequest::FailoverShard { .. } => {
            REQUEST_RAFT_CLIENT_WRITE
        }
        MetastoreRpcRequest::Heartbeat(_) => REQUEST_RAFT_HEARTBEAT,
    }
}

// ---------------------------------------------------------------------------
// CatalogApplier: deterministic DDL replay + snapshot reconciliation
// ---------------------------------------------------------------------------

struct CatalogApplier {
    version_path: PathBuf,
    context: Arc<ServerContext>,
    applied_version: AtomicU64,
    state: Mutex<CatalogApplierState>,
    /** Bounded map of per-version DDL apply errors returned to the proposing client. */
    recent_errors: Mutex<BTreeMap<u64, Error>>,
    apply_lock: Mutex<()>,
    notify: (Mutex<u64>, Condvar),
}

impl CatalogApplier {
    fn open(data_dir: &Path, context: Arc<ServerContext>) -> Result<Self, Error> {
        let meta_dir = data_dir.join("metastore");
        fs::create_dir_all(&meta_dir).map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
        let version_path = meta_dir.join("applied_catalog_version.bin");
        let persisted = read_applied_version(&version_path)?;
        Ok(Self {
            version_path,
            context,
            applied_version: AtomicU64::new(persisted),
            state: Mutex::new(CatalogApplierState::CaughtUp { version: persisted }),
            recent_errors: Mutex::new(BTreeMap::new()),
            apply_lock: Mutex::new(()),
            notify: (Mutex::new(persisted), Condvar::new()),
        })
    }

    fn applied_version(&self) -> u64 {
        self.applied_version.load(Ordering::Acquire)
    }

    fn catch_up(&self, state: &MetastoreState) -> Result<u64, Error> {
        let target = state.catalog_version;
        if self.applied_version() >= target {
            return Ok(self.applied_version());
        }
        let _guard = self
            .apply_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut current = self.applied_version();
        if current >= target {
            return Ok(current);
        }

        *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
            CatalogApplierState::CatchingUp {
                applied_version: current,
                target_version: target,
            };

        // If `ddl_history` no longer covers `current + 1` (e.g., node recovered from a Raft
        // snapshot after a long outage), reconcile missing objects from `canonical_objects`.
        let needs_snapshot_reconcile =
            state.ddl_history_floor > 0 && current.saturating_add(1) < state.ddl_history_floor;
        if needs_snapshot_reconcile {
            self.reconcile_from_canonical_objects(state)?;
            current = state.ddl_history_floor.saturating_sub(1);
        }

        for (&ver, entry) in state.ddl_history.range((current + 1)..=target) {
            if let Err(err) = self
                .context
                .apply_replicated_ddl(entry.effective_session_db(), &entry.canonical_sql)
            {
                if is_transient_ddl_error(&err) {
                    *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
                        CatalogApplierState::Failed {
                            version: ver,
                            reason: err.message().to_owned(),
                        };
                    return Err(err);
                }
                // Record the deterministic SQL error for the proposing client while advancing
                // `applied_version` so one invalid DDL can never wedge the applier.
                let mut errs = self
                    .recent_errors
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                errs.insert(ver, err);
                while errs.len() > 256 {
                    if let Some((&oldest, _)) = errs.iter().next() {
                        errs.remove(&oldest);
                    }
                }
            }
            if let Err(err) = write_applied_version(&self.version_path, ver) {
                *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
                    CatalogApplierState::Failed {
                        version: ver,
                        reason: err.message().to_owned(),
                    };
                return Err(err);
            }
            current = ver;
            self.applied_version.store(current, Ordering::Release);
            let (lock, cvar) = &self.notify;
            let mut v = lock.lock().unwrap_or_else(PoisonError::into_inner);
            *v = (*v).max(current);
            cvar.notify_all();
        }

        if current < target {
            // Snapshot covered all versions up to `target` with empty history tail.
            if let Err(err) = write_applied_version(&self.version_path, target) {
                *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
                    CatalogApplierState::Failed {
                        version: target,
                        reason: err.message().to_owned(),
                    };
                return Err(err);
            }
            current = target;
            self.applied_version.store(current, Ordering::Release);
            let (lock, cvar) = &self.notify;
            let mut v = lock.lock().unwrap_or_else(PoisonError::into_inner);
            *v = (*v).max(current);
            cvar.notify_all();
        }

        *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
            CatalogApplierState::CaughtUp { version: current };
        Ok(current)
    }

    fn reconcile_from_canonical_objects(&self, state: &MetastoreState) -> Result<(), Error> {
        let ordered = order_canonical_objects_for_reconcile(state);
        for obj in ordered {
            if let Err(err) = self
                .context
                .apply_replicated_ddl(obj.effective_session_db(), &obj.create_sql)
            {
                if is_transient_ddl_error(&err) {
                    *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
                        CatalogApplierState::Failed {
                            version: obj.catalog_version,
                            reason: err.message().to_owned(),
                        };
                    return Err(err);
                }
                if !is_idempotent_ddl_error(&err, DdlOp::CreateOrReplace) {
                    META_LOG.write(
                        crate::log::Level::Warning,
                        None,
                        format_args!(
                            "Snapshot catalog reconciliation skipped {}.{} ({:?}): {err}",
                            obj.db, obj.name, obj.kind
                        ),
                    );
                }
            }
            // Replay post-CREATE schema-evolution DDLs (such as `ALTER TABLE`) that were
            // pruned from `ddl_history` or preceded a `RENAME TABLE` (whose original name no
            // longer exists in `ddl_history` replay).
            for (ver, _alter_db, alter_sql) in &obj.alter_sqls {
                if state.ddl_history_floor > 0
                    && *ver >= state.ddl_history_floor
                    && *ver >= obj.renamed_at_version
                {
                    continue;
                }
                let effective_sql = rewrite_alter_target_if_renamed(alter_sql, &obj.db, &obj.name);
                if let Err(err) = self.context.apply_replicated_ddl(&obj.db, &effective_sql) {
                    if is_transient_ddl_error(&err) {
                        *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
                            CatalogApplierState::Failed {
                                version: *ver,
                                reason: err.message().to_owned(),
                            };
                        return Err(err);
                    }
                    META_LOG.write(
                        crate::log::Level::Warning,
                        None,
                        format_args!(
                            "Snapshot catalog reconciliation skipped alter v{ver} on {}.{}: {err}",
                            obj.db, obj.name
                        ),
                    );
                }
            }
        }
        Ok(())
    }

    fn wait_applied(&self, target: u64, timeout: Duration) -> Result<(), Error> {
        if self.applied_version() < target {
            let deadline = Instant::now() + timeout;
            let (lock, cvar) = &self.notify;
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            while *guard < target {
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::new(
                        ErrorCode::TimeoutExceeded,
                        format!(
                            "timed out waiting for local catalog to reach metastore version {target} (applied={})",
                            *guard
                        ),
                    ));
                }
                let remaining = deadline.saturating_duration_since(now);
                let (next, _) = cvar
                    .wait_timeout(guard, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                guard = next;
            }
        }
        Ok(())
    }

    fn wait_applied_for_proposer(&self, target: u64, timeout: Duration) -> Result<(), Error> {
        self.wait_applied(target, timeout)?;
        let errs = self
            .recent_errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(err) = errs.get(&target) {
            return Err(err.clone());
        }
        Ok(())
    }
}

fn is_table_function_ddl(sql: &str) -> bool {
    matches!(
        parse(sql)
            .ok()
            .and_then(|p| p.statements.into_iter().next()),
        Some(Statement::CreateFunction(cf)) if matches!(cf.body, CreateFunctionBody::Table { .. })
    )
}

fn object_apply_priority(obj: &CanonicalObjectEntry) -> u8 {
    match obj.kind {
        DdlObjectKind::Database => 0,
        DdlObjectKind::Function if !is_table_function_ddl(&obj.create_sql) => 1,
        DdlObjectKind::Sequence => 2,
        DdlObjectKind::Table => 3,
        DdlObjectKind::View | DdlObjectKind::MaterializedView | DdlObjectKind::Function => 4,
        DdlObjectKind::Dictionary => 5,
        DdlObjectKind::Trigger => 6,
        DdlObjectKind::Procedure => 7,
        DdlObjectKind::Other => 8,
    }
}

/**
 * Order canonical snapshot objects for replay on a recovering node.
 *
 * Databases, scalar/aggregate functions, sequences, and base tables replay first; views,
 * materialized views, and SQL table functions (`RETURNS TABLE`) replay next in joint
 * topological dependency order (with `catalog_version` as tie-breaker), followed by
 * dictionaries, triggers, and procedures.
 */
fn order_canonical_objects_for_reconcile(state: &MetastoreState) -> Vec<&CanonicalObjectEntry> {
    let mut pre: Vec<(u8, &CanonicalObjectEntry)> = Vec::new();
    let mut rel_layer: Vec<&CanonicalObjectEntry> = Vec::new();
    let mut post: Vec<(u8, &CanonicalObjectEntry)> = Vec::new();

    for obj in state.canonical_objects.values() {
        let prio = object_apply_priority(obj);
        if prio < 4 {
            pre.push((prio, obj));
        } else if prio == 4 {
            rel_layer.push(obj);
        } else {
            post.push((prio, obj));
        }
    }

    pre.sort_by_key(|(prio, obj)| (*prio, obj.catalog_version));
    rel_layer.sort_by_key(|obj| obj.catalog_version);
    post.sort_by_key(|(prio, obj)| (*prio, obj.catalog_version));

    let ordered_rel = topo_sort_reconcile_relations(rel_layer);
    let mut out = Vec::with_capacity(pre.len() + ordered_rel.len() + post.len());
    out.extend(pre.into_iter().map(|(_, o)| o));
    out.extend(ordered_rel);
    out.extend(post.into_iter().map(|(_, o)| o));
    out
}

fn topo_sort_reconcile_relations<'a>(
    items: Vec<&'a CanonicalObjectEntry>,
) -> Vec<&'a CanonicalObjectEntry> {
    let key_of = |obj: &CanonicalObjectEntry| -> (String, String) {
        if obj.kind == DdlObjectKind::Function {
            (String::new(), obj.name.to_ascii_lowercase())
        } else {
            (obj.db.to_ascii_lowercase(), obj.name.to_ascii_lowercase())
        }
    };

    let mut by_key: HashMap<(String, String), &'a CanonicalObjectEntry> =
        HashMap::with_capacity(items.len());
    let mut order_keys: Vec<(String, String)> = Vec::with_capacity(items.len());
    let mut deps_map: HashMap<(String, String), Vec<(String, String)>> =
        HashMap::with_capacity(items.len());

    for obj in items {
        let key = key_of(obj);
        let mut deps = Vec::new();
        if let Ok(parsed) = parse(&obj.create_sql)
            && let Some(stmt) = parsed.statements.first()
        {
            let select = match stmt {
                Statement::CreateView(cv) => Some(cv.select.as_ref()),
                Statement::CreateMaterializedView(cmv) => Some(cmv.select.as_ref()),
                Statement::CreateFunction(cf) => match &cf.body {
                    CreateFunctionBody::Table { body, .. } => Some(body.as_ref()),
                    _ => None,
                },
                _ => None,
            };
            if let Some(sel) = select {
                let default_db = if obj.db.is_empty() {
                    "default"
                } else {
                    obj.db.as_str()
                };
                for (dep_db, dep_name) in collect_select_table_refs(sel, default_db) {
                    deps.push((dep_db.to_ascii_lowercase(), dep_name.to_ascii_lowercase()));
                }
                let mut tf_names = Vec::new();
                collect_select_table_fn_names(sel, &mut tf_names);
                for fn_name in tf_names {
                    deps.push((String::new(), fn_name.to_ascii_lowercase()));
                }
            }
        }
        order_keys.push(key.clone());
        deps_map.insert(key.clone(), deps);
        by_key.insert(key, obj);
    }

    fn dfs<'a>(
        key: &(String, String),
        by_key: &HashMap<(String, String), &'a CanonicalObjectEntry>,
        deps_map: &HashMap<(String, String), Vec<(String, String)>>,
        visited: &mut HashSet<(String, String)>,
        visiting: &mut HashSet<(String, String)>,
        out: &mut Vec<&'a CanonicalObjectEntry>,
    ) {
        if visited.contains(key) || !visiting.insert(key.clone()) {
            return;
        }
        if let Some(deps) = deps_map.get(key) {
            for dep in deps {
                if dep != key && by_key.contains_key(dep) {
                    dfs(dep, by_key, deps_map, visited, visiting, out);
                }
            }
        }
        visiting.remove(key);
        if visited.insert(key.clone())
            && let Some(&obj) = by_key.get(key)
        {
            out.push(obj);
        }
    }

    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
    let mut out = Vec::with_capacity(order_keys.len());
    for key in &order_keys {
        dfs(
            key,
            &by_key,
            &deps_map,
            &mut visited,
            &mut visiting,
            &mut out,
        );
    }
    out
}

fn collect_select_table_fn_names(select: &Select, out: &mut Vec<String>) {
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            collect_select_table_fn_names(&cte.select, out);
        }
    }
    collect_body_table_fn_names(&select.body, out);
}

fn collect_body_table_fn_names(body: &SelectBody, out: &mut Vec<String>) {
    match body {
        SelectBody::Select(SelectCore::Query { from, .. }) => {
            if let Some(tree) = from {
                collect_join_tree_table_fn_names(tree, out);
            }
        }
        SelectBody::Select(SelectCore::Values { .. }) => {}
        SelectBody::Paren(inner) => collect_select_table_fn_names(inner, out),
        SelectBody::Compound { left, right, .. } => {
            collect_body_table_fn_names(left, out);
            collect_body_table_fn_names(right, out);
        }
    }
}

fn collect_join_tree_table_fn_names(tree: &JoinTree, out: &mut Vec<String>) {
    match tree {
        JoinTree::Table(src) => collect_source_table_fn_names(src, out),
        JoinTree::Join { left, right, .. } => {
            collect_join_tree_table_fn_names(left, out);
            collect_source_table_fn_names(right, out);
        }
    }
}

fn collect_source_table_fn_names(src: &TableOrSubquery, out: &mut Vec<String>) {
    match src {
        TableOrSubquery::Table { .. } => {}
        TableOrSubquery::Subquery { select, .. } => collect_select_table_fn_names(select, out),
        TableOrSubquery::Join(tree) => collect_join_tree_table_fn_names(tree, out),
        TableOrSubquery::Pivot { source, .. } | TableOrSubquery::Unpivot { source, .. } => {
            collect_source_table_fn_names(source, out);
        }
        TableOrSubquery::TableFunction { name, args, .. } => {
            if name.schema.is_none() {
                out.push(name.name.clone());
            }
            for arg in args {
                collect_tf_arg_table_fn_names(arg, out);
            }
        }
    }
}

fn collect_tf_arg_table_fn_names(arg: &TableFunctionArg, out: &mut Vec<String>) {
    match arg {
        TableFunctionArg::Select(sel) | TableFunctionArg::Explain { select: sel, .. } => {
            collect_select_table_fn_names(sel, out);
        }
        TableFunctionArg::TableFunction { name, args } => {
            if name.schema.is_none() {
                out.push(name.name.clone());
            }
            for a in args {
                collect_tf_arg_table_fn_names(a, out);
            }
        }
        TableFunctionArg::Else { query, fallback } => {
            collect_tf_arg_table_fn_names(query, out);
            collect_tf_arg_table_fn_names(fallback, out);
        }
        TableFunctionArg::Expr(_) | TableFunctionArg::Settings(_) => {}
    }
}

fn is_transient_ddl_error(err: &Error) -> bool {
    matches!(
        err.error_code(),
        ErrorCode::IoError
            | ErrorCode::QueryMemoryLimitExceeded
            | ErrorCode::TimeoutExceeded
            | ErrorCode::InternalError
    )
}

fn is_idempotent_ddl_error(err: &Error, op: DdlOp) -> bool {
    match op {
        DdlOp::Create | DdlOp::CreateOrReplace => {
            err.error_code() == ErrorCode::ObjectAlreadyExists
        }
        DdlOp::Drop => matches!(
            err.error_code(),
            ErrorCode::UnknownTable
                | ErrorCode::UnknownDatabase
                | ErrorCode::UnknownView
                | ErrorCode::UnknownDictionary
                | ErrorCode::UnknownFunction
                | ErrorCode::UnknownIndex
        ),
        DdlOp::Alter | DdlOp::Rename => false,
    }
}

fn read_applied_version(path: &Path) -> Result<u64, Error> {
    match fs::read(path) {
        Ok(raw) => {
            let raw: [u8; 16] = raw.try_into().map_err(|_| {
                Error::new(
                    ErrorCode::FormatError,
                    format!("corrupt applied catalog version file: {}", path.display()),
                )
            })?;
            if raw[0..4] != APPLIED_VER_MAGIC {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    format!("corrupt applied catalog version file: {}", path.display()),
                ));
            }
            let ver = u64::from_be_bytes([
                raw[4], raw[5], raw[6], raw[7], raw[8], raw[9], raw[10], raw[11],
            ]);
            let expected_crc = u32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
            if crc32c::crc32c(&raw[0..12]) != expected_crc {
                return Err(Error::new(
                    ErrorCode::ChecksumDoesntMatch,
                    format!(
                        "CRC32C mismatch in applied catalog version file: {}",
                        path.display()
                    ),
                ));
            }
            Ok(ver)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(Error::new(ErrorCode::IoError, err.to_string())),
    }
}

fn write_applied_version(path: &Path, version: u64) -> Result<(), Error> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(
        ".applied_catalog_version.tmp.{}",
        std::process::id()
    ));
    let mut buf = [0u8; 16];
    buf[0..4].copy_from_slice(&APPLIED_VER_MAGIC);
    buf[4..12].copy_from_slice(&version.to_be_bytes());
    let crc = crc32c::crc32c(&buf[0..12]);
    buf[12..16].copy_from_slice(&crc.to_be_bytes());
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)
        .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
    file.write_all(&buf)
        .and_then(|()| file.sync_all())
        .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
    drop(file);
    fs::rename(&tmp, path).map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Canonical DDL preparation (pre-assigning deterministic UUIDs before Raft)
// ---------------------------------------------------------------------------

struct PreparedDdl {
    db: String,
    session_db: String,
    canonical_sql: String,
    object_kind: DdlObjectKind,
    object_name: String,
    op: DdlOp,
    snapshot_create_sql: Option<String>,
    rename_to: Option<(String, String)>,
}

fn rewrite_alter_target_if_renamed(alter_sql: &str, db: &str, name: &str) -> String {
    if let Ok(parsed) = parse(alter_sql)
        && let Some(Statement::AlterTable(mut ct)) = parsed.statements.into_iter().next()
    {
        ct.name = QualifiedName {
            schema: Some(db.to_owned()),
            name: name.to_owned(),
        };
        if let Some(formatted) = format_statement(&Statement::AlterTable(ct), Layout::OneLine) {
            return formatted;
        }
    }
    alter_sql.to_owned()
}

fn resolve_qualified(name: &QualifiedName, current_db: &str) -> (String, String) {
    let db = name.schema.as_deref().unwrap_or(current_db).to_owned();
    (db, name.name.clone())
}

fn prepare_ddl_for_metastore(
    current_db: &str,
    sql: &str,
    state: &MetastoreState,
) -> Result<PreparedDdl, Error> {
    let session_db = current_db.to_owned();
    let ast = parse(sql)?;
    let Some(stmt) = ast.statements.first() else {
        return Ok(PreparedDdl {
            db: current_db.to_owned(),
            session_db,
            canonical_sql: sql.to_owned(),
            object_kind: DdlObjectKind::Other,
            object_name: String::new(),
            op: DdlOp::Alter,
            snapshot_create_sql: None,
            rename_to: None,
        });
    };

    match stmt {
        Statement::CreateTable(ct) => {
            let (db, name) = resolve_qualified(&ct.name, current_db);
            let mut canonical = ct.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let canonical_sql = format_create_table(&canonical, Layout::OneLine);
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Table,
                object_name: name,
                op: DdlOp::Create,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::CreateDatabase(cd) => {
            let mut canonical = cd.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let canonical_sql = format_statement(
                &Statement::CreateDatabase(canonical.clone()),
                Layout::OneLine,
            )
            .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db: "default".to_owned(),
                session_db: "default".to_owned(),
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Database,
                object_name: canonical.name,
                op: DdlOp::Create,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::DropDatabase(dd) => Ok(PreparedDdl {
            db: "default".to_owned(),
            session_db: "default".to_owned(),
            canonical_sql: sql.to_owned(),
            object_kind: DdlObjectKind::Database,
            object_name: dd.name.clone(),
            op: DdlOp::Drop,
            snapshot_create_sql: None,
            rename_to: None,
        }),
        Statement::CreateView(cv) => {
            let (db, name) = resolve_qualified(&cv.name, current_db);
            let mut canonical = cv.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let op = if canonical.or_replace {
                DdlOp::CreateOrReplace
            } else {
                DdlOp::Create
            };
            let canonical_sql =
                format_statement(&Statement::CreateView(canonical), Layout::OneLine)
                    .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::View,
                object_name: name,
                op,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::CreateMaterializedView(cmv) => {
            let (db, name) = resolve_qualified(&cmv.name, current_db);
            let mut canonical = cmv.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            if canonical.to.is_none() && canonical.inner_uuid.is_none() {
                canonical.inner_uuid = Some(coordinator_types::new_uuid()?);
            }
            let op = if canonical.or_replace {
                DdlOp::CreateOrReplace
            } else {
                DdlOp::Create
            };
            let canonical_sql = format_statement(
                &Statement::CreateMaterializedView(canonical),
                Layout::OneLine,
            )
            .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::MaterializedView,
                object_name: name,
                op,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::CreateDictionary(cd) => {
            let (db, name) = resolve_qualified(&cd.name, current_db);
            let mut canonical = cd.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let canonical_sql =
                format_statement(&Statement::CreateDictionary(canonical), Layout::OneLine)
                    .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Dictionary,
                object_name: name,
                op: DdlOp::Create,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::CreateSequence(cs) => {
            let (db, name) = resolve_qualified(&cs.name, current_db);
            let mut canonical = cs.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let canonical_sql =
                format_statement(&Statement::CreateSequence(canonical), Layout::OneLine)
                    .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Sequence,
                object_name: name,
                op: DdlOp::Create,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        // Persistent SQL functions live in a global namespace independent of `current_db`,
        // so canonicalize `db` to `"default"` just like `CreateDatabase`/`DropDatabase`.
        Statement::CreateFunction(cf) => Ok(PreparedDdl {
            db: "default".to_owned(),
            session_db,
            canonical_sql: sql.to_owned(),
            object_kind: DdlObjectKind::Function,
            object_name: cf.name.clone(),
            op: if cf.or_replace {
                DdlOp::CreateOrReplace
            } else {
                DdlOp::Create
            },
            snapshot_create_sql: Some(sql.to_owned()),
            rename_to: None,
        }),
        Statement::CreateTrigger(ct) => {
            let db = ct.table.schema.as_deref().unwrap_or(current_db).to_owned();
            let mut canonical = ct.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let op = if canonical.or_replace {
                DdlOp::CreateOrReplace
            } else {
                DdlOp::Create
            };
            let name = format!("{}.{}", canonical.table.name, canonical.name);
            let canonical_sql =
                format_statement(&Statement::CreateTrigger(canonical), Layout::OneLine)
                    .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Trigger,
                object_name: name,
                op,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::CreateProcedure(cp) => {
            let (db, name) = resolve_qualified(&cp.name, current_db);
            let mut canonical = cp.clone();
            if canonical.uuid.is_none() {
                canonical.uuid = Some(coordinator_types::new_uuid()?);
            }
            let op = if canonical.or_replace {
                DdlOp::CreateOrReplace
            } else {
                DdlOp::Create
            };
            let canonical_sql =
                format_statement(&Statement::CreateProcedure(canonical), Layout::OneLine)
                    .unwrap_or_else(|| sql.to_owned());
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: canonical_sql.clone(),
                object_kind: DdlObjectKind::Procedure,
                object_name: name,
                op,
                snapshot_create_sql: Some(canonical_sql),
                rename_to: None,
            })
        }
        Statement::Drop(d) => {
            let (db, name) = if d.kind == DropKind::Function {
                ("default".to_owned(), d.name.name.clone())
            } else if d.kind == DropKind::Trigger {
                let db = d
                    .table
                    .as_ref()
                    .and_then(|t| t.schema.as_deref())
                    .or(d.name.schema.as_deref())
                    .unwrap_or(current_db)
                    .to_owned();
                let name = match &d.table {
                    Some(tbl) => format!("{}.{}", tbl.name, d.name.name),
                    None => d.name.name.clone(),
                };
                (db, name)
            } else {
                resolve_qualified(&d.name, current_db)
            };
            let kind = match d.kind {
                DropKind::Table => DdlObjectKind::Table,
                DropKind::View => DdlObjectKind::View,
                DropKind::MaterializedView => DdlObjectKind::MaterializedView,
                DropKind::Dictionary => DdlObjectKind::Dictionary,
                DropKind::Sequence => DdlObjectKind::Sequence,
                DropKind::Function => DdlObjectKind::Function,
                DropKind::Trigger => DdlObjectKind::Trigger,
                DropKind::Procedure => DdlObjectKind::Procedure,
                DropKind::Index => DdlObjectKind::Other,
            };
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: sql.to_owned(),
                object_kind: kind,
                object_name: name,
                op: DdlOp::Drop,
                snapshot_create_sql: None,
                rename_to: None,
            })
        }
        Statement::RenameTable { from, to } => {
            let (db, name) = resolve_qualified(from, current_db);
            let (new_db, new_name) = resolve_qualified(to, current_db);
            let q_from = QualifiedName {
                schema: Some(db.clone()),
                name: name.clone(),
            };
            let q_to = QualifiedName {
                schema: Some(new_db.clone()),
                name: new_name.clone(),
            };
            let canonical_sql = format_statement(
                &Statement::RenameTable {
                    from: q_from,
                    to: q_to.clone(),
                },
                Layout::OneLine,
            )
            .unwrap_or_else(|| {
                format!(
                    "RENAME TABLE {}.{} TO {}.{}",
                    coordinator_sql::quote_identifier(&db),
                    coordinator_sql::quote_identifier(&name),
                    coordinator_sql::quote_identifier(&new_db),
                    coordinator_sql::quote_identifier(&new_name),
                )
            });
            let old_key = CatalogObjectKey {
                kind: DdlObjectKind::Table,
                db: db.to_ascii_lowercase(),
                name: name.to_ascii_lowercase(),
            };
            let rewritten_create = state
                .canonical_objects
                .get(&old_key)
                .and_then(|prev| parse(&prev.create_sql).ok())
                .and_then(|parsed| parsed.statements.into_iter().next())
                .and_then(|s| match s {
                    Statement::CreateTable(mut ct) => {
                        ct.name = q_to;
                        Some(format_create_table(&ct, Layout::OneLine))
                    }
                    _ => None,
                });
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql,
                object_kind: DdlObjectKind::Table,
                object_name: name,
                op: DdlOp::Rename,
                snapshot_create_sql: rewritten_create,
                rename_to: Some((new_db, new_name)),
            })
        }
        Statement::AlterTable(ct) => {
            let (db, name) = resolve_qualified(&ct.name, current_db);
            Ok(PreparedDdl {
                db,
                session_db,
                canonical_sql: sql.to_owned(),
                object_kind: DdlObjectKind::Table,
                object_name: name,
                op: DdlOp::Alter,
                snapshot_create_sql: None,
                rename_to: None,
            })
        }
        _ => Ok(PreparedDdl {
            db: current_db.to_owned(),
            session_db,
            canonical_sql: sql.to_owned(),
            object_kind: DdlObjectKind::Other,
            object_name: String::new(),
            op: DdlOp::Alter,
            snapshot_create_sql: None,
            rename_to: None,
        }),
    }
}

// ---------------------------------------------------------------------------
// MetastoreHost: server-side lifecycle, topology watcher, and SQL bridges
// ---------------------------------------------------------------------------

/** Server-owned controller hosting [`MetastoreService`], [`CatalogApplier`], and watchers. */
pub(crate) struct MetastoreHost {
    service: Arc<MetastoreService>,
    applier: Arc<CatalogApplier>,
    transport: Arc<NativeMetastoreTransport>,
    cluster_config: ClusterConfig,
    runtime_handle: Handle,
    context: Arc<ServerContext>,
    health: Arc<ServerHealth>,
    coordinator: Option<std::sync::Weak<NodeCoordinator>>,
    replication: Option<Arc<ReplicationService>>,
    shutdown: Arc<AtomicBool>,
}

impl Drop for MetastoreHost {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl MetastoreHost {
    /**
     * Start the embedded Raft metastore on `runtime_handle` and bind live topology,
     * catalog applier, and shard failover watchers.
     *
     * When `coordinator` is `None`, the node starts in standby/joinable mode (accepting
     * Raft replication and applying committed DDLs from the cluster leader).
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        runtime_handle: Handle,
        data_dir: &Path,
        listen_addr: SocketAddr,
        self_tls_enabled: bool,
        cluster_config: &ClusterConfig,
        context: Arc<ServerContext>,
        health: Arc<ServerHealth>,
        coordinator: Option<Arc<NodeCoordinator>>,
        replication: Option<Arc<ReplicationService>>,
    ) -> Result<Arc<Self>, Error> {
        let meta_cfg = metastore_config_from_cluster(cluster_config);
        let seed = build_bootstrap_seed(cluster_config, listen_addr, self_tls_enabled);
        let transport = Arc::new(NativeMetastoreTransport::new(cluster_config));
        let applier = Arc::new(CatalogApplier::open(data_dir, Arc::clone(&context))?);

        let service = runtime_handle.block_on(MetastoreService::start(
            data_dir,
            meta_cfg,
            seed,
            Arc::clone(&transport) as Arc<dyn MetastoreRpcTransport>,
        ))?;
        service.set_applied_catalog_version(applier.applied_version());

        // In multi-shard mode, cluster DDL flows through the Raft metastore so shard
        // replication logs only carry data mutations; in single-shard primary+replica mode,
        // `ReplicationLog` still carries transactional DDL in strict LSN order.
        if let Some(repl) = &replication {
            repl.set_metastore_owns_ddl(!cluster_config.remote_shards.is_empty());
        }

        let host = Arc::new(Self {
            service,
            applier,
            transport,
            cluster_config: cluster_config.clone(),
            runtime_handle: runtime_handle.clone(),
            context: Arc::clone(&context),
            health,
            coordinator: coordinator.as_ref().map(Arc::downgrade),
            replication,
            shutdown: Arc::new(AtomicBool::new(false)),
        });

        context.set_metastore_source(Some(
            Arc::downgrade(&host) as std::sync::Weak<dyn MetastoreSource>
        ));
        context.set_metastore_admin(Some(
            Arc::downgrade(&host) as std::sync::Weak<dyn MetastoreAdmin>
        ));
        if let Some(coord) = &coordinator {
            coord.set_metastore_bridge(Some(Arc::clone(&host) as Arc<dyn MetastoreBridge>));
        }

        // Spawn reactive state watcher (topology updates + DDL catch-up + failover/demotion).
        let watcher = Arc::clone(&host);
        runtime_handle.spawn(async move {
            watcher.run_state_watcher().await;
        });

        // Spawn periodic liveness heartbeat reporter to the Raft leader.
        let hb_host = Arc::clone(&host);
        runtime_handle.spawn(async move {
            hb_host.run_heartbeat_loop().await;
        });

        Ok(host)
    }

    /** Handle one incoming `REQUEST_RAFT_*` wire frame directly on the async Tokio reactor. */
    pub(crate) async fn handle_wire_rpc(&self, kind: u8, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let req: MetastoreRpcRequest = serde_json::from_slice(payload).map_err(|e| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("malformed metastore RPC payload: {e}"),
            )
        })?;
        if rpc_request_kind(&req) != kind {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "metastore RPC opcode mismatch: header=0x{kind:02x}, payload=0x{:02x}",
                    rpc_request_kind(&req)
                ),
            ));
        }
        let resp = self.service.handle_rpc(req).await;
        let body = serde_json::to_vec(&resp).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                format!("failed to encode metastore RPC response: {e}"),
            )
        })?;
        let mut out = Vec::with_capacity(1 + body.len());
        out.push(STATUS_OK);
        out.extend_from_slice(&body);
        Ok(out)
    }

    /**
     * Non-blocking `(running, has_leader)` Raft readiness status for `/readyz`.
     *
     * Returns `(false, false)` immediately once graceful shutdown begins.
     */
    pub(crate) fn readiness_status(&self) -> (bool, bool) {
        if self.shutdown.load(Ordering::Acquire) {
            return (false, false);
        }
        self.service.readiness_status()
    }

    /** Gracefully stop background tasks and the OpenRaft node (non-blocking, safe in `Drop`). */
    pub(crate) fn shutdown(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        self.detach_hooks();
        let svc = Arc::clone(&self.service);
        self.runtime_handle.spawn(async move {
            svc.shutdown().await;
        });
    }

    /** Gracefully stop background tasks and await OpenRaft shutdown before dropping the runtime. */
    pub(crate) fn shutdown_blocking(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        self.detach_hooks();
        let svc = Arc::clone(&self.service);
        self.runtime_handle.block_on(async move {
            svc.shutdown().await;
        });
    }

    fn detach_hooks(&self) {
        if let Some(coord) = self.coordinator.as_ref().and_then(std::sync::Weak::upgrade) {
            coord.set_metastore_bridge(None);
        }
        self.context.set_metastore_source(None);
        self.context.set_metastore_admin(None);
    }

    async fn run_state_watcher(self: Arc<Self>) {
        let mut rx = self.service.subscribe_state();
        let mut last_topo_ver = 0u64;
        let mut last_access_ver = 0u64;
        loop {
            let state = Arc::clone(&rx.borrow_and_update());
            let mut needs_retry = false;
            if state.initialized && state.topology_version > last_topo_ver {
                if self.project_topology_and_failover(&state).await {
                    last_topo_ver = state.topology_version;
                } else {
                    needs_retry = true;
                }
            }
            if state.access_version > 0
                && (state.access_version != last_access_ver
                    || state.access_version != self.context.access_store().sql_version())
            {
                let access_store = self.context.access_store();
                let next_access = state.access_state.clone();
                let target_access_ver = state.access_version;
                match tokio::task::spawn_blocking(move || {
                    access_store.replace_sql_state(next_access)
                })
                .await
                {
                    Ok(Ok(())) => {
                        last_access_ver = target_access_ver;
                    }
                    Ok(Err(err)) => {
                        needs_retry = true;
                        META_LOG.error(format_args!(
                            "AccessStore sync failed at committed access_version {target_access_ver}: {err}"
                        ));
                    }
                    Err(err) => {
                        needs_retry = true;
                        META_LOG.error(format_args!("AccessStore sync task panicked: {err}"));
                    }
                }
            }
            if state.catalog_version > self.applier.applied_version() {
                let applier = Arc::clone(&self.applier);
                let svc = Arc::clone(&self.service);
                let st = Arc::clone(&state);
                match tokio::task::spawn_blocking(move || applier.catch_up(&st)).await {
                    Ok(Ok(ver)) => svc.set_applied_catalog_version(ver),
                    Ok(Err(err)) => {
                        needs_retry = true;
                        META_LOG.error(format_args!(
                            "CatalogApplier failed at committed version {}: {err}",
                            state.catalog_version
                        ));
                    }
                    Err(err) => {
                        needs_retry = true;
                        META_LOG.error(format_args!("CatalogApplier task panicked: {err}"));
                    }
                }
            }
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            if needs_retry {
                // Retry after a short backoff even if no further Raft entries arrive, so a
                // transient promotion/demotion or catalog I/O failure self-heals automatically.
                tokio::select! {
                    res = rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            } else if rx.changed().await.is_err() {
                break;
            }
        }
    }

    /** Flush cached inter-node TLS client configs so rotated CA certificates take effect. */
    pub(crate) fn clear_tls_cache(&self) {
        self.transport.clear_tls_cache();
    }

    /**
     * Project Raft topology into the local coordinator and drive shard promotion/demotion.
     *
     * # Returns
     *
     * `true` when all local role transitions completed cleanly, or `false` when a promotion
     * or demotion failed and the caller must retry.
     */
    async fn project_topology_and_failover(&self, state: &MetastoreState) -> bool {
        self.transport.update_peer_tls(state);
        let self_id = self.service.node_id();
        let Some(self_rec) = state.nodes.get(self_id) else {
            return true;
        };

        let mut local_shard_primary_ep: Option<NodeEndpoint> = None;
        let mut local_replicas = Vec::new();
        let mut remote_shards = Vec::new();
        let mut local_shard_epoch = 1u64;
        let mut local_shard_primary = self_id.to_owned();

        for shard in state.shards.values() {
            if shard.shard_id == self_rec.shard_id {
                local_shard_epoch = shard.epoch;
                local_shard_primary = shard.primary_node_id.clone();
                if shard.primary_node_id != self_id
                    && let Some(primary_rec) = state.nodes.get(&shard.primary_node_id)
                {
                    local_shard_primary_ep = Some(self.endpoint_for_record(primary_rec));
                }
                for rep_id in &shard.replica_node_ids {
                    if rep_id != self_id
                        && let Some(rec) = state.nodes.get(rep_id)
                    {
                        local_replicas.push(self.endpoint_for_record(rec));
                    }
                }
                continue;
            }

            let Some(primary_rec) = state.nodes.get(&shard.primary_node_id) else {
                continue;
            };
            let primary_ep = self.endpoint_for_record(primary_rec);
            let mut reps = Vec::with_capacity(shard.replica_node_ids.len());
            for rep_id in &shard.replica_node_ids {
                if let Some(rec) = state.nodes.get(rep_id) {
                    reps.push(self.endpoint_for_record(rec));
                }
            }
            remote_shards.push(RemoteShardConfig {
                id: shard.shard_id.clone(),
                primary: primary_ep,
                replicas: reps,
            });
        }

        if let Some(coord) = self.coordinator.as_ref().and_then(std::sync::Weak::upgrade) {
            coord.topology().apply_metastore_update(
                state.topology_version,
                self_rec.shard_id.clone(),
                self_rec.role,
                local_shard_primary_ep.as_ref(),
                &local_replicas,
                &remote_shards,
            );
        }

        // Drive automatic shard promotion / self-healing demotion in `ReplicationService`
        // off the Tokio I/O thread so disk `fsync` never stalls Raft heartbeats.
        let mut role_transition_ok = true;
        if let Some(repl) = &self.replication {
            repl.set_metastore_owns_ddl(!remote_shards.is_empty());
            if local_shard_primary == self_id {
                let repl_bg = Arc::clone(repl);
                let reps_bg = local_replicas;
                let self_id_owned = self_id.to_owned();
                match tokio::task::spawn_blocking(move || {
                    repl_bg.promote_to_epoch(local_shard_epoch, reps_bg)
                })
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        role_transition_ok = false;
                        META_LOG.error(format_args!(
                            "Failed to promote local node '{self_id_owned}' to primary at epoch {local_shard_epoch}: {err}"
                        ));
                    }
                    Err(err) => {
                        role_transition_ok = false;
                        META_LOG.error(format_args!(
                            "Promote task panicked for node '{self_id_owned}': {err}"
                        ));
                    }
                }
            } else {
                let (_, local_epoch, _, _, _) = repl.local_status_metrics();
                if repl.current_role() == NodeRoleKind::Primary || local_epoch < local_shard_epoch {
                    let repl_bg = Arc::clone(repl);
                    let self_id_owned = self_id.to_owned();
                    match tokio::task::spawn_blocking(move || {
                        repl_bg.demote_to_replica(local_shard_epoch)
                    })
                    .await
                    {
                        Ok(Ok(())) => {
                            let svc = Arc::clone(&self.service);
                            let shard_id = self_rec.shard_id.clone();
                            let nid = self_id_owned;
                            tokio::spawn(async move {
                                let _ = svc
                                    .confirm_node_demoted(shard_id, nid, local_shard_epoch)
                                    .await;
                            });
                        }
                        Ok(Err(err)) => {
                            role_transition_ok = false;
                            META_LOG.error(format_args!(
                                "Failed to demote local node '{self_id_owned}' to replica at epoch {local_shard_epoch}: {err}"
                            ));
                        }
                        Err(err) => {
                            role_transition_ok = false;
                            META_LOG.error(format_args!(
                                "Demote task panicked for node '{self_id_owned}': {err}"
                            ));
                        }
                    }
                }
            }
        }
        role_transition_ok
    }

    fn endpoint_for_record(&self, rec: &MetaNodeRecord) -> NodeEndpoint {
        let (auth, mut tls) = self.transport.resolve_creds(&rec.node_id);
        if rec.tls_enabled {
            tls.enabled = true;
        }
        NodeEndpoint {
            id: rec.node_id.clone(),
            address: rec.address.clone(),
            auth,
            tls,
            weight: rec.weight.max(1),
            max_disk_usage_percent: rec.max_disk_usage_percent.clamp(1, 99),
            timeout_ms: self.cluster_config.timeout_ms,
        }
    }

    async fn run_heartbeat_loop(self: Arc<Self>) {
        let interval = Duration::from_millis(
            self.service
                .config()
                .heartbeat_interval_ms
                .clamp(100, 1_000),
        );
        while !self.shutdown.load(Ordering::Acquire) {
            tokio::time::sleep(interval).await;
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            let (local_shard_id, default_role) =
                if let Some(coord) = self.coordinator.as_ref().and_then(std::sync::Weak::upgrade) {
                    let snap = coord.topology().snapshot();
                    (snap.local_shard_id.clone(), snap.self_config.role)
                } else {
                    let shard = match self.cluster_config.self_node.role {
                        NodeRoleKind::Primary => self.cluster_config.self_node.id.clone(),
                        NodeRoleKind::Replica => self
                            .cluster_config
                            .self_node
                            .replica_of
                            .clone()
                            .unwrap_or_else(|| self.cluster_config.self_node.id.clone()),
                    };
                    (shard, self.cluster_config.self_node.role)
                };
            let (role, epoch, applied_lsn, is_fenced) = if let Some(repl) = &self.replication {
                let (readonly, epoch, lsn, _, state_str) = repl.local_status_metrics();
                (
                    repl.current_role(),
                    epoch.max(1),
                    lsn,
                    state_str == "fenced"
                        || (repl.current_role() == NodeRoleKind::Primary && readonly),
                )
            } else {
                (default_role, 1, 0, false)
            };
            let (free_bytes, total_bytes) = self
                .context
                .disk_space()
                .ok()
                .flatten()
                .map_or((0, 0), |s| (s.free, s.total));
            let hb = NodeHeartbeat {
                node_id: self.service.node_id().to_owned(),
                shard_id: local_shard_id,
                role,
                epoch,
                applied_lsn,
                is_fenced,
                free_bytes,
                total_bytes,
                applied_catalog_version: self.applier.applied_version(),
                binary_version: VERSION.to_owned(),
                min_cluster_version: ClusterVersion::BINARY_MIN_CLUSTER_VERSION,
                max_cluster_version: ClusterVersion::BINARY_MAX_CLUSTER_VERSION,
                protocol_version: PROTOCOL_VERSION,
                is_draining: self.health.is_draining(),
            };
            let _ = self.service.send_heartbeat(hb).await;
        }
    }

    /** Current authoritative active cluster compatibility version from Raft state. */
    pub(crate) fn active_cluster_version(&self) -> ClusterVersion {
        self.service.active_cluster_version()
    }

    /** Live cluster compatibility version and upgrade state snapshot for Prometheus `/metrics`. */
    pub(crate) fn upgrade_metrics_snapshot(&self) -> (String, String, &'static str, bool) {
        let m = self.service.metrics_snapshot();
        (
            m.cluster_version.to_string(),
            m.upgrade_state
                .target_version()
                .map(|v| v.to_string())
                .unwrap_or_default(),
            m.upgrade_state.as_str(),
            m.mixed_versions,
        )
    }

    /**
     * Proactively transfer local shard primary ownership (when replicas exist) and Raft
     * leadership (when this node is leader) within `timeout` prior to shutting down.
     *
     * Best-effort: logs and records Prometheus handover metrics without failing shutdown.
     */
    pub(crate) async fn graceful_handover_async(&self, timeout: Duration) {
        if timeout.is_zero() || self.shutdown.load(Ordering::Acquire) {
            self.health
                .handover_metrics()
                .record_shard(HandoverOutcome::Skipped);
            self.health
                .handover_metrics()
                .record_raft(HandoverOutcome::Skipped);
            return;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let self_id = self.service.node_id().to_owned();
        let state = self.service.state();

        // 1. Hand over local shard primary role to a healthy caught-up replica first,
        //    so writes switch smoothly without waiting for `failover_timeout_ms`.
        let local_primary_shard = state
            .shards
            .values()
            .find(|s| s.primary_node_id == self_id && !s.replica_node_ids.is_empty())
            .map(|s| s.shard_id.clone());
        if let Some(shard_id) = local_primary_shard {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let budget = rem.min(Duration::from_secs(2));
            match tokio::time::timeout(
                budget,
                self.service
                    .graceful_switchover_shard(shard_id.clone(), None),
            )
            .await
            {
                Ok(Ok(new_epoch)) => {
                    META_LOG.information(format_args!(
                        "Proactively handed over primary ownership of shard '{shard_id}' (epoch={new_epoch}) during graceful drain."
                    ));
                    self.health
                        .handover_metrics()
                        .record_shard(HandoverOutcome::Ok);
                }
                Ok(Err(err)) => {
                    META_LOG.warning(format_args!(
                        "Graceful shard primary handover for '{shard_id}' did not complete: {err}"
                    ));
                    self.health
                        .handover_metrics()
                        .record_shard(HandoverOutcome::Failed);
                }
                Err(_) => {
                    META_LOG.warning(format_args!(
                        "Graceful shard primary handover for '{shard_id}' timed out."
                    ));
                    self.health
                        .handover_metrics()
                        .record_shard(HandoverOutcome::Failed);
                }
            }
        } else {
            self.health
                .handover_metrics()
                .record_shard(HandoverOutcome::Skipped);
        }

        // 2. Transfer Raft metastore leadership to another non-draining voter.
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            self.health
                .handover_metrics()
                .record_raft(HandoverOutcome::Skipped);
            return;
        }
        match self.service.graceful_step_down(rem).await {
            Ok(true) => {
                META_LOG.information(format_args!(
                    "Proactively transferred Raft metastore leadership away from '{self_id}' during graceful drain."
                ));
                self.health
                    .handover_metrics()
                    .record_raft(HandoverOutcome::Ok);
            }
            Ok(false) => {
                self.health
                    .handover_metrics()
                    .record_raft(HandoverOutcome::Skipped);
            }
            Err(err) => {
                META_LOG.warning(format_args!(
                    "Graceful Raft leadership step-down failed: {err}"
                ));
                self.health
                    .handover_metrics()
                    .record_raft(HandoverOutcome::Failed);
            }
        }
    }

    /** Blocking entry point for [`Self::graceful_handover_async`] (used by `SYSTEM DRAIN`). */
    pub(crate) fn graceful_handover_blocking(&self, timeout: Duration) {
        self.runtime_handle
            .block_on(self.graceful_handover_async(timeout));
    }
    /**
     * Synchronize the local shared [`coordinator::AccessStore`] with the latest committed
     * Raft metastore RBAC state (`state.access_state`).
     */
    pub(crate) fn sync_access_from_state(&self, state: &MetastoreState) -> Result<(), Error> {
        if state.access_version == 0 {
            return Ok(());
        }
        let store = self.context.access_store();
        if store.sql_version() == state.access_version {
            return Ok(());
        }
        store.replace_sql_state(state.access_state.clone())
    }

    /** Catch up local `AccessStore` from the current committed Raft metastore snapshot. */
    pub(crate) fn sync_access_now(&self) -> Result<(), Error> {
        let state = self.service.state();
        self.sync_access_from_state(&state)
    }

    /**
     * Bootstrap the initial SQL administrator through Raft metastore consensus when
     * `COORDINATORDB_ADMIN_*` environment variables are set and zero users exist.
     *
     * If users already exist locally or in the persisted Raft state, the environment
     * variables are ignored safely. When this node is already the Raft leader, the
     * pre-hashed `CreateUser` mutation is proposed synchronously; otherwise an async
     * background task waits until either this node becomes leader (and proposes through
     * Raft) or another leader commits an admin (which this node receives via Raft).
     *
     * # Errors
     *
     * Propagates `Argon2id` hashing errors or local `AccessStore` sync failures.
     */
    pub(crate) fn apply_or_schedule_admin_bootstrap(
        self: &Arc<Self>,
        bootstrap: crate::bootstrap::AdminBootstrap,
    ) -> Result<(), Error> {
        self.sync_access_now()?;
        let state = self.service.state();
        if !self.context.access_store().is_anonymous_mode()
            || state.access_version > 0
            || !state.access_state.users.is_empty()
        {
            META_LOG.information(format_args!(
                "Authentication: ignoring COORDINATORDB_ADMIN_* bootstrap variables because users already exist"
            ));
            return Ok(());
        }

        let (username, mutation) = bootstrap.into_create_admin_mutation()?;

        // Fast path: if this node is already the elected Raft leader (e.g. single-node
        // metastore), propose synchronously so the admin is ready before listeners accept.
        if self.runtime_handle.block_on(self.service.current_leader())
            == Some(self.service.raft_id())
        {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
            if let Ok(target_ver) = self
                .runtime_handle
                .block_on(self.service.propose_access_change(mutation.clone(), now_ms))
            {
                let timeout =
                    Duration::from_millis(self.service.config().rpc_timeout_ms.max(5_000));
                let _ = self
                    .runtime_handle
                    .block_on(self.service.wait_access_version(target_ver, timeout));
                let latest = self.service.state();
                self.sync_access_from_state(&latest)?;
                META_LOG.information(format_args!(
                    "Authentication: bootstrapped initial SQL admin '{username}' from environment"
                ));
                return Ok(());
            }
        }

        // Multi-node cluster startup path: wait asynchronously until Raft elects a leader
        // (after TCP listeners are accepting peer RPCs) so only the leader proposes and
        // followers receive the admin cleanly through Raft without diverging locally.
        let host = Arc::clone(self);
        self.runtime_handle.spawn(async move {
            host.run_admin_bootstrap_loop(username, mutation).await;
        });
        Ok(())
    }

    async fn run_admin_bootstrap_loop(
        self: Arc<Self>,
        username: String,
        mutation: coordinator::AccessMutation,
    ) {
        let mut rx = self.service.subscribe_state();
        while !self.shutdown.load(Ordering::Acquire) {
            let state = Arc::clone(&rx.borrow_and_update());
            if state.access_version > 0
                || !state.access_state.users.is_empty()
                || !self.context.access_store().is_anonymous_mode()
            {
                if state.access_version > 0 {
                    let host = Arc::clone(&self);
                    let st = Arc::clone(&state);
                    let _ =
                        tokio::task::spawn_blocking(move || host.sync_access_from_state(&st)).await;
                }
                META_LOG.information(format_args!(
                    "Authentication: ignoring COORDINATORDB_ADMIN_* bootstrap variables because users already exist"
                ));
                return;
            }

            if self.service.current_leader().await == Some(self.service.raft_id()) {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
                match self
                    .service
                    .propose_access_change(mutation.clone(), now_ms)
                    .await
                {
                    Ok(target_ver) => {
                        let timeout =
                            Duration::from_millis(self.service.config().rpc_timeout_ms.max(5_000));
                        let _ = self.service.wait_access_version(target_ver, timeout).await;
                        let latest = self.service.state();
                        let host = Arc::clone(&self);
                        let _ = tokio::task::spawn_blocking(move || {
                            host.sync_access_from_state(&latest)
                        })
                        .await;
                        META_LOG.information(format_args!(
                            "Authentication: bootstrapped initial SQL admin '{username}' from environment"
                        ));
                        return;
                    }
                    Err(err) => {
                        if self.shutdown.load(Ordering::Acquire) {
                            return;
                        }
                        META_LOG.warning(format_args!(
                            "Authentication: retrying cluster admin bootstrap after Raft error: {err}"
                        ));
                    }
                }
            }

            tokio::select! {
                res = rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }

    /** Look up a committed 2PC distributed transaction decision in local replicated Raft state. */
    pub(crate) fn lookup_dtx_decision(
        &self,
        gtx_id: u128,
    ) -> Option<coordinator_metastore::DistributedTxDecision> {
        self.service.lookup_dtx_decision(gtx_id)
    }

    /**
     * Linearizably resolve an in-doubt `gtx_id` through Raft by proposing a monotonic
     * `Aborted` decision (`Some(Committed)` on conflict, `Some(Aborted)` on success,
     * `None` if Raft quorum is currently unreachable).
     */
    pub(crate) fn resolve_dtx_decision_or_abort(
        &self,
        gtx_id: u128,
        decided_at_ms: u64,
    ) -> Option<coordinator_metastore::DistributedTxDecision> {
        self.runtime_handle.block_on(
            self.service
                .resolve_dtx_decision_or_abort(gtx_id, decided_at_ms),
        )
    }
}

impl MetastoreBridge for MetastoreHost {
    fn propose_and_apply_ddl(&self, current_db: &str, sql: &str) -> Result<(), Error> {
        let current_state = self.service.state();
        let prepared = prepare_ddl_for_metastore(current_db, sql, &current_state)?;
        let timeout = Duration::from_millis(self.service.config().rpc_timeout_ms.max(5_000));
        let catalog_version = self
            .runtime_handle
            .block_on(self.service.propose_ddl_in_session(
                prepared.db,
                prepared.session_db,
                prepared.canonical_sql,
                prepared.object_kind,
                prepared.object_name,
                prepared.op,
                prepared.snapshot_create_sql,
                prepared.rename_to,
            ))?;
        self.runtime_handle
            .block_on(self.service.wait_catalog_version(catalog_version, timeout))?;
        let state = self.service.state();
        let applied = self.applier.catch_up(&state)?;
        self.service.set_applied_catalog_version(applied);
        self.applier
            .wait_applied_for_proposer(catalog_version, timeout)?;
        Ok(())
    }

    fn propose_and_apply_access(
        &self,
        mutation: coordinator::AccessMutation,
    ) -> Result<u64, Error> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let timeout = Duration::from_millis(self.service.config().rpc_timeout_ms.max(5_000));
        let target_ver = self
            .runtime_handle
            .block_on(self.service.propose_access_change(mutation, now_ms))?;
        self.runtime_handle
            .block_on(self.service.wait_access_version(target_ver, timeout))?;
        let state = self.service.state();
        self.sync_access_from_state(&state)?;
        Ok(target_ver)
    }

    fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
        let state = self.service.state();
        self.sync_access_from_state(&state)?;
        let committed = state.catalog_version;
        if self.applier.applied_version() >= committed {
            return Ok(());
        }
        let applied = self.applier.catch_up(&state)?;
        self.service.set_applied_catalog_version(applied);
        Ok(())
    }

    fn wait_for_catalog_version(&self, target_version: u64) -> Result<(), Error> {
        if self.applier.applied_version() >= target_version {
            return Ok(());
        }
        let timeout = Duration::from_millis(self.service.config().rpc_timeout_ms.max(5_000));
        self.runtime_handle
            .block_on(self.service.wait_catalog_version(target_version, timeout))?;
        let state = self.service.state();
        let applied = self.applier.catch_up(&state)?;
        self.service.set_applied_catalog_version(applied);
        self.applier.wait_applied(target_version, timeout)?;
        Ok(())
    }

    fn current_catalog_version(&self) -> u64 {
        self.applier.applied_version()
    }

    fn node_metastore_info(&self, node_id: &str) -> (String, u64) {
        let m = self.service.metrics_snapshot();
        if node_id == m.node_id {
            return (m.role.as_str().to_owned(), m.applied_catalog_version);
        }
        let rid = derive_raft_node_id(node_id);
        let role = if m.leader_id == node_id {
            "leader"
        } else if m.voter_ids.contains(&rid) {
            "follower"
        } else if m.learner_ids.contains(&rid) {
            "learner"
        } else {
            ""
        };
        (role.to_owned(), m.committed_catalog_version)
    }

    fn record_dtx_decision(
        &self,
        gtx_id: u128,
        decision: coordinator_cluster::DistributedTxDecisionKind,
        coordinator_node_id: &str,
        participant_shards: &[String],
        decided_at_ms: u64,
    ) -> Result<(), Error> {
        let meta_decision = match decision {
            coordinator_cluster::DistributedTxDecisionKind::Committed => {
                coordinator_metastore::DistributedTxDecision::Committed
            }
            coordinator_cluster::DistributedTxDecisionKind::Aborted => {
                coordinator_metastore::DistributedTxDecision::Aborted
            }
        };
        self.runtime_handle
            .block_on(self.service.record_dtx_decision(
                gtx_id,
                meta_decision,
                coordinator_node_id.to_owned(),
                participant_shards.to_vec(),
                decided_at_ms,
            ))
    }

    fn prune_dtx_decision(&self, gtx_id: u128) -> Result<(), Error> {
        self.runtime_handle
            .block_on(self.service.prune_dtx_decision(gtx_id))
    }

    fn lookup_dtx_decision(
        &self,
        gtx_id: u128,
    ) -> Option<coordinator_cluster::DistributedTxDecisionKind> {
        self.service.lookup_dtx_decision(gtx_id).map(|d| match d {
            coordinator_metastore::DistributedTxDecision::Committed => {
                coordinator_cluster::DistributedTxDecisionKind::Committed
            }
            coordinator_metastore::DistributedTxDecision::Aborted => {
                coordinator_cluster::DistributedTxDecisionKind::Aborted
            }
        })
    }
}

impl MetastoreSource for MetastoreHost {
    fn snapshot(&self) -> Vec<SystemMetastore> {
        let m = self.service.metrics_snapshot();
        vec![SystemMetastore {
            node_id: m.node_id,
            raft_id: m.raft_id,
            role: m.role.as_str().to_owned(),
            leader_id: m.leader_id,
            current_term: m.current_term,
            last_log_index: m.last_log_index,
            committed_index: m.committed_index,
            applied_catalog_version: m.applied_catalog_version,
            committed_catalog_version: m.committed_catalog_version,
            topology_version: m.topology_version,
            voters_count: m.voters_count,
            learners_count: m.learners_count,
            quorum_healthy: m.quorum_healthy,
            cluster_version: m.cluster_version.to_string(),
            upgrade_state: m.upgrade_state.as_str().to_owned(),
            target_cluster_version: m
                .upgrade_state
                .target_version()
                .map(|v| v.to_string())
                .unwrap_or_default(),
            mixed_versions: m.mixed_versions,
        }]
    }
}

impl MetastoreAdmin for MetastoreHost {
    fn add_node(
        &self,
        node_id: &str,
        address: &str,
        shard_id: Option<&str>,
        role: Option<&str>,
        weight: Option<u32>,
        max_disk_usage_percent: Option<u8>,
        tls: bool,
    ) -> Result<(), Error> {
        if node_id.is_empty() || address.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "SYSTEM ADD NODE requires non-empty node_id and address",
            ));
        }
        let parsed_role = match role.map(|s| s.to_ascii_lowercase()).as_deref() {
            None | Some("primary") => NodeRoleKind::Primary,
            Some("replica") => NodeRoleKind::Replica,
            Some(other) => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("ROLE must be PRIMARY or REPLICA, not '{other}'"),
                ));
            }
        };
        let effective_shard = match shard_id {
            Some(s) if !s.is_empty() => s.to_owned(),
            _ => match parsed_role {
                NodeRoleKind::Primary => node_id.to_owned(),
                NodeRoleKind::Replica => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "SYSTEM ADD NODE ... ROLE REPLICA requires SHARD '<shard_id>'",
                    ));
                }
            },
        };
        let disk_pct = max_disk_usage_percent.unwrap_or(self.cluster_config.max_disk_usage_percent);
        if !(1..=99).contains(&disk_pct) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("MAX_DISK_USAGE_PERCENT must be between 1 and 99, got {disk_pct}"),
            ));
        }
        let record = MetaNodeRecord {
            node_id: node_id.to_owned(),
            raft_id: derive_raft_node_id(node_id),
            shard_id: effective_shard,
            role: parsed_role,
            address: address.to_owned(),
            weight: weight.unwrap_or(1).max(1),
            max_disk_usage_percent: disk_pct,
            tls_enabled: tls,
        };
        self.runtime_handle
            .block_on(self.service.add_node(record))
            .map(|_| ())
    }

    fn remove_node(&self, node_id: &str) -> Result<(), Error> {
        self.runtime_handle
            .block_on(self.service.remove_node(node_id.to_owned()))
            .map(|_| ())
    }

    fn failover_shard(&self, shard_id: &str, target_replica_id: Option<&str>) -> Result<(), Error> {
        self.runtime_handle
            .block_on(
                self.service
                    .failover_shard(shard_id.to_owned(), target_replica_id.map(str::to_owned)),
            )
            .map(|_| ())
    }

    fn step_down_metastore(&self) -> Result<(), Error> {
        self.runtime_handle.block_on(self.service.step_down())
    }

    fn finalize_cluster_upgrade(
        &self,
        target: Option<ClusterVersion>,
    ) -> Result<ClusterVersion, Error> {
        self.runtime_handle
            .block_on(self.service.finalize_cluster_upgrade(target))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_metastore::CanonicalObjectEntry;

    #[test]
    fn prepare_ddl_qualifies_cross_db_rename_preserves_session_db_and_normalizes_functions() {
        let mut state = MetastoreState::default();
        let create_t1 = prepare_ddl_for_metastore(
            "analytics",
            "CREATE TABLE analytics.t1 (id Int64) ENGINE = MemoryStore",
            &state,
        )
        .unwrap();
        state.canonical_objects.insert(
            CatalogObjectKey {
                kind: DdlObjectKind::Table,
                db: "analytics".to_owned(),
                name: "t1".to_owned(),
            },
            CanonicalObjectEntry {
                kind: DdlObjectKind::Table,
                db: "analytics".to_owned(),
                session_db: "analytics".to_owned(),
                name: "t1".to_owned(),
                create_sql: create_t1.canonical_sql,
                catalog_version: 1,
                alter_sqls: Vec::new(),
                renamed_at_version: 0,
            },
        );

        // 1. Cross-DB RENAME with unqualified target must qualify BOTH ends so replaying
        //    never renames `analytics.t1` into `analytics.t2` instead of `default.t2`.
        let renamed =
            prepare_ddl_for_metastore("default", "RENAME TABLE analytics.t1 TO t2", &state)
                .unwrap();
        assert_eq!(renamed.db, "analytics");
        assert_eq!(renamed.session_db, "default");
        assert_eq!(
            renamed.rename_to,
            Some(("default".to_owned(), "t2".to_owned()))
        );
        let parsed_rename = parse(&renamed.canonical_sql).unwrap();
        match &parsed_rename.statements[0] {
            Statement::RenameTable { from, to } => {
                assert_eq!(from.schema.as_deref(), Some("analytics"));
                assert_eq!(from.name, "t1");
                assert_eq!(to.schema.as_deref(), Some("default"));
                assert_eq!(to.name, "t2");
            }
            other => panic!("expected RenameTable, got {other:?}"),
        }
        let snap_sql = renamed
            .snapshot_create_sql
            .as_deref()
            .expect("rewritten snapshot CREATE TABLE must exist");
        let parsed_snap = parse(snap_sql).unwrap();
        match &parsed_snap.statements[0] {
            Statement::CreateTable(ct) => {
                assert_eq!(ct.name.schema.as_deref(), Some("default"));
                assert_eq!(ct.name.name, "t2");
            }
            other => panic!("expected CreateTable, got {other:?}"),
        }

        // 2. Cross-DB CREATE VIEW preserves `session_db = "default"` separately from owning
        //    `db = "analytics"` so unqualified `FROM src` resolves in `default`.
        let view = prepare_ddl_for_metastore(
            "default",
            "CREATE VIEW analytics.v AS SELECT * FROM src",
            &state,
        )
        .unwrap();
        assert_eq!(view.db, "analytics");
        assert_eq!(view.session_db, "default");

        // 3. Global functions always normalize `db` to `"default"` regardless of `current_db`,
        //    so CREATE in `analytics` and DROP in `default` target the exact same canonical key.
        let create_fn = prepare_ddl_for_metastore(
            "analytics",
            "CREATE FUNCTION double_x AS (x) -> x * 2",
            &state,
        )
        .unwrap();
        let drop_fn =
            prepare_ddl_for_metastore("default", "DROP FUNCTION double_x", &state).unwrap();
        assert_eq!(create_fn.db, "default");
        assert_eq!(drop_fn.db, "default");
        assert_eq!(create_fn.object_kind, DdlObjectKind::Function);
        assert_eq!(drop_fn.object_kind, DdlObjectKind::Function);
        assert_eq!(create_fn.object_name, "double_x");
        assert_eq!(drop_fn.object_name, "double_x");
    }

    #[test]
    fn trigger_ddl_keys_include_table_name_for_create_and_drop() {
        let state = MetastoreState::default();
        let c1 = prepare_ddl_for_metastore(
            "default",
            "CREATE TRIGGER audit AFTER INSERT ON orders FOR EACH ROW EXECUTE BEGIN RETURN; END",
            &state,
        )
        .unwrap();
        let c2 = prepare_ddl_for_metastore(
            "default",
            "CREATE TRIGGER audit AFTER INSERT ON payments FOR EACH ROW EXECUTE BEGIN RETURN; END",
            &state,
        )
        .unwrap();
        assert_eq!(c1.object_kind, DdlObjectKind::Trigger);
        assert_eq!(c1.object_name, "orders.audit");
        assert_eq!(c2.object_name, "payments.audit");

        let d1 =
            prepare_ddl_for_metastore("default", "DROP TRIGGER audit ON orders", &state).unwrap();
        assert_eq!(d1.object_kind, DdlObjectKind::Trigger);
        assert_eq!(d1.object_name, "orders.audit");
    }

    #[test]
    fn snapshot_reconcile_orders_tables_before_udtfs_and_respects_view_mv_udtf_dependencies() {
        let mut state = MetastoreState::default();
        let insert = |state: &mut MetastoreState,
                      kind: DdlObjectKind,
                      db: &str,
                      name: &str,
                      ver: u64,
                      sql: &str| {
            let key_db = if kind == DdlObjectKind::Function {
                String::new()
            } else {
                db.to_ascii_lowercase()
            };
            state.canonical_objects.insert(
                CatalogObjectKey {
                    kind,
                    db: key_db,
                    name: name.to_ascii_lowercase(),
                },
                CanonicalObjectEntry {
                    kind,
                    db: db.to_owned(),
                    session_db: db.to_owned(),
                    name: name.to_owned(),
                    create_sql: sql.to_owned(),
                    catalog_version: ver,
                    alter_sqls: Vec::new(),
                    renamed_at_version: 0,
                },
            );
        };

        insert(
            &mut state,
            DdlObjectKind::Function,
            "default",
            "scalar_fn",
            10,
            "CREATE FUNCTION scalar_fn AS (x) -> x + 1",
        );
        insert(
            &mut state,
            DdlObjectKind::Table,
            "default",
            "orders",
            2,
            "CREATE TABLE default.orders(id Int64) ENGINE = ColumnStore ORDER BY id",
        );
        insert(
            &mut state,
            DdlObjectKind::View,
            "default",
            "v_after_udtf",
            3,
            "CREATE VIEW default.v_after_udtf AS SELECT * FROM get_orders(5)",
        );
        insert(
            &mut state,
            DdlObjectKind::Function,
            "default",
            "get_orders",
            4,
            "CREATE FUNCTION get_orders(n Int64) RETURNS TABLE (id Int64) AS $$ SELECT id FROM default.v_base LIMIT n $$",
        );
        insert(
            &mut state,
            DdlObjectKind::View,
            "default",
            "v_base",
            5,
            "CREATE VIEW default.v_base AS SELECT id FROM default.orders",
        );

        let ordered = order_canonical_objects_for_reconcile(&state);
        let names: Vec<&str> = ordered.iter().map(|o| o.name.as_str()).collect();
        let pos = |n: &str| names.iter().position(|&x| x == n).unwrap();

        assert!(pos("scalar_fn") < pos("orders"));
        assert!(pos("orders") < pos("v_base"));
        assert!(pos("v_base") < pos("get_orders"));
        assert!(pos("get_orders") < pos("v_after_udtf"));
    }
}
