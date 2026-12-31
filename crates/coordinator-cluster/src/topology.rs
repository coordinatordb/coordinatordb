/*!
 * Declarative and live cluster topology: shards, primary nodes, replicas, per-node
 * authentication credentials, and health snapshots.
 *
 * Every CoordinatorDB server in a cluster is equal (no master node). Internally, the
 * topology is modeled uniformly as a list of shards where shard 0 represents the local
 * server (plus its optional `<self><replicas>`) and each configured `<node>` represents
 * a remote shard primary (plus its own optional `<replicas>`).
 */

use coordinator_columns::WireCompression;
use coordinator_replication::{NodeRoleKind, ReplicationConfig};
use std::collections::HashSet;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/** Authentication credentials used to connect to one remote node or replica. */
#[derive(Clone, PartialEq, Eq, Default)]
pub enum NodeAuth {
    /** Connect anonymously as `default` with an empty password. */
    #[default]
    Anonymous,
    /** Authenticate using the target server's personal `<self><secret>` key. */
    Secret(String),
    /** Authenticate using an explicit SQL RBAC username and optional password. */
    UserPassword {
        user: String,
        password: Option<String>,
    },
}

impl fmt::Debug for NodeAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeAuth::Anonymous => f.write_str("NodeAuth::Anonymous"),
            NodeAuth::Secret(_) => f.write_str("NodeAuth::Secret(<redacted>)"),
            NodeAuth::UserPassword { user, password } => f
                .debug_struct("NodeAuth::UserPassword")
                .field("user", user)
                .field("password_set", &password.is_some())
                .finish(),
        }
    }
}

/** Optional native TLS settings for connecting to one remote node or replica. */
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeTls {
    pub enabled: bool,
    pub ca_path: Option<PathBuf>,
}

/** Static configuration of one remote CoordinatorDB node (primary or replica). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeEndpoint {
    /** Unique identifier within the cluster configuration. */
    pub id: String,
    /** Socket address `host:port` (or `[ipv6]:port`). */
    pub address: String,
    /** Per-node authentication credentials. */
    pub auth: NodeAuth,
    /** Optional TLS parameters. */
    pub tls: NodeTls,
    /** Relative placement weight (`>= 1`). */
    pub weight: u32,
    /** Stop placing `INSERT`s here once disk usage reaches this percent (`1..=99`). */
    pub max_disk_usage_percent: u8,
    /** Per-node connect/read/write timeout in milliseconds. */
    pub timeout_ms: u64,
}

/** How the coordinator reacts when all members of a shard are unreachable. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnNodeError {
    /** Log a warning and return partial results from live shards. */
    #[default]
    Skip,
    /** Abort the statement and return an error to the client. */
    Fail,
}

/** Built-in strategy selecting which eligible shard receives each `INSERT`. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlacementKind {
    /** Choose the live shard with the most free bytes below its `max_disk_usage_percent`. */
    #[default]
    MostFree,
    /** Write locally until the local threshold is reached, then spill to the freest remote shard. */
    FillLocalFirst,
}

/** Configuration of the local server (`<cluster><self>`) and its replicas. */
#[derive(Clone, PartialEq, Eq)]
pub struct SelfNodeConfig {
    pub id: String,
    /** Advertised `host:port` address used by peers in Raft metastore membership. */
    pub address: Option<String>,
    /** Personal secret key verified for incoming `HELLO_FLAG_LOCAL_ONLY` node connections. */
    pub secret: Option<String>,
    /** Operational role within the local shard (`primary` or `replica`). */
    pub role: NodeRoleKind,
    /** Expected shard ID of the primary when `role == NodeRoleKind::Replica`. */
    pub replica_of: Option<String>,
    pub weight: u32,
    pub max_disk_usage_percent: u8,
    pub replicas: Vec<NodeEndpoint>,
}

impl Default for SelfNodeConfig {
    fn default() -> Self {
        Self {
            id: "local".to_owned(),
            address: None,
            secret: None,
            role: NodeRoleKind::Primary,
            replica_of: None,
            weight: 1,
            max_disk_usage_percent: 80,
            replicas: Vec::new(),
        }
    }
}

impl fmt::Debug for SelfNodeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelfNodeConfig")
            .field("id", &self.id)
            .field("address", &self.address)
            .field("secret_set", &self.secret.is_some())
            .field("role", &self.role)
            .field("replica_of", &self.replica_of)
            .field("weight", &self.weight)
            .field("max_disk_usage_percent", &self.max_disk_usage_percent)
            .field("replicas", &self.replicas)
            .finish()
    }
}

/** Configuration for the embedded Raft metastore (`<cluster><consensus>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsensusConfig {
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub failover_timeout_ms: u64,
    pub max_voters: usize,
    pub auto_failover: bool,
    pub snapshot_threshold_logs: u64,
    pub rpc_timeout_ms: u64,
    pub auto_finalize_upgrade: bool,
}

impl Default for ConsensusConfig {
    fn default() -> Self {
        Self {
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_interval_ms: 100,
            failover_timeout_ms: 5_000,
            max_voters: 5,
            auto_failover: true,
            snapshot_threshold_logs: 1_000,
            rpc_timeout_ms: 5_000,
            auto_finalize_upgrade: false,
        }
    }
}

/** Static definition of one shard: either local or a remote primary, plus optional replicas. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteShardConfig {
    pub id: String,
    pub primary: NodeEndpoint,
    pub replicas: Vec<NodeEndpoint>,
}

/** Default broadcast-join threshold (16 MiB) below which the smaller side is broadcast. */
pub const DEFAULT_SHUFFLE_BROADCAST_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;
/** Default per-input RAM buffer in [`ExchangeHub`](crate::ExchangeHub) before spilling to disk (32 MiB). */
pub const DEFAULT_SHUFFLE_BUFFER_BYTES: u64 = 32 * 1024 * 1024;
/** Default lifetime timeout for an active distributed shuffle exchange (30 s). */
pub const DEFAULT_SHUFFLE_TIMEOUT_MS: u64 = 30_000;

/** Full cluster configuration parsed from `<cluster>` in `config.xml`. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterConfig {
    /** Whether a `<cluster>` section was explicitly present in `config.xml`. */
    pub configured: bool,
    pub self_node: SelfNodeConfig,
    pub max_disk_usage_percent: u8,
    pub placement: PlacementKind,
    pub on_node_error: OnNodeError,
    pub timeout_ms: u64,
    pub health_interval_ms: u64,
    /** Inter-shard columnar block compression (`lz4`, `zstd`, or `none`). */
    pub compression: WireCompression,
    /** Broadcast the smaller join side when its cluster size is at or below this byte limit. */
    pub shuffle_broadcast_threshold_bytes: u64,
    /** Maximum in-memory bytes buffered per shuffle input before spilling compressed blocks to disk. */
    pub shuffle_buffer_bytes: u64,
    /** Expiration timeout in milliseconds for an inactive or stalled shuffle exchange. */
    pub shuffle_timeout_ms: u64,
    pub replication: ReplicationConfig,
    pub consensus: ConsensusConfig,
    pub remote_shards: Vec<RemoteShardConfig>,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            configured: false,
            self_node: SelfNodeConfig::default(),
            max_disk_usage_percent: 80,
            placement: PlacementKind::MostFree,
            on_node_error: OnNodeError::Skip,
            timeout_ms: 3_000,
            health_interval_ms: 5_000,
            compression: WireCompression::Lz4,
            shuffle_broadcast_threshold_bytes: DEFAULT_SHUFFLE_BROADCAST_THRESHOLD_BYTES,
            shuffle_buffer_bytes: DEFAULT_SHUFFLE_BUFFER_BYTES,
            shuffle_timeout_ms: DEFAULT_SHUFFLE_TIMEOUT_MS,
            replication: ReplicationConfig::default(),
            consensus: ConsensusConfig::default(),
            remote_shards: Vec::new(),
        }
    }
}

impl ClusterConfig {
    /** Whether this server should activate distributed multi-node execution. */
    pub fn has_cluster_nodes(&self) -> bool {
        !self.remote_shards.is_empty() || !self.self_node.replicas.is_empty()
    }

    /** Whether this server should activate per-shard replication (as primary or replica). */
    pub fn has_replication(&self) -> bool {
        self.self_node.role == NodeRoleKind::Replica || !self.self_node.replicas.is_empty()
    }

    /** Whether this server should activate the embedded Raft metastore (full or standby). */
    pub fn has_metastore(&self) -> bool {
        self.configured || self.has_cluster_nodes()
    }
}

/** Live health and disk-capacity snapshot of one node (local or remote). */
#[derive(Debug, Clone, Default)]
pub struct NodeHealth {
    pub alive: bool,
    pub probed: bool,
    pub readonly: bool,
    pub draining: bool,
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub server_version: String,
    pub last_checked: Option<Instant>,
    pub last_checked_unix: Option<u64>,
    pub consecutive_failures: u32,
    pub last_error: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub replication_state: String,
    pub protocol_version: u32,
    pub min_cluster_version: String,
    pub max_cluster_version: String,
}

impl NodeHealth {
    /** Disk usage percentage in `0..=100`, or `100` when total capacity is unknown/zero. */
    pub fn used_percent(&self) -> u8 {
        if self.total_bytes == 0 {
            return 100;
        }
        let used = self.total_bytes.saturating_sub(self.free_bytes);
        let pct = (u128::from(used) * 100) / u128::from(self.total_bytes);
        pct.min(100) as u8
    }
}

/** Role of a node within its shard. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    Local,
    Primary,
    Replica,
}

impl NodeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            NodeRole::Local => "local",
            NodeRole::Primary => "primary",
            NodeRole::Replica => "replica",
        }
    }
}

/** Live state for one remote cluster member (either a shard primary or a replica). */
pub struct RemoteMember {
    pub slot_id: usize,
    pub shard_id: String,
    pub role: NodeRole,
    pub endpoint: NodeEndpoint,
    health: RwLock<NodeHealth>,
    known_tables: RwLock<HashSet<(String, String)>>,
}

impl RemoteMember {
    pub fn new(slot_id: usize, shard_id: String, role: NodeRole, endpoint: NodeEndpoint) -> Self {
        Self {
            slot_id,
            shard_id,
            role,
            endpoint,
            health: RwLock::new(NodeHealth::default()),
            known_tables: RwLock::new(HashSet::new()),
        }
    }

    pub fn health(&self) -> NodeHealth {
        self.health
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mark_alive_with_status(
        &self,
        free_bytes: u64,
        total_bytes: u64,
        readonly: bool,
        draining: bool,
        server_version: String,
        epoch: u64,
        applied_lsn: u64,
        lag_ms: u64,
        replication_state: String,
        protocol_version: u32,
        min_cluster_version: String,
        max_cluster_version: String,
    ) {
        let mut h = self.health.write().unwrap_or_else(PoisonError::into_inner);
        h.alive = true;
        h.probed = true;
        h.readonly = readonly;
        h.draining = draining;
        h.free_bytes = free_bytes;
        h.total_bytes = total_bytes;
        if !server_version.is_empty() {
            h.server_version = server_version;
        }
        h.last_checked = Some(Instant::now());
        h.last_checked_unix = Some(unix_now());
        h.consecutive_failures = 0;
        h.last_error.clear();
        h.epoch = epoch;
        h.applied_lsn = applied_lsn;
        h.lag_ms = lag_ms;
        h.replication_state = replication_state;
        if protocol_version > 0 {
            h.protocol_version = protocol_version;
        }
        if !min_cluster_version.is_empty() {
            h.min_cluster_version = min_cluster_version;
        }
        if !max_cluster_version.is_empty() {
            h.max_cluster_version = max_cluster_version;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mark_alive_with_replication(
        &self,
        free_bytes: u64,
        total_bytes: u64,
        readonly: bool,
        server_version: String,
        epoch: u64,
        applied_lsn: u64,
        lag_ms: u64,
        replication_state: String,
    ) {
        self.mark_alive_with_status(
            free_bytes,
            total_bytes,
            readonly,
            false,
            server_version,
            epoch,
            applied_lsn,
            lag_ms,
            replication_state,
            0,
            String::new(),
            String::new(),
        );
    }

    pub fn mark_alive(
        &self,
        free_bytes: u64,
        total_bytes: u64,
        readonly: bool,
        server_version: String,
    ) {
        self.mark_alive_with_replication(
            free_bytes,
            total_bytes,
            readonly,
            server_version,
            0,
            0,
            0,
            String::new(),
        );
    }

    pub fn mark_offline(&self, reason: impl Into<String>) {
        let mut h = self.health.write().unwrap_or_else(PoisonError::into_inner);
        h.alive = false;
        h.probed = true;
        h.last_checked = Some(Instant::now());
        h.last_checked_unix = Some(unix_now());
        h.consecutive_failures = h.consecutive_failures.saturating_add(1);
        h.last_error = reason.into();
        drop(h);
        self.known_tables
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /** Subtract estimated written bytes from cached free space for immediate load balancing. */
    pub fn note_written_bytes(&self, bytes: u64) {
        let mut h = self.health.write().unwrap_or_else(PoisonError::into_inner);
        h.free_bytes = h.free_bytes.saturating_sub(bytes);
    }

    pub fn has_known_table(&self, db: &str, table: &str) -> bool {
        self.known_tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&(db.to_ascii_lowercase(), table.to_ascii_lowercase()))
    }

    pub fn mark_known_table(&self, db: &str, table: &str) {
        self.known_tables
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((db.to_ascii_lowercase(), table.to_ascii_lowercase()));
    }

    pub fn forget_table(&self, db: &str, table: &str) {
        self.known_tables
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(db.to_ascii_lowercase(), table.to_ascii_lowercase()));
    }

    pub fn forget_database(&self, db: &str) {
        let key = db.to_ascii_lowercase();
        self.known_tables
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(d, _)| d != &key);
    }
}

/** One remote shard with its primary member and ordered fallback replicas. */
pub struct RemoteShard {
    pub id: String,
    pub primary: Arc<RemoteMember>,
    pub replicas: Vec<Arc<RemoteMember>>,
}

/** Immutable point-in-time cluster membership snapshot atomically swapped on topology changes. */
pub struct TopologySnapshot {
    pub version: u64,
    pub local_shard_id: String,
    pub self_config: SelfNodeConfig,
    /** Primary node of the local shard when the local server is a replica/demoted primary. */
    pub local_shard_primary: Option<Arc<RemoteMember>>,
    pub local_replicas: Vec<Arc<RemoteMember>>,
    pub remote_shards: Vec<RemoteShard>,
    pub all_remote_members: Vec<Arc<RemoteMember>>,
}

impl TopologySnapshot {
    /**
     * Resolve a peer endpoint by node/shard id from this snapshot without ever
     * transmitting credentials or secrets over the wire.
     */
    pub fn find_peer_by_id(&self, node_id: &str) -> Option<Arc<RemoteMember>> {
        if let Some(member) = self
            .all_remote_members
            .iter()
            .find(|m| m.endpoint.id == node_id)
        {
            return Some(Arc::clone(member));
        }
        if let Some(primary) = &self.local_shard_primary
            && primary.shard_id == node_id
        {
            return Some(Arc::clone(primary));
        }
        self.remote_shards
            .iter()
            .find(|s| s.id == node_id)
            .map(|s| Arc::clone(&s.primary))
    }
}

/** Complete live cluster topology owned by [`NodeCoordinator`](crate::NodeCoordinator). */
pub struct Topology {
    snapshot: RwLock<Arc<TopologySnapshot>>,
    pub local_health: RwLock<NodeHealth>,
}

impl Topology {
    pub fn from_config(config: &ClusterConfig, local_version: &str) -> Self {
        let local_shard_id = match config.self_node.role {
            NodeRoleKind::Primary => config.self_node.id.clone(),
            NodeRoleKind::Replica => config
                .self_node
                .replica_of
                .clone()
                .unwrap_or_else(|| config.self_node.id.clone()),
        };
        let snap = build_topology_snapshot(
            0,
            local_shard_id,
            config.self_node.clone(),
            None,
            &config.self_node.replicas,
            &config.remote_shards,
            None,
        );
        let initial_local = NodeHealth {
            server_version: local_version.to_owned(),
            readonly: config.self_node.role == NodeRoleKind::Replica,
            ..NodeHealth::default()
        };
        Self {
            snapshot: RwLock::new(Arc::new(snap)),
            local_health: RwLock::new(initial_local),
        }
    }

    /** Return an O(1) cloned `Arc` to the current live [`TopologySnapshot`]. */
    pub fn snapshot(&self) -> Arc<TopologySnapshot> {
        Arc::clone(&self.snapshot.read().unwrap_or_else(PoisonError::into_inner))
    }

    /** Atomically swap the live [`TopologySnapshot`] from committed metastore state. */
    pub fn apply_metastore_update(
        &self,
        version: u64,
        local_shard_id: String,
        self_role: NodeRoleKind,
        local_shard_primary: Option<&NodeEndpoint>,
        local_replicas: &[NodeEndpoint],
        remote_shards: &[RemoteShardConfig],
    ) {
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if version > 0 && version <= guard.version {
            return;
        }
        let prev_role = guard.self_config.role;
        let mut next_self = guard.self_config.clone();
        next_self.role = self_role;
        next_self.replicas = local_replicas.to_vec();
        let next = build_topology_snapshot(
            version,
            local_shard_id,
            next_self,
            local_shard_primary,
            local_replicas,
            remote_shards,
            Some(&guard),
        );
        *guard = Arc::new(next);
        drop(guard);
        if prev_role != self_role {
            let mut h = self
                .local_health
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            h.readonly = self_role == NodeRoleKind::Replica;
        }
    }

    pub fn update_local_disk(&self, free_bytes: u64, total_bytes: u64) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.alive = true;
        h.probed = true;
        h.free_bytes = free_bytes;
        h.total_bytes = total_bytes;
        h.last_checked = Some(Instant::now());
        h.last_checked_unix = Some(unix_now());
        h.consecutive_failures = 0;
        h.last_error.clear();
    }

    pub fn update_local_replication(
        &self,
        readonly: bool,
        epoch: u64,
        applied_lsn: u64,
        lag_ms: u64,
        replication_state: String,
    ) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.readonly = readonly;
        h.epoch = epoch;
        h.applied_lsn = applied_lsn;
        h.lag_ms = lag_ms;
        h.replication_state = replication_state;
    }

    pub fn note_local_written_bytes(&self, bytes: u64) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.free_bytes = h.free_bytes.saturating_sub(bytes);
    }

    pub fn local_health(&self) -> NodeHealth {
        self.local_health
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Record local node's draining state for placement, probes, and `system.nodes`. */
    pub fn set_local_draining(&self, draining: bool) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.draining = draining;
    }

    /** Record local node's protocol and cluster-compatibility version range. */
    pub fn set_local_version_info(
        &self,
        protocol_version: u32,
        min_cluster_version: String,
        max_cluster_version: String,
    ) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.protocol_version = protocol_version;
        h.min_cluster_version = min_cluster_version;
        h.max_cluster_version = max_cluster_version;
    }

    /**
     * Return `true` when any live probed remote member reports a different CoordinatorDB
     * binary version or `max_cluster_version` than the local node (rolling upgrade in progress).
     */
    pub fn has_mixed_versions(&self) -> bool {
        let local = self.local_health();
        let snap = self.snapshot();
        for member in &snap.all_remote_members {
            let h = member.health();
            if !h.probed || !h.alive {
                continue;
            }
            if !local.server_version.is_empty()
                && !h.server_version.is_empty()
                && h.server_version != local.server_version
            {
                return true;
            }
            if !local.max_cluster_version.is_empty()
                && !h.max_cluster_version.is_empty()
                && h.max_cluster_version != local.max_cluster_version
            {
                return true;
            }
        }
        false
    }

    /**
     * Resolve a peer endpoint by node/shard id from the current live topology without
     * ever transmitting credentials or secrets over the wire.
     */
    pub fn find_peer_by_id(&self, node_id: &str) -> Option<Arc<RemoteMember>> {
        self.snapshot().find_peer_by_id(node_id)
    }
}

fn reuse_or_create_member(
    prev: Option<&TopologySnapshot>,
    slot_id: usize,
    shard_id: String,
    role: NodeRole,
    endpoint: NodeEndpoint,
) -> Arc<RemoteMember> {
    if let Some(prev_snap) = prev
        && let Some(existing) = prev_snap.all_remote_members.iter().find(|m| {
            m.slot_id == slot_id
                && m.endpoint == endpoint
                && m.shard_id == shard_id
                && m.role == role
        })
    {
        return Arc::clone(existing);
    }
    let member = Arc::new(RemoteMember::new(slot_id, shard_id, role, endpoint));
    // Carry forward health metrics if the same node changed slot/config or switched role
    // (e.g. replica -> primary), resetting stale `readonly`/`probed` on role transitions so a
    // newly promoted primary becomes immediately eligible for INSERT placement and re-probing.
    if let Some(prev_snap) = prev
        && let Some(old) = prev_snap
            .all_remote_members
            .iter()
            .find(|m| m.endpoint.id == member.endpoint.id)
    {
        let mut carried = old.health();
        if old.role != role {
            carried.readonly = role == NodeRole::Replica;
            carried.probed = false;
        }
        *member
            .health
            .write()
            .unwrap_or_else(PoisonError::into_inner) = carried;
    }
    member
}

fn build_topology_snapshot(
    version: u64,
    local_shard_id: String,
    self_config: SelfNodeConfig,
    local_shard_primary_cfg: Option<&NodeEndpoint>,
    local_replicas_cfg: &[NodeEndpoint],
    remote_shards_cfg: &[RemoteShardConfig],
    prev: Option<&TopologySnapshot>,
) -> TopologySnapshot {
    let mut slot = 1usize;
    let mut all_remote_members = Vec::new();

    let local_shard_primary = local_shard_primary_cfg.map(|primary_ep| {
        let member = reuse_or_create_member(
            prev,
            slot,
            local_shard_id.clone(),
            NodeRole::Primary,
            primary_ep.clone(),
        );
        slot += 1;
        all_remote_members.push(Arc::clone(&member));
        member
    });

    let mut local_replicas = Vec::with_capacity(local_replicas_cfg.len());
    for rep in local_replicas_cfg {
        let member = reuse_or_create_member(
            prev,
            slot,
            local_shard_id.clone(),
            NodeRole::Replica,
            rep.clone(),
        );
        slot += 1;
        all_remote_members.push(Arc::clone(&member));
        local_replicas.push(member);
    }

    let mut remote_shards = Vec::with_capacity(remote_shards_cfg.len());
    for shard in remote_shards_cfg {
        let primary = reuse_or_create_member(
            prev,
            slot,
            shard.id.clone(),
            NodeRole::Primary,
            shard.primary.clone(),
        );
        slot += 1;
        all_remote_members.push(Arc::clone(&primary));

        let mut replicas = Vec::with_capacity(shard.replicas.len());
        for rep in &shard.replicas {
            let member = reuse_or_create_member(
                prev,
                slot,
                shard.id.clone(),
                NodeRole::Replica,
                rep.clone(),
            );
            slot += 1;
            all_remote_members.push(Arc::clone(&member));
            replicas.push(member);
        }

        remote_shards.push(RemoteShard {
            id: shard.id.clone(),
            primary,
            replicas,
        });
    }

    TopologySnapshot {
        version,
        local_shard_id,
        self_config,
        local_shard_primary,
        local_replicas,
        remote_shards,
        all_remote_members,
    }
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
