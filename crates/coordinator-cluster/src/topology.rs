/*!
 * Declarative and live cluster topology: shards, primary nodes, replicas, per-node
 * authentication credentials, and health snapshots.
 *
 * Every CoordinatorDB server in a cluster is equal (no master node). Internally, the
 * topology is modeled uniformly as a list of shards where shard 0 represents the local
 * server (plus its optional `<self><replicas>`) and each configured `<node>` represents
 * a remote shard primary (plus its own optional `<replicas>`).
 */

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
    /** Authenticate using an explicit `users.xml` username and optional password. */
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
            .field("secret_set", &self.secret.is_some())
            .field("role", &self.role)
            .field("replica_of", &self.replica_of)
            .field("weight", &self.weight)
            .field("max_disk_usage_percent", &self.max_disk_usage_percent)
            .field("replicas", &self.replicas)
            .finish()
    }
}

/** Static definition of one shard: either local or a remote primary, plus optional replicas. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteShardConfig {
    pub id: String,
    pub primary: NodeEndpoint,
    pub replicas: Vec<NodeEndpoint>,
}

/** Full cluster configuration parsed from `<cluster>` in `config.xml`. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterConfig {
    pub self_node: SelfNodeConfig,
    pub max_disk_usage_percent: u8,
    pub placement: PlacementKind,
    pub on_node_error: OnNodeError,
    pub timeout_ms: u64,
    pub health_interval_ms: u64,
    pub replication: ReplicationConfig,
    pub remote_shards: Vec<RemoteShardConfig>,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            self_node: SelfNodeConfig::default(),
            max_disk_usage_percent: 80,
            placement: PlacementKind::MostFree,
            on_node_error: OnNodeError::Skip,
            timeout_ms: 3_000,
            health_interval_ms: 5_000,
            replication: ReplicationConfig::default(),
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
}

/** Live health and disk-capacity snapshot of one node (local or remote). */
#[derive(Debug, Clone)]
pub struct NodeHealth {
    pub alive: bool,
    pub probed: bool,
    pub readonly: bool,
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
}

impl Default for NodeHealth {
    fn default() -> Self {
        Self {
            alive: false,
            probed: false,
            readonly: false,
            free_bytes: 0,
            total_bytes: 0,
            server_version: String::new(),
            last_checked: None,
            last_checked_unix: None,
            consecutive_failures: 0,
            last_error: String::new(),
            epoch: 0,
            applied_lsn: 0,
            lag_ms: 0,
            replication_state: String::new(),
        }
    }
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
        let mut h = self.health.write().unwrap_or_else(PoisonError::into_inner);
        h.alive = true;
        h.probed = true;
        h.readonly = readonly;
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

/** Complete live cluster topology owned by [`NodeCoordinator`](crate::NodeCoordinator). */
pub struct Topology {
    pub local_shard_id: String,
    pub self_config: SelfNodeConfig,
    pub local_health: RwLock<NodeHealth>,
    pub local_replicas: Vec<Arc<RemoteMember>>,
    pub remote_shards: Vec<RemoteShard>,
    pub all_remote_members: Vec<Arc<RemoteMember>>,
}

impl Topology {
    pub fn from_config(config: &ClusterConfig, local_version: &str) -> Self {
        let local_shard_id = config.self_node.id.clone();
        let mut slot = 1usize;
        let mut all_remote_members = Vec::new();

        let mut local_replicas = Vec::with_capacity(config.self_node.replicas.len());
        for rep in &config.self_node.replicas {
            let member = Arc::new(RemoteMember::new(
                slot,
                local_shard_id.clone(),
                NodeRole::Replica,
                rep.clone(),
            ));
            slot += 1;
            all_remote_members.push(Arc::clone(&member));
            local_replicas.push(member);
        }

        let mut remote_shards = Vec::with_capacity(config.remote_shards.len());
        for shard in &config.remote_shards {
            let primary = Arc::new(RemoteMember::new(
                slot,
                shard.id.clone(),
                NodeRole::Primary,
                shard.primary.clone(),
            ));
            slot += 1;
            all_remote_members.push(Arc::clone(&primary));

            let mut replicas = Vec::with_capacity(shard.replicas.len());
            for rep in &shard.replicas {
                let member = Arc::new(RemoteMember::new(
                    slot,
                    shard.id.clone(),
                    NodeRole::Replica,
                    rep.clone(),
                ));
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

        let mut initial_local = NodeHealth::default();
        initial_local.server_version = local_version.to_owned();

        Self {
            local_shard_id,
            self_config: config.self_node.clone(),
            local_health: RwLock::new(initial_local),
            local_replicas,
            remote_shards,
            all_remote_members,
        }
    }

    pub fn update_local_disk(&self, free_bytes: u64, total_bytes: u64) {
        let mut h = self
            .local_health
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        h.alive = true;
        h.probed = true;
        h.readonly = false;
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
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
