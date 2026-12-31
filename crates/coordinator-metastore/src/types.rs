/*!
 * Core domain types, Raft type configuration, explicit state machines, and RPC envelopes
 * for the embedded CoordinatorDB Raft metastore.
 *
 * Authentication secrets (`<self><secret>`, passwords) are intentionally excluded from all
 * Raft log entries, state snapshots, and RPC payloads.
 */

use coordinator_catalog::access::{AccessMutation, SqlAccessState};
use coordinator_replication::NodeRoleKind;
use coordinator_types::{ClusterVersion, ErrorCode};
use openraft::raft::{
    AppendEntriesRequest, StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse,
    VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, StoredMembershipOf, VoteOf};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

/** Numeric Raft node identifier mapped deterministically from string `node_id`s. */
pub type RaftNodeId = u64;

/**
 * Deterministic 64-bit Raft node ID derived from a cluster node's string identifier.
 *
 * Uses FNV-1a 64-bit mapped into `1..=u64::MAX` (`0` is reserved as invalid).
 */
pub fn derive_raft_node_id(node_id: &str) -> RaftNodeId {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in node_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x00000100000001B3);
    }
    if hash == 0 { 1 } else { hash }
}

/**
 * OpenRaft membership node payload stored inside Raft membership configs.
 *
 * Carries only non-secret addressing metadata; TLS CA paths and node secrets are always
 * resolved from the local server's configuration.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaNode {
    pub node_id: String,
    pub address: String,
}

impl fmt::Display for MetaNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.node_id, self.address)
    }
}

/** Explicit lifecycle state of the local Raft metastore node. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetastoreLifecycle {
    #[default]
    Standalone,
    Bootstrapping,
    Follower,
    Candidate,
    Leader,
    Learner,
}

impl MetastoreLifecycle {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Bootstrapping => "bootstrapping",
            Self::Follower => "follower",
            Self::Candidate => "candidate",
            Self::Leader => "leader",
            Self::Learner => "learner",
        }
    }
}

/** Explicit failover state machine tracked per shard on the Raft leader. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardFailoverState {
    /** Current shard primary is sending heartbeats within timeout. */
    Healthy,
    /** Primary missed one or more heartbeats; waiting for `failover_timeout_ms`. */
    Suspected { since_ms: u64, missed_probes: u32 },
    /** Raft leader is committing a `PromoteShardPrimary` transition. */
    ElectingNewPrimary { target_replica_id: String },
    /** Promotion committed at `new_epoch`; awaiting first heartbeat from new primary. */
    Promoted { new_epoch: u64 },
    /** Primary is unavailable and no eligible healthy replica exists. */
    DegradedNoReplica,
}

impl ShardFailoverState {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Suspected { .. } => "suspected",
            Self::ElectingNewPrimary { .. } => "electing_new_primary",
            Self::Promoted { .. } => "promoted",
            Self::DegradedNoReplica => "degraded_no_replica",
        }
    }
}

/** Explicit state machine for applying committed metastore DDLs to the local catalog. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogApplierState {
    /** Replaying committed DDL entries or a catalog snapshot up to `target_version`. */
    CatchingUp {
        applied_version: u64,
        target_version: u64,
    },
    /** Local catalog matches the latest committed metastore catalog version. */
    CaughtUp { version: u64 },
    /** Applying a committed DDL failed unexpectedly; surfaced in diagnostics. */
    Failed { version: u64, reason: String },
}

impl CatalogApplierState {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::CatchingUp { .. } => "catching_up",
            Self::CaughtUp { .. } => "caught_up",
            Self::Failed { .. } => "failed",
        }
    }
}

/** Custom serde adapter for [`NodeRoleKind`] so `coordinator-replication` stays serde-free. */
mod serde_node_role {
    use coordinator_replication::NodeRoleKind;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(role: &NodeRoleKind, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(role.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<NodeRoleKind, D::Error> {
        let s = String::deserialize(d)?;
        match s.as_str() {
            "primary" => Ok(NodeRoleKind::Primary),
            "replica" => Ok(NodeRoleKind::Replica),
            other => Err(serde::de::Error::custom(format!(
                "unknown NodeRoleKind '{other}'"
            ))),
        }
    }
}

/** Persisted non-secret record of one cluster member inside [`MetastoreState`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaNodeRecord {
    pub node_id: String,
    pub raft_id: RaftNodeId,
    pub shard_id: String,
    #[serde(with = "serde_node_role")]
    pub role: NodeRoleKind,
    pub address: String,
    pub weight: u32,
    pub max_disk_usage_percent: u8,
    pub tls_enabled: bool,
}

/** Persisted record of one cluster shard inside [`MetastoreState`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaShard {
    pub shard_id: String,
    /** Node ID of the authoritative primary for this shard. */
    pub primary_node_id: String,
    /** Monotonic fencing epoch incremented on every primary promotion. */
    pub epoch: u64,
    /** Ordered replica node IDs belonging to this shard. */
    pub replica_node_ids: Vec<String>,
}

/** Kind of catalog object modified by a replicated DDL command. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DdlObjectKind {
    Database,
    Table,
    View,
    MaterializedView,
    Dictionary,
    Sequence,
    Function,
    Trigger,
    Procedure,
    Other,
}

/** High-level DDL mutation kind recorded in the linearizable catalog log. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DdlOp {
    Create,
    CreateOrReplace,
    Alter,
    Drop,
    Rename,
}

/** Unique key of a catalog object inside [`MetastoreState::canonical_objects`]. */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CatalogObjectKey {
    pub kind: DdlObjectKind,
    pub db: String,
    pub name: String,
}

/** Canonical persisted DDL entry used to reconstruct catalog state from a Raft snapshot. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalObjectEntry {
    pub kind: DdlObjectKind,
    pub db: String,
    /** Proposer's active session database when `create_sql` was issued (empty falls back to `db`). */
    #[serde(default)]
    pub session_db: String,
    pub name: String,
    /** Canonical `CREATE ...` SQL (including explicit `UUID '...'` when applicable). */
    pub create_sql: String,
    pub catalog_version: u64,
    /**
     * Ordered `(catalog_version, db, canonical_sql)` schema-evolution DDLs (such as
     * `ALTER TABLE`) committed after `create_sql` so snapshot-recovering nodes reconstruct
     * the exact evolved schema even after `ddl_history` compaction.
     */
    #[serde(default)]
    pub alter_sqls: Vec<(u64, String, String)>,
    /** Catalog version of the most recent `RENAME TABLE` on this object (`0` if never renamed). */
    #[serde(default)]
    pub renamed_at_version: u64,
}

impl CanonicalObjectEntry {
    /** Database context under which `create_sql` should be replayed. */
    pub fn effective_session_db(&self) -> &str {
        if self.session_db.is_empty() {
            &self.db
        } else {
            &self.session_db
        }
    }
}

/** One committed DDL entry in [`MetastoreState::ddl_history`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DdlLogEntry {
    pub catalog_version: u64,
    pub db: String,
    /** Proposer's active session database when `canonical_sql` was issued (empty falls back to `db`). */
    #[serde(default)]
    pub session_db: String,
    /** Canonical SQL executed on every node with `suppress_replication = true`. */
    pub canonical_sql: String,
    pub object_kind: DdlObjectKind,
    pub object_name: String,
    pub op: DdlOp,
    /** Optional updated canonical `CREATE ...` definition for snapshot recovery. */
    pub snapshot_create_sql: Option<String>,
    /** Optional rename target `(new_db, new_name)` when `op == DdlOp::Rename`. */
    pub rename_to: Option<(String, String)>,
}

impl DdlLogEntry {
    /** Database context under which `canonical_sql` should be replayed. */
    pub fn effective_session_db(&self) -> &str {
        if self.session_db.is_empty() {
            &self.db
        } else {
            &self.session_db
        }
    }
}

/** Custom serde adapter for [`ClusterVersion`] so `coordinator-types` stays serde-free. */
mod serde_cluster_version {
    use coordinator_types::ClusterVersion;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(version: &ClusterVersion, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&version.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<ClusterVersion, D::Error> {
        let s = String::deserialize(d)?;
        ClusterVersion::parse_str(&s).map_err(|err| serde::de::Error::custom(err.message()))
    }
}

/** Explicit cluster-wide rolling-upgrade state machine persisted in [`MetastoreState`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterUpgradeState {
    /** All nodes operate at `active`; no unfinalized upgrade is pending. */
    Stable {
        #[serde(with = "serde_cluster_version")]
        active: ClusterVersion,
    },
    /**
     * One or more nodes advertise a newer compatibility version `target`, while the
     * authoritative cluster version stays at `active` (preserving rollback safety)
     * until `SYSTEM UPGRADE CLUSTER FINALIZE` commits.
     */
    Upgrading {
        #[serde(with = "serde_cluster_version")]
        active: ClusterVersion,
        #[serde(with = "serde_cluster_version")]
        target: ClusterVersion,
    },
}

impl Default for ClusterUpgradeState {
    fn default() -> Self {
        Self::Stable {
            active: ClusterVersion::default(),
        }
    }
}

impl ClusterUpgradeState {
    /** Machine-readable state name for `system.metastore` and Prometheus labels. */
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Stable { .. } => "stable",
            Self::Upgrading { .. } => "upgrading",
        }
    }

    /** Currently active authoritative cluster version. */
    pub const fn active_version(&self) -> ClusterVersion {
        match self {
            Self::Stable { active } | Self::Upgrading { active, .. } => *active,
        }
    }

    /** Target cluster version while upgrading, or `None` when stable. */
    pub const fn target_version(&self) -> Option<ClusterVersion> {
        match self {
            Self::Stable { .. } => None,
            Self::Upgrading { target, .. } => Some(*target),
        }
    }
}

/** Compatibility version capability advertised by one cluster member. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeVersionInfo {
    #[serde(default)]
    pub binary_version: String,
    #[serde(default, with = "serde_cluster_version")]
    pub min_cluster_version: ClusterVersion,
    #[serde(default, with = "serde_cluster_version")]
    pub max_cluster_version: ClusterVersion,
    #[serde(default)]
    pub protocol_version: u32,
}

impl Default for NodeVersionInfo {
    fn default() -> Self {
        Self {
            binary_version: String::new(),
            min_cluster_version: ClusterVersion::V0_49,
            max_cluster_version: ClusterVersion::V0_49,
            protocol_version: 23,
        }
    }
}

/** Why a shard primary promotion was proposed to the Raft metastore. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailoverReason {
    /** Automatic failover triggered after missing primary heartbeats. */
    AutomaticTimeout,
    /** Planned operator switchover via `SYSTEM FAILOVER SHARD`. */
    ManualSwitchover,
    /** Proactive switchover triggered by a shard primary draining for rolling restart. */
    GracefulDrainSwitchover,
}

/** Authoritative 2PC decision persisted in the Raft metastore for a distributed transaction. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DistributedTxDecision {
    /** All participants prepared; transaction is permanently committed and must roll forward. */
    Committed,
    /** Transaction aborted; any prepared participant must roll back cleanly. */
    Aborted,
}

impl DistributedTxDecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Aborted => "aborted",
        }
    }
}

/** Persisted 2PC outcome record stored in [`MetastoreState::dtx_decisions`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedTxDecisionRecord {
    pub gtx_id: u128,
    pub decision: DistributedTxDecision,
    pub coordinator_node_id: String,
    pub participant_shards: Vec<String>,
    pub decided_at_ms: u64,
}

/** Replicated command committed through the Raft metastore log. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaCommand {
    /** Seed initial topology on first cluster bootstrap (idempotent if already initialized). */
    InitCluster {
        shards: Vec<MetaShard>,
        nodes: Vec<MetaNodeRecord>,
    },
    /** Apply one linearizable cluster-wide DDL statement. */
    ApplyDdl {
        db: String,
        #[serde(default)]
        session_db: String,
        canonical_sql: String,
        object_kind: DdlObjectKind,
        object_name: String,
        op: DdlOp,
        snapshot_create_sql: Option<String>,
        rename_to: Option<(String, String)>,
    },
    /** Dynamically register a new node (as a new shard primary or replica of an existing shard). */
    AddNode { node: MetaNodeRecord },
    /** Dynamically remove a node from cluster topology. */
    RemoveNode { node_id: String },
    /** Atomically promote a replica to shard primary at `new_epoch = expected_epoch + 1`. */
    PromoteShardPrimary {
        shard_id: String,
        new_primary_id: String,
        expected_epoch: u64,
        new_epoch: u64,
        reason: FailoverReason,
    },
    /** Record that a fenced old primary acknowledged demotion to replica at `epoch`. */
    ConfirmNodeDemoted {
        shard_id: String,
        node_id: String,
        epoch: u64,
    },
    /** Record the authoritative 2PC outcome (`Committed` or `Aborted`) of a distributed transaction. */
    RecordDistributedTxDecision {
        gtx_id: u128,
        decision: DistributedTxDecision,
        coordinator_node_id: String,
        participant_shards: Vec<String>,
        decided_at_ms: u64,
    },
    /** Garbage-collect a settled 2PC decision once all participating shards have finalized. */
    PruneDistributedTxDecision { gtx_id: u128 },
    /**
     * Apply one pre-hashed linearizable SQL RBAC mutation across the cluster.
     *
     * Plaintext passwords are never placed in Raft logs: `mutation` carries only
     * validated `$argon2id$...` hashes prepared by the coordinator.
     */
    ApplyAccessChange {
        mutation: AccessMutation,
        /** Proposer UTC timestamp (ms) so `VALID UNTIL` checks replay deterministically. */
        #[serde(default)]
        now_ms: i64,
    },
    /** Record a node's advertised binary and cluster-compatibility version range in Raft. */
    UpdateNodeVersion {
        node_id: String,
        version: NodeVersionInfo,
    },
    /**
     * Atomically advance the authoritative `cluster_version` to `target` once every
     * registered cluster member advertises `max_cluster_version >= target`.
     */
    FinalizeClusterUpgrade {
        #[serde(with = "serde_cluster_version")]
        target: ClusterVersion,
    },
    /** Idempotent wrapper carrying a client-generated `request_id` so retries cannot double-apply. */
    Deduplicated {
        request_id: u128,
        command: Box<MetaCommand>,
    },
}

impl fmt::Display for MetaCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InitCluster { shards, nodes } => {
                write!(
                    f,
                    "InitCluster(shards={}, nodes={})",
                    shards.len(),
                    nodes.len()
                )
            }
            Self::ApplyDdl {
                db,
                object_kind,
                object_name,
                op,
                ..
            } => write!(f, "ApplyDdl({op:?} {object_kind:?} {db}.{object_name})"),
            Self::AddNode { node } => {
                write!(
                    f,
                    "AddNode({} shard={} role={:?})",
                    node.node_id, node.shard_id, node.role
                )
            }
            Self::RemoveNode { node_id } => write!(f, "RemoveNode({node_id})"),
            Self::PromoteShardPrimary {
                shard_id,
                new_primary_id,
                expected_epoch,
                new_epoch,
                ..
            } => write!(
                f,
                "PromoteShardPrimary(shard={shard_id}, new_primary={new_primary_id}, epoch={expected_epoch}->{new_epoch})"
            ),
            Self::ConfirmNodeDemoted {
                shard_id,
                node_id,
                epoch,
            } => write!(
                f,
                "ConfirmNodeDemoted(shard={shard_id}, node={node_id}, epoch={epoch})"
            ),
            Self::RecordDistributedTxDecision {
                gtx_id, decision, ..
            } => write!(
                f,
                "RecordDistributedTxDecision(gtx={gtx_id:032x}, decision={})",
                decision.as_str()
            ),
            Self::PruneDistributedTxDecision { gtx_id } => {
                write!(f, "PruneDistributedTxDecision(gtx={gtx_id:032x})")
            }
            Self::ApplyAccessChange { mutation, .. } => {
                write!(f, "ApplyAccessChange({})", mutation.summary())
            }
            Self::UpdateNodeVersion { node_id, version } => {
                write!(
                    f,
                    "UpdateNodeVersion(node={node_id}, bin={}, range={}..={}, proto={})",
                    version.binary_version,
                    version.min_cluster_version,
                    version.max_cluster_version,
                    version.protocol_version
                )
            }
            Self::FinalizeClusterUpgrade { target } => {
                write!(f, "FinalizeClusterUpgrade(target={target})")
            }
            Self::Deduplicated {
                request_id,
                command,
            } => write!(f, "Deduplicated(req={request_id:032x}, {command})"),
        }
    }
}

/** Result returned from applying one [`MetaCommand`] in the Raft state machine. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaResponse {
    Ok {
        catalog_version: u64,
        topology_version: u64,
        shard_epoch: u64,
        #[serde(default)]
        access_version: u64,
    },
    Error {
        code: u16,
        message: String,
    },
}

impl MetaResponse {
    pub fn ok(catalog_version: u64, topology_version: u64, shard_epoch: u64) -> Self {
        Self::Ok {
            catalog_version,
            topology_version,
            shard_epoch,
            access_version: 0,
        }
    }

    pub fn ok_with_access(
        catalog_version: u64,
        topology_version: u64,
        shard_epoch: u64,
        access_version: u64,
    ) -> Self {
        Self::Ok {
            catalog_version,
            topology_version,
            shard_epoch,
            access_version,
        }
    }

    pub fn err(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code: code.number(),
            message: message.into(),
        }
    }

    pub fn into_result(self) -> coordinator_types::Result<(u64, u64, u64)> {
        match self {
            Self::Ok {
                catalog_version,
                topology_version,
                shard_epoch,
                ..
            } => Ok((catalog_version, topology_version, shard_epoch)),
            Self::Error { code, message } => Err(coordinator_types::Error::new(
                ErrorCode::from_number(code).unwrap_or(ErrorCode::InternalError),
                message,
            )),
        }
    }

    /** Extract the committed `access_version` from an `ApplyAccessChange` response. */
    pub fn into_access_version(self) -> coordinator_types::Result<u64> {
        match self {
            Self::Ok { access_version, .. } => Ok(access_version),
            Self::Error { code, message } => Err(coordinator_types::Error::new(
                ErrorCode::from_number(code).unwrap_or(ErrorCode::InternalError),
                message,
            )),
        }
    }
}

/** Serialize `BTreeMap<K, V>` with non-string keys as a JSON array of `[K, V]` pairs. */
mod serde_btree_pairs {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<K, V, S>(map: &BTreeMap<K, V>, s: S) -> Result<S::Ok, S::Error>
    where
        K: Serialize,
        V: Serialize,
        S: Serializer,
    {
        let pairs: Vec<(&K, &V)> = map.iter().collect();
        pairs.serialize(s)
    }

    pub fn deserialize<'de, K, V, D>(d: D) -> Result<BTreeMap<K, V>, D::Error>
    where
        K: Ord + Deserialize<'de>,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        let pairs: Vec<(K, V)> = Vec::deserialize(d)?;
        Ok(pairs.into_iter().collect())
    }
}

/** Complete deterministic state replicated across the Raft metastore cluster. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetastoreState {
    /** Whether `InitCluster` has seeded the initial topology. */
    pub initialized: bool,
    /** Monotonic topology version incremented on every node/shard/primary change. */
    pub topology_version: u64,
    /** Monotonic catalog version incremented on every committed DDL statement. */
    pub catalog_version: u64,
    /** Lowest `catalog_version` still retained in `ddl_history` (`0` when empty). */
    pub ddl_history_floor: u64,
    /** Authoritative shard registry keyed by `shard_id`. */
    pub shards: BTreeMap<String, MetaShard>,
    /** Authoritative node registry keyed by `node_id`. */
    pub nodes: BTreeMap<String, MetaNodeRecord>,
    /** Bounded tail of committed DDLs for fast incremental catch-up. */
    pub ddl_history: BTreeMap<u64, DdlLogEntry>,
    /** Full canonical catalog objects for snapshot-based recovery of lagging/new nodes. */
    #[serde(with = "serde_btree_pairs")]
    pub canonical_objects: BTreeMap<CatalogObjectKey, CanonicalObjectEntry>,
    /** Tracked demoted epochs per `(shard_id, node_id)` for observability. */
    #[serde(with = "serde_btree_pairs")]
    pub demoted_epochs: BTreeMap<(String, String), u64>,
    /** Bounded idempotency cache mapping client `request_id` to its committed [`MetaResponse`]. */
    #[serde(default, with = "serde_btree_pairs")]
    pub completed_requests: BTreeMap<u128, MetaResponse>,
    /** FIFO eviction order for [`Self::completed_requests`]. */
    #[serde(default)]
    pub completed_request_order: VecDeque<u128>,
    /** Authoritative 2PC distributed transaction outcomes keyed by `gtx_id`. */
    #[serde(default, with = "serde_btree_pairs")]
    pub dtx_decisions: BTreeMap<u128, DistributedTxDecisionRecord>,
    /** FIFO eviction order bounding [`Self::dtx_decisions`] growth. */
    #[serde(default)]
    pub dtx_decision_order: VecDeque<u128>,
    /** Monotonic SQL RBAC version incremented on every committed access mutation. */
    #[serde(default)]
    pub access_version: u64,
    /** Authoritative cluster-wide SQL RBAC state replicated via Raft and LZ4 snapshots. */
    #[serde(default)]
    pub access_state: SqlAccessState,
    /** Authoritative active cluster compatibility version governing gated features. */
    #[serde(default, with = "serde_cluster_version")]
    pub cluster_version: ClusterVersion,
    /** Explicit rolling-upgrade lifecycle state (`Stable` or `Upgrading`). */
    #[serde(default)]
    pub upgrade_state: ClusterUpgradeState,
    /** Per-node advertised binary and compatibility version metadata keyed by `node_id`. */
    #[serde(default)]
    pub node_versions: BTreeMap<String, NodeVersionInfo>,
}

impl MetastoreState {
    /** Maximum number of recent DDL entries kept in `ddl_history` before pruning older ones. */
    pub const MAX_DDL_HISTORY: usize = 4_096;
    /** Maximum number of client `request_id` responses cached for retry deduplication. */
    pub const MAX_DEDUP_REQUESTS: usize = 2_048;
    /** Maximum number of unsettled/recent 2PC decision records retained in metastore state. */
    pub const MAX_DTX_DECISIONS: usize = 16_384;

    /** Return whether registered cluster members currently report more than one binary/max version. */
    pub fn has_mixed_versions(&self) -> bool {
        if self.nodes.len() <= 1 || self.node_versions.is_empty() {
            return false;
        }
        let mut first: Option<(ClusterVersion, &str)> = None;
        for node_id in self.nodes.keys() {
            let Some(info) = self.node_versions.get(node_id) else {
                // At least one node has not reported v0.50+ version info yet while another has.
                return true;
            };
            match first {
                None => first = Some((info.max_cluster_version, info.binary_version.as_str())),
                Some((max_cv, bin)) => {
                    if info.max_cluster_version != max_cv
                        || (!bin.is_empty()
                            && !info.binary_version.is_empty()
                            && info.binary_version.as_str() != bin)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    /** Highest `ClusterVersion` supported by every registered node in `self.nodes`, if all reported. */
    pub fn min_supported_max_cluster_version(&self) -> Option<ClusterVersion> {
        if self.nodes.is_empty() {
            return Some(self.cluster_version);
        }
        let mut lowest: Option<ClusterVersion> = None;
        for node_id in self.nodes.keys() {
            let info = self.node_versions.get(node_id)?;
            lowest = Some(match lowest {
                None => info.max_cluster_version,
                Some(prev) => prev.min(info.max_cluster_version),
            });
        }
        lowest
    }

    /** Lookup a node record by its numeric Raft ID. */
    pub fn find_node_by_raft_id(&self, raft_id: RaftNodeId) -> Option<&MetaNodeRecord> {
        self.nodes.values().find(|n| n.raft_id == raft_id)
    }

    /** Return all currently registered Raft node IDs mapped to their [`MetaNode`] metadata. */
    pub fn raft_nodes_map(&self) -> BTreeMap<RaftNodeId, MetaNode> {
        self.nodes
            .values()
            .map(|n| {
                (
                    n.raft_id,
                    MetaNode {
                        node_id: n.node_id.clone(),
                        address: n.address.clone(),
                    },
                )
            })
            .collect()
    }
}

/** Configuration parameters for the embedded Raft metastore. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetastoreConfig {
    /** Minimum Raft election timeout in milliseconds. */
    pub election_timeout_min_ms: u64,
    /** Maximum Raft election timeout in milliseconds. */
    pub election_timeout_max_ms: u64,
    /** Raft leader heartbeat interval in milliseconds. */
    pub heartbeat_interval_ms: u64,
    /** Milliseconds without a primary heartbeat before automatic shard failover triggers. */
    pub failover_timeout_ms: u64,
    /** Maximum number of voting Raft members (odd integer >= 1; extra nodes join as Learners). */
    pub max_voters: usize,
    /** Whether the Raft leader automatically promotes healthy replicas on primary timeout. */
    pub auto_failover: bool,
    /** Create a Raft snapshot after this many committed log entries since the previous snapshot. */
    pub snapshot_threshold_logs: u64,
    /** Timeout in milliseconds for forwarded metastore writes and leader waits. */
    pub rpc_timeout_ms: u64,
    /**
     * When `true`, the Raft leader automatically commits `FinalizeClusterUpgrade` once
     * every registered cluster member runs a binary supporting the newer cluster version.
     * Defaults to `false` to preserve a manual rollback window until the operator runs
     * `SYSTEM UPGRADE CLUSTER FINALIZE`.
     */
    #[serde(default)]
    pub auto_finalize_upgrade: bool,
}

impl Default for MetastoreConfig {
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

/** Periodic liveness and replication-progress report sent by each node to the Raft leader. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub node_id: String,
    pub shard_id: String,
    #[serde(with = "serde_node_role")]
    pub role: NodeRoleKind,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub is_fenced: bool,
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub applied_catalog_version: u64,
    /** CoordinatorDB release string advertised by this node (empty for legacy v23 heartbeats). */
    #[serde(default)]
    pub binary_version: String,
    /** Oldest cluster compatibility version supported by this node's binary. */
    #[serde(default, with = "serde_cluster_version")]
    pub min_cluster_version: ClusterVersion,
    /** Newest cluster compatibility version supported by this node's binary. */
    #[serde(default, with = "serde_cluster_version")]
    pub max_cluster_version: ClusterVersion,
    /** Highest native wire protocol version spoken by this node. */
    #[serde(default)]
    pub protocol_version: u32,
    /** Whether this node is currently draining for graceful shutdown or rolling restart. */
    #[serde(default)]
    pub is_draining: bool,
}

openraft::declare_raft_types!(
    /** OpenRaft 0.10 type configuration for the CoordinatorDB metastore. */
    pub MetaTypeConfig:
        D = MetaCommand,
        R = MetaResponse,
        NodeId = RaftNodeId,
        Node = MetaNode,
);

/** Serializable snapshot payload envelope transmitted over [`MetastoreRpcRequest::InstallSnapshot`]. */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FullSnapshotRpc {
    pub vote: VoteOf<MetaTypeConfig>,
    pub meta: SnapshotMetaOf<MetaTypeConfig>,
    /** LZ4-compressed CRC32C-verified snapshot bytes. */
    pub data: Vec<u8>,
}

/** Wire-agnostic RPC request exchanged between metastore peers over native TCP/TLS. */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetastoreRpcRequest {
    Vote(VoteRequest<MetaTypeConfig>),
    PreVote(VoteRequest<MetaTypeConfig>),
    AppendEntries(AppendEntriesRequest<MetaTypeConfig>),
    InstallSnapshot(FullSnapshotRpc),
    TransferLeader(TransferLeaderRequest<MetaTypeConfig>),
    /** Forward a client command (`ProposeDdl`, `AddNode`, `RemoveNode`, `Failover`) to the leader. */
    ClientWrite(MetaCommand),
    /** Delegate manual shard failover target selection and commit to the Raft leader. */
    FailoverShard {
        shard_id: String,
        target_replica_id: Option<String>,
    },
    /** Forward a shard/node liveness heartbeat to the Raft leader. */
    Heartbeat(NodeHeartbeat),
}

/** Wire-agnostic RPC response returned by a metastore peer. */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetastoreRpcResponse {
    Vote(VoteResponse<MetaTypeConfig>),
    AppendEntries(StreamAppendResult<MetaTypeConfig>),
    InstallSnapshot {
        vote: VoteOf<MetaTypeConfig>,
    },
    TransferLeader(TransferLeaderResponse<MetaTypeConfig>),
    ClientWrite(MetaResponse),
    /** Returned when a `ClientWrite` or `Heartbeat` arrives at a non-leader node. */
    NotLeader {
        leader_id: Option<RaftNodeId>,
        leader_node_id: Option<String>,
        leader_address: Option<String>,
    },
    HeartbeatAck {
        leader_term: u64,
        topology_version: u64,
        catalog_version: u64,
    },
    Error {
        code: u16,
        message: String,
    },
}

/** Persisted header + body of one Raft snapshot stored on disk and sent across peers. */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredSnapshot {
    pub last_applied_log: Option<LogIdOf<MetaTypeConfig>>,
    pub last_membership: StoredMembershipOf<MetaTypeConfig>,
    pub state: MetastoreState,
}

/** Point-in-time metrics row exposed through `system.metastore`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetastoreMetricsSnapshot {
    pub node_id: String,
    pub raft_id: RaftNodeId,
    pub role: MetastoreLifecycle,
    pub leader_id: String,
    pub current_term: u64,
    pub last_log_index: u64,
    pub committed_index: u64,
    pub applied_catalog_version: u64,
    pub committed_catalog_version: u64,
    pub topology_version: u64,
    pub voters_count: u64,
    pub learners_count: u64,
    pub quorum_healthy: bool,
    pub voter_ids: BTreeSet<RaftNodeId>,
    pub learner_ids: BTreeSet<RaftNodeId>,
    /** Authoritative active cluster compatibility version. */
    pub cluster_version: ClusterVersion,
    /** Explicit cluster rolling-upgrade state (`stable` or `upgrading`). */
    pub upgrade_state: ClusterUpgradeState,
    /** Whether cluster nodes currently run mixed binary/compatibility versions. */
    pub mixed_versions: bool,
}
