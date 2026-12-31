/*!
 * Embedded Raft metastore for CoordinatorDB (`coordinator-metastore`).
 *
 * Provides linearizable DDL catalog ordering, live dynamic cluster topology management,
 * and automatic shard failover backed by `openraft 0.10` with durable CRC32C WAL segments
 * and LZ4-compressed snapshots.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod failover;
pub mod service;
pub mod state_machine;
pub mod storage;
pub mod transport;
pub mod types;

pub use failover::{FailoverProposal, NodeLiveness, ShardFailoverController};
pub use service::{
    MetastoreBootstrapSeed, MetastoreService, desired_voter_count, normalize_max_voters,
};
pub use state_machine::MetastoreStateMachine;
pub use storage::FileLogStore;
pub use transport::{MetastoreRpcTransport, RpcFuture};
pub use types::{
    CanonicalObjectEntry, CatalogApplierState, CatalogObjectKey, ClusterUpgradeState, DdlLogEntry,
    DdlObjectKind, DdlOp, DistributedTxDecision, DistributedTxDecisionRecord, FailoverReason,
    FullSnapshotRpc, MetaCommand, MetaNode, MetaNodeRecord, MetaResponse, MetaShard,
    MetaTypeConfig, MetastoreConfig, MetastoreLifecycle, MetastoreMetricsSnapshot,
    MetastoreRpcRequest, MetastoreRpcResponse, MetastoreState, NodeHeartbeat, NodeVersionInfo,
    RaftNodeId, ShardFailoverState, StoredSnapshot, derive_raft_node_id,
};
