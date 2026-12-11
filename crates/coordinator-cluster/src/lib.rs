/*!
 * Multi-node distributed storage and query execution layer for CoordinatorDB.
 *
 * Models a cluster as equal shards (`local` + remote primaries) with optional per-shard
 * replicas, pluggable `INSERT` placement policies, parallel `DDL`/`DML` broadcast,
 * distributed `SELECT` rewriting and merging with automatic replica read fallback, and
 * live `system.nodes` snapshots via [`coordinator_system::NodeSource`].
 */

pub mod coordinator;
pub(crate) mod distributed_table;
pub mod merge;
pub mod placement;
pub(crate) mod pushdown;
pub mod router;
pub mod topology;
pub mod transport;

pub use coordinator::{
    ClusterLogHook, ClusterLogLevel, NodeCoordinator, StreamingInsertTarget,
    make_create_table_if_not_exists,
};
pub use coordinator_replication::{
    AckLevel, NodeRoleKind, OnSyncTimeout, ReadPreference, ReplicationConfig, ReplicationMode,
    ReplicationState,
};
pub use placement::{FillLocalFirstPolicy, InsertCandidate, MostFreePolicy, PlacementPolicy};
pub use topology::{
    ClusterConfig, NodeAuth, NodeEndpoint, NodeHealth, NodeRole, NodeTls, OnNodeError,
    PlacementKind, RemoteMember, RemoteShard, RemoteShardConfig, SelfNodeConfig, Topology,
};
pub use transport::{
    CollectedResultStream, LocalDiskProbe, LocalExecutor, NodeStatusInfo, NodeTransport,
    RemoteInsertStream, RemoteResultStream, is_missing_object_error, is_transport_error,
};
