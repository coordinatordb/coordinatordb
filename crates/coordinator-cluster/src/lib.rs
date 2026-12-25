/*!
 * Multi-node distributed storage and query execution layer for CoordinatorDB.
 *
 * Models a cluster as equal shards (`local` + remote primaries) with optional per-shard
 * replicas, pluggable `INSERT` placement policies, parallel `DDL`/`DML` broadcast,
 * compressed columnar `SELECT` streaming, distributed MPP Shuffle (`GROUP BY`, Broadcast
 * `JOIN`, Hash-Partitioned `JOIN`), automatic replica read fallback, and live
 * `system.nodes` snapshots via [`coordinator_system::NodeSource`].
 */

pub mod backup;
pub mod coordinator;
pub mod dag_executor;
pub(crate) mod distributed_table;
pub mod dtx;
pub mod exchange;
pub mod explain_analyze;
pub(crate) mod gather;
pub mod merge;
pub mod object_cluster;
pub mod placement;
pub(crate) mod pushdown;
pub mod router;
pub mod topology;
pub mod transport;
pub(crate) mod worker_pool;

pub use backup::{ClusterBackupState, ClusterRestoreState};
pub use coordinator::{
    ClusterLogHook, ClusterLogLevel, MetastoreBridge, NodeCoordinator, StreamingInsertTarget,
    make_create_table_if_not_exists,
};
pub use coordinator_columns::WireCompression;
pub use coordinator_plan::{
    ClusterStats, DagGroupByMode, DagJoinMode, DagPlanConfig, DistributedDag, PlannerSettings,
    format_distributed_dag,
};
pub use coordinator_replication::{
    AckLevel, NodeRoleKind, OnSyncTimeout, ReadPreference, ReplicationConfig, ReplicationMode,
    ReplicationState,
};
pub use dag_executor::{
    DagExecutionState, DistributedExecutionMode, DistributedGroupByMode, DistributedJoinMode,
    EffectiveShuffleSettings, effective_shuffle_settings,
};
pub use dtx::{
    DEFAULT_DTX_IDLE_TIMEOUT_MS, DEFAULT_DTX_PREPARE_TIMEOUT_MS, DistributedTxManager,
    DistributedTxState,
};
pub use exchange::{ExchangeHub, ExchangeInbox, ExchangeState};
pub use explain_analyze::{
    DistributedAnalyzeProfile, DistributedStageProfile, ShardStageMetrics, StageSkewSummary,
};
pub use placement::{FillLocalFirstPolicy, InsertCandidate, MostFreePolicy, PlacementPolicy};
pub use topology::{
    ClusterConfig, ConsensusConfig, DEFAULT_SHUFFLE_BROADCAST_THRESHOLD_BYTES,
    DEFAULT_SHUFFLE_BUFFER_BYTES, DEFAULT_SHUFFLE_TIMEOUT_MS, NodeAuth, NodeEndpoint, NodeHealth,
    NodeRole, NodeTls, OnNodeError, PlacementKind, RemoteMember, RemoteShard, RemoteShardConfig,
    SelfNodeConfig, Topology, TopologySnapshot,
};
pub use transport::{
    ClusterBackupJobSpec, ClusterBackupMonitor, CollectedResultStream, DagStageOutputTarget,
    DagStageScatterRequest, DagStageStreamRequest, DistributedTxDecisionKind, LocalBlockStream,
    LocalDiskProbe, LocalExecutor, MERGED_STREAM_CHANNEL_CAPACITY, MergedStreamItem,
    MultiShardStream, NodeStatusInfo, NodeTransport, PendingBatch, PendingShardStream,
    RemoteInsertStream, RemoteResultStream, ShardBackupRequest, ShardBackupResult,
    ShardFallbackOutcome, ShardFallbackRequest, ShardPoll, ShardRestoreRequest, ShardRestoreResult,
    ShardSequenceState, ShuffleInputSpec, ShuffleMode, ShufflePrepareRequest, ShufflePushSink,
    StreamShardEvent, TimedRemoteStream, TxSavepointOp, collect_remote_stream,
    is_missing_object_error, is_transport_error,
};
