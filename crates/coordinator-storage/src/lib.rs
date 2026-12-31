#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod backup;
mod ctx;
mod engine;
pub mod maintenance;
pub mod metrics;
mod mutation;
mod registry;
pub mod runtime_filter;
pub mod search;
mod session;
mod set;
mod skipping;
mod sorting_key;
pub use skipping::{
    IndexFilter, LiteralKeyRange, SkipCompiler, SkipCompilerSlot, SkipPredicate, SkipProgram,
};
mod table;
mod tx;

pub use backup::{
    BackupFileItem, BackupInlineFile, BackupPayloadKind, BackupUnit, RestoreTableMode,
    TableBackupHandle, TableRestoreSession,
};
pub use ctx::{ReadCtx, WriteCtx};
pub use engine::{
    EngineState, IndexKind, ReplicationBootstrapMode, StorageEngine, invalid_setting_value,
    no_arguments, readonly_setting, setting_constraint, unknown_setting,
};
pub use maintenance::{Cancel, MaintenanceBudget, MaintenanceTask, Ran};
pub use metrics::{EngineCacheStats, ScanMetrics, ScanMetricsSnapshot};
pub use mutation::{
    ColumnCommand, ComputedColumn, DataCommand, DataProgram, FillCompiler, FillCompilerSlot,
    MutationBody, MutationInfo, NewMutation, OnReadKind, PartitionCompiler, PartitionCompilerSlot,
    PartitionProgram, PendingMutation, RowExpr, TtlActionProgram, TtlAssignment, TtlColumnProgram,
    TtlCompiler, TtlCompilerSlot, TtlProgram, TtlRollupProgram, TtlRuleProgram, UncompiledMutation,
    ttl_expiration, ttl_unix_nanos,
};
pub use registry::EngineRegistry;
pub use runtime_filter::{
    DEFAULT_RUNTIME_FILTER_MAX_BYTES, MinMaxEnvelope, RuntimeFilter, RuntimeFilterBuilder,
    RuntimeFilterData, RuntimeFilterState, SMALL_SET_MAX_KEYS, SmallKeySet, SplitBlockBloom,
};
pub use search::{
    Bm25GlobalStats, Bm25TermStats, DEFAULT_SEARCH_SNAPSHOT_TTL, MAX_ACTIVE_SEARCH_SNAPSHOTS,
    MAX_SEARCH_SNAPSHOT_TTL, MIN_SEARCH_SNAPSHOT_TTL, PinnedTableSnapshot,
    SearchSnapshotLeaseRegistry, clamp_search_snapshot_ttl,
};
pub use session::StorageSession;
pub use set::{StorageSet, StorageTarget, StorageView};
pub use sorting_key::resolve_sorting_key;
pub use table::{
    AddressedRows, ColumnSizes, ColumnStats, DistributedTableProvider, ExchangeSource, Extremum,
    IndexPruning, JoinKeyStats, KeyPrefix, KeyRange, OnReadCounts, OwnedTextScan, OwnedVectorScan,
    PartInfo, PartSizes, PartitionPredicate, ProjectionBatch, ProjectionGroups, ProjectionRange,
    QBitScan, RankTraversal, RankVisitor, RankedScan, RowAddress, RowLocator, RowUpdate,
    RuntimeFilterBinding, ScanCursor, ScanMorsels, ScanRequest, StatsRequest, StorageTable,
    TableStats, TableStatsSnapshot, TextScan, TtlPartInfo, TtlRangeInfo, VectorAddress,
    VectorCandidate, VectorCandidateCursor, VectorMaterialization, VectorScan, VectorScanMorsels,
    supports_join_key_stats,
};
pub use tx::{ActiveTxRecord, OwnedLock, OwnedLockGuard, PreparedEngineTx, TxRegistry};
