/*!
 * Transport and local-execution traits decoupling `coordinator-cluster` from concrete
 * TCP/TLS sockets and the SQL engine crate.
 */

use crate::search_rpc::{
    FetchByLocatorRequest, FetchByLocatorResponse, SearchScatterBranch, SearchScatterBranchResult,
    SearchScatterRequest, SearchScatterResponse, SearchTermStatsRequest, SearchTermStatsResponse,
    ShardSearchScatterFallbackRequest, ShardTermStatsFallbackRequest,
};
use crate::topology::{NodeEndpoint, OnNodeError};
use crate::worker_pool::ClusterWorkerPool;
use coordinator_catalog::TableDef;
use coordinator_columns::{Block, BlockSchema, NullKeyPolicy, WireCompression};
use coordinator_files::DiskSpace;
use coordinator_plan::{ClusterStats, DagPlanConfig, DistributedDag};
use coordinator_sql::{BackupDestination, Setting};
use coordinator_storage::{
    Bm25GlobalStats, Bm25TermStats, DistributedTableProvider, ExchangeSource, RowLocator,
    TableStatsSnapshot,
};
use coordinator_types::{
    ActiveRoleSet, Collation, DataType, Error, ErrorCode, ExecutionIdentity, QueryParams,
    QueryResult,
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, mpsc};

/** Savepoint action forwarded across distributed transaction participants. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxSavepointOp {
    Create,
    RollbackTo,
    Release,
}

impl TxSavepointOp {
    pub const fn code(self) -> u8 {
        match self {
            Self::Create => 0,
            Self::RollbackTo => 1,
            Self::Release => 2,
        }
    }

    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Create),
            1 => Some(Self::RollbackTo),
            2 => Some(Self::Release),
            _ => None,
        }
    }
}

/** Authoritative 2PC decision mirrored across [`MetastoreBridge`](crate::MetastoreBridge). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributedTxDecisionKind {
    Committed,
    Aborted,
}

/** Status metrics returned by a remote node's `REQUEST_NODE_STATUS` probe. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeStatusInfo {
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub readonly: bool,
    pub draining: bool,
    pub node_id: String,
    pub server_version: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub replication_state: String,
    pub protocol_version: u32,
    pub min_cluster_version: String,
    pub max_cluster_version: String,
}

/** An open streaming formatted `INSERT` session targeting one remote node. */
pub trait RemoteInsertStream: Send {
    /** Forward one raw payload chunk to the remote node. */
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error>;

    /** Finish and publish the streaming `INSERT` on the remote node. */
    fn finish(self: Box<Self>) -> Result<(), Error>;
}

/** Timed result of opening one remote streaming query (`(stream_result, open_elapsed_ns)`). */
pub type TimedRemoteStream = (Result<Box<dyn RemoteResultStream>, Error>, u64);

/**
 * A pull-based columnar streaming cursor returned by [`NodeTransport::query_stream`] and
 * [`NodeTransport::shuffle_stage_stream`].
 *
 * Streams typed [`Block`] batches directly from remote shards (decoded from compressed
 * `STATUS_STREAM_BLOCK` frames) without intermediate per-row [`Value`](coordinator_types::Value)
 * materialization.
 */
pub trait RemoteResultStream: Send {
    /** Column names advertised by the remote shard. */
    fn columns(&self) -> &[String];

    /** Static column types advertised by the remote shard. */
    fn types(&self) -> &[DataType];

    /** Shared block schema matching [`Self::types`]. */
    fn schema(&self) -> Arc<BlockSchema>;

    /** Pull the next columnar [`Block`] (`Ok(None)` at clean EOF). */
    fn next_block(&mut self) -> Result<Option<Block>, Error>;

    /** Cumulative compressed wire bytes received from the remote peer, if tracked. */
    fn wire_bytes_read(&self) -> Option<u64> {
        None
    }
}

/**
 * Local single-thread pull cursor of columnar [`Block`]s returned by [`LocalExecutor`].
 *
 * Unlike [`RemoteResultStream`], this trait does not require `Send` because local SQL
 * sessions hold non-`Send` `Rc`/`RefCell` storage handles.
 */
pub trait LocalBlockStream {
    /** Column names advertised by the local query. */
    fn columns(&self) -> &[String];

    /** Static column types advertised by the local query. */
    fn types(&self) -> &[DataType];

    /** Pull the next columnar [`Block`] (`Ok(None)` at clean EOF). */
    fn next_block(&mut self) -> Result<Option<Block>, Error>;

    /** Cumulative compressed wire bytes received from the remote peer, if tracked. */
    fn wire_bytes_read(&self) -> Option<u64> {
        None
    }
}

impl<T: RemoteResultStream> LocalBlockStream for T {
    fn columns(&self) -> &[String] {
        RemoteResultStream::columns(self)
    }

    fn types(&self) -> &[DataType] {
        RemoteResultStream::types(self)
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        RemoteResultStream::next_block(self)
    }
}
/** In-memory adapter turning a collected [`QueryResult`] into a [`RemoteResultStream`]. */
pub struct CollectedResultStream {
    columns: Vec<String>,
    types: Vec<DataType>,
    schema: Arc<BlockSchema>,
    rows: Option<Vec<coordinator_types::Row>>,
}

impl CollectedResultStream {
    pub fn new(result: QueryResult) -> Self {
        let schema = Arc::new(BlockSchema::new(result.types.clone()));
        let rows = if result.rows.is_empty() {
            None
        } else {
            Some(result.rows)
        };
        Self {
            columns: result.columns,
            types: result.types,
            schema,
            rows,
        }
    }
}

impl RemoteResultStream for CollectedResultStream {
    fn columns(&self) -> &[String] {
        &self.columns
    }

    fn types(&self) -> &[DataType] {
        &self.types
    }

    fn schema(&self) -> Arc<BlockSchema> {
        Arc::clone(&self.schema)
    }

    fn next_block(&mut self) -> Result<Option<Block>, Error> {
        let Some(rows) = self.rows.take() else {
            return Ok(None);
        };
        Block::from_rows(Arc::clone(&self.schema), rows).map(Some)
    }
}

/**
 * Drain a [`RemoteResultStream`] into a single materialized [`QueryResult`] (used for
 * client endpoints that require a collected result).
 */
pub fn collect_remote_stream(
    mut stream: Box<dyn RemoteResultStream>,
) -> Result<QueryResult, Error> {
    let columns = stream.columns().to_vec();
    let types = stream.types().to_vec();
    let mut rows = Vec::new();
    while let Some(block) = stream.next_block()? {
        if block.rows() > 0 {
            rows.extend(block.to_rows()?);
        }
    }
    Ok(QueryResult {
        columns,
        types,
        rows,
    })
}

/**
 * Drain a [`LocalBlockStream`] into a single materialized [`QueryResult`].
 */
pub fn collect_local_stream(
    mut stream: Box<dyn LocalBlockStream + '_>,
) -> Result<QueryResult, Error> {
    let columns = stream.columns().to_vec();
    let types = stream.types().to_vec();
    let mut rows = Vec::new();
    while let Some(block) = stream.next_block()? {
        if block.rows() > 0 {
            rows.extend(block.to_rows()?);
        }
    }
    Ok(QueryResult {
        columns,
        types,
        rows,
    })
}

/** Specification of one incoming shuffle input prepared on a worker's [`ExchangeHub`](crate::ExchangeHub). */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShuffleInputSpec {
    pub input_idx: u16,
    pub expected_senders: usize,
    pub types: Vec<DataType>,
}

/** Prepare one or more bounded/spillable shuffle inboxes on a worker node. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShufflePrepareRequest {
    pub exchange_id: u128,
    pub inputs: Vec<ShuffleInputSpec>,
    pub buffer_bytes: u64,
    pub timeout_ms: u64,
}

/** Routing strategy executed by a Map-Scatter task on each shard. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShuffleMode {
    /** Replicate every produced block to every target shard (used for Broadcast Join). */
    Broadcast,
    /** Hash-partition each produced block across `target_shard_ids` by `key_columns`. */
    HashPartition {
        key_columns: Vec<usize>,
        key_collations: Vec<Collation>,
        null_policy: NullKeyPolicy,
    },
}

/** One downstream exchange target fed by an intermediate distributed DAG stage. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagStageOutputTarget {
    /** Destination inbox index prepared on target node(s). */
    pub input_idx: u16,
    /** Broadcast or Hash-Partition routing mode for this channel. */
    pub mode: ShuffleMode,
    /**
     * Ordered destination node IDs (`0..N`). Each worker resolves endpoints locally from its
     * own [`Topology`](crate::Topology), so credentials and secrets never travel on the wire.
     */
    pub target_shard_ids: Vec<String>,
    /** Optional leading column count to emit (drops trailing computed key columns zero-copy). */
    pub emit_columns: Option<usize>,
}

/**
 * Intermediate multi-stage DAG command (`REQUEST_DAG_STAGE_SCATTER`) executed on a worker
 * shard: compiles `sql` deterministically at `catalog_version`, verifies `plan_fingerprint`,
 * runs `stage_id` (reading local storage and/or prepared `ExchangeHub` inboxes), and pushes
 * partitioned/broadcast compressed columnar blocks p2p to all `outputs`.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct DagStageScatterRequest {
    pub exchange_id: u128,
    pub stage_id: u16,
    pub catalog_version: u64,
    pub plan_fingerprint: u64,
    /** Node identifier of this sender (used for idempotent EOF accounting). */
    pub sender_id: String,
    pub current_db: String,
    pub sql: String,
    pub params: QueryParams,
    pub cluster_stats: ClusterStats,
    pub dag_config: DagPlanConfig,
    pub outputs: Vec<DagStageOutputTarget>,
    /** Exchange inbox IDs consumed by this stage (released immediately after completion). */
    pub consumed_inputs: Vec<u16>,
    pub compression: WireCompression,
    pub settings: Vec<Setting>,
    /** Optional active distributed 2PC transaction ID (`ParticipantTxHub` context). */
    pub gtx_id: Option<u128>,
    /** Optional end-user RBAC execution identity enforced on the remote shard. */
    pub identity: Option<ExecutionIdentity>,
}

/**
 * Final streaming DAG command (`REQUEST_DAG_STAGE_STREAM`) executed on a worker shard:
 * compiles `sql` deterministically at `catalog_version`, verifies `plan_fingerprint`,
 * executes root `stage_id` over prepared `ExchangeHub` inboxes, and streams compressed
 * `STATUS_STREAM_BLOCK` frames back to the coordinator.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct DagStageStreamRequest {
    pub exchange_id: u128,
    pub stage_id: u16,
    pub catalog_version: u64,
    pub plan_fingerprint: u64,
    pub current_db: String,
    pub sql: String,
    pub params: QueryParams,
    pub cluster_stats: ClusterStats,
    pub dag_config: DagPlanConfig,
    /** Exchange inbox IDs consumed by this stage (cleaned up on stream exit). */
    pub consumed_inputs: Vec<u16>,
    pub settings: Vec<Setting>,
    /** Optional active distributed 2PC transaction ID (`ParticipantTxHub` context). */
    pub gtx_id: Option<u128>,
    /** Optional end-user RBAC execution identity enforced on the remote shard. */
    pub identity: Option<ExecutionIdentity>,
}

/**
 * Persistent p2p sink pushing compressed columnar wire blocks to one target shard during a
 * single [`DagStageScatterRequest`].
 */
pub trait ShufflePushSink: Send {
    /** Push one compressed columnar wire block (`encode_block_wire` payload). */
    fn push_block(&mut self, wire_bytes: &[u8]) -> Result<(), Error>;

    /** Send `REQUEST_SHUFFLE_EOF` and return the connection to the pool. */
    fn finish(self: Box<Self>) -> Result<(), Error>;
}

/**
 * Per-shard online backup RPC request (`REQUEST_BACKUP_SHARD`) sent by a cluster
 * coordinator so each primary shard writes directly to `<dest>/<subpath>`.
 */
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardBackupRequest {
    /** Cluster-wide backup job identifier shared across all shards. */
    pub backup_id: String,
    /** Minimum Raft metastore `catalog_version` the shard must apply before pinning. */
    pub catalog_version: u64,
    /** Logical shard identifier (`local_shard_id` or `RemoteShard::id`). */
    pub shard_id: String,
    /** Relative destination subpath assigned to this shard (e.g. `shards/shard-1`). */
    pub subpath: String,
    /** Optional relative subpath under `base_backup` for incremental shard backup. */
    pub base_subpath: Option<String>,
    /** Coordinator session's current database name. */
    pub current_db: String,
    /** Canonical `BACKUP ... TO <dest> [SETTINGS ...]` SQL without `async`/`id`. */
    pub canonical_sql: String,
}

impl std::fmt::Debug for ShardBackupRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardBackupRequest")
            .field("backup_id", &self.backup_id)
            .field("catalog_version", &self.catalog_version)
            .field("shard_id", &self.shard_id)
            .field("subpath", &self.subpath)
            .field("base_subpath", &self.base_subpath)
            .field("current_db", &self.current_db)
            .field(
                "canonical_sql",
                &coordinator_sql::redact_sql_secrets(&self.canonical_sql),
            )
            .finish()
    }
}

/** Point-in-time sequence state reported by one shard for cluster manifest aggregation. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSequenceState {
    pub database: String,
    pub name: String,
    pub uuid: String,
    pub owned: bool,
    #[serde(default)]
    pub owned_by_table: Option<String>,
    #[serde(default)]
    pub owned_by_column: Option<String>,
    pub create_sql: String,
    pub last_value: i128,
    pub is_called: bool,
    pub generation: u64,
}

/** Completion summary returned by a shard after executing `REQUEST_BACKUP_SHARD`. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardBackupResult {
    pub backup_id: String,
    pub snapshot_lsn: u64,
    pub files_total: u64,
    pub files_copied: u64,
    pub files_reused: u64,
    pub bytes_total: u64,
    pub bytes_written: u64,
    #[serde(default)]
    pub sequences: Vec<ShardSequenceState>,
}

/**
 * Per-shard online restore RPC request (`REQUEST_RESTORE_SHARD`) sent by a cluster
 * coordinator after linearizing catalog DDL across the cluster.
 */
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRestoreRequest {
    /** Cluster-wide restore job identifier shared across all shards. */
    pub restore_id: String,
    /** Minimum Raft metastore `catalog_version` containing the restored DDL. */
    pub catalog_version: u64,
    /** Logical shard identifier receiving this restore work. */
    pub shard_id: String,
    /** Ordered backup slice subpaths to restore (`""` for single-node backup root). */
    pub subpaths: Vec<String>,
    /** Whether to skip catalog DDL (already applied cluster-wide via Raft metastore). */
    pub skip_ddl: bool,
    /** Coordinator session's current database name. */
    pub current_db: String,
    /** Canonical `RESTORE ... FROM <dest> [SETTINGS ...]` SQL without `async`/`id`. */
    pub canonical_sql: String,
}

impl std::fmt::Debug for ShardRestoreRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardRestoreRequest")
            .field("restore_id", &self.restore_id)
            .field("catalog_version", &self.catalog_version)
            .field("shard_id", &self.shard_id)
            .field("subpaths", &self.subpaths)
            .field("skip_ddl", &self.skip_ddl)
            .field("current_db", &self.current_db)
            .field(
                "canonical_sql",
                &coordinator_sql::redact_sql_secrets(&self.canonical_sql),
            )
            .finish()
    }
}

/** Completion summary returned by a shard after executing `REQUEST_RESTORE_SHARD`. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRestoreResult {
    pub restore_id: String,
    pub files_copied: u64,
    pub bytes_written: u64,
}

/** Registration descriptor for one coordinator-level cluster backup/restore job. */
#[derive(Debug, Clone)]
pub struct ClusterBackupJobSpec {
    pub id: String,
    pub is_restore: bool,
    pub target_scope: String,
    pub destination: String,
    pub base_backup: Option<String>,
    pub user_name: String,
}

/**
 * Live monitor handle updating coordinator-side `system.backups` (`is_cluster = true`)
 * and exposing cooperative `KILL BACKUP` cancellation to the cluster orchestrator.
 */
pub trait ClusterBackupMonitor: Send + Sync {
    /** Whether `KILL BACKUP` has requested cancellation of this cluster job. */
    fn is_cancelled(&self) -> bool;

    /** Request cooperative cancellation (used when a remote shard fails while local shard runs). */
    fn request_cancel(&self) {}

    /** Update aggregate planned file and byte totals. */
    fn set_totals(&self, files_total: u64, bytes_total: u64);

    /** Record incremental copied/reused file and byte progress from completed shards. */
    fn add_progress(&self, files_copied: u64, files_reused: u64, bytes_written: u64);

    /** Mark the cluster job completed and archive it in `system.backups`. */
    fn complete(&self);

    /** Mark the cluster job failed or cancelled and archive it in `system.backups`. */
    fn fail(&self, error: &Error);
}

/** Explicit poll state returned by [`PendingShardStream::next_timeout`]. */
#[derive(Debug)]
pub enum ShardPoll<T> {
    /** Shard at index `0` finished with outcome `1`. */
    Item(usize, T),
    /** No shard finished within the poll timeout; callers may check cancellation flags. */
    Timeout,
    /** Every shard in this batch has delivered its completion result. */
    Closed,
}

/**
 * Streaming completion handle for concurrent per-shard backup/restore RPCs so the cluster
 * coordinator can observe each shard's outcome immediately as it finishes and cancel siblings
 * on the first error without waiting for slow shards.
 */
pub trait PendingShardStream<T>: Send {
    /** Wait up to `timeout` for the next shard completion. */
    fn next_timeout(&mut self, timeout: std::time::Duration) -> ShardPoll<T>;
}

/** Channel-backed [`PendingShardStream`] driven by either `ClusterWorkerPool` or Tokio `JoinSet`. */
pub struct ChannelShardStream<T> {
    rx: mpsc::Receiver<(usize, T)>,
}

impl<T: Send> ChannelShardStream<T> {
    /** Construct a [`ChannelShardStream`] receiving `(shard_index, outcome)` pairs. */
    pub fn new(rx: mpsc::Receiver<(usize, T)>) -> Self {
        Self { rx }
    }
}

impl<T: Send> PendingShardStream<T> for ChannelShardStream<T> {
    fn next_timeout(&mut self, timeout: std::time::Duration) -> ShardPoll<T> {
        match self.rx.recv_timeout(timeout) {
            Ok((idx, item)) => ShardPoll::Item(idx, item),
            Err(mpsc::RecvTimeoutError::Timeout) => ShardPoll::Timeout,
            Err(mpsc::RecvTimeoutError::Disconnected) => ShardPoll::Closed,
        }
    }
}

/**
 * In-flight asynchronous batch operation running on the transport's I/O runtime or
 * bounded fallback worker pool.
 */
pub trait PendingBatch<T>: Send {
    /** Block the calling worker until every in-flight remote operation completes. */
    fn wait(self: Box<Self>) -> Vec<T>;
}

/** Ordered fallback candidates and SQL payload for one shard RPC. */
#[derive(Debug, Clone)]
pub struct ShardFallbackRequest {
    pub shard_id: String,
    pub primary_id: String,
    /** Ordered candidate endpoints to try (`0` = preferred, `1..` = fallbacks). */
    pub candidates: Vec<NodeEndpoint>,
    pub current_db: String,
    pub sql: String,
    pub settings: Vec<Setting>,
    /** Optional active distributed 2PC transaction ID (`ParticipantTxHub` context). */
    pub gtx_id: Option<u128>,
    /** Optional end-user RBAC execution identity enforced on the remote shard. */
    pub identity: Option<ExecutionIdentity>,
}

/** Detailed per-shard result returned by [`NodeTransport::start_query_fallback_many`]. */
#[derive(Debug)]
pub struct ShardFallbackOutcome<T> {
    /** Final result (`Ok(None)` when a shard simply does not hold the table yet). */
    pub result: Result<Option<T>, Error>,
    /** `(endpoint_id, error)` for every candidate that failed before answering or exhausting. */
    pub failed: Vec<(String, Error)>,
    /** Candidate index that succeeded (`Some(idx)` with `idx > 0` means replica fallback). */
    pub answered_index: Option<usize>,
    /** Endpoint ID of the candidate that returned `Ok(Some(_))` or `Ok(None)`. */
    pub answered_id: Option<String>,
}

/** Diagnostic / health event emitted while streaming from remote shards. */
#[derive(Debug, Clone)]
pub enum StreamShardEvent {
    /** Primary was unavailable or skipped; a fallback replica served the stream. */
    UsedReplica {
        shard_id: String,
        primary_id: String,
        replica_id: String,
    },
    /** Shard returned `UNKNOWN_DATABASE` / `UNKNOWN_TABLE` (benign skip). */
    MissingObject {
        shard_id: String,
        member_id: String,
        error: Error,
    },
    /** A candidate failed while opening the stream (may still fail over to a replica). */
    OpenFailed {
        shard_id: String,
        member_id: String,
        error: Error,
    },
    /** An already-open shard stream failed mid-stream. */
    MidStreamFailed {
        shard_id: String,
        member_id: String,
        error: Error,
    },
}

/** One streamed columnar [`Block`] or terminal shard error from a merged multi-shard scan. */
pub enum MergedStreamItem {
    Block(Block),
    Error(Error),
}

/**
 * Multi-shard merged columnar stream pulling blocks from all remote shards into one
 * bounded channel. Dropping the stream cancels any remaining in-flight remote reads.
 */
pub trait MultiShardStream: Send {
    fn next_item(&mut self) -> Option<MergedStreamItem>;
}

/** Default bounded channel capacity for merged multi-shard streams. */
pub const MERGED_STREAM_CHANNEL_CAPACITY: usize = 8;

struct ChannelMultiShardStream {
    rx: mpsc::Receiver<MergedStreamItem>,
}

impl MultiShardStream for ChannelMultiShardStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.rx.recv().ok()
    }
}

/**
 * Network transport used by [`NodeCoordinator`](crate::NodeCoordinator) to communicate
 * with remote nodes and replicas.
 *
 * Implementations must open remote sessions with `HELLO_FLAG_LOCAL_ONLY` so forwarded
 * statements never recurse across meshes. Production transports override the `*_many`
 * and `open_merged_stream` methods with true async I/O (`tokio::task::JoinSet`) so
 * multi-shard fan-out uses zero per-query OS threads.
 */
pub trait NodeTransport: Send + Sync + 'static {
    /** Query the remote node's disk capacity, version, and read-only status. */
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error>;

    /** Execute a SQL statement in `current_db` on `endpoint` with `HELLO_FLAG_LOCAL_ONLY`. */
    fn query(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error>;

    /**
     * Execute a SQL statement on `endpoint` with optional end-user [`ExecutionIdentity`]
     * so row policies and settings profiles apply on remote shards.
     */
    fn query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.query(endpoint, current_db, sql, settings)
    }

    /**
     * Execute a read-only SQL query on `endpoint` with `HELLO_FLAG_LOCAL_ONLY` and stream
     * its compressed columnar [`Block`] batches (`REQUEST_QUERY_STREAM`).
     */
    fn query_stream(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let res = self.query(endpoint, current_db, sql, settings)?;
        Ok(Box::new(CollectedResultStream::new(res)))
    }

    /**
     * Stream a read-only SQL query on `endpoint` with optional end-user [`ExecutionIdentity`].
     */
    fn query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.query_stream(endpoint, current_db, sql, settings)
    }

    /** Begin a streaming formatted `INSERT` on `endpoint`. */
    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error>;

    /**
     * Begin a streaming formatted `INSERT` on `endpoint` with optional end-user
     * [`ExecutionIdentity`] so remote shards enforce identical row policies and settings profiles.
     */
    fn begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.begin_insert(endpoint, current_db, prefix, format, settings)
    }

    /** Fetch metadata-only row and byte totals for `db.table` on `endpoint` (`REQUEST_TABLE_STATS`). */
    fn table_stats(
        &self,
        _endpoint: &NodeEndpoint,
        _db: &str,
        _table: &str,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        Ok(None)
    }

    /** Whether this transport implements distributed shuffle RPCs (`REQUEST_SHUFFLE_*`). */
    fn supports_shuffle(&self) -> bool {
        false
    }

    /** Whether this transport implements distributed 2PC transaction RPCs (`REQUEST_TX_*`). */
    fn supports_distributed_tx(&self) -> bool {
        false
    }

    /**
     * Whether this transport implements native distributed search RPCs
     * (`REQUEST_SEARCH_TERM_STATS`, `REQUEST_SEARCH_SCATTER`, `REQUEST_FETCH_BY_LOCATOR`,
     * `REQUEST_SEARCH_RELEASE_SNAPSHOT`).
     */
    fn supports_search_rpc(&self) -> bool {
        false
    }

    /** Collect shard-local BM25 corpus statistics (`REQUEST_SEARCH_TERM_STATS`). */
    fn search_term_stats(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &SearchTermStatsRequest,
    ) -> Result<SearchTermStatsResponse, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed search term stats RPC is not supported by this transport",
        ))
    }

    /**
     * Execute one or more Phase-1 distributed search candidate branches against `endpoint`
     * (`REQUEST_SEARCH_SCATTER`).
     *
     * The default implementation falls back to 1-phase `query_stream` execution per branch
     * with `snapshot_token = 0` and `has_row_locator = false`, keeping legacy unit-test mock
     * transports compatible out of the box.
     */
    fn search_scatter(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchScatterRequest,
    ) -> Result<SearchScatterResponse, Error> {
        let mut branches = Vec::with_capacity(req.branches.len());
        let mut wire_bytes = 0u64;
        for branch in &req.branches {
            let mut stream =
                self.query_stream(endpoint, &req.database, &branch.sql, &req.settings)?;
            let columns = stream.columns().to_vec();
            let types = stream.types().to_vec();
            let mut blocks = Vec::new();
            let mut fallback_bytes = 0u64;
            while let Some(block) = stream.next_block()? {
                if block.rows() > 0 {
                    fallback_bytes = fallback_bytes.saturating_add(block.estimated_bytes());
                    blocks.push(block);
                }
            }
            wire_bytes =
                wire_bytes.saturating_add(stream.wire_bytes_read().unwrap_or(fallback_bytes));
            branches.push(SearchScatterBranchResult {
                branch_id: branch.branch_id,
                columns,
                types,
                has_row_locator: false,
                blocks,
            });
        }
        Ok(SearchScatterResponse {
            snapshot_token: 0,
            branches,
            wire_bytes,
        })
    }

    /**
     * Materialize deferred heavy payload columns by [`RowLocator`] from a pinned snapshot
     * lease on `endpoint` (`REQUEST_FETCH_BY_LOCATOR`).
     */
    fn fetch_by_locator(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &FetchByLocatorRequest,
    ) -> Result<FetchByLocatorResponse, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed search FetchByLocator RPC is not supported by this transport",
        ))
    }

    /** Idempotently release a pinned search snapshot lease on `endpoint` (`REQUEST_SEARCH_RELEASE_SNAPSHOT`). */
    fn release_search_snapshot(
        &self,
        _endpoint: &NodeEndpoint,
        _snapshot_token: u64,
    ) -> Result<(), Error> {
        Ok(())
    }

    /**
     * Launch concurrent Step-A BM25 term-stats RPCs across shards with automatic replica
     * failover, returning `(ShardFallbackOutcome, elapsed_ns)` per shard.
     */
    fn start_search_term_stats_many(
        self: Arc<Self>,
        requests: Vec<ShardTermStatsFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchTermStatsResponse>, u64)>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(requests, move |req| {
            let t0 = std::time::Instant::now();
            let mut failed = Vec::new();
            for (idx, ep) in req.candidates.iter().enumerate() {
                match transport.search_term_stats(ep, &req.request) {
                    Ok(resp) => {
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        return (
                            ShardFallbackOutcome {
                                result: Ok(Some(resp)),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            },
                            ns,
                        );
                    }
                    Err(err) if is_missing_object_error(&err) => {
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        return (
                            ShardFallbackOutcome {
                                result: Ok(None),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            },
                            ns,
                        );
                    }
                    Err(err) => {
                        if !is_transport_error(&err) {
                            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                            return (
                                ShardFallbackOutcome {
                                    result: Err(err),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                },
                                ns,
                            );
                        }
                        transport.on_node_offline(&ep.id);
                        failed.push((ep.id.clone(), err));
                    }
                }
            }
            let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("all members of shard '{}' are unavailable", req.shard_id),
                )
            });
            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            (
                ShardFallbackOutcome {
                    result: Err(last_err),
                    failed,
                    answered_index: None,
                    answered_id: None,
                },
                ns,
            )
        })
    }

    /**
     * Launch concurrent Phase-1 `REQUEST_SEARCH_SCATTER` RPCs across shards with automatic
     * replica failover, returning `(ShardFallbackOutcome, elapsed_ns)` per shard.
     */
    fn start_search_scatter_many(
        self: Arc<Self>,
        requests: Vec<ShardSearchScatterFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchScatterResponse>, u64)>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(requests, move |req| {
            let t0 = std::time::Instant::now();
            let mut failed = Vec::new();
            for (idx, ep) in req.candidates.iter().enumerate() {
                match transport.search_scatter(ep, &req.request) {
                    Ok(resp) => {
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        return (
                            ShardFallbackOutcome {
                                result: Ok(Some(resp)),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            },
                            ns,
                        );
                    }
                    Err(err) if is_missing_object_error(&err) => {
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        return (
                            ShardFallbackOutcome {
                                result: Ok(None),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            },
                            ns,
                        );
                    }
                    Err(err) => {
                        if !is_transport_error(&err) {
                            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                            return (
                                ShardFallbackOutcome {
                                    result: Err(err),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                },
                                ns,
                            );
                        }
                        transport.on_node_offline(&ep.id);
                        failed.push((ep.id.clone(), err));
                    }
                }
            }
            let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("all members of shard '{}' are unavailable", req.shard_id),
                )
            });
            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            (
                ShardFallbackOutcome {
                    result: Err(last_err),
                    failed,
                    answered_index: None,
                    answered_id: None,
                },
                ns,
            )
        })
    }

    /**
     * Launch concurrent Phase-2 `REQUEST_FETCH_BY_LOCATOR` RPCs strictly targeting the exact
     * endpoints that issued each `snapshot_token` in Phase 1.
     */
    fn start_fetch_by_locator_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, FetchByLocatorRequest)>,
    ) -> Box<dyn PendingBatch<(Result<FetchByLocatorResponse, Error>, u64)>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, req)| {
            let t0 = std::time::Instant::now();
            let res = transport.fetch_by_locator(&ep, &req);
            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            (res, ns)
        })
    }

    /** Best-effort concurrent `REQUEST_SEARCH_RELEASE_SNAPSHOT` cleanup for unused leases. */
    fn release_search_snapshot_many(self: Arc<Self>, targets: Vec<(NodeEndpoint, u64)>) {
        if targets.is_empty() {
            return;
        }
        let transport = self;
        let _ = ClusterWorkerPool::global()
            .run_batch(targets, move |(ep, token)| {
                let _ = transport.release_search_snapshot(&ep, token);
            })
            .wait();
    }

    /** Prepare shuffle inboxes on `endpoint` (`REQUEST_SHUFFLE_PREPARE`). */
    fn shuffle_prepare(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &ShufflePrepareRequest,
    ) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed shuffle RPC is not supported by this transport",
        ))
    }

    /** Execute an intermediate DAG stage scatter on `endpoint` (`REQUEST_DAG_STAGE_SCATTER`). */
    fn dag_stage_scatter(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed DAG stage scatter RPC is not supported by this transport",
        ))
    }

    /** Open a persistent p2p block-push stream to `endpoint` (`REQUEST_SHUFFLE_PUSH` + `EOF`). */
    fn open_shuffle_push(
        &self,
        _endpoint: &NodeEndpoint,
        _exchange_id: u128,
        _input_idx: u16,
        _sender_id: &str,
    ) -> Result<Box<dyn ShufflePushSink>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed shuffle push is not supported by this transport",
        ))
    }

    /** Execute a final DAG stage on `endpoint` and stream compressed [`Block`]s back. */
    fn dag_stage_stream(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &DagStageStreamRequest,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed DAG stage stream RPC is not supported by this transport",
        ))
    }

    /** Abort an in-flight shuffle exchange on `endpoint` (`REQUEST_SHUFFLE_ABORT`). */
    fn shuffle_abort(
        &self,
        _endpoint: &NodeEndpoint,
        _exchange_id: u128,
        _reason: &str,
    ) -> Result<(), Error> {
        Ok(())
    }

    /** Start a participant transaction context for `gtx_id` on `endpoint` (`REQUEST_TX_BEGIN`). */
    fn tx_begin(
        &self,
        _endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _read_only: bool,
        _current_db: &str,
        _idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction RPC is not supported by this transport",
        ))
    }

    /** Execute a SQL statement inside participant transaction `gtx_id` (`REQUEST_TX_QUERY`). */
    fn tx_query(
        &self,
        _endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _current_db: &str,
        _sql: &str,
        _settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction RPC is not supported by this transport",
        ))
    }

    /** Execute a SQL statement inside `gtx_id` with optional end-user [`ExecutionIdentity`]. */
    fn tx_query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.tx_query(endpoint, gtx_id, current_db, sql, settings)
    }

    /** Stream columnar blocks of a `SELECT` inside participant transaction `gtx_id` (`REQUEST_TX_QUERY_STREAM`). */
    fn tx_query_stream(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let res = self.tx_query(endpoint, gtx_id, current_db, sql, settings)?;
        Ok(Box::new(CollectedResultStream::new(res)))
    }

    /** Stream a `SELECT` inside `gtx_id` with optional end-user [`ExecutionIdentity`]. */
    fn tx_query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.tx_query_stream(endpoint, gtx_id, current_db, sql, settings)
    }

    /** Begin a streaming formatted `INSERT` inside participant transaction `gtx_id` (`REQUEST_TX_INSERT`). */
    fn tx_begin_insert(
        &self,
        _endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _current_db: &str,
        _prefix: &str,
        _format: &str,
        _settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction streaming INSERT is not supported by this transport",
        ))
    }

    /**
     * Begin a streaming formatted `INSERT` inside participant transaction `gtx_id` with
     * optional end-user [`ExecutionIdentity`] (`REQUEST_TX_INSERT`).
     */
    #[allow(clippy::too_many_arguments)]
    fn tx_begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        _identity: Option<&ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.tx_begin_insert(endpoint, gtx_id, current_db, prefix, format, settings)
    }

    /** Forward a `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` operation inside `gtx_id` (`REQUEST_TX_SAVEPOINT`). */
    fn tx_savepoint(
        &self,
        _endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _op: TxSavepointOp,
        _name: &str,
    ) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction savepoint RPC is not supported by this transport",
        ))
    }

    /** Execute Phase 1 (`PREPARE`) for `gtx_id` on `endpoint`; returns `Ok(true)` if dirty (`REQUEST_TX_PREPARE`). */
    fn tx_prepare(
        &self,
        _endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _timeout_ms: u64,
    ) -> Result<bool, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction prepare RPC is not supported by this transport",
        ))
    }

    /** Execute Phase 3 (`COMMIT PREPARED`) or 1PC commit for `gtx_id` (`REQUEST_TX_COMMIT`). */
    fn tx_commit(&self, _endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed transaction commit RPC is not supported by this transport",
        ))
    }

    /** Abort an active, aborted, or prepared participant transaction `gtx_id` (`REQUEST_TX_ABORT`). */
    fn tx_abort(&self, _endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
        Ok(())
    }

    /** Launch concurrent `tx_begin` RPCs across all enlisted shard primaries. */
    fn start_tx_begin_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        read_only: bool,
        current_db: String,
        idle_timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        let current_db = Arc::new(current_db);
        ClusterWorkerPool::global().run_batch(targets, move |ep| {
            transport.tx_begin(&ep, gtx_id, read_only, &current_db, idle_timeout_ms)
        })
    }

    /** Launch concurrent `tx_query` RPCs inside `gtx_id` with optional end-user identity. */
    fn start_tx_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
        identity: Option<ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        let transport = self;
        let identity = Arc::new(identity);
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, gtx_id, db, sql, settings)| {
            transport.tx_query_with_identity(
                &ep,
                gtx_id,
                &db,
                &sql,
                &settings,
                identity.as_ref().as_ref(),
            )
        })
    }

    /** Launch concurrent `query` RPCs with optional end-user identity (e.g. DML broadcast). */
    fn start_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
        identity: Option<ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        let transport = self;
        let identity = Arc::new(identity);
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, db, sql, settings)| {
            transport.query_with_identity(&ep, &db, &sql, &settings, identity.as_ref().as_ref())
        })
    }

    /** Launch concurrent `tx_query` RPCs inside `gtx_id`. */
    fn start_tx_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, gtx_id, db, sql, settings)| {
            transport.tx_query(&ep, gtx_id, &db, &sql, &settings)
        })
    }

    /** Launch concurrent `tx_savepoint` RPCs inside `gtx_id`. */
    fn start_tx_savepoint_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        op: TxSavepointOp,
        name: String,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        let name = Arc::new(name);
        ClusterWorkerPool::global().run_batch(targets, move |ep| {
            transport.tx_savepoint(&ep, gtx_id, op, &name)
        })
    }

    /** Launch concurrent Phase-1 `tx_prepare` RPCs for `gtx_id`. */
    fn start_tx_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<bool, Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(targets, move |ep| {
            transport.tx_prepare(&ep, gtx_id, timeout_ms)
        })
    }

    /** Launch concurrent Phase-3 `tx_commit` RPCs for `gtx_id`. */
    fn start_tx_commit_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(targets, move |ep| transport.tx_commit(&ep, gtx_id))
    }

    /** Launch concurrent `tx_abort` RPCs for `gtx_id`. */
    fn start_tx_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(targets, move |ep| transport.tx_abort(&ep, gtx_id))
    }

    /** Execute a shard-local online backup RPC on `endpoint` (`REQUEST_BACKUP_SHARD`). */
    fn backup_shard(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed backup shard RPC is not supported by this transport",
        ))
    }

    /** Execute a shard-local online restore RPC on `endpoint` (`REQUEST_RESTORE_SHARD`). */
    fn restore_shard(
        &self,
        _endpoint: &NodeEndpoint,
        _req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed restore shard RPC is not supported by this transport",
        ))
    }

    /** Cancel an active backup or restore job on `endpoint` (`REQUEST_KILL_BACKUP`). */
    fn kill_backup(&self, _endpoint: &NodeEndpoint, _backup_id: &str) -> Result<bool, Error> {
        Ok(false)
    }

    /**
     * Launch concurrent `REQUEST_BACKUP_SHARD` RPCs across all target primary shards,
     * streaming each shard's completion as soon as it finishes and invoking `on_first_error`
     * at most once when any shard returns an error so siblings can be cancelled immediately.
     */
    fn start_backup_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardBackupRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardBackupResult, Error>>> {
        let (tx, rx) = mpsc::channel();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        for (idx, (ep, req)) in tasks.into_iter().enumerate() {
            let transport = Arc::clone(&self);
            let tx = tx.clone();
            let on_err = on_first_error.clone();
            let fired = Arc::clone(&fired);
            let _ = std::thread::Builder::new()
                .name(format!("cdb-bkp-sh-{idx}"))
                .spawn(move || {
                    let res = transport.backup_shard(&ep, &req);
                    if res.is_err()
                        && let Some(cb) = on_err
                        && !fired.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        cb();
                    }
                    let _ = tx.send((idx, res));
                });
        }
        drop(tx);
        Box::new(ChannelShardStream::new(rx))
    }

    /**
     * Launch concurrent `REQUEST_RESTORE_SHARD` RPCs across all target primary shards,
     * streaming each shard's completion as soon as it finishes and invoking `on_first_error`
     * at most once when any shard returns an error so siblings can be cancelled immediately.
     */
    fn start_restore_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardRestoreRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardRestoreResult, Error>>> {
        let (tx, rx) = mpsc::channel();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        for (idx, (ep, req)) in tasks.into_iter().enumerate() {
            let transport = Arc::clone(&self);
            let tx = tx.clone();
            let on_err = on_first_error.clone();
            let fired = Arc::clone(&fired);
            let _ = std::thread::Builder::new()
                .name(format!("cdb-rst-sh-{idx}"))
                .spawn(move || {
                    let res = transport.restore_shard(&ep, &req);
                    if res.is_err()
                        && let Some(cb) = on_err
                        && !fired.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        cb();
                    }
                    let _ = tx.send((idx, res));
                });
        }
        drop(tx);
        Box::new(ChannelShardStream::new(rx))
    }

    /** Broadcast `REQUEST_KILL_BACKUP` to every target shard concurrently. */
    fn kill_backup_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        backup_id: String,
    ) -> Vec<Result<bool, Error>> {
        let transport = self;
        let backup_id = Arc::new(backup_id);
        ClusterWorkerPool::global()
            .run_batch(targets, move |ep| transport.kill_backup(&ep, &backup_id))
            .wait()
    }

    /** Drop idle connections for `node_id` after a transport failure or offline transition. */
    fn on_node_offline(&self, _node_id: &str) {}

    /** Drop pooled sessions that may still point at a dropped database on `node_id`. */
    fn on_database_dropped(&self, _node_id: &str, _db: &str) {}

    /** Probe every endpoint in `endpoints` concurrently (async I/O in production). */
    fn probe_status_many(
        self: Arc<Self>,
        endpoints: Vec<NodeEndpoint>,
    ) -> Vec<Result<NodeStatusInfo, Error>> {
        let transport = self;
        ClusterWorkerPool::global()
            .run_batch(endpoints, move |ep| transport.probe_status(&ep))
            .wait()
    }

    /** Launch concurrent `query` RPCs to each `(endpoint, current_db, sql, settings)`. */
    fn start_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, db, sql, settings)| {
            transport.query(&ep, &db, &sql, &settings)
        })
    }

    /**
     * Launch concurrent shard `SELECT` RPCs, walking each shard's ordered `candidates`
     * with automatic replica fallback.
     */
    fn start_query_fallback_many(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Box<dyn PendingBatch<ShardFallbackOutcome<QueryResult>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(requests, move |req| {
            let mut failed = Vec::new();
            for (idx, ep) in req.candidates.iter().enumerate() {
                let open_res = if let Some(gtx_id) = req.gtx_id {
                    transport.tx_query_stream_with_identity(
                        ep,
                        gtx_id,
                        &req.current_db,
                        &req.sql,
                        &req.settings,
                        req.identity.as_ref(),
                    )
                } else {
                    transport.query_stream_with_identity(
                        ep,
                        &req.current_db,
                        &req.sql,
                        &req.settings,
                        req.identity.as_ref(),
                    )
                };
                match open_res.and_then(collect_remote_stream) {
                    Ok(res) => {
                        return ShardFallbackOutcome {
                            result: Ok(Some(res)),
                            failed,
                            answered_index: Some(idx),
                            answered_id: Some(ep.id.clone()),
                        };
                    }
                    Err(err) if is_missing_object_error(&err) => {
                        return ShardFallbackOutcome {
                            result: Ok(None),
                            failed,
                            answered_index: Some(idx),
                            answered_id: Some(ep.id.clone()),
                        };
                    }
                    Err(err) => {
                        if !is_transport_error(&err) {
                            return ShardFallbackOutcome {
                                result: Err(err),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            };
                        }
                        transport.on_node_offline(&ep.id);
                        failed.push((ep.id.clone(), err));
                    }
                }
            }
            let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("all members of shard '{}' are unavailable", req.shard_id),
                )
            });
            ShardFallbackOutcome {
                result: Err(last_err),
                failed,
                answered_index: None,
                answered_id: None,
            }
        })
    }

    /** Launch concurrent metadata-only `table_stats` RPCs. */
    fn start_table_stats_many(
        self: Arc<Self>,
        requests: Vec<(NodeEndpoint, String, String)>,
    ) -> Box<dyn PendingBatch<Result<Option<TableStatsSnapshot>, Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(requests, move |(ep, db, table)| {
            transport.table_stats(&ep, &db, &table)
        })
    }

    /** Launch concurrent `REQUEST_SHUFFLE_PREPARE` RPCs across all worker shards. */
    fn start_shuffle_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: ShufflePrepareRequest,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        let req = Arc::new(req);
        ClusterWorkerPool::global()
            .run_batch(targets, move |ep| transport.shuffle_prepare(&ep, &req))
    }

    /** Launch concurrent `REQUEST_DAG_STAGE_SCATTER` RPCs across worker shards for one wave. */
    fn start_dag_stage_scatter_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, req)| {
            transport.dag_stage_scatter(&ep, &req)
        })
    }

    /**
     * Launch concurrent `REQUEST_DAG_STAGE_SCATTER` RPCs and return each shard's
     * `(Result<(), Error>, elapsed_ns)` for distributed `EXPLAIN ANALYZE`.
     */
    fn start_dag_stage_scatter_many_timed(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<(Result<(), Error>, u64)>> {
        let transport = self;
        ClusterWorkerPool::global().run_batch(tasks, move |(ep, req)| {
            let t0 = std::time::Instant::now();
            let res = transport.dag_stage_scatter(&ep, &req);
            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            (res, ns)
        })
    }

    /**
     * Open concurrent shard `SELECT` columnar streams, walking each shard's ordered
     * `candidates` with automatic replica fallback, without collecting rows in RAM.
     */
    fn open_query_fallback_streams(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<ShardFallbackOutcome<Box<dyn RemoteResultStream>>> {
        let transport = self;
        ClusterWorkerPool::global()
            .run_batch(requests, move |req| {
                let mut failed = Vec::new();
                for (idx, ep) in req.candidates.iter().enumerate() {
                    let open_res = if let Some(gtx_id) = req.gtx_id {
                        transport.tx_query_stream_with_identity(
                            ep,
                            gtx_id,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                            req.identity.as_ref(),
                        )
                    } else {
                        transport.query_stream_with_identity(
                            ep,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                            req.identity.as_ref(),
                        )
                    };
                    match open_res {
                        Ok(stream) => {
                            return ShardFallbackOutcome {
                                result: Ok(Some(stream)),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            };
                        }
                        Err(err) if is_missing_object_error(&err) => {
                            return ShardFallbackOutcome {
                                result: Ok(None),
                                failed,
                                answered_index: Some(idx),
                                answered_id: Some(ep.id.clone()),
                            };
                        }
                        Err(err) => {
                            if !is_transport_error(&err) {
                                return ShardFallbackOutcome {
                                    result: Err(err),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                };
                            }
                            transport.on_node_offline(&ep.id);
                            failed.push((ep.id.clone(), err));
                        }
                    }
                }
                let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("all members of shard '{}' are unavailable", req.shard_id),
                    )
                });
                ShardFallbackOutcome {
                    result: Err(last_err),
                    failed,
                    answered_index: None,
                    answered_id: None,
                }
            })
            .wait()
    }

    /**
     * Open concurrent shard `SELECT` columnar streams and return each shard's
     * `(outcome, open_elapsed_ns)` for distributed `EXPLAIN ANALYZE`.
     */
    fn open_query_fallback_streams_timed(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<(ShardFallbackOutcome<Box<dyn RemoteResultStream>>, u64)> {
        let transport = self;
        ClusterWorkerPool::global()
            .run_batch(requests, move |req| {
                let t0 = std::time::Instant::now();
                let mut failed = Vec::new();
                for (idx, ep) in req.candidates.iter().enumerate() {
                    let open_res = if let Some(gtx_id) = req.gtx_id {
                        transport.tx_query_stream_with_identity(
                            ep,
                            gtx_id,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                            req.identity.as_ref(),
                        )
                    } else {
                        transport.query_stream_with_identity(
                            ep,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                            req.identity.as_ref(),
                        )
                    };
                    match open_res {
                        Ok(stream) => {
                            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                            return (
                                ShardFallbackOutcome {
                                    result: Ok(Some(stream)),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                },
                                ns,
                            );
                        }
                        Err(err) if is_missing_object_error(&err) => {
                            let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                            return (
                                ShardFallbackOutcome {
                                    result: Ok(None),
                                    failed,
                                    answered_index: Some(idx),
                                    answered_id: Some(ep.id.clone()),
                                },
                                ns,
                            );
                        }
                        Err(err) => {
                            if !is_transport_error(&err) {
                                let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                                return (
                                    ShardFallbackOutcome {
                                        result: Err(err),
                                        failed,
                                        answered_index: Some(idx),
                                        answered_id: Some(ep.id.clone()),
                                    },
                                    ns,
                                );
                            }
                            transport.on_node_offline(&ep.id);
                            failed.push((ep.id.clone(), err));
                        }
                    }
                }
                let last_err = failed.last().map(|(_, e)| e.clone()).unwrap_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("all members of shard '{}' are unavailable", req.shard_id),
                    )
                });
                let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                (
                    ShardFallbackOutcome {
                        result: Err(last_err),
                        failed,
                        answered_index: None,
                        answered_id: None,
                    },
                    ns,
                )
            })
            .wait()
    }

    /**
     * Open concurrent `REQUEST_DAG_STAGE_STREAM` columnar streams across all worker shards
     * without materializing shard results in coordinator RAM.
     */
    fn open_dag_stage_streams(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<Result<Box<dyn RemoteResultStream>, Error>> {
        let transport = self;
        let req = Arc::new(req);
        ClusterWorkerPool::global()
            .run_batch(targets, move |ep| transport.dag_stage_stream(&ep, &req))
            .wait()
    }

    /**
     * Open concurrent `REQUEST_DAG_STAGE_STREAM` columnar streams and return each shard's
     * `(Result<stream>, open_elapsed_ns)` for distributed `EXPLAIN ANALYZE`.
     */
    fn open_dag_stage_streams_timed(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<TimedRemoteStream> {
        let transport = self;
        let req = Arc::new(req);
        ClusterWorkerPool::global()
            .run_batch(targets, move |ep| {
                let t0 = std::time::Instant::now();
                let res = transport.dag_stage_stream(&ep, &req);
                let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                (res, ns)
            })
            .wait()
    }

    /** Broadcast `REQUEST_SHUFFLE_ABORT` to every worker concurrently (best-effort, non-blocking). */
    fn shuffle_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        exchange_id: u128,
        reason: String,
    ) {
        let transport = self;
        let reason = Arc::new(reason);
        let _ = ClusterWorkerPool::global()
            .run_batch(targets, move |ep| {
                let _ = transport.shuffle_abort(&ep, exchange_id, &reason);
            })
            .wait();
    }

    /**
     * Open streaming columnar queries across all remote shards and merge their [`Block`]s
     * into one bounded [`MultiShardStream`].
     */
    fn open_merged_stream(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
        on_node_error: OnNodeError,
        on_event: Arc<dyn Fn(StreamShardEvent) + Send + Sync>,
    ) -> Box<dyn MultiShardStream> {
        let (tx, rx) = mpsc::sync_channel::<MergedStreamItem>(MERGED_STREAM_CHANNEL_CAPACITY);
        for req in requests {
            let tx = tx.clone();
            let transport = Arc::clone(&self);
            let on_event = Arc::clone(&on_event);
            // Spawn a dedicated OS thread rather than occupying `ClusterWorkerPool`:
            // blocking `sync_channel::send` inside the bounded batch pool can deadlock
            // multi-table queries that open several merged streams concurrently.
            let _ = std::thread::Builder::new()
                .name(format!("cdb-merged-{}", req.shard_id))
                .spawn(move || {
                    let mut opened: Option<(String, Box<dyn RemoteResultStream>)> = None;
                    let mut last_err: Option<Error> = None;
                    for (idx, ep) in req.candidates.iter().enumerate() {
                        let open_res = if let Some(gtx_id) = req.gtx_id {
                            transport.tx_query_stream_with_identity(
                                ep,
                                gtx_id,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                        } else {
                            transport.query_stream_with_identity(
                                ep,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                        };
                        match open_res {
                            Ok(stream) => {
                                if idx > 0 {
                                    on_event(StreamShardEvent::UsedReplica {
                                        shard_id: req.shard_id.clone(),
                                        primary_id: req.primary_id.clone(),
                                        replica_id: ep.id.clone(),
                                    });
                                }
                                opened = Some((ep.id.clone(), stream));
                                break;
                            }
                            Err(err) if is_missing_object_error(&err) => {
                                on_event(StreamShardEvent::MissingObject {
                                    shard_id: req.shard_id.clone(),
                                    member_id: ep.id.clone(),
                                    error: err,
                                });
                                return;
                            }
                            Err(err) => {
                                if !is_transport_error(&err) {
                                    on_event(StreamShardEvent::OpenFailed {
                                        shard_id: req.shard_id.clone(),
                                        member_id: ep.id.clone(),
                                        error: err.clone(),
                                    });
                                    let _ = tx.send(MergedStreamItem::Error(err));
                                    return;
                                }
                                transport.on_node_offline(&ep.id);
                                on_event(StreamShardEvent::OpenFailed {
                                    shard_id: req.shard_id.clone(),
                                    member_id: ep.id.clone(),
                                    error: err.clone(),
                                });
                                last_err = Some(err);
                            }
                        }
                    }
                    let Some((member_id, mut stream)) = opened else {
                        if on_node_error == OnNodeError::Fail {
                            let err = last_err.unwrap_or_else(|| {
                                Error::new(
                                    ErrorCode::IoError,
                                    format!(
                                        "all members of shard '{}' are unavailable",
                                        req.shard_id
                                    ),
                                )
                            });
                            let _ = tx.send(MergedStreamItem::Error(err));
                        }
                        return;
                    };
                    loop {
                        match stream.next_block() {
                            Ok(Some(block)) if block.rows() == 0 => continue,
                            Ok(Some(block)) => {
                                if tx.send(MergedStreamItem::Block(block)).is_err() {
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                let transport_err = is_transport_error(&err);
                                if transport_err {
                                    transport.on_node_offline(&member_id);
                                }
                                on_event(StreamShardEvent::MidStreamFailed {
                                    shard_id: req.shard_id.clone(),
                                    member_id,
                                    error: err.clone(),
                                });
                                if !transport_err || on_node_error == OnNodeError::Fail {
                                    let _ = tx.send(MergedStreamItem::Error(err));
                                }
                                break;
                            }
                        }
                    }
                });
        }
        drop(tx);
        Box::new(ChannelMultiShardStream { rx })
    }
}

/**
 * Local SQL session seam passed into [`NodeCoordinator`](crate::NodeCoordinator) per
 * request so the cluster layer stays independent of `coordinator::Connection`.
 */
pub trait LocalExecutor {
    /** Currently selected SQL database on this session. */
    fn current_database(&self) -> &str;

    /** Authenticated username bound to this SQL session. */
    fn current_user(&self) -> &str {
        "default"
    }

    /** Active session role set (`SET ROLE ...`, defaulting to [`ActiveRoleSet::All`]). */
    fn active_roles(&self) -> ActiveRoleSet {
        ActiveRoleSet::All
    }

    /** Current monotonic SQL RBAC version (`AccessStore::sql_version()`, `0` when unavailable). */
    fn access_version(&self) -> u64 {
        0
    }

    /**
     * Build the end-user [`ExecutionIdentity`] forwarded to remote shards so RLS and settings
     * profiles are enforced identically across the cluster.
     */
    fn execution_identity(&self) -> Option<ExecutionIdentity> {
        let user = self.current_user();
        if user.is_empty() || user == "__node__" {
            return None;
        }
        Some(ExecutionIdentity {
            user: user.to_owned(),
            active_roles: self.active_roles(),
            access_version: self.access_version(),
        })
    }

    /** Whether this session user holds `Privilege::System` on `system.*`. */
    fn has_system_privilege(&self) -> bool {
        true
    }

    /** Whether `name` is a session-local `TEMPORARY` table or view. */
    fn has_temporary_object(&self, name: &str) -> bool;

    /** Whether `db.name` resolves to a persistent `VIEW` in the local catalog snapshot. */
    fn is_view(&self, _db: &str, _name: &str) -> bool {
        false
    }

    /** Whether `name` resolves to a persistent aggregate user-defined function (UDAF). */
    fn is_aggregate_udf(&self, _name: &str) -> bool {
        false
    }

    /** Whether this session currently has an active explicit transaction. */
    fn in_transaction(&self) -> bool {
        false
    }

    /** Active distributed 2PC transaction ID bound to this session, if any. */
    fn active_dtx_id(&self) -> Option<u128> {
        None
    }

    /** Bind or clear the active distributed 2PC transaction ID on this session. */
    fn set_active_dtx_id(&mut self, _id: Option<u128>) {}

    /** Phase 1 (`PREPARE`) of a distributed 2PC transaction on the local shard. */
    fn prepare_external_tx(
        &mut self,
        _gtx_id: u128,
        _lock_timeout: std::time::Duration,
    ) -> Result<bool, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "local 2PC prepare is not supported by this executor",
        ))
    }

    /** Phase 3 (`COMMIT PREPARED`) of a distributed 2PC transaction on the local shard. */
    fn commit_prepared_tx(&mut self) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "local 2PC commit is not supported by this executor",
        ))
    }

    /** Abort a prepared (or active/aborted) local transaction. */
    fn abort_prepared_tx(&mut self) {}

    /**
     * Detach a Phase-1 prepared local transaction without rolling back or deleting its durable
     * prepared state (used when Phase-2 Raft outcome is unknown or local Phase-3 commit fails).
     */
    fn detach_prepared_tx(&mut self) {}

    /** Look up the local catalog [`TableDef`] of `db.name`, if present. */
    fn table_def(&self, _db: &str, _name: &str) -> Option<TableDef> {
        None
    }

    /** Read local metadata-only row and byte totals for `db.name` without scanning disk. */
    fn table_stats(&mut self, _db: &str, _name: &str) -> Result<Option<TableStatsSnapshot>, Error> {
        Ok(None)
    }

    /**
     * Collect shard-local BM25 corpus statistics `(total_docs, total_field_tokens, df(term))`
     * for `(column, query)` probes against `db.table`.
     */
    fn collect_bm25_term_stats(
        &mut self,
        _db: &str,
        _table: &str,
        probes: &[(String, String)],
    ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
        Ok(vec![None; probes.len()])
    }

    /**
     * Execute one or more Phase-1 distributed search candidate branches locally against `db.table`.
     *
     * Default implementation runs each branch SQL via `query_local_stream` with
     * `snapshot_token = 0` and `has_row_locator = false` so existing unit-test mock executors
     * work seamlessly in 1-phase mode.
     */
    #[allow(clippy::too_many_arguments)]
    fn execute_search_scatter(
        &mut self,
        _db: &str,
        _table: &str,
        branches: &[SearchScatterBranch],
        settings: &[Setting],
        _bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
        _pin_snapshot: bool,
        _snapshot_ttl_ms: u64,
    ) -> Result<SearchScatterResponse, Error> {
        let mut out_branches = Vec::with_capacity(branches.len());
        for branch in branches {
            let mut stream = self.query_local_stream(&branch.sql, settings)?;
            let columns = stream.columns().to_vec();
            let types = stream.types().to_vec();
            let mut blocks = Vec::new();
            while let Some(block) = stream.next_block()? {
                if block.rows() > 0 {
                    blocks.push(block);
                }
            }
            out_branches.push(SearchScatterBranchResult {
                branch_id: branch.branch_id,
                columns,
                types,
                has_row_locator: false,
                blocks,
            });
        }
        Ok(SearchScatterResponse {
            snapshot_token: 0,
            branches: out_branches,
            wire_bytes: 0,
        })
    }

    /**
     * Materialize `columns` for `locators` in exact input order from a locally pinned
     * server-side search snapshot lease identified by `snapshot_token`.
     */
    fn fetch_rows_by_locator(
        &mut self,
        _snapshot_token: u64,
        _locators: &[RowLocator],
        _columns: &[usize],
        _release_snapshot: bool,
    ) -> Result<Block, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "local fetch_rows_by_locator is not supported by this executor",
        ))
    }

    /** Idempotently release a locally pinned search snapshot lease. */
    fn release_search_snapshot(&self, _snapshot_token: u64) -> bool {
        false
    }

    /** Active session-level cluster/shuffle `SET` overrides on this connection. */
    fn session_cluster_settings(&self) -> Vec<Setting> {
        Vec::new()
    }

    /** Active session-level `async_insert` `SET` overrides on this connection. */
    fn session_insert_settings(&self) -> Vec<Setting> {
        Vec::new()
    }

    /**
     * Verify that the current session user is authorized to execute `statement` before any
     * remote shard receives forwarded traffic.
     *
     * # Errors
     *
     * Returns `ACCESS_DENIED` when the session lacks the required privilege.
     */
    fn authorize_statement(&self, _statement: &coordinator_sql::Statement) -> Result<(), Error> {
        Ok(())
    }

    /**
     * Authorize, validate, and pre-hash a mutating Wave 1 SQL RBAC statement into a
     * deterministic [`coordinator_catalog::access::AccessMutation`] without mutating local
     * state, ensuring plaintext passwords never enter Raft logs or inter-node RPCs.
     *
     * # Errors
     *
     * Returns `INVALID_TRANSACTION_STATE`, `READ_ONLY`, `ACCESS_DENIED`, `ACCOUNT_DISABLED`,
     * or the exact RBAC validation error (`1136..=1142`).
     */
    fn prepare_access_mutation(
        &self,
        _statement: &coordinator_sql::Statement,
    ) -> Result<coordinator_catalog::access::AccessMutation, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "SQL RBAC mutation preparation is not supported by this executor",
        ))
    }

    /** Execute `sql` strictly on the local node. */
    fn query_local(&mut self, sql: &str, settings: &[Setting]) -> Result<QueryResult, Error>;

    /** Execute `sql` strictly on the local node and stream its columnar [`Block`]s. */
    fn query_local_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let res = self.query_local(sql, settings)?;
        Ok(Box::new(CollectedResultStream::new(res)))
    }

    /** Execute parameterized `sql` strictly on the local node. */
    fn query_local_with_params(
        &mut self,
        sql: &str,
        _params: &QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.query_local(sql, settings)
    }

    /** Execute a prepared statement strictly on the local node. */
    fn execute_prepared_local(
        &mut self,
        _name: &str,
        _params: &QueryParams,
    ) -> Result<QueryResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /**
     * Evaluate `EXECUTE name(args...)`, substitute bound literals into the prepared AST,
     * and return concrete SQL for distributed cluster routing.
     */
    fn expand_prepared_statement(
        &mut self,
        _name: &str,
        _args: &[coordinator_sql::Expr],
    ) -> Result<String, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /**
     * Resolve prepared statement `name` with pre-bound `params` into concrete SQL for
     * distributed cluster routing.
     */
    fn expand_prepared_with_params(
        &self,
        _name: &str,
        _params: &QueryParams,
    ) -> Result<String, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statements are not supported by this executor",
        ))
    }

    /** Substitute `params` into `sql` and return concrete SQL for distributed cluster routing. */
    fn expand_parameterized_sql(&self, sql: &str, _params: &QueryParams) -> Result<String, Error> {
        Ok(sql.to_owned())
    }

    /**
     * Execute `sql` using the local vectorized engine with `provider` wrapping user base
     * tables so scans transparently read local + remote shards or shuffle inboxes.
     */
    fn query_distributed(
        &mut self,
        sql: &str,
        settings: &[Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<QueryResult, Error> {
        let _ = provider;
        self.query_local(sql, settings)
    }

    /**
     * Execute `sql` with `provider` and return a pull-based columnar stream without
     * materializing the full result set in memory.
     */
    fn query_distributed_stream<'a>(
        &'a mut self,
        sql: &str,
        settings: &[Setting],
        provider: Arc<dyn DistributedTableProvider>,
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let res = self.query_distributed(sql, settings, provider)?;
        Ok(Box::new(CollectedResultStream::new(res)))
    }

    /**
     * Plan `sql` (with optional `provider`) and return its output `(columns, types)`
     * without scanning any rows. Falls back to `UnsupportedFeature` when unavailable.
     */
    fn infer_select_schema(
        &mut self,
        _sql: &str,
        _settings: &[Setting],
        _provider: Option<Arc<dyn DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "schema inference is not supported by this executor",
        ))
    }

    /**
     * Open a streaming local formatted `INSERT` sink on a sibling session so callers can
     * stream blocks from `&mut self` while writing locally with O(1) memory.
     */
    fn open_local_insert_stream(
        &self,
        _prefix: &str,
        _format: &str,
        _settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "streaming local insert sink is not supported by this executor",
        ))
    }

    /** Collect every user base table `(db, table)` referenced by `sql` without reading disk. */
    fn collect_select_user_tables(
        &mut self,
        _sql: &str,
        _settings: &[Setting],
        _params: &QueryParams,
    ) -> Result<Vec<(String, String)>, Error> {
        Ok(Vec::new())
    }

    /** Deterministically compile `sql` into a multi-stage [`DistributedDag`]. */
    fn plan_distributed_dag(
        &mut self,
        _sql: &str,
        _settings: &[Setting],
        _params: &QueryParams,
        _cluster_stats: &ClusterStats,
        _dag_config: DagPlanConfig,
    ) -> Result<DistributedDag, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed DAG planning is not supported by this executor",
        ))
    }

    /** Compile `sql`, verify `expected_fingerprint`, and stream `stage_id` blocks. */
    #[allow(clippy::too_many_arguments)]
    fn execute_dag_stage_stream<'a>(
        &'a mut self,
        _sql: &str,
        _settings: &[Setting],
        _params: &QueryParams,
        _cluster_stats: &ClusterStats,
        _dag_config: DagPlanConfig,
        _stage_id: u16,
        _expected_fingerprint: u64,
        _exchange_source: Option<Arc<dyn ExchangeSource>>,
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "distributed DAG stage execution is not supported by this executor",
        ))
    }

    /** Ingest a `TSV`-encoded batch locally for `INSERT ... SELECT`. */
    fn insert_local_tsv(
        &mut self,
        prefix: &str,
        tsv_bytes: &[u8],
        settings: &[Setting],
    ) -> Result<(), Error>;

    /**
     * List matched `(relative_key, size)` objects on the coordinator for `s3Cluster` / `r2Cluster`
     * so keys can be size-balanced across cluster shards before dispatching.
     */
    fn list_cluster_object_keys(
        &self,
        _kind: coordinator_functions::ObjectStorageKind,
        _args: &[coordinator_sql::TableFunctionArg],
    ) -> Result<Vec<(String, u64)>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "object storage cluster listing is not supported by this executor",
        ))
    }

    /** Execute a shard-local online backup into `<dest>/<req.subpath>`. */
    fn execute_shard_backup(
        &mut self,
        _req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "shard-local online backup is not supported by this executor",
        ))
    }

    /** Execute a shard-local online restore from `req.subpaths`. */
    fn execute_shard_restore(
        &mut self,
        _req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "shard-local online restore is not supported by this executor",
        ))
    }

    /** Cancel a local backup/restore job unconditionally by `backup_id`. */
    fn kill_local_backup(&self, _backup_id: &str) -> Result<bool, Error> {
        Ok(false)
    }

    /**
     * Acquire an exclusive root `.backup.lock` at `dest` before dispatching shard backups,
     * returning an RAII guard that removes `.backup.lock` when dropped.
     */
    fn backup_acquire_lock(
        &self,
        _dest: &BackupDestination,
    ) -> Result<Box<dyn Send + Sync>, Error> {
        Ok(Box::new(()))
    }

    /** Atomically publish a coordinator-level manifest file (e.g. `cluster_backup.json`). */
    fn backup_write_manifest(
        &self,
        _dest: &BackupDestination,
        _rel_path: &str,
        _bytes: &[u8],
    ) -> Result<(), Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "cluster backup manifest write is not supported by this executor",
        ))
    }

    /** Read a backup manifest file from `dest`, returning `Ok(None)` when absent. */
    fn backup_read_manifest(
        &self,
        _dest: &BackupDestination,
        _rel_path: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "cluster backup manifest read is not supported by this executor",
        ))
    }

    /** Best-effort removal of a relative prefix under `dest` (cluster abort cleanup). */
    fn backup_remove_prefix(
        &self,
        _dest: &BackupDestination,
        _rel_prefix: &str,
    ) -> Result<(), Error> {
        Ok(())
    }

    /** Register a coordinator-level distributed backup/restore job in `system.backups`. */
    fn register_cluster_backup_job(
        &self,
        _spec: ClusterBackupJobSpec,
    ) -> Result<Arc<dyn ClusterBackupMonitor>, Error> {
        Ok(Arc::new(NoopClusterBackupMonitor))
    }

    /**
     * Spawn an owned sibling [`LocalExecutor`] for asynchronous (`SETTINGS async = 1`)
     * distributed cluster backup/restore execution on a background thread.
     */
    fn spawn_local_backup_executor(&self) -> Result<Box<dyn LocalExecutor + Send>, Error> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "asynchronous cluster backup execution is not supported by this executor",
        ))
    }
}

/** Fallback no-op [`ClusterBackupMonitor`] used by minimal mock executors in unit tests. */
struct NoopClusterBackupMonitor;

impl ClusterBackupMonitor for NoopClusterBackupMonitor {
    fn is_cancelled(&self) -> bool {
        false
    }
    fn set_totals(&self, _files_total: u64, _bytes_total: u64) {}
    fn add_progress(&self, _files_copied: u64, _files_reused: u64, _bytes_written: u64) {}
    fn complete(&self) {}
    fn fail(&self, _error: &Error) {}
}

/** Callback that samples local filesystem free/total disk bytes for the server data dir. */
pub trait LocalDiskProbe: Send + Sync {
    fn disk_space(&self) -> Result<Option<DiskSpace>, Error>;
}

/** Whether `error` indicates a network/connection failure rather than a SQL-level error. */
pub fn is_transport_error(error: &Error) -> bool {
    matches!(
        error.error_code(),
        ErrorCode::IoError | ErrorCode::TimeoutExceeded | ErrorCode::ProtocolError
    )
}

/** Whether `error` means the remote node simply does not have the database or table yet. */
pub fn is_missing_object_error(error: &Error) -> bool {
    matches!(
        error.error_code(),
        ErrorCode::UnknownDatabase | ErrorCode::UnknownTable
    )
}
