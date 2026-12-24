/*!
 * Transport and local-execution traits decoupling `coordinator-cluster` from concrete
 * TCP/TLS sockets and the SQL engine crate.
 */

use crate::topology::{NodeEndpoint, OnNodeError};
use crate::worker_pool::ClusterWorkerPool;
use coordinator_catalog::TableDef;
use coordinator_columns::{Block, BlockSchema, NullKeyPolicy, WireCompression};
use coordinator_files::DiskSpace;
use coordinator_plan::{ClusterStats, DagPlanConfig, DistributedDag};
use coordinator_sql::Setting;
use coordinator_storage::{DistributedTableProvider, ExchangeSource, TableStatsSnapshot};
use coordinator_types::{Collation, DataType, Error, ErrorCode, QueryParams, QueryResult};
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
    pub node_id: String,
    pub server_version: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub replication_state: String,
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

    /** Begin a streaming formatted `INSERT` on `endpoint`. */
    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error>;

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
                    transport.tx_query_stream(ep, gtx_id, &req.current_db, &req.sql, &req.settings)
                } else {
                    transport.query_stream(ep, &req.current_db, &req.sql, &req.settings)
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
                        transport.tx_query_stream(
                            ep,
                            gtx_id,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                        )
                    } else {
                        transport.query_stream(ep, &req.current_db, &req.sql, &req.settings)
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
                        transport.tx_query_stream(
                            ep,
                            gtx_id,
                            &req.current_db,
                            &req.sql,
                            &req.settings,
                        )
                    } else {
                        transport.query_stream(ep, &req.current_db, &req.sql, &req.settings)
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
                            transport.tx_query_stream(
                                ep,
                                gtx_id,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                            )
                        } else {
                            transport.query_stream(ep, &req.current_db, &req.sql, &req.settings)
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

    /** Look up the local catalog [`TableDef`] of `db.name`, if present. */
    fn table_def(&self, _db: &str, _name: &str) -> Option<TableDef> {
        None
    }

    /** Read local metadata-only row and byte totals for `db.name` without scanning disk. */
    fn table_stats(&mut self, _db: &str, _name: &str) -> Result<Option<TableStatsSnapshot>, Error> {
        Ok(None)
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
