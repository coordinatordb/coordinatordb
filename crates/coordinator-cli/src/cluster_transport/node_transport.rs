/*!
 * [`NodeTransport`] trait implementation for [`NativeNodeTransport`]: single-node
 * synchronous bridges, parallel multi-shard fan-out batches, replica fallback streams,
 * and merged multi-shard streaming scans.
 */

use super::SHUFFLE_PUSH_CHANNEL_CAPACITY;
use super::conn::{NativeNodeConn, endpoint_timeout};
use super::pool::{NodePool, TokioPendingBatch, run_ordered_join_set};
use super::streams::{
    AsyncMultiShardStream, NativeInsertStream, NativeShufflePushSink, ShufflePushCmd,
    collect_stream_async, read_next_stream_block, run_shuffle_push_writer,
};
use super::transport::NativeNodeTransport;
use coordinator::{DataType, Error, ErrorCode, QueryResult, TableStatsSnapshot};
use coordinator_cluster::transport::ChannelShardStream;
use coordinator_cluster::{
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, FetchByLocatorResponse,
    MERGED_STREAM_CHANNEL_CAPACITY, MergedStreamItem, MultiShardStream, NodeEndpoint,
    NodeStatusInfo, NodeTransport, OnNodeError, PendingBatch, PendingShardStream,
    RemoteInsertStream, RemoteResultStream, SearchScatterRequest, SearchScatterResponse,
    SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest, ShardBackupResult,
    ShardFallbackOutcome, ShardFallbackRequest, ShardRestoreRequest, ShardRestoreResult,
    ShardSearchScatterFallbackRequest, ShardTermStatsFallbackRequest, ShufflePrepareRequest,
    ShufflePushSink, StreamShardEvent, TimedRemoteStream, TxSavepointOp, is_missing_object_error,
    is_transport_error,
};
use coordinator_columns::BlockSchema;
use coordinator_sql::Setting;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

impl NodeTransport for NativeNodeTransport {
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        self.runtime.block_on(self.probe_status_async(endpoint))
    }

    fn query(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.query_async(endpoint, current_db, sql, settings, None))
    }

    fn query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.query_async(endpoint, current_db, sql, settings, identity))
    }

    fn query_stream(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.query_stream_with_identity(endpoint, current_db, sql, settings, None)
    }

    fn query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self.runtime.block_on(
            self.open_query_stream_async(endpoint, current_db, sql, settings, identity),
        )?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn table_stats(
        &self,
        endpoint: &NodeEndpoint,
        db: &str,
        table: &str,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        self.runtime
            .block_on(self.table_stats_async(endpoint, db, table))
    }

    fn supports_shuffle(&self) -> bool {
        true
    }

    fn supports_distributed_tx(&self) -> bool {
        true
    }

    fn supports_search_rpc(&self) -> bool {
        true
    }

    fn search_term_stats(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchTermStatsRequest,
    ) -> Result<SearchTermStatsResponse, Error> {
        self.runtime
            .block_on(self.search_term_stats_async(endpoint, req))
    }

    fn search_scatter(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchScatterRequest,
    ) -> Result<SearchScatterResponse, Error> {
        self.runtime
            .block_on(self.search_scatter_async(endpoint, req))
    }

    fn fetch_by_locator(
        &self,
        endpoint: &NodeEndpoint,
        req: &FetchByLocatorRequest,
    ) -> Result<FetchByLocatorResponse, Error> {
        self.runtime
            .block_on(self.fetch_by_locator_async(endpoint, req))
    }

    fn release_search_snapshot(
        &self,
        endpoint: &NodeEndpoint,
        snapshot_token: u64,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.release_search_snapshot_async(endpoint, snapshot_token))
    }

    fn start_search_term_stats_many(
        self: Arc<Self>,
        requests: Vec<ShardTermStatsFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchTermStatsResponse>, u64)>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal("search term stats batch aborted")),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            match transport.search_term_stats_async(ep, &req.request).await {
                                Ok(resp) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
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
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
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
                                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX))
                                            as u64;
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
                    }
                },
                |_, msg| {
                    (
                        ShardFallbackOutcome {
                            result: Err(Error::internal(format!(
                                "search term stats task failed: {msg}"
                            ))),
                            failed: Vec::new(),
                            answered_index: None,
                            answered_id: None,
                        },
                        0,
                    )
                },
            ),
        ))
    }

    fn start_search_scatter_many(
        self: Arc<Self>,
        requests: Vec<ShardSearchScatterFallbackRequest>,
    ) -> Box<dyn PendingBatch<(ShardFallbackOutcome<SearchScatterResponse>, u64)>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal("search scatter batch aborted")),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            match transport.search_scatter_async(ep, &req.request).await {
                                Ok(resp) => {
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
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
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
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
                                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX))
                                            as u64;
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
                    }
                },
                |_, msg| {
                    (
                        ShardFallbackOutcome {
                            result: Err(Error::internal(format!(
                                "search scatter task failed: {msg}"
                            ))),
                            failed: Vec::new(),
                            answered_index: None,
                            answered_id: None,
                        },
                        0,
                    )
                },
            ),
        ))
    }

    fn start_fetch_by_locator_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, FetchByLocatorRequest)>,
    ) -> Box<dyn PendingBatch<(Result<FetchByLocatorResponse, Error>, u64)>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| (Err(Error::internal("fetch by locator batch aborted")), 0),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let res = transport.fetch_by_locator_async(&ep, &req).await;
                        if let Err(ref err) = res
                            && is_transport_error(err)
                        {
                            transport.on_node_offline(&ep.id);
                        }
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (res, ns)
                    }
                },
                |_, msg| {
                    (
                        Err(Error::internal(format!(
                            "fetch by locator task failed: {msg}"
                        ))),
                        0,
                    )
                },
            ),
        ))
    }

    fn release_search_snapshot_many(self: Arc<Self>, targets: Vec<(NodeEndpoint, u64)>) {
        if targets.is_empty() {
            return;
        }
        // Fire-and-forget on the async I/O runtime so Drop paths (SearchLeaseGuard on early
        // exit, cancellation, or error) never block synchronously waiting on unresponsive peers.
        for (ep, snapshot_token) in targets {
            let transport = Arc::clone(&self);
            self.runtime.spawn(async move {
                let _ = transport
                    .release_search_snapshot_async(&ep, snapshot_token)
                    .await;
            });
        }
    }

    fn shuffle_prepare(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShufflePrepareRequest,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.shuffle_prepare_async(endpoint, req))
    }

    fn dag_stage_scatter(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.dag_stage_scatter_async(endpoint, req))
    }

    fn open_shuffle_push(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        input_idx: u16,
        sender_id: &str,
    ) -> Result<Box<dyn ShufflePushSink>, Error> {
        let (pool, conn, from_pool) = self.runtime.block_on(self.acquire_async(endpoint))?;
        let (cmd_tx, cmd_rx) = mpsc::channel::<ShufflePushCmd>(SHUFFLE_PUSH_CHANNEL_CAPACITY);
        let (result_tx, result_rx) = oneshot::channel::<Result<(), Error>>();
        let endpoint_owned = endpoint.clone();
        let tls_cache = Arc::clone(&self.tls_cache);
        let sender_id = sender_id.to_owned();
        let task = self.runtime.spawn(run_shuffle_push_writer(
            pool,
            conn,
            from_pool,
            endpoint_owned,
            tls_cache,
            exchange_id,
            input_idx,
            sender_id,
            cmd_rx,
            result_tx,
        ));
        Ok(Box::new(NativeShufflePushSink {
            cmd_tx: Some(cmd_tx),
            result_rx: Some(result_rx),
            task: Some(task),
        }))
    }

    fn dag_stage_stream(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageStreamRequest,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self
            .runtime
            .block_on(self.open_dag_stage_async(endpoint, req))?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn shuffle_abort(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        reason: &str,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.shuffle_abort_async(endpoint, exchange_id, reason))
    }

    fn tx_begin(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        self.runtime.block_on(self.tx_begin_async(
            endpoint,
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
        ))
    }

    fn tx_query(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.tx_query_async(endpoint, gtx_id, current_db, sql, settings, None))
    }

    fn tx_query_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        self.runtime
            .block_on(self.tx_query_async(endpoint, gtx_id, current_db, sql, settings, identity))
    }

    fn tx_query_stream(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        self.tx_query_stream_with_identity(endpoint, gtx_id, current_db, sql, settings, None)
    }

    fn tx_query_stream_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteResultStream>, Error> {
        let (pool, conn, columns, types) = self.runtime.block_on(
            self.open_tx_query_stream_async(endpoint, gtx_id, current_db, sql, settings, identity),
        )?;
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        Ok(self.spawn_result_stream(
            pool,
            conn,
            columns,
            types,
            endpoint_timeout(endpoint),
            label,
        ))
    }

    fn tx_begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.tx_begin_insert_with_identity(
            endpoint, gtx_id, current_db, prefix, format, settings, None,
        )
    }

    fn tx_begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let (pool, conn) = self.runtime.block_on(self.begin_tx_insert_async(
            endpoint, gtx_id, current_db, prefix, format, settings, identity,
        ))?;
        Ok(Box::new(NativeInsertStream {
            runtime: self.runtime.clone(),
            pool,
            conn: Some(conn),
            timeout: endpoint_timeout(endpoint),
            label: format!("{} ({})", endpoint.id, endpoint.address),
            broken: false,
        }))
    }

    fn tx_savepoint(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        self.runtime
            .block_on(self.tx_savepoint_async(endpoint, gtx_id, op, name))
    }

    fn tx_prepare(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Result<bool, Error> {
        self.runtime
            .block_on(self.tx_prepare_async(endpoint, gtx_id, timeout_ms))
    }

    fn tx_commit(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        self.runtime
            .block_on(self.tx_commit_async(endpoint, gtx_id))
    }

    fn tx_abort(&self, endpoint: &NodeEndpoint, gtx_id: u128) -> Result<(), Error> {
        self.runtime.block_on(self.tx_abort_async(endpoint, gtx_id))
    }

    fn start_tx_begin_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        read_only: bool,
        current_db: String,
        idle_timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let current_db = Arc::new(current_db);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_begin batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let current_db = Arc::clone(&current_db);
                    async move {
                        transport
                            .tx_begin_async(&ep, gtx_id, read_only, &current_db, idle_timeout_ms)
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("tx_begin task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        self.start_tx_query_many_with_identity(tasks, None)
    }

    fn start_tx_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, u128, String, String, Vec<Setting>)>,
        identity: Option<coordinator::ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        let identity = Arc::new(identity);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_query batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, gtx_id, db, sql, settings)| {
                    let transport = Arc::clone(&self);
                    let identity = Arc::clone(&identity);
                    async move {
                        transport
                            .tx_query_async(
                                &ep,
                                gtx_id,
                                &db,
                                &sql,
                                &settings,
                                identity.as_ref().as_ref(),
                            )
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("tx_query task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_savepoint_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        op: TxSavepointOp,
        name: String,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let name = Arc::new(name);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_savepoint batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let name = Arc::clone(&name);
                    async move { transport.tx_savepoint_async(&ep, gtx_id, op, &name).await }
                },
                |_, msg| Err(Error::internal(format!("tx_savepoint task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Box<dyn PendingBatch<Result<bool, Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_prepare batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_prepare_async(&ep, gtx_id, timeout_ms).await }
                },
                |_, msg| Err(Error::internal(format!("tx_prepare task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_commit_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_commit batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_commit_async(&ep, gtx_id).await }
                },
                |_, msg| Err(Error::internal(format!("tx_commit task failed: {msg}"))),
            ),
        ))
    }

    fn start_tx_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        gtx_id: u128,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("tx_abort batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    async move { transport.tx_abort_async(&ep, gtx_id).await }
                },
                |_, msg| Err(Error::internal(format!("tx_abort task failed: {msg}"))),
            ),
        ))
    }

    fn backup_shard(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        self.runtime
            .block_on(self.backup_shard_async(endpoint, req))
    }

    fn restore_shard(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        self.runtime
            .block_on(self.restore_shard_async(endpoint, req))
    }

    fn kill_backup(&self, endpoint: &NodeEndpoint, backup_id: &str) -> Result<bool, Error> {
        self.runtime
            .block_on(self.kill_backup_async(endpoint, backup_id))
    }

    fn start_backup_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardBackupRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardBackupResult, Error>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        if tasks.is_empty() {
            return Box::new(ChannelShardStream::new(rx));
        }
        let runtime = self.runtime.clone();
        let transport = Arc::clone(&self);
        runtime.spawn(async move {
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut set = JoinSet::new();
            for (idx, (ep, req)) in tasks.into_iter().enumerate() {
                let transport = Arc::clone(&transport);
                set.spawn(async move { (idx, transport.backup_shard_async(&ep, &req).await) });
            }
            while let Some(joined) = set.join_next().await {
                let (idx, res) = match joined {
                    Ok(pair) => pair,
                    Err(join_err) => (
                        usize::MAX,
                        Err(Error::internal(format!(
                            "backup_shard task failed: {join_err}"
                        ))),
                    ),
                };
                if res.is_err()
                    && let Some(cb) = on_first_error.as_ref()
                    && !fired.swap(true, Ordering::AcqRel)
                {
                    let cb = Arc::clone(cb);
                    tokio::task::spawn_blocking(move || cb());
                }
                if tx.send((idx, res)).is_err() {
                    break;
                }
            }
        });
        Box::new(ChannelShardStream::new(rx))
    }

    fn start_restore_shard_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, ShardRestoreRequest)>,
        on_first_error: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Box<dyn PendingShardStream<Result<ShardRestoreResult, Error>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        if tasks.is_empty() {
            return Box::new(ChannelShardStream::new(rx));
        }
        let runtime = self.runtime.clone();
        let transport = Arc::clone(&self);
        runtime.spawn(async move {
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut set = JoinSet::new();
            for (idx, (ep, req)) in tasks.into_iter().enumerate() {
                let transport = Arc::clone(&transport);
                set.spawn(async move { (idx, transport.restore_shard_async(&ep, &req).await) });
            }
            while let Some(joined) = set.join_next().await {
                let (idx, res) = match joined {
                    Ok(pair) => pair,
                    Err(join_err) => (
                        usize::MAX,
                        Err(Error::internal(format!(
                            "restore_shard task failed: {join_err}"
                        ))),
                    ),
                };
                if res.is_err()
                    && let Some(cb) = on_first_error.as_ref()
                    && !fired.swap(true, Ordering::AcqRel)
                {
                    let cb = Arc::clone(cb);
                    tokio::task::spawn_blocking(move || cb());
                }
                if tx.send((idx, res)).is_err() {
                    break;
                }
            }
        });
        Box::new(ChannelShardStream::new(rx))
    }

    fn kill_backup_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        backup_id: String,
    ) -> Vec<Result<bool, Error>> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let backup_id = Arc::new(backup_id);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let backup_id = Arc::clone(&backup_id);
                async move { transport.kill_backup_async(&ep, &backup_id).await }
            },
            |_, msg| Err(Error::internal(format!("kill_backup task failed: {msg}"))),
        ))
    }

    fn begin_insert(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        self.begin_insert_with_identity(endpoint, current_db, prefix, format, settings, None)
    }

    fn begin_insert_with_identity(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        let (pool, conn) = self.runtime.block_on(
            self.begin_insert_async(endpoint, current_db, prefix, format, settings, identity),
        )?;
        Ok(Box::new(NativeInsertStream {
            runtime: self.runtime.clone(),
            pool,
            conn: Some(conn),
            timeout: endpoint_timeout(endpoint),
            label: format!("{} ({})", endpoint.id, endpoint.address),
            broken: false,
        }))
    }

    fn on_node_offline(&self, node_id: &str) {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            pool.clear();
        }
    }

    fn on_database_dropped(&self, node_id: &str, db: &str) {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            pool.clear_database(db);
        }
    }

    fn probe_status_many(
        self: Arc<Self>,
        endpoints: Vec<NodeEndpoint>,
    ) -> Vec<Result<NodeStatusInfo, Error>> {
        if endpoints.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            endpoints,
            move |ep| {
                let transport = Arc::clone(&self);
                async move { transport.probe_status_async(&ep).await }
            },
            |_, msg| Err(Error::internal(format!("status probe task failed: {msg}"))),
        ))
    }

    fn start_query_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        self.start_query_many_with_identity(tasks, None)
    }

    fn start_query_many_with_identity(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)>,
        identity: Option<coordinator::ExecutionIdentity>,
    ) -> Box<dyn PendingBatch<Result<QueryResult, Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        let identity = Arc::new(identity);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("cluster query batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, db, sql, settings)| {
                    let transport = Arc::clone(&self);
                    let identity = Arc::clone(&identity);
                    async move {
                        transport
                            .query_async(&ep, &db, &sql, &settings, identity.as_ref().as_ref())
                            .await
                    }
                },
                |_, msg| Err(Error::internal(format!("cluster query task failed: {msg}"))),
            ),
        ))
    }

    fn start_query_fallback_many(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Box<dyn PendingBatch<ShardFallbackOutcome<QueryResult>>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| ShardFallbackOutcome {
                result: Err(Error::internal("cluster query fallback batch aborted")),
                failed: Vec::new(),
                answered_index: None,
                answered_id: None,
            },
            run_ordered_join_set(
                requests,
                move |req| {
                    let transport = Arc::clone(&self);
                    async move {
                        let mut failed = Vec::new();
                        for (idx, ep) in req.candidates.iter().enumerate() {
                            let label = format!("{} ({})", ep.id, ep.address);
                            let timeout = endpoint_timeout(ep);
                            let opened = if let Some(gtx_id) = req.gtx_id {
                                transport
                                    .open_tx_query_stream_async(
                                        ep,
                                        gtx_id,
                                        &req.current_db,
                                        &req.sql,
                                        &req.settings,
                                        req.identity.as_ref(),
                                    )
                                    .await
                            } else {
                                transport
                                    .open_query_stream_async(
                                        ep,
                                        &req.current_db,
                                        &req.sql,
                                        &req.settings,
                                        req.identity.as_ref(),
                                    )
                                    .await
                            };
                            let res = match opened {
                                Ok((pool, conn, columns, types)) => {
                                    collect_stream_async(
                                        pool, conn, columns, types, timeout, &label,
                                    )
                                    .await
                                }
                                Err(err) => Err(err),
                            };
                            match res {
                                Ok(result) => {
                                    return ShardFallbackOutcome {
                                        result: Ok(Some(result)),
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
                    }
                },
                |_, msg| ShardFallbackOutcome {
                    result: Err(Error::internal(format!(
                        "cluster query fallback task failed: {msg}"
                    ))),
                    failed: Vec::new(),
                    answered_index: None,
                    answered_id: None,
                },
            ),
        ))
    }

    fn start_table_stats_many(
        self: Arc<Self>,
        requests: Vec<(NodeEndpoint, String, String)>,
    ) -> Box<dyn PendingBatch<Result<Option<TableStatsSnapshot>, Error>>> {
        if requests.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = requests.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("table stats batch aborted")),
            run_ordered_join_set(
                requests,
                move |(ep, db, table)| {
                    let transport = Arc::clone(&self);
                    async move { transport.table_stats_async(&ep, &db, &table).await }
                },
                |_, msg| Err(Error::internal(format!("table stats task failed: {msg}"))),
            ),
        ))
    }

    fn start_shuffle_prepare_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: ShufflePrepareRequest,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if targets.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = targets.len();
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("shuffle prepare batch aborted")),
            run_ordered_join_set(
                targets,
                move |ep| {
                    let transport = Arc::clone(&self);
                    let req = Arc::clone(&req);
                    async move { transport.shuffle_prepare_async(&ep, &req).await }
                },
                |_, msg| {
                    Err(Error::internal(format!(
                        "shuffle prepare task failed: {msg}"
                    )))
                },
            ),
        ))
    }

    fn start_dag_stage_scatter_many(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<Result<(), Error>>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| Err(Error::internal("DAG stage scatter batch aborted")),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move { transport.dag_stage_scatter_async(&ep, &req).await }
                },
                |_, msg| {
                    Err(Error::internal(format!(
                        "DAG stage scatter task failed: {msg}"
                    )))
                },
            ),
        ))
    }

    fn start_dag_stage_scatter_many_timed(
        self: Arc<Self>,
        tasks: Vec<(NodeEndpoint, DagStageScatterRequest)>,
    ) -> Box<dyn PendingBatch<(Result<(), Error>, u64)>> {
        if tasks.is_empty() {
            return Box::new(TokioPendingBatch::ready(Vec::new()));
        }
        let count = tasks.len();
        let runtime = self.runtime.clone();
        Box::new(TokioPendingBatch::spawn(
            &runtime,
            count,
            |_| (Err(Error::internal("DAG stage scatter batch aborted")), 0),
            run_ordered_join_set(
                tasks,
                move |(ep, req)| {
                    let transport = Arc::clone(&self);
                    async move {
                        let t0 = Instant::now();
                        let res = transport.dag_stage_scatter_async(&ep, &req).await;
                        let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        (res, ns)
                    }
                },
                |_, msg| {
                    (
                        Err(Error::internal(format!(
                            "DAG stage scatter task failed: {msg}"
                        ))),
                        0,
                    )
                },
            ),
        ))
    }

    fn open_query_fallback_streams(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<ShardFallbackOutcome<Box<dyn RemoteResultStream>>> {
        if requests.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            requests,
            move |req| {
                let transport = Arc::clone(&self);
                async move {
                    let mut failed = Vec::new();
                    for (idx, ep) in req.candidates.iter().enumerate() {
                        let label = format!("{} ({})", ep.id, ep.address);
                        let timeout = endpoint_timeout(ep);
                        let opened = if let Some(gtx_id) = req.gtx_id {
                            transport
                                .open_tx_query_stream_async(
                                    ep,
                                    gtx_id,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        } else {
                            transport
                                .open_query_stream_async(
                                    ep,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        };
                        match opened {
                            Ok((pool, conn, columns, types)) => {
                                let stream = transport.spawn_result_stream(
                                    pool, conn, columns, types, timeout, label,
                                );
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
                }
            },
            |_, msg| ShardFallbackOutcome {
                result: Err(Error::internal(format!(
                    "open query stream task failed: {msg}"
                ))),
                failed: Vec::new(),
                answered_index: None,
                answered_id: None,
            },
        ))
    }

    fn open_query_fallback_streams_timed(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
    ) -> Vec<(ShardFallbackOutcome<Box<dyn RemoteResultStream>>, u64)> {
        if requests.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        runtime.block_on(run_ordered_join_set(
            requests,
            move |req| {
                let transport = Arc::clone(&self);
                async move {
                    let t0 = Instant::now();
                    let mut failed = Vec::new();
                    for (idx, ep) in req.candidates.iter().enumerate() {
                        let label = format!("{} ({})", ep.id, ep.address);
                        let timeout = endpoint_timeout(ep);
                        let opened = if let Some(gtx_id) = req.gtx_id {
                            transport
                                .open_tx_query_stream_async(
                                    ep,
                                    gtx_id,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        } else {
                            transport
                                .open_query_stream_async(
                                    ep,
                                    &req.current_db,
                                    &req.sql,
                                    &req.settings,
                                    req.identity.as_ref(),
                                )
                                .await
                        };
                        match opened {
                            Ok((pool, conn, columns, types)) => {
                                let wire_bytes = Some(Arc::new(AtomicU64::new(0)));
                                let stream = transport.spawn_result_stream_inner(
                                    pool, conn, columns, types, timeout, label, wire_bytes,
                                );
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
                                    let ns =
                                        t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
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
                }
            },
            |_, msg| {
                (
                    ShardFallbackOutcome {
                        result: Err(Error::internal(format!(
                            "open query stream task failed: {msg}"
                        ))),
                        failed: Vec::new(),
                        answered_index: None,
                        answered_id: None,
                    },
                    0,
                )
            },
        ))
    }

    fn open_dag_stage_streams(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<Result<Box<dyn RemoteResultStream>, Error>> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let req = Arc::clone(&req);
                async move {
                    let label = format!("{} ({})", ep.id, ep.address);
                    let timeout = endpoint_timeout(&ep);
                    let (pool, conn, columns, types) =
                        transport.open_dag_stage_async(&ep, &req).await?;
                    Ok(transport.spawn_result_stream(pool, conn, columns, types, timeout, label))
                }
            },
            |_, msg| {
                Err(Error::internal(format!(
                    "DAG stage stream task failed: {msg}"
                )))
            },
        ))
    }

    fn open_dag_stage_streams_timed(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        req: DagStageStreamRequest,
    ) -> Vec<TimedRemoteStream> {
        if targets.is_empty() {
            return Vec::new();
        }
        let runtime = self.runtime.clone();
        let req = Arc::new(req);
        runtime.block_on(run_ordered_join_set(
            targets,
            move |ep| {
                let transport = Arc::clone(&self);
                let req = Arc::clone(&req);
                async move {
                    let t0 = Instant::now();
                    let label = format!("{} ({})", ep.id, ep.address);
                    let timeout = endpoint_timeout(&ep);
                    let res = match transport.open_dag_stage_async(&ep, &req).await {
                        Ok((pool, conn, columns, types)) => {
                            let wire_bytes = Some(Arc::new(AtomicU64::new(0)));
                            Ok(transport.spawn_result_stream_inner(
                                pool, conn, columns, types, timeout, label, wire_bytes,
                            ))
                        }
                        Err(err) => Err(err),
                    };
                    let ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    (res, ns)
                }
            },
            |_, msg| {
                (
                    Err(Error::internal(format!(
                        "DAG stage stream task failed: {msg}"
                    ))),
                    0,
                )
            },
        ))
    }

    fn shuffle_abort_many(
        self: Arc<Self>,
        targets: Vec<NodeEndpoint>,
        exchange_id: u128,
        reason: String,
    ) {
        if targets.is_empty() {
            return;
        }
        // Fire-and-forget on the async I/O runtime so Drop paths (e.g. LIMIT early exit) never
        // block synchronously waiting on unresponsive peers.
        let reason = Arc::new(reason);
        for ep in targets {
            let transport = Arc::clone(&self);
            let reason = Arc::clone(&reason);
            self.runtime.spawn(async move {
                let _ = transport
                    .shuffle_abort_async(&ep, exchange_id, &reason)
                    .await;
            });
        }
    }

    fn open_merged_stream(
        self: Arc<Self>,
        requests: Vec<ShardFallbackRequest>,
        on_node_error: OnNodeError,
        on_event: Arc<dyn Fn(StreamShardEvent) + Send + Sync>,
    ) -> Box<dyn MultiShardStream> {
        let (tx, rx) = mpsc::channel::<MergedStreamItem>(MERGED_STREAM_CHANNEL_CAPACITY);
        let mut tasks = Vec::with_capacity(requests.len());
        for req in requests {
            let tx = tx.clone();
            let transport = Arc::clone(&self);
            let on_event = Arc::clone(&on_event);
            tasks.push(self.runtime.spawn(async move {
                let mut opened: Option<(
                    NodeEndpoint,
                    Arc<NodePool>,
                    NativeNodeConn,
                    Vec<DataType>,
                )> = None;
                let mut last_err: Option<Error> = None;
                for (idx, ep) in req.candidates.iter().enumerate() {
                    let opened_res = if let Some(gtx_id) = req.gtx_id {
                        transport
                            .open_tx_query_stream_async(
                                ep,
                                gtx_id,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                            .await
                    } else {
                        transport
                            .open_query_stream_async(
                                ep,
                                &req.current_db,
                                &req.sql,
                                &req.settings,
                                req.identity.as_ref(),
                            )
                            .await
                    };
                    match opened_res {
                        Ok((pool, conn, _columns, types)) => {
                            if idx > 0 {
                                on_event(StreamShardEvent::UsedReplica {
                                    shard_id: req.shard_id.clone(),
                                    primary_id: req.primary_id.clone(),
                                    replica_id: ep.id.clone(),
                                });
                            }
                            opened = Some((ep.clone(), pool, conn, types));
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
                                let _ = tx.send(MergedStreamItem::Error(err)).await;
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
                let Some((ep, pool, mut conn, types)) = opened else {
                    if on_node_error == OnNodeError::Fail {
                        let err = last_err.unwrap_or_else(|| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("all members of shard '{}' are unavailable", req.shard_id),
                            )
                        });
                        let _ = tx.send(MergedStreamItem::Error(err)).await;
                    }
                    return;
                };
                let label = format!("{} ({})", ep.id, ep.address);
                let timeout = endpoint_timeout(&ep);
                let schema = Arc::new(BlockSchema::new(types.clone()));
                loop {
                    match read_next_stream_block(&mut conn, &schema, &types, timeout, &label).await
                    {
                        Ok(Some((block, _))) if block.rows() == 0 => continue,
                        Ok(Some((block, _))) => {
                            if tx.send(MergedStreamItem::Block(block)).await.is_err() {
                                break;
                            }
                        }
                        Ok(None) => {
                            pool.checkin(conn);
                            break;
                        }
                        Err((err, reusable)) => {
                            if reusable {
                                pool.checkin(conn);
                            }
                            let transport_err = !reusable && is_transport_error(&err);
                            if transport_err {
                                transport.on_node_offline(&ep.id);
                            }
                            on_event(StreamShardEvent::MidStreamFailed {
                                shard_id: req.shard_id.clone(),
                                member_id: ep.id,
                                error: err.clone(),
                            });
                            if !transport_err || on_node_error == OnNodeError::Fail {
                                let _ = tx.send(MergedStreamItem::Error(err)).await;
                            }
                            break;
                        }
                    }
                }
            }));
        }
        drop(tx);
        Box::new(AsyncMultiShardStream { rx, tasks })
    }
}
