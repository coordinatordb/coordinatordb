/*!
 * Pooled asynchronous RPC methods and stream spawning for [`NativeNodeTransport`].
 */

use super::RESULT_STREAM_CHANNEL_CAPACITY;
use super::conn::NativeNodeConn;
use super::pool::NodePool;
use super::streams::{NativeResultStream, read_next_stream_block};
use crate::tls::TlsClientCache;
use coordinator::{DataType, Error, QueryResult, TableStatsSnapshot};
use coordinator_cluster::{
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, FetchByLocatorResponse,
    NodeEndpoint, NodeStatusInfo, RemoteResultStream, SearchScatterRequest, SearchScatterResponse,
    SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest, ShardBackupResult,
    ShardRestoreRequest, ShardRestoreResult, ShufflePrepareRequest, TxSavepointOp,
};
use coordinator_columns::{Block, BlockSchema};
use coordinator_sql::Setting;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;
use tokio::sync::mpsc;

/**
 * Pooled asynchronous native TCP/TLS transport for [`coordinator_cluster::NodeCoordinator`].
 *
 * Keeps up to [`MAX_POOL_PER_NODE`] idle `HELLO_FLAG_LOCAL_ONLY` async sessions per remote
 * endpoint ID, caches TLS client configurations in [`TlsClientCache`], and executes all
 * multi-shard fan-outs (`*_many` and `open_merged_stream`) concurrently on the shared Tokio
 * I/O runtime with zero per-shard OS threads.
 */
pub(crate) struct NativeNodeTransport {
    pub(super) runtime: tokio::runtime::Handle,
    pub(super) tls_cache: Arc<TlsClientCache>,
    pub(super) pools: RwLock<HashMap<String, Arc<NodePool>>>,
}

impl NativeNodeTransport {
    /** Create an async node transport bound to the shared server Tokio runtime handle. */
    pub(crate) fn new(runtime: tokio::runtime::Handle) -> Self {
        Self {
            runtime,
            tls_cache: Arc::new(TlsClientCache::default()),
            pools: RwLock::new(HashMap::new()),
        }
    }

    /** Flush cached client TLS configs so new inter-node handshakes reload rotated CA bundles. */
    pub(crate) fn clear_tls_cache(&self) {
        self.tls_cache.clear();
    }

    fn pool(&self, node_id: &str) -> Arc<NodePool> {
        if let Some(pool) = self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(node_id)
            .cloned()
        {
            return pool;
        }
        let mut guard = self.pools.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            guard
                .entry(node_id.to_owned())
                .or_insert_with(|| Arc::new(NodePool::new())),
        )
    }

    pub(super) async fn acquire_async(
        &self,
        endpoint: &NodeEndpoint,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, bool), Error> {
        let pool = self.pool(&endpoint.id);
        if let Some(conn) = pool.checkout() {
            return Ok((pool, conn, true));
        }
        let conn = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
        Ok((pool, conn, false))
    }

    pub(super) async fn probe_status_async(
        &self,
        endpoint: &NodeEndpoint,
    ) -> Result<NodeStatusInfo, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let res = conn.probe_status_async(endpoint).await;
        match res {
            Ok(info) => {
                pool.checkin(conn);
                Ok(info)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let info = fresh.probe_status_async(endpoint).await?;
                pool.checkin(fresh);
                Ok(info)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn query_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let mut db_switch_failed = false;
        let res = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => conn.query_async(sql, settings, identity, endpoint).await,
            Err(err) => {
                db_switch_failed = true;
                Err(err)
            }
        };
        match res {
            Ok(result) => {
                pool.checkin(conn);
                Ok(result)
            }
            // Only retry a potentially mutating query if the stale socket failed before the
            // statement payload was sent (or during the idempotent `USE` prelude).
            Err(_)
                if from_pool
                    && (conn.last_write_failed
                        || (db_switch_failed && conn.last_stale_retryable)) =>
            {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                let result = fresh.query_async(sql, settings, identity, endpoint).await?;
                pool.checkin(fresh);
                Ok(result)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn open_query_stream_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let opened = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => {
                conn.begin_query_stream_async(sql, settings, identity, endpoint)
                    .await
            }
            Err(err) => Err(err),
        };
        match opened {
            Ok((columns, types)) => Ok((pool, conn, columns, types)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                let (columns, types) = fresh
                    .begin_query_stream_async(sql, settings, identity, endpoint)
                    .await?;
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn table_stats_async(
        &self,
        endpoint: &NodeEndpoint,
        db: &str,
        table: &str,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.table_stats_async(db, table, endpoint).await {
            Ok(stats) => {
                pool.checkin(conn);
                Ok(stats)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let stats = fresh.table_stats_async(db, table, endpoint).await?;
                pool.checkin(fresh);
                Ok(stats)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn shuffle_prepare_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShufflePrepareRequest,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.shuffle_prepare_async(req, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.shuffle_prepare_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn dag_stage_scatter_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageScatterRequest,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        // Do NOT send `USE <db>` before `REQUEST_DAG_STAGE_SCATTER`: the worker must first
        // execute `wait_for_catalog_version(req.catalog_version)` before switching databases.
        let res = conn.dag_stage_scatter_async(req, endpoint).await;
        match res {
            Ok(()) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(())
            }
            // Never retry scatter after the peer may have started pushing blocks (would duplicate rows).
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.dag_stage_scatter_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn open_dag_stage_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &DagStageStreamRequest,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        // Worker switches to `req.current_db` after `wait_for_catalog_version(req.catalog_version)`.
        let opened = conn.begin_dag_stage_async(req, endpoint).await;
        match opened {
            Ok((columns, types)) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                Ok((pool, conn, columns, types))
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let (columns, types) = fresh.begin_dag_stage_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn shuffle_abort_async(
        &self,
        endpoint: &NodeEndpoint,
        exchange_id: u128,
        reason: &str,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .shuffle_abort_async(exchange_id, reason, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .shuffle_abort_async(exchange_id, reason, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_begin_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .tx_begin_async(gtx_id, read_only, current_db, idle_timeout_ms, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .tx_begin_async(gtx_id, read_only, current_db, idle_timeout_ms, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_query_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<QueryResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .tx_query_async(gtx_id, current_db, sql, settings, identity, endpoint)
            .await
        {
            Ok(res) => {
                pool.checkin(conn);
                Ok(res)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let res = fresh
                    .tx_query_async(gtx_id, current_db, sql, settings, identity, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(res)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn open_tx_query_stream_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn, Vec<String>, Vec<DataType>), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .begin_tx_query_stream_async(gtx_id, current_db, sql, settings, identity, endpoint)
            .await
        {
            Ok((columns, types)) => Ok((pool, conn, columns, types)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let (columns, types) = fresh
                    .begin_tx_query_stream_async(
                        gtx_id, current_db, sql, settings, identity, endpoint,
                    )
                    .await?;
                Ok((pool, fresh, columns, types))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn begin_tx_insert_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .begin_tx_insert_async(
                gtx_id, current_db, prefix, format, settings, identity, endpoint,
            )
            .await
        {
            Ok(()) => Ok((pool, conn)),
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .begin_tx_insert_async(
                        gtx_id, current_db, prefix, format, settings, identity, endpoint,
                    )
                    .await?;
                Ok((pool, fresh))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_savepoint_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_savepoint_async(gtx_id, op, name, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_savepoint_async(gtx_id, op, name, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_prepare_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
        timeout_ms: u64,
    ) -> Result<bool, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_prepare_async(gtx_id, timeout_ms, endpoint).await {
            Ok(dirty) => {
                pool.checkin(conn);
                Ok(dirty)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let dirty = fresh.tx_prepare_async(gtx_id, timeout_ms, endpoint).await?;
                pool.checkin(fresh);
                Ok(dirty)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_commit_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_commit_async(gtx_id, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_commit_async(gtx_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn tx_abort_async(
        &self,
        endpoint: &NodeEndpoint,
        gtx_id: u128,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.tx_abort_async(gtx_id, endpoint).await {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.tx_abort_async(gtx_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn backup_shard_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardBackupRequest,
    ) -> Result<ShardBackupResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.backup_shard_async(req, endpoint).await {
            Ok(report) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(report)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let report = fresh.backup_shard_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(report)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn restore_shard_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &ShardRestoreRequest,
    ) -> Result<ShardRestoreResult, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.restore_shard_async(req, endpoint).await {
            Ok(report) => {
                if !req.current_db.is_empty() {
                    conn.current_db = req.current_db.clone();
                }
                pool.checkin(conn);
                Ok(report)
            }
            Err(_) if from_pool && conn.last_write_failed => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let report = fresh.restore_shard_async(req, endpoint).await?;
                if !req.current_db.is_empty() {
                    fresh.current_db = req.current_db.clone();
                }
                pool.checkin(fresh);
                Ok(report)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    conn.current_db.clear();
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn kill_backup_async(
        &self,
        endpoint: &NodeEndpoint,
        backup_id: &str,
    ) -> Result<bool, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.kill_backup_async(backup_id, endpoint).await {
            Ok(cancelled) => {
                pool.checkin(conn);
                Ok(cancelled)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let cancelled = fresh.kill_backup_async(backup_id, endpoint).await?;
                pool.checkin(fresh);
                Ok(cancelled)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn search_term_stats_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchTermStatsRequest,
    ) -> Result<SearchTermStatsResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.search_term_stats_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.search_term_stats_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn search_scatter_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &SearchScatterRequest,
    ) -> Result<SearchScatterResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.search_scatter_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.search_scatter_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn fetch_by_locator_async(
        &self,
        endpoint: &NodeEndpoint,
        req: &FetchByLocatorRequest,
    ) -> Result<FetchByLocatorResponse, Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn.fetch_by_locator_async(req, endpoint).await {
            Ok(resp) => {
                pool.checkin(conn);
                Ok(resp)
            }
            // Only retry a releasing Phase-2 fetch on a fresh socket if the stale socket
            // failed before transmitting the request frame; never retry after the peer
            // may have already consumed and removed the snapshot lease.
            Err(_)
                if from_pool
                    && (conn.last_write_failed
                        || (!req.release_snapshot && conn.last_stale_retryable)) =>
            {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                let resp = fresh.fetch_by_locator_async(req, endpoint).await?;
                pool.checkin(fresh);
                Ok(resp)
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn release_search_snapshot_async(
        &self,
        endpoint: &NodeEndpoint,
        snapshot_token: u64,
    ) -> Result<(), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        match conn
            .release_search_snapshot_async(snapshot_token, endpoint)
            .await
        {
            Ok(()) => {
                pool.checkin(conn);
                Ok(())
            }
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh
                    .release_search_snapshot_async(snapshot_token, endpoint)
                    .await?;
                pool.checkin(fresh);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) async fn begin_insert_async(
        &self,
        endpoint: &NodeEndpoint,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
    ) -> Result<(Arc<NodePool>, NativeNodeConn), Error> {
        let (pool, mut conn, from_pool) = self.acquire_async(endpoint).await?;
        let started = match conn.ensure_database_async(current_db, endpoint).await {
            Ok(()) => {
                conn.begin_insert_async(prefix, format, settings, identity, endpoint)
                    .await
            }
            Err(err) => Err(err),
        };
        match started {
            Ok(()) => Ok((pool, conn)),
            Err(_) if from_pool && conn.last_stale_retryable => {
                let mut fresh = NativeNodeConn::connect_async(endpoint, &self.tls_cache).await?;
                fresh.ensure_database_async(current_db, endpoint).await?;
                fresh
                    .begin_insert_async(prefix, format, settings, identity, endpoint)
                    .await?;
                Ok((pool, fresh))
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    pool.checkin(conn);
                }
                Err(err)
            }
        }
    }

    pub(super) fn spawn_result_stream(
        &self,
        pool: Arc<NodePool>,
        conn: NativeNodeConn,
        columns: Vec<String>,
        types: Vec<DataType>,
        timeout: Duration,
        label: String,
    ) -> Box<dyn RemoteResultStream> {
        self.spawn_result_stream_inner(pool, conn, columns, types, timeout, label, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_result_stream_inner(
        &self,
        pool: Arc<NodePool>,
        mut conn: NativeNodeConn,
        columns: Vec<String>,
        types: Vec<DataType>,
        timeout: Duration,
        label: String,
        wire_bytes: Option<Arc<AtomicU64>>,
    ) -> Box<dyn RemoteResultStream> {
        let schema = Arc::new(BlockSchema::new(types.clone()));
        let reader_schema = Arc::clone(&schema);
        let reader_types = types.clone();
        let reader_wire_bytes = wire_bytes.clone();
        let (tx, rx) = mpsc::channel::<Result<Block, Error>>(RESULT_STREAM_CHANNEL_CAPACITY);
        let task = self.runtime.spawn(async move {
            loop {
                match read_next_stream_block(
                    &mut conn,
                    &reader_schema,
                    &reader_types,
                    timeout,
                    &label,
                )
                .await
                {
                    Ok(Some((block, frame_bytes))) => {
                        if let Some(ref counter) = reader_wire_bytes {
                            counter.fetch_add(frame_bytes, Ordering::Relaxed);
                        }
                        if tx.send(Ok(block)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        pool.checkin(conn);
                        return;
                    }
                    Err((err, reusable)) => {
                        if reusable {
                            pool.checkin(conn);
                        }
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                }
            }
        });
        Box::new(NativeResultStream {
            rx,
            task: Some(task),
            columns,
            types,
            schema,
            wire_bytes,
            done: false,
        })
    }
}
