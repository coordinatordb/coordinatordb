/*!
 * Async multi-shard merged result streams, single-shard block cursors, peer-to-peer
 * shuffle push sinks, and streaming remote `INSERT` writers.
 */

use super::conn::{NativeNodeConn, decode_status_error, endpoint_timeout};
use super::pool::NodePool;
use crate::protocol::{
    STATUS_ERROR, STATUS_STREAM_BATCH, STATUS_STREAM_BLOCK, STATUS_STREAM_END, decode_error,
    decode_stream_batch, decode_stream_block,
};
use crate::tls::TlsClientCache;
use coordinator::{DataType, Error, ErrorCode, QueryResult};
use coordinator_cluster::{
    MergedStreamItem, MultiShardStream, NodeEndpoint, RemoteInsertStream, RemoteResultStream,
    ShufflePushSink,
};
use coordinator_columns::{Block, BlockSchema};
use coordinator_memory::MemoryTracker;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/** Multi-shard merged stream backed by async Tokio tasks pumping one bounded channel. */
pub(super) struct AsyncMultiShardStream {
    pub(super) rx: mpsc::Receiver<MergedStreamItem>,
    pub(super) tasks: Vec<JoinHandle<()>>,
}

impl Drop for AsyncMultiShardStream {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl MultiShardStream for AsyncMultiShardStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.rx.blocking_recv()
    }
}

/** Active streaming query cursor pulling decoded columnar [`Block`]s from an async reader task. */
pub(super) struct NativeResultStream {
    pub(super) rx: mpsc::Receiver<Result<Block, Error>>,
    pub(super) task: Option<JoinHandle<()>>,
    pub(super) columns: Vec<String>,
    pub(super) types: Vec<DataType>,
    pub(super) schema: Arc<BlockSchema>,
    pub(super) wire_bytes: Option<Arc<AtomicU64>>,
    pub(super) done: bool,
}

impl Drop for NativeResultStream {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl RemoteResultStream for NativeResultStream {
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
        if self.done {
            return Ok(None);
        }
        match self.rx.blocking_recv() {
            Some(Ok(block)) => Ok(Some(block)),
            Some(Err(err)) => {
                self.done = true;
                self.task = None;
                Err(err)
            }
            None => {
                self.done = true;
                self.task = None;
                Ok(None)
            }
        }
    }

    fn wire_bytes_read(&self) -> Option<u64> {
        self.wire_bytes
            .as_ref()
            .map(|bytes| bytes.load(Ordering::Relaxed))
    }
}

/** Command sent from a worker thread to the async shuffle push writer task. */
pub(super) enum ShufflePushCmd {
    Block(Vec<u8>),
    Finish,
}

/** Persistent async p2p sink pushing compressed columnar wire blocks to one remote shuffle target. */
pub(super) struct NativeShufflePushSink {
    pub(super) cmd_tx: Option<mpsc::Sender<ShufflePushCmd>>,
    pub(super) result_rx: Option<oneshot::Receiver<Result<(), Error>>>,
    pub(super) task: Option<JoinHandle<()>>,
}

impl Drop for NativeShufflePushSink {
    fn drop(&mut self) {
        self.cmd_tx = None;
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl ShufflePushSink for NativeShufflePushSink {
    fn push_block(&mut self, wire_bytes: &[u8]) -> Result<(), Error> {
        let Some(cmd_tx) = self.cmd_tx.as_ref() else {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            ));
        };
        if cmd_tx
            .blocking_send(ShufflePushCmd::Block(wire_bytes.to_vec()))
            .is_err()
        {
            self.cmd_tx = None;
            self.task = None;
            if let Some(rx) = self.result_rx.take()
                && let Ok(Err(err)) = rx.blocking_recv()
            {
                return Err(err);
            }
            return Err(Error::new(
                ErrorCode::IoError,
                "shuffle push writer terminated unexpectedly",
            ));
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let Some(cmd_tx) = self.cmd_tx.take() else {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            ));
        };
        let _ = cmd_tx.blocking_send(ShufflePushCmd::Finish);
        drop(cmd_tx);
        let result = match self.result_rx.take() {
            Some(rx) => match rx.blocking_recv() {
                Ok(res) => res,
                Err(_) => Err(Error::new(
                    ErrorCode::IoError,
                    "shuffle push writer terminated unexpectedly",
                )),
            },
            None => Err(Error::new(
                ErrorCode::ProtocolError,
                "shuffle push stream already closed",
            )),
        };
        self.task = None;
        result
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_shuffle_push_writer(
    pool: Arc<NodePool>,
    mut conn: NativeNodeConn,
    from_pool: bool,
    endpoint: NodeEndpoint,
    tls_cache: Arc<TlsClientCache>,
    exchange_id: u128,
    input_idx: u16,
    sender_id: String,
    mut cmd_rx: mpsc::Receiver<ShufflePushCmd>,
    result_tx: oneshot::Sender<Result<(), Error>>,
) {
    let label = format!("{} ({})", endpoint.id, endpoint.address);
    let timeout = endpoint_timeout(&endpoint);
    let mut used_once = false;
    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            ShufflePushCmd::Block(wire_bytes) => {
                match conn
                    .shuffle_push_async(exchange_id, input_idx, &wire_bytes, timeout, &label)
                    .await
                {
                    Ok(()) => {
                        used_once = true;
                    }
                    Err(_) if from_pool && !used_once && conn.last_write_failed => {
                        // Retry once only if a stale pooled socket failed during write before the
                        // peer could accept and buffer the block (prevents duplicate shuffle rows).
                        let mut fresh =
                            match NativeNodeConn::connect_async(&endpoint, &tls_cache).await {
                                Ok(fresh) => fresh,
                                Err(connect_err) => {
                                    let _ = result_tx.send(Err(connect_err));
                                    return;
                                }
                            };
                        if let Err(retry_err) = fresh
                            .shuffle_push_async(
                                exchange_id,
                                input_idx,
                                &wire_bytes,
                                timeout,
                                &label,
                            )
                            .await
                        {
                            if !fresh.last_transport_broken {
                                pool.checkin(fresh);
                            }
                            let _ = result_tx.send(Err(retry_err));
                            return;
                        }
                        conn = fresh;
                        used_once = true;
                    }
                    Err(err) => {
                        if !conn.last_transport_broken {
                            pool.checkin(conn);
                        }
                        let _ = result_tx.send(Err(err));
                        return;
                    }
                }
            }
            ShufflePushCmd::Finish => {
                let res = match conn
                    .shuffle_eof_async(exchange_id, input_idx, &sender_id, timeout, &label)
                    .await
                {
                    Ok(()) => {
                        pool.checkin(conn);
                        Ok(())
                    }
                    Err(_) if from_pool && !used_once && conn.last_stale_retryable => {
                        match NativeNodeConn::connect_async(&endpoint, &tls_cache).await {
                            Ok(mut fresh) => {
                                match fresh
                                    .shuffle_eof_async(
                                        exchange_id,
                                        input_idx,
                                        &sender_id,
                                        timeout,
                                        &label,
                                    )
                                    .await
                                {
                                    Ok(()) => {
                                        pool.checkin(fresh);
                                        Ok(())
                                    }
                                    Err(retry_err) => {
                                        if !fresh.last_transport_broken {
                                            pool.checkin(fresh);
                                        }
                                        Err(retry_err)
                                    }
                                }
                            }
                            Err(connect_err) => Err(connect_err),
                        }
                    }
                    Err(err) => {
                        if !conn.last_transport_broken {
                            pool.checkin(conn);
                        }
                        Err(err)
                    }
                };
                let _ = result_tx.send(res);
                return;
            }
        }
    }
}

/** Active streaming `INSERT` handle driving one async [`NativeNodeConn`] from a worker thread. */
pub(super) struct NativeInsertStream {
    pub(super) runtime: tokio::runtime::Handle,
    pub(super) pool: Arc<NodePool>,
    pub(super) conn: Option<NativeNodeConn>,
    pub(super) timeout: Duration,
    pub(super) label: String,
    /** Set if any `send_chunk` call failed, preventing returning a desynchronized socket to the pool. */
    pub(super) broken: bool,
}

impl RemoteInsertStream for NativeInsertStream {
    fn send_chunk(&mut self, data: &[u8]) -> Result<(), Error> {
        let conn = self.conn.as_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        let res =
            self.runtime
                .block_on(conn.send_insert_data_async(data, self.timeout, &self.label));
        if res.is_err() {
            self.broken = true;
        }
        res
    }

    fn finish(mut self: Box<Self>) -> Result<(), Error> {
        let mut conn = self.conn.take().ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                "remote insert stream already closed",
            )
        })?;
        if self.broken || conn.last_transport_broken {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "node {} insert stream cannot finish after prior write error",
                    self.label
                ),
            ));
        }
        match self
            .runtime
            .block_on(conn.finish_insert_async(self.timeout, &self.label))
        {
            Ok(()) => {
                self.pool.checkin(conn);
                Ok(())
            }
            Err(err) => {
                if !conn.last_transport_broken {
                    self.pool.checkin(conn);
                }
                Err(err)
            }
        }
    }
}

/** Drain every streaming block from an open remote stream into a materialized [`QueryResult`]. */
pub(super) async fn collect_stream_async(
    pool: Arc<NodePool>,
    mut conn: NativeNodeConn,
    columns: Vec<String>,
    types: Vec<DataType>,
    timeout: Duration,
    label: &str,
) -> Result<QueryResult, Error> {
    let schema = Arc::new(BlockSchema::new(types.clone()));
    let mut rows = Vec::new();
    loop {
        match read_next_stream_block(&mut conn, &schema, &types, timeout, label).await {
            Ok(Some((block, _))) => {
                if block.rows() > 0 {
                    rows.extend(block.to_rows()?);
                }
            }
            Ok(None) => {
                pool.checkin(conn);
                return Ok(QueryResult {
                    columns,
                    types,
                    rows,
                });
            }
            Err((err, reusable)) => {
                if reusable {
                    pool.checkin(conn);
                }
                return Err(err);
            }
        }
    }
}

/**
 * Read and decode the next streaming result frame from `conn`.
 *
 * Returns `Ok(Some(block))` for a data block, `Ok(None)` on `STATUS_STREAM_END`, or
 * `Err((error, reusable))` where `reusable` is `true` only when a clean `STATUS_ERROR` frame
 * left the wire stream synchronized and safe to return to the pool.
 */
pub(super) async fn read_next_stream_block(
    conn: &mut NativeNodeConn,
    schema: &Arc<BlockSchema>,
    types: &[DataType],
    timeout: Duration,
    label: &str,
) -> Result<Option<(Block, u64)>, (Error, bool)> {
    let frame = conn
        .read_frame_timed(
            conn.max_message_size,
            timeout,
            label,
            "read stream query block",
            "closed the connection mid-stream",
        )
        .await
        .map_err(|err| (err, false))?;
    let frame_bytes = frame.len() as u64;
    let Some((&status, body)) = frame.split_first() else {
        return Err((
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty stream frame"),
            ),
            false,
        ));
    };
    match status {
        STATUS_STREAM_BLOCK => {
            let block =
                decode_stream_block(schema, body, &MemoryTracker::unlimited()).map_err(|err| {
                    (
                        Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "node {label} sent an invalid columnar stream block: {}",
                                err.message()
                            ),
                        ),
                        false,
                    )
                })?;
            Ok(Some((block, frame_bytes)))
        }
        STATUS_STREAM_BATCH => {
            let rows = decode_stream_batch(body, types).ok_or_else(|| {
                (
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent an invalid stream batch"),
                    ),
                    false,
                )
            })?;
            let block = Block::from_rows(Arc::clone(schema), rows).map_err(|err| (err, false))?;
            Ok(Some((block, frame_bytes)))
        }
        STATUS_STREAM_END => Ok(None),
        STATUS_ERROR => {
            let reusable = decode_error(body).is_some();
            Err((decode_status_error(body, label), reusable))
        }
        other => Err((
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent unexpected stream status {other}"),
            ),
            false,
        )),
    }
}
