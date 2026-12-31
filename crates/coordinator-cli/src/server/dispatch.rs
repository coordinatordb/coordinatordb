/*!
 * Async native protocol request router bridging fast-path RPCs, streaming channels, and the SQL worker pool.
 */

use super::admission::Admission;
use super::connection::ClientSession;
use super::insert::{drain_insert_async, run_insert};
use super::query::run_query_stream;
use super::shard_rpc::{
    run_fetch_by_locator, run_search_scatter, run_shuffle_stage, run_tx_insert, run_tx_query_stream,
};
use super::worker::execute_worker_request;
use super::{STREAM_IN_FRAMES, STREAM_OUT_FRAMES, refuse};
use crate::log::QueryId;
use crate::protocol::{
    NodeStatusPayload, Request, decode_request, kill_backup_response, node_status_response,
    ok_empty_response, read_frame_with_limit_async, write_frame_with_limit_async,
};
use crate::runtime::QueryWorkerPool;
use crate::tls::AsyncServerStream;
use crate::{CliResult, VERSION};
use coordinator::{Error, ErrorCode, QueryCancellation};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc as async_mpsc, oneshot};

/** Transition returned by [`dispatch_native_request`] to the connection state machine. */
pub(super) enum DispatchOutcome {
    /** Return to `NativeConnState::Idle` and await the next request frame. */
    Continue(Box<ClientSession>),
    /** Transition to `NativeConnState::Closing` to clean up `client` and exit. */
    Close {
        client: Option<Box<ClientSession>>,
        result: CliResult<()>,
    },
}

/**
 * Dispatch one decoded native protocol frame from `Idle`:
 * - lightweight control RPCs (`NodeStatus`, `ShufflePrepare/Push/Eof/Abort`) bypass the
 *   SQL [`QueryWorkerPool`];
 * - streaming reads (`QueryStream`, `DagStageStream`) pump encoded frames through a bounded
 *   async channel with backpressure and reactive disconnect cancellation;
 * - streaming `INSERT` feeds incoming data frames through a bounded async channel;
 * - standard SQL / completion / history / replication requests execute on the shared
 *   [`QueryWorkerPool`] while `tokio::select!` monitors the TCP socket for disconnect.
 */
pub(super) async fn dispatch_native_request(
    stream: &mut AsyncServerStream,
    peer: &str,
    mut client: Box<ClientSession>,
    request: Vec<u8>,
    workers: &Arc<QueryWorkerPool>,
    max_message_size: usize,
    admission: &Admission,
) -> DispatchOutcome {
    // Peek lightweight control and streaming request kinds before touching the worker pool.
    enum RouteKind {
        FastResponse(Vec<u8>),
        FastShufflePush {
            exchange_id: u128,
            input_idx: u16,
            wire_bytes: Vec<u8>,
        },
        StreamQuery {
            sql: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        StreamTxQuery {
            gtx_id: u128,
            current_db: String,
            sql: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        StreamDagStage(Box<coordinator_cluster::DagStageStreamRequest>),
        StreamSearchScatter(Box<coordinator_cluster::SearchScatterRequest>),
        StreamFetchByLocator(Box<coordinator_cluster::FetchByLocatorRequest>),
        StreamInsert {
            prefix: String,
            format: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
            shard_rpc: bool,
        },
        StreamTxInsert {
            gtx_id: u128,
            current_db: String,
            prefix: String,
            format: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        WorkerRequest,
    }

    let route = match decode_request(&request) {
        Ok(Request::NodeStatus) => {
            let payload = match client.context.disk_space() {
                Ok(space) => {
                    let (free_bytes, total_bytes) =
                        space.map_or((0, 0), |space| (space.free, space.total));
                    let (readonly, mut extra) = if let Some(repl) = &client.replication {
                        let (ro, epoch, applied_lsn, lag_ms, state) = repl.local_status_metrics();
                        (
                            ro,
                            vec![
                                ("shard_epoch".to_owned(), epoch.to_string()),
                                ("applied_lsn".to_owned(), applied_lsn.to_string()),
                                ("lag_ms".to_owned(), lag_ms.to_string()),
                                ("replication_state".to_owned(), state),
                            ],
                        )
                    } else {
                        (client.context.is_readonly(), Vec::new())
                    };
                    extra.push((
                        "protocol_version".to_owned(),
                        crate::protocol::PROTOCOL_VERSION.to_string(),
                    ));
                    extra.push((
                        "min_protocol_version".to_owned(),
                        crate::protocol::MIN_PROTOCOL_VERSION.to_string(),
                    ));
                    extra.push((
                        "min_cluster_version".to_owned(),
                        coordinator::ClusterVersion::BINARY_MIN_CLUSTER_VERSION.to_string(),
                    ));
                    extra.push((
                        "max_cluster_version".to_owned(),
                        coordinator::ClusterVersion::BINARY_MAX_CLUSTER_VERSION.to_string(),
                    ));
                    node_status_response(&NodeStatusPayload {
                        free_bytes,
                        total_bytes,
                        readonly,
                        draining: client.health.is_draining(),
                        node_id: client.self_node_id.to_string(),
                        server_version: VERSION.to_owned(),
                        extra,
                    })
                }
                Err(error) => refuse(peer, &error, max_message_size),
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShufflePrepare(req)) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                match nodes.exchange_hub().prepare(
                    req.exchange_id,
                    &req.inputs,
                    req.buffer_bytes,
                    Duration::from_millis(req.timeout_ms),
                ) {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                )
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShufflePush {
            exchange_id,
            input_idx,
            wire_bytes,
        }) => {
            if !client.is_authorized_inter_node() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                ))
            } else if client.nodes.is_none() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                ))
            } else {
                RouteKind::FastShufflePush {
                    exchange_id,
                    input_idx,
                    wire_bytes: wire_bytes.to_vec(),
                }
            }
        }
        Ok(Request::ShuffleEof {
            exchange_id,
            input_idx,
            sender_id,
        }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                match nodes
                    .exchange_hub()
                    .mark_eof(exchange_id, input_idx, sender_id)
                {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                )
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShuffleAbort {
            exchange_id,
            reason,
        }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                nodes.exchange_hub().abort(
                    exchange_id,
                    Error::new(ErrorCode::QueryWasCancelled, reason.to_owned()),
                );
                ok_empty_response()
            } else {
                ok_empty_response()
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::KillBackup { backup_id }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "cluster kill backup RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match client.db.kill_local_backup(backup_id) {
                    Ok(cancelled) => kill_backup_response(cancelled),
                    Err(err) => refuse(peer, &err, max_message_size),
                }
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::SearchReleaseSnapshot { snapshot_token }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                let _ = client.db.release_search_snapshot(snapshot_token);
                ok_empty_response()
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::MetastoreRpc { .. }) => RouteKind::FastResponse(refuse(
            peer,
            &Error::new(
                ErrorCode::ProtocolError,
                "metastore RPC requires a HELLO_FLAG_METASTORE session",
            ),
            max_message_size,
        )),
        Ok(Request::QueryStream(sql)) => RouteKind::StreamQuery {
            sql: sql.to_owned(),
            settings: Vec::new(),
            identity: None,
        },
        Ok(Request::QueryStreamWithSettings { sql, settings }) => RouteKind::StreamQuery {
            sql: sql.to_owned(),
            settings,
            identity: None,
        },
        Ok(Request::ShardQueryStream {
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard query stream RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                ))
            } else {
                RouteKind::StreamQuery {
                    sql: sql.to_owned(),
                    settings,
                    identity,
                }
            }
        }
        Ok(Request::TxQueryStream {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        }) => RouteKind::StreamTxQuery {
            gtx_id,
            current_db: current_db.to_owned(),
            sql: sql.to_owned(),
            settings,
            identity,
        },
        Ok(Request::DagStageStream(req)) => RouteKind::StreamDagStage(Box::new(req)),
        Ok(Request::SearchScatter(req)) => RouteKind::StreamSearchScatter(req),
        Ok(Request::FetchByLocator(req)) => RouteKind::StreamFetchByLocator(req),
        Ok(Request::Insert {
            prefix,
            format,
            settings,
        }) => RouteKind::StreamInsert {
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity: None,
            shard_rpc: false,
        },
        Ok(Request::ShardInsert {
            prefix,
            format,
            settings,
            identity,
        }) => RouteKind::StreamInsert {
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity,
            shard_rpc: true,
        },
        Ok(Request::TxInsert {
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
        }) => RouteKind::StreamTxInsert {
            gtx_id,
            current_db: current_db.to_owned(),
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity,
        },
        _ => RouteKind::WorkerRequest,
    };

    match route {
        RouteKind::FastResponse(payload) => {
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
        RouteKind::FastShufflePush {
            exchange_id,
            input_idx,
            wire_bytes,
        } => {
            let nodes = client.nodes.clone().expect("checked above");
            let push_res = tokio::task::spawn_blocking(move || {
                nodes
                    .exchange_hub()
                    .push_wire(exchange_id, input_idx, wire_bytes)
            })
            .await
            .unwrap_or_else(|_| Err(Error::internal("shuffle push worker panicked")));
            let payload = match push_res {
                Ok(()) => ok_empty_response(),
                Err(error) => refuse(peer, &error, max_message_size),
            };
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
        RouteKind::StreamQuery {
            sql,
            settings,
            identity,
        } => {
            let Some(permit) = admission.queries.acquire() else {
                let kind = statement_kind_from_sql(&sql);
                let payload = refuse_too_many_queries(
                    peer,
                    &mut client,
                    &sql,
                    kind,
                    admission,
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let res = run_query_stream(
                        &out_tx,
                        &peer_owned,
                        &mut client,
                        &sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            } else {
                workers.spawn_stateful(move || {
                    let res = run_query_stream(
                        &out_tx,
                        &peer_owned,
                        &mut client,
                        &sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("stream query worker stopped")),
                },
            }
        }
        RouteKind::StreamTxQuery {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        } => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit()
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_tx_query_stream(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    gtx_id,
                    &current_db,
                    &sql,
                    &settings,
                    identity.as_ref(),
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("tx query stream worker stopped")),
                },
            }
        }
        RouteKind::StreamDagStage(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit()
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_shuffle_stage(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("shuffle stage worker stopped")),
                },
            }
        }
        RouteKind::StreamSearchScatter(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit()
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_search_scatter(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("search scatter worker stopped")),
                },
            }
        }
        RouteKind::StreamFetchByLocator(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit()
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_fetch_by_locator(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("fetch by locator worker stopped")),
                },
            }
        }
        RouteKind::StreamInsert {
            prefix,
            format,
            settings,
            identity,
            shard_rpc,
        } => {
            if (shard_rpc || identity.is_some()) && !client.is_authorized_inter_node() {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard insert RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let sql = format!("{prefix} FORMAT {format}");
                let payload = refuse_too_many_queries(
                    peer,
                    &mut client,
                    &sql,
                    "Insert",
                    admission,
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (in_tx, mut in_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_IN_FRAMES);
            let (done_tx, done_rx) =
                oneshot::channel::<(Box<ClientSession>, io::Result<Vec<u8>>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let res = run_insert(
                        &mut in_rx,
                        &mut client,
                        &peer_owned,
                        &prefix,
                        &format,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            } else {
                workers.spawn_stateful(move || {
                    let res = run_insert(
                        &mut in_rx,
                        &mut client,
                        &peer_owned,
                        &prefix,
                        &format,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut read_err: Option<io::Error> = None;
            loop {
                match read_frame_with_limit_async(stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let is_end = matches!(decode_request(&frame), Ok(Request::InsertEnd));
                        if in_tx.send(frame).await.is_err() {
                            // Worker finished early; still drain until InsertEnd if needed.
                            if !is_end
                                && let Err(err) = drain_insert_async(stream, max_message_size).await
                            {
                                read_err = Some(err);
                            }
                            break;
                        }
                        if is_end {
                            break;
                        }
                    }
                    Ok(None) => {
                        cancellation.cancel();
                        break;
                    }
                    Err(err) => {
                        cancellation.cancel();
                        read_err = Some(err);
                        break;
                    }
                }
            }
            drop(in_tx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if let Some(err) = read_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    let payload = match worker_res {
                        Ok(payload) => payload,
                        Err(err) => {
                            return DispatchOutcome::Close {
                                client: Some(client),
                                result: Err(err.into()),
                            };
                        }
                    };
                    if let Err(err) =
                        write_frame_with_limit_async(stream, &payload, max_message_size).await
                    {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("insert worker stopped")),
                },
            }
        }
        RouteKind::StreamTxInsert {
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
        } => {
            if !client.is_authorized_inter_node() {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit()
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (in_tx, mut in_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_IN_FRAMES);
            let (done_tx, done_rx) =
                oneshot::channel::<(Box<ClientSession>, io::Result<Vec<u8>>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_tx_insert(
                    &mut in_rx,
                    &mut client,
                    &peer_owned,
                    gtx_id,
                    &current_db,
                    &prefix,
                    &format,
                    &settings,
                    identity.as_ref(),
                    max_message_size,
                    permit,
                    cancel_worker,
                );
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut read_err: Option<io::Error> = None;
            loop {
                match read_frame_with_limit_async(stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let is_end = matches!(decode_request(&frame), Ok(Request::InsertEnd));
                        if in_tx.send(frame).await.is_err() {
                            if !is_end
                                && let Err(err) = drain_insert_async(stream, max_message_size).await
                            {
                                read_err = Some(err);
                            }
                            break;
                        }
                        if is_end {
                            break;
                        }
                    }
                    Ok(None) => {
                        cancellation.cancel();
                        break;
                    }
                    Err(err) => {
                        cancellation.cancel();
                        read_err = Some(err);
                        break;
                    }
                }
            }
            drop(in_tx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if let Some(err) = read_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    let payload = match worker_res {
                        Ok(payload) => payload,
                        Err(err) => {
                            return DispatchOutcome::Close {
                                client: Some(client),
                                result: Err(err.into()),
                            };
                        }
                    };
                    if let Err(err) =
                        write_frame_with_limit_async(stream, &payload, max_message_size).await
                    {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("tx insert worker stopped")),
                },
            }
        }
        RouteKind::WorkerRequest => {
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let admission_owned = admission.clone();
            let (done_tx, mut done_rx) = oneshot::channel::<(Box<ClientSession>, Vec<u8>)>();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let payload = execute_worker_request(
                        &peer_owned,
                        &mut client,
                        &request,
                        max_message_size,
                        &admission_owned,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, payload));
                })
            } else {
                workers.spawn_stateful(move || {
                    let payload = execute_worker_request(
                        &peer_owned,
                        &mut client,
                        &request,
                        max_message_size,
                        &admission_owned,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, payload));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let (client, payload, disconnected) = tokio::select! {
                res = &mut done_rx => match res {
                    Ok((client, payload)) => (client, payload, false),
                    Err(_) => {
                        return DispatchOutcome::Close {
                            client: None,
                            result: Err(Error::internal("query worker stopped")),
                        };
                    }
                },
                _ = stream.wait_disconnect() => {
                    cancellation.cancel();
                    match done_rx.await {
                        Ok((client, payload)) => (client, payload, true),
                        Err(_) => {
                            return DispatchOutcome::Close {
                                client: None,
                                result: Err(Error::internal("query worker stopped")),
                            };
                        }
                    }
                }
            };
            if disconnected {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Ok(()),
                };
            }
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
    }
}

/** Best-effort statement kind for pre-execution native TCP rejections. */
pub(super) fn statement_kind_from_sql(sql: &str) -> &'static str {
    coordinator_sql::parse_statement_prefix(sql)
        .ok()
        .flatten()
        .and_then(|prefix| match prefix {
            coordinator_sql::StatementPrefix::Statement { statement, .. } => {
                Some(coordinator_sql::query_kind(&statement))
            }
            _ => None,
        })
        .unwrap_or("Unknown")
}

/** Reject a native TCP query on `TooManyQueries` admission limit and record it in `system.query_log`. */
pub(super) fn refuse_too_many_queries(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    statement_kind: &'static str,
    admission: &Admission,
    max_message_size: usize,
) -> Vec<u8> {
    let error = Error::new(
        ErrorCode::TooManyQueries,
        format!(
            "Too many simultaneous queries. Maximum: {}",
            admission.queries.limit()
        ),
    );
    let id = QueryId::random();
    client.db.begin_query(
        id,
        client.process_client.clone(),
        QueryCancellation::default(),
    );
    client
        .db
        .record_query_log_error(sql, statement_kind, &error);
    client.db.finish_query();
    refuse(peer, &error, max_message_size)
}
