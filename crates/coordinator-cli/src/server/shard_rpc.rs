/*!
 * Streaming server-side inter-node RPC handlers for MPP shuffle stages, distributed search, and 2PC transactions.
 */

use super::admission::Permit;
use super::connection::{ClientSession, ScopedShardIdentity, process_client_for_identity};
use super::insert::{InsertDecoder, append_insert_rows, drain_insert_channel, flush_insert_rows};
use super::{EXECUTE_QUERY, refuse, reject};
use crate::error_line::OneLine;
use crate::log::{Level, QueryId};
use crate::protocol::{
    Request, decode_request, emit_stream_block_frames, result_response_with_limit,
    search_scatter_branch_header_response, search_scatter_open_response, stream_end_response,
    stream_header_response,
};
use crate::summary::summary;
use coordinator::{
    Connection, Error, ErrorCode, ErrorQueryContext, QueryCancellation, QueryResult,
    SearchScatterBranchInput,
};
use coordinator_cluster::{WireCompression, effective_shuffle_settings};
use std::io;
use std::time::Instant;
use tokio::sync::mpsc as async_mpsc;

/**
 * Execute one final distributed DAG stage (`REQUEST_DAG_STAGE_STREAM`) over prepared
 * [`ExchangeHub`](coordinator_cluster::ExchangeHub) inboxes and stream compressed
 * columnar [`STATUS_STREAM_BLOCK`] frames back through `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_shuffle_stage(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::DagStageStreamRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        nodes,
        dtx_hub,
        authenticated_as_node,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client =
        process_client_for_identity(process_client, req.identity.as_ref(), allow_identity_switch);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "coordinator disconnected mid-stage")
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let Some(nodes) = nodes.as_ref() else {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "cluster mode is not enabled on this server",
            ));
        };
        nodes.wait_for_catalog_version(req.catalog_version)?;
        let compression =
            effective_shuffle_settings(&req.settings, nodes.config().compression, 0).compression;
        let exchange_source = if req.consumed_inputs.is_empty() {
            None
        } else {
            Some(nodes.exchange_hub().exchange_source(req.exchange_id)?)
        };
        let res = {
            let run_on = |conn: &mut Connection,
                          restore_node_allow_all: bool,
                          finish_on_return: bool|
             -> Result<(), Error> {
                if !req.current_db.is_empty()
                    && !conn
                        .current_database()
                        .eq_ignore_ascii_case(&req.current_db)
                {
                    let use_sql =
                        format!("USE {}", coordinator_sql::quote_identifier(&req.current_db));
                    conn.execute(&use_sql)?;
                }
                let scoped = ScopedShardIdentity::enter(
                    conn,
                    req.identity.as_ref(),
                    allow_identity_switch,
                    restore_node_allow_all,
                    access,
                    metastore.as_ref(),
                );
                let conn = &mut *scoped.db;
                conn.begin_query(id, req_client, cancellation);
                let run = (|| -> Result<(), Error> {
                    let mut query = conn.execute_dag_stage_stream(
                        &req.sql,
                        &req.settings,
                        &req.params,
                        &req.cluster_stats,
                        req.dag_config,
                        req.stage_id,
                        req.plan_fingerprint,
                        exchange_source,
                    )?;
                    let meta = query.metadata().clone();
                    let header =
                        stream_header_response(&meta.columns, &meta.types, max_message_size)?;
                    send_frame(header)?;
                    while let Some(batch) = query.next_block_batch()? {
                        total_rows = total_rows.saturating_add(batch.block.rows());
                        emit_stream_block_frames(
                            &batch.block,
                            compression,
                            max_message_size,
                            |frame| send_frame(frame.to_vec()),
                        )?;
                    }
                    Ok(())
                })();
                if finish_on_return {
                    conn.finish_query();
                }
                run
            };
            if let Some(gtx_id) = req.gtx_id {
                let db_opt = (!req.current_db.is_empty()).then_some(req.current_db.as_str());
                dtx_hub.with_active_conn(gtx_id, db_opt, |conn| run_on(conn, true, true))
            } else {
                run_on(db, *authenticated_as_node, false)
            }
        };
        if !req.consumed_inputs.is_empty() {
            nodes.exchange_hub().remove(req.exchange_id);
        }
        res
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "DagStageStream",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Shuffle stage finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in shuffle stage) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/** Maximum rows per streamed chunk emitted by [`run_fetch_by_locator`]. */
const FETCH_BY_LOCATOR_CHUNK_ROWS: usize = 4_096;
/** Maximum wire bytes per streamed block frame emitted by [`run_fetch_by_locator`] (8 MiB). */
const FETCH_BY_LOCATOR_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/**
 * Execute one Phase-1 distributed search scatter request (`REQUEST_SEARCH_SCATTER`) against
 * a single consistent local snapshot and stream the opening frame followed by per-branch
 * compressed columnar blocks back through `out_tx`.
 *
 * If streaming fails mid-flight or the coordinator disconnects after a snapshot lease was
 * pinned, the lease is immediately released so server-side snapshot handles never leak.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_search_scatter(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::SearchScatterRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        nodes,
        authenticated_as_node,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let cancel_check = cancellation.clone();
    let req_client =
        process_client_for_identity(process_client, req.identity.as_ref(), allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        req.identity.as_ref(),
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(
                ErrorCode::IoError,
                "coordinator disconnected mid-search-scatter",
            )
        })
    };

    let mut total_rows = 0usize;
    let mut pinned_token: u64 = 0;
    let outcome: Result<(), Error> = (|| {
        if req.catalog_version > 0
            && let Some(nodes) = nodes.as_ref()
        {
            nodes.wait_for_catalog_version(req.catalog_version)?;
        }
        let branch_inputs: Vec<SearchScatterBranchInput> = req
            .branches
            .iter()
            .map(|b| SearchScatterBranchInput {
                branch_id: b.branch_id,
                sql: b.sql.clone(),
                include_row_locator: b.include_row_locator,
            })
            .collect();
        let output = db.execute_search_scatter(
            &req.database,
            &req.table,
            &branch_inputs,
            &req.settings,
            req.bm25_global_stats.clone(),
            req.pin_snapshot,
            req.snapshot_ttl_ms,
        )?;
        pinned_token = output.snapshot_token;
        let branch_count = u16::try_from(output.branches.len())
            .map_err(|_| Error::internal("search scatter branch count overflow"))?;
        send_frame(search_scatter_open_response(
            output.snapshot_token,
            branch_count,
        ))?;

        for branch in &output.branches {
            if cancel_check.is_cancelled() {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            let header = search_scatter_branch_header_response(
                branch.branch_id,
                branch.has_row_locator,
                &branch.columns,
                &branch.types,
                max_message_size,
            )?;
            send_frame(header)?;
            for block in &branch.blocks {
                if cancel_check.is_cancelled() {
                    return Err(Error::new(
                        ErrorCode::QueryWasCancelled,
                        "Query was cancelled",
                    ));
                }
                total_rows = total_rows.saturating_add(block.rows());
                emit_stream_block_frames(block, req.compression, max_message_size, |frame| {
                    send_frame(frame.to_vec())
                })?;
            }
            send_frame(stream_end_response())?;
        }
        Ok(())
    })();

    if outcome.is_err() && pinned_token != 0 {
        let _ = db.release_search_snapshot(pinned_token);
    }

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "SearchScatter",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Search scatter finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in search scatter) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute one Phase-2 deferred payload materialization request (`REQUEST_FETCH_BY_LOCATOR`)
 * against a server-side pinned search snapshot lease and stream bounded compressed columnar
 * blocks (`<= 4096` rows and `<= 8 MiB` per frame) back through `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_fetch_by_locator(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::FetchByLocatorRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let cancel_check = cancellation.clone();
    db.begin_query(id, process_client.clone(), cancellation);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(
                ErrorCode::IoError,
                "coordinator disconnected mid-locator-fetch",
            )
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let columns: Vec<usize> = req
            .columns
            .iter()
            .map(|&idx| {
                usize::try_from(idx).map_err(|_| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!("column index {idx} exceeds platform limit"),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let block = db.fetch_rows_by_locator(
            req.snapshot_token,
            &req.locators,
            &columns,
            req.release_snapshot,
        )?;
        let types = block.schema().types().to_vec();
        let col_names: Vec<String> = (0..types.len()).map(|i| format!("c{i}")).collect();
        let header = stream_header_response(&col_names, &types, max_message_size)?;
        send_frame(header)?;

        let frame_limit = max_message_size.min(FETCH_BY_LOCATOR_CHUNK_BYTES);
        let mut offset = 0usize;
        while offset < block.rows() {
            if cancel_check.is_cancelled() {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            let end = (offset + FETCH_BY_LOCATOR_CHUNK_ROWS).min(block.rows());
            let chunk = block.slice(offset..end)?;
            total_rows = total_rows.saturating_add(chunk.rows());
            emit_stream_block_frames(&chunk, req.compression, frame_limit, |frame| {
                send_frame(frame.to_vec())
            })?;
            offset = end;
        }
        Ok(())
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "FetchByLocator",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "FetchByLocator finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in fetch by locator) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute a streaming `SELECT` inside participant transaction `gtx_id` (`REQUEST_TX_QUERY_STREAM`),
 * emitting `STATUS_STREAM_HEADER` + compressed `STATUS_STREAM_BLOCK` + `STATUS_STREAM_END`.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_tx_query_stream(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        nodes,
        dtx_hub,
        process_client,
        connection,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "coordinator disconnected mid-tx-stream")
        })
    };

    let compression = nodes.as_ref().map_or(WireCompression::Lz4, |n| {
        effective_shuffle_settings(settings, n.config().compression, 0).compression
    });
    let db_opt = (!current_db.is_empty()).then_some(current_db);
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let outcome: Result<(), Error> = dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
        let scoped = ScopedShardIdentity::enter(
            conn,
            identity,
            allow_identity_switch,
            true,
            access,
            metastore.as_ref(),
        );
        let conn = &mut *scoped.db;
        conn.begin_query(id, req_client, cancellation);
        let run = (|| -> Result<(), Error> {
            let mut query = conn.query_stream_with_settings(sql, settings)?;
            let meta = query.metadata().clone();
            let header = stream_header_response(&meta.columns, &meta.types, max_message_size)?;
            send_frame(header)?;
            while let Some(batch) = query.next_block_batch()? {
                emit_stream_block_frames(&batch.block, compression, max_message_size, |frame| {
                    send_frame(frame.to_vec())
                })?;
            }
            Ok(())
        })();
        conn.finish_query();
        run
    });

    if client_disconnected {
        return Ok(());
    }
    match outcome {
        Ok(()) => {
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            let payload = refuse(peer, &error, max_message_size);
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute a streaming formatted `INSERT` inside participant transaction `gtx_id`
 * (`REQUEST_TX_INSERT` + `REQUEST_INSERT_DATA*` + `REQUEST_INSERT_END`).
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_tx_insert(
    frames: &mut async_mpsc::Receiver<Vec<u8>>,
    client: &mut ClientSession,
    peer: &str,
    gtx_id: u128,
    current_db: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: Permit,
    cancellation: QueryCancellation,
) -> io::Result<Vec<u8>> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        dtx_hub,
        access,
        metastore,
        process_client,
        connection,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));

    let db_opt = (!current_db.is_empty()).then_some(current_db);
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let mut eof_err: Option<io::Error> = None;
    let mut entered = false;
    let outcome = dtx_hub.with_active_conn(gtx_id, db_opt, |db| {
        entered = true;
        let scoped = ScopedShardIdentity::enter(
            db,
            identity,
            allow_identity_switch,
            true,
            access,
            metastore.as_ref(),
        );
        let db = &mut *scoped.db;
        db.begin_query(id, req_client.clone(), cancellation);
        let mut decoder = InsertDecoder::new(format);
        let mut failure = decoder.as_ref().err().cloned();
        let mut rows = Vec::new();
        let mut batch_bytes = 0usize;
        let run = loop {
            let Some(frame) = frames.blocking_recv() else {
                db.abort_batch();
                eof_err = Some(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "coordinator closed connection during tx INSERT",
                ));
                break Ok(());
            };
            match decode_request(&frame) {
                Ok(Request::InsertData(data)) if failure.is_none() => {
                    if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                        if let Err(error) = db
                            .query_batch_bytes_with_settings(prefix, format, data, settings, false)
                        {
                            failure = Some(error);
                        }
                        continue;
                    }
                    let decoded = decoder
                        .as_mut()
                        .expect("decoder exists without a failure")
                        .push(data);
                    match decoded {
                        Ok(decoded) => {
                            if let Err(error) = append_insert_rows(
                                db,
                                prefix,
                                format,
                                settings,
                                &mut rows,
                                &mut batch_bytes,
                                decoded,
                            ) {
                                failure = Some(error);
                            }
                        }
                        Err(error) => failure = Some(error),
                    }
                }
                Ok(Request::InsertData(_)) => {}
                Ok(Request::InsertEnd) => {
                    if failure.is_none() {
                        if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                            if let Err(error) = db.query_batch_bytes_with_settings(
                                prefix,
                                format,
                                &[],
                                settings,
                                true,
                            ) {
                                failure = Some(error);
                            }
                        } else {
                            match decoder
                                .as_mut()
                                .expect("decoder exists without a failure")
                                .finish()
                            {
                                Ok(decoded) => {
                                    if let Err(error) = append_insert_rows(
                                        db,
                                        prefix,
                                        format,
                                        settings,
                                        &mut rows,
                                        &mut batch_bytes,
                                        decoded,
                                    ) {
                                        failure = Some(error);
                                    }
                                }
                                Err(error) => failure = Some(error),
                            }
                            if failure.is_none()
                                && let Err(error) =
                                    flush_insert_rows(db, prefix, format, settings, &mut rows, true)
                            {
                                failure = Some(error);
                            }
                        }
                    }
                    if let Some(error) = failure {
                        db.abort_batch_with_error(prefix, format, &error);
                        break Err(error);
                    }
                    break Ok(());
                }
                Ok(_) => {
                    failure.get_or_insert_with(|| {
                        Error::new(
                            ErrorCode::ProtocolError,
                            "expected INSERT data frame during tx INSERT",
                        )
                    });
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        };
        db.finish_query();
        run
    });
    if !entered {
        drain_insert_channel(frames);
    }
    if let Some(err) = eof_err {
        return Err(err);
    }
    Ok(match outcome {
        Ok(()) => result_response_with_limit(
            &QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            },
            max_message_size,
        )
        .unwrap_or_else(|e| refuse(peer, &e, max_message_size)),
        Err(error) => refuse(peer, &error, max_message_size),
    })
}
