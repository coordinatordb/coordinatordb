/*!
 * Native SQL execution handlers for unary queries, parameterized/prepared queries, streaming reads, and imports.
 */

use super::admission::Permit;
use super::connection::{ClientSession, ScopedShardIdentity, process_client_for_identity};
use super::{EXECUTE_QUERY, refuse, reject};
use crate::cluster_transport::ConnectionLocalExecutor;
use crate::error_line::{KeepLines, OneLine};
use crate::log::{Level, QueryId};
use crate::protocol::{
    STATUS_ERROR, STATUS_OK, decode_error, emit_stream_block_frames, result_response_with_limit,
    stream_end_response, stream_header_response,
};
use crate::summary::summary;
use coordinator::{Error, ErrorCode, ErrorQueryContext, QueryCancellation};
use coordinator_cluster::{WireCompression, effective_shuffle_settings};
use std::io;
use std::time::Instant;
use tokio::sync::mpsc as async_mpsc;

/** Import through the caller's native session and report only the final collision-free name. */
pub(super) fn run_import(
    peer: &str,
    client: &mut ClientSession,
    upload: &str,
    max_message_size: usize,
    permit: Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let target = match client.playground.import_target(upload, &client.user) {
        Ok(target) => target,
        Err(error) => return refuse(peer, &error, max_message_size),
    };
    for suffix in 0u64.. {
        let table = if suffix == 0 {
            target.table_base.clone()
        } else {
            format!("{}_{suffix}", target.table_base)
        };
        let sql = format!(
            "CREATE TABLE {} AS SELECT * FROM file({}, {})",
            coordinator_sql::quote_identifier(&table),
            coordinator_sql::quote_string(target.relative_path.as_bytes()),
            coordinator_sql::quote_string(target.format.name().as_bytes()),
        );
        let payload = run_query(
            peer,
            client,
            &sql,
            &[],
            None,
            max_message_size,
            &permit,
            cancellation.clone(),
        );
        let collision = payload.first() == Some(&STATUS_ERROR)
            && decode_error(&payload[1..]).and_then(|(code, _)| ErrorCode::from_number(code))
                == Some(ErrorCode::ObjectAlreadyExists);
        if collision {
            client.db.finish_query();
            continue;
        }
        let succeeded = payload.first() == Some(&STATUS_OK);
        client
            .playground
            .finish_import(upload, &client.user, succeeded);
        if succeeded {
            let mut response = Vec::with_capacity(1 + table.len());
            response.push(STATUS_OK);
            response.extend_from_slice(table.as_bytes());
            return response;
        }
        return payload;
    }
    unreachable!("u64 table suffix space is finite")
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_query(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        nodes,
        local_only,
        authenticated_as_node,
        access,
        metastore,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        identity,
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    // Only the log drops the trailing whitespace; the engine runs the SQL as sent.
    if EXECUTE_QUERY.is_enabled(Level::Debug) {
        let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
        EXECUTE_QUERY.write(
            Level::Debug,
            Some(&id),
            format_args!("(from {peer})\n{}", KeepLines(logged.as_ref())),
        );
    }
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");
    let outcome = match parsed {
        Ok(ast) if ast.statements.len() == 1 => {
            if !*local_only && let Some(nodes) = nodes.as_ref() {
                let local_direct = {
                    let local_exec = ConnectionLocalExecutor::new(db);
                    nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
                };
                if local_direct {
                    match nodes.ensure_catalog_caught_up() {
                        Ok(()) => db.query_with_settings(sql, settings),
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                } else {
                    match db.begin_coordinator_governance(settings, Some(&ast.statements[0])) {
                        Ok(gov) => {
                            db.set_suppress_query_log(true);
                            let mut res = {
                                let mut local_exec = ConnectionLocalExecutor::new(db);
                                nodes.execute_query(&mut local_exec, sql, settings)
                            };
                            db.set_suppress_query_log(false);
                            if let Ok(ref qr) = res
                                && let Err(err) = gov.check_result_rows(qr.rows.len() as u64)
                            {
                                res = Err(err);
                            }
                            let result_rows = res.as_ref().map_or(0, |qr| qr.rows.len() as u64);
                            let err_code = res.as_ref().err().map(Error::error_code);
                            db.finish_coordinator_governance(gov, result_rows, err_code);
                            match &res {
                                Ok(qr) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    qr.rows.len() as u64,
                                    0,
                                    0,
                                    Ok(()),
                                ),
                                Err(error) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    0,
                                    0,
                                    0,
                                    Err(error),
                                ),
                            }
                            res
                        }
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                }
            } else if let Some(nodes) = nodes.as_ref() {
                match nodes.ensure_catalog_caught_up() {
                    Ok(()) => db.query_with_settings(sql, settings),
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        Err(error)
                    }
                }
            } else {
                db.query_with_settings(sql, settings)
            }
        }
        Ok(_) => {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
        Err(error) => {
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            if EXECUTE_QUERY.is_enabled(Level::Error) {
                let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                        OneLine(line),
                        OneLine(logged.as_ref()),
                        elapsed.as_secs_f64()
                    ),
                );
            }
        }),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_query_params(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    params: &coordinator::QueryParams,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    if EXECUTE_QUERY.is_enabled(Level::Debug) {
        let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
        EXECUTE_QUERY.write(
            Level::Debug,
            Some(&id),
            format_args!("(from {peer})\n{}", KeepLines(logged.as_ref())),
        );
    }
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");
    let outcome = match parsed {
        Ok(ast) if ast.statements.len() == 1 => {
            if !*local_only && let Some(nodes) = nodes.as_ref() {
                let local_direct = {
                    let local_exec = ConnectionLocalExecutor::new(db);
                    nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
                };
                if local_direct {
                    match nodes.ensure_catalog_caught_up() {
                        Ok(()) => db.query_with_query_params(sql, params, settings),
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                } else {
                    match db.begin_coordinator_governance(settings, Some(&ast.statements[0])) {
                        Ok(gov) => {
                            db.set_suppress_query_log(true);
                            let mut res = {
                                let mut local_exec = ConnectionLocalExecutor::new(db);
                                nodes.execute_query_with_params(
                                    &mut local_exec,
                                    sql,
                                    params,
                                    settings,
                                )
                            };
                            db.set_suppress_query_log(false);
                            if let Ok(ref qr) = res
                                && let Err(err) = gov.check_result_rows(qr.rows.len() as u64)
                            {
                                res = Err(err);
                            }
                            let result_rows = res.as_ref().map_or(0, |qr| qr.rows.len() as u64);
                            let err_code = res.as_ref().err().map(Error::error_code);
                            db.finish_coordinator_governance(gov, result_rows, err_code);
                            match &res {
                                Ok(qr) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    qr.rows.len() as u64,
                                    0,
                                    0,
                                    Ok(()),
                                ),
                                Err(error) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    0,
                                    0,
                                    0,
                                    Err(error),
                                ),
                            }
                            res
                        }
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                }
            } else if let Some(nodes) = nodes.as_ref() {
                match nodes.ensure_catalog_caught_up() {
                    Ok(()) => db.query_with_query_params(sql, params, settings),
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        Err(error)
                    }
                }
            } else {
                db.query_with_query_params(sql, params, settings)
            }
        }
        Ok(_) => {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
        Err(error) => {
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            if EXECUTE_QUERY.is_enabled(Level::Error) {
                let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                        OneLine(line),
                        OneLine(logged.as_ref()),
                        elapsed.as_secs_f64()
                    ),
                );
            }
        }),
    }
}

pub(super) fn run_execute_prepared(
    peer: &str,
    client: &mut ClientSession,
    name: &str,
    params: &coordinator::QueryParams,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let logged = format!("EXECUTE {name}");
    EXECUTE_QUERY.write(
        Level::Debug,
        Some(&id),
        format_args!("(from {peer})\n{logged}"),
    );
    let started = Instant::now();
    let outcome = if !*local_only && let Some(nodes) = nodes.as_ref() {
        db.set_suppress_query_log(true);
        let res = {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            nodes.execute_prepared_with_params(&mut local_exec, name, params, &[])
        };
        db.set_suppress_query_log(false);
        match &res {
            Ok(qr) => db.record_external_query_log(
                started.elapsed(),
                &logged,
                "Execute",
                &[],
                qr.rows.len() as u64,
                0,
                0,
                Ok(()),
            ),
            Err(error) => db.record_external_query_log(
                started.elapsed(),
                &logged,
                "Execute",
                &[],
                0,
                0,
                0,
                Err(error),
            ),
        }
        res
    } else if let Some(nodes) = nodes.as_ref() {
        match nodes.ensure_catalog_caught_up() {
            Ok(()) => db.execute_prepared_params(name, params),
            Err(error) => {
                db.record_query_log_error(&logged, "Execute", &error);
                Err(error)
            }
        }
    } else {
        db.execute_prepared_params(name, params)
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, "Execute", success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            EXECUTE_QUERY.write(
                Level::Error,
                Some(&id),
                format_args!(
                    "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                    OneLine(line),
                    OneLine(&logged),
                    elapsed.as_secs_f64()
                ),
            );
        }),
    }
}

/**
 * Execute one streaming SQL query (`REQUEST_QUERY_STREAM` / `REQUEST_QUERY_STREAM_SETTINGS`)
 * and emit `STATUS_STREAM_HEADER`, bounded compressed `STATUS_STREAM_BLOCK` frames, and
 * a closing `STATUS_STREAM_END` or `STATUS_ERROR` frame into `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn run_query_stream(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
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
        local_only,
        authenticated_as_node,
        access,
        metastore,
        nodes,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        identity,
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    if EXECUTE_QUERY.is_enabled(Level::Debug) {
        let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
        EXECUTE_QUERY.write(
            Level::Debug,
            Some(&id),
            format_args!("(stream from {peer})\n{}", KeepLines(logged.as_ref())),
        );
    }
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "client disconnected mid-stream")
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let parsed_stmt = match parsed {
            Ok(mut ast) if ast.statements.len() == 1 => ast.statements.remove(0),
            Ok(_) => {
                let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
            Err(error) => {
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
        };

        let default_comp = nodes
            .as_ref()
            .map_or(WireCompression::Lz4, |n| n.config().compression);
        let mut eff_settings = db.session_cluster_settings();
        eff_settings.extend_from_slice(settings);
        let compression = effective_shuffle_settings(&eff_settings, default_comp, 0).compression;

        if !*local_only && let Some(nodes) = nodes.as_ref() {
            let local_direct = {
                let local_exec = ConnectionLocalExecutor::new(db);
                nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
            };
            if !local_direct {
                let gov = match db.begin_coordinator_governance(settings, Some(&parsed_stmt)) {
                    Ok(gov) => gov,
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        return Err(error);
                    }
                };
                db.set_suppress_query_log(true);
                let mut result_bytes = 0u64;
                let stream_res: Result<(), Error> = (|| {
                    let mut local_exec = ConnectionLocalExecutor::new(db);
                    let mut stream = nodes.execute_query_stream(&mut local_exec, sql, settings)?;
                    let header =
                        stream_header_response(stream.columns(), stream.types(), max_message_size)?;
                    send_frame(header)?;
                    while let Some(block) = stream.next_block()? {
                        if block.rows() == 0 {
                            continue;
                        }
                        let next_total = total_rows.saturating_add(block.rows());
                        gov.check_result_rows(next_total as u64)?;
                        total_rows = next_total;
                        result_bytes = result_bytes.saturating_add(block.estimated_bytes());
                        emit_stream_block_frames(&block, compression, max_message_size, |frame| {
                            send_frame(frame.to_vec())
                        })?;
                    }
                    Ok(())
                })();
                db.set_suppress_query_log(false);
                db.finish_coordinator_governance(
                    gov,
                    total_rows as u64,
                    stream_res.as_ref().err().map(Error::error_code),
                );
                db.record_external_query_log(
                    started.elapsed(),
                    sql,
                    statement,
                    settings,
                    total_rows as u64,
                    result_bytes,
                    0,
                    stream_res.as_ref().map(|_| ()),
                );
                return stream_res;
            }
            if let Err(error) = nodes.ensure_catalog_caught_up() {
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
        }

        if *local_only
            && let Some(nodes) = nodes.as_ref()
            && let Err(error) = nodes.ensure_catalog_caught_up()
        {
            db.record_query_log_error(sql, statement, &error);
            return Err(error);
        }

        let mut query = db.query_stream_with_settings(sql, settings)?;
        let meta = query.metadata().clone();
        let header = stream_header_response(&meta.columns, &meta.types, max_message_size)?;
        send_frame(header)?;
        while let Some(batch) = query.next_block_batch()? {
            total_rows = total_rows.saturating_add(batch.block.rows());
            emit_stream_block_frames(&batch.block, compression, max_message_size, |frame| {
                send_frame(frame.to_vec())
            })?;
        }
        Ok(())
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Stream query finished: {} (from {peer})",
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
                if EXECUTE_QUERY.is_enabled(Level::Error) {
                    let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
                    EXECUTE_QUERY.write(
                        Level::Error,
                        Some(&id),
                        format_args!(
                            "{} (from {peer}) (in stream query: {}) (elapsed: {:.3} sec)",
                            OneLine(line),
                            OneLine(logged.as_ref()),
                            elapsed.as_secs_f64()
                        ),
                    );
                }
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}
