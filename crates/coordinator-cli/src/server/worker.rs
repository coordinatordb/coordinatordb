/*!
 * Synchronous worker-pool request execution for unary SQL, prepared statements, completion, history, and cluster RPCs.
 */

use super::admission::Admission;
use super::connection::{ClientSession, ScopedShardIdentity, process_client_for_identity};
use super::dispatch::{refuse_too_many_queries, statement_kind_from_sql};
use super::query::{run_execute_prepared, run_import, run_query, run_query_params};
use super::refuse;
use crate::cluster_transport::{
    ConnectionLocalExecutor, run_connection_shard_backup, run_connection_shard_restore,
};
use crate::complete::complete;
use crate::connections::unix_seconds;
use crate::log::QueryId;
use crate::protocol::{
    Request, backup_shard_response, completion_response_with_limit, decode_request,
    history_append_response, history_response_with_limit, ok_empty_response,
    restore_shard_response, result_response_with_limit, search_term_stats_response,
    table_stats_response, tx_prepare_response,
};
use coordinator::{Error, ErrorCode, ErrorQueryContext, QueryCancellation};
use coordinator_cluster::{Bm25TermStatsDto, SearchTermStatsResponse};
use std::sync::Arc;
use std::time::Instant;

/** Execute one request-response frame synchronously on a [`QueryWorkerPool`] thread. */
pub(super) fn execute_worker_request(
    peer: &str,
    client: &mut ClientSession,
    request: &[u8],
    max_message_size: usize,
    admission: &Admission,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    match decode_request(request) {
        Ok(Request::Query(sql)) => match admission.queries.acquire() {
            Some(permit) => run_query(
                peer,
                client,
                sql,
                &[],
                None,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::QueryWithSettings { sql, settings }) => match admission.queries.acquire() {
            Some(permit) => run_query(
                peer,
                client,
                sql,
                &settings,
                None,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::ShardQuery {
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard query RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match admission.queries.acquire() {
                    Some(permit) => run_query(
                        peer,
                        client,
                        sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancellation,
                    ),
                    None => refuse_too_many_queries(
                        peer,
                        client,
                        sql,
                        statement_kind_from_sql(sql),
                        admission,
                        max_message_size,
                    ),
                }
            }
        }
        Ok(Request::QueryParams {
            sql,
            params,
            settings,
        }) => match admission.queries.acquire() {
            Some(permit) => run_query_params(
                peer,
                client,
                sql,
                &params,
                &settings,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Prepare {
            name,
            param_types,
            sql,
        }) => match admission.queries.acquire() {
            Some(_permit) => {
                let id = QueryId::random();
                let started = Instant::now();
                client
                    .db
                    .begin_query(id, client.process_client.clone(), cancellation);
                let parsed_types: coordinator::Result<Vec<coordinator::DataType>> = param_types
                    .iter()
                    .map(|ty| coordinator::DataType::from_name(ty))
                    .collect();
                let outcome = match parsed_types {
                    Ok(types) => client.db.prepare_typed(name, &types, sql),
                    Err(error) => {
                        client.db.record_query_log_error(
                            &format!("PREPARE {name} AS {sql}"),
                            "Prepare",
                            &error,
                        );
                        Err(error)
                    }
                };
                client.db.finish_query();
                let elapsed = started.elapsed();
                crate::audit::query(
                    "native",
                    &client.user,
                    peer,
                    id,
                    "Prepare",
                    outcome.is_ok(),
                    outcome.as_ref().err().map(Error::error_code),
                    elapsed,
                );
                match outcome {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("PREPARE {name} AS {sql}"),
                "Prepare",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Execute { name, params }) => match admission.queries.acquire() {
            Some(permit) => run_execute_prepared(
                peer,
                client,
                name,
                &params,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("EXECUTE {name}"),
                "Execute",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Deallocate { name }) => match admission.queries.acquire() {
            Some(_permit) => {
                let id = QueryId::random();
                let started = Instant::now();
                client
                    .db
                    .begin_query(id, client.process_client.clone(), cancellation);
                let outcome = match name {
                    Some(name) => client.db.deallocate(name),
                    None => client.db.deallocate_all(),
                };
                client.db.finish_query();
                let elapsed = started.elapsed();
                crate::audit::query(
                    "native",
                    &client.user,
                    peer,
                    id,
                    "Deallocate",
                    outcome.is_ok(),
                    outcome.as_ref().err().map(Error::error_code),
                    elapsed,
                );
                match outcome {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
            None => {
                let sql = match name {
                    Some(name) => format!("DEALLOCATE {name}"),
                    None => "DEALLOCATE ALL".to_owned(),
                };
                refuse_too_many_queries(
                    peer,
                    client,
                    &sql,
                    "Deallocate",
                    admission,
                    max_message_size,
                )
            }
        },
        Ok(Request::Import(upload)) => match admission.queries.acquire() {
            Some(permit) => {
                run_import(peer, client, upload, max_message_size, permit, cancellation)
            }
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("IMPORT {upload}"),
                "Create",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::InsertData(_) | Request::InsertEnd) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "insert data without INSERT"),
            max_message_size,
        ),
        Ok(Request::Complete { text, cursor }) => {
            let completion = if client.db.is_tx_aborted() {
                crate::complete::Completion {
                    start: cursor,
                    candidates: Vec::new(),
                }
            } else {
                complete(&mut client.db, text, cursor)
            };
            completion_response_with_limit(
                completion.start,
                &completion.candidates,
                max_message_size,
            )
        }
        Ok(Request::HistoryLoad { limit }) => {
            match client.db.load_client_history(&client.user, limit) {
                Ok(entries) => history_response_with_limit(&entries, max_message_size),
                Err(error) => refuse(peer, &error, max_message_size),
            }
        }
        Ok(Request::HistoryAppend(entries)) => {
            if entries.is_empty() {
                let flushed = if client.wrote_history {
                    client.wrote_history = false;
                    client.db.flush_system_logs()
                } else {
                    Ok(())
                };
                match flushed {
                    Ok(()) => history_append_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                match client
                    .db
                    .append_client_history(&client.user, &entries, unix_seconds())
                {
                    Ok(added) => {
                        if added > 0 {
                            client.wrote_history = true;
                        }
                        history_append_response()
                    }
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
        }
        Ok(
            req @ (Request::ReplHandshake { .. }
            | Request::ReplEntry { .. }
            | Request::ReplChunk { .. }
            | Request::ReplBlobRef { .. }
            | Request::ReplCommit { .. }
            | Request::ReplBootstrapBegin { .. }
            | Request::ReplBootstrapFile { .. }
            | Request::ReplBootstrapEnd { .. }),
        ) => {
            if !client.is_replication {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "replication commands require HELLO_FLAG_REPLICATION",
                    ),
                    max_message_size,
                )
            } else if let Some(repl) = &client.replication {
                match repl.handle_request(&mut client.repl_session, req) {
                    Ok(resp) => resp,
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ReadOnly,
                        "replication is not configured on this server",
                    ),
                    max_message_size,
                )
            }
        }
        Ok(Request::TableStats { db, table }) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "table stats RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match client.db.table_storage_stats(db, table) {
                    Ok(stats) => table_stats_response(stats),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
        }
        Ok(Request::DagStageScatter(req)) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "DAG stage RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.clone() {
                let id = QueryId::random();
                let _error_query = ErrorQueryContext::enter(id.to_string());
                let _activity = client
                    .connection
                    .as_ref()
                    .map(|connection| connection.start_query(id));
                let allow_identity_switch = client.is_authorized_inter_node();
                let req_client = process_client_for_identity(
                    &client.process_client,
                    req.identity.as_ref(),
                    allow_identity_switch,
                );
                if let Err(error) = nodes.wait_for_catalog_version(req.catalog_version) {
                    return refuse(peer, &error, max_message_size);
                }
                let scatter_res = if let Some(gtx_id) = req.gtx_id {
                    let db_opt = (!req.current_db.is_empty()).then_some(req.current_db.as_str());
                    let access = Arc::clone(&client.access);
                    let metastore = client.metastore.clone();
                    client.dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
                        let scoped = ScopedShardIdentity::enter(
                            conn,
                            req.identity.as_ref(),
                            allow_identity_switch,
                            true,
                            &access,
                            metastore.as_ref(),
                        );
                        scoped.db.begin_query(id, req_client, cancellation);
                        let run = {
                            let mut local_exec = ConnectionLocalExecutor::new(scoped.db);
                            nodes.execute_local_dag_scatter(&mut local_exec, &req)
                        };
                        scoped.db.finish_query();
                        run
                    })
                } else {
                    client.db.begin_query(id, req_client, cancellation);
                    if !req.current_db.is_empty()
                        && !client
                            .db
                            .current_database()
                            .eq_ignore_ascii_case(&req.current_db)
                    {
                        let use_sql =
                            format!("USE {}", coordinator_sql::quote_identifier(&req.current_db));
                        if let Err(error) = client.db.execute(&use_sql) {
                            return refuse(peer, &error, max_message_size);
                        }
                    }
                    let scoped = ScopedShardIdentity::enter(
                        &mut client.db,
                        req.identity.as_ref(),
                        allow_identity_switch,
                        client.authenticated_as_node,
                        &client.access,
                        client.metastore.as_ref(),
                    );
                    let mut local_exec = ConnectionLocalExecutor::new(scoped.db);
                    nodes.execute_local_dag_scatter(&mut local_exec, &req)
                };
                match scatter_res {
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
            }
        }
        Ok(Request::TxBegin {
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
        }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.ensure_catalog_caught_up()
            {
                return refuse(peer, &err, max_message_size);
            }
            match client
                .dtx_hub
                .begin(gtx_id, read_only, current_db, idle_timeout_ms)
            {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxQuery {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            let id = QueryId::random();
            let _error_query = ErrorQueryContext::enter(id.to_string());
            let _activity = client
                .connection
                .as_ref()
                .map(|connection| connection.start_query(id));
            let db_opt = (!current_db.is_empty()).then_some(current_db);
            let allow_identity_switch = client.is_authorized_inter_node();
            let req_client = process_client_for_identity(
                &client.process_client,
                identity.as_ref(),
                allow_identity_switch,
            );
            let access = Arc::clone(&client.access);
            let metastore = client.metastore.clone();
            match client.dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
                let scoped = ScopedShardIdentity::enter(
                    conn,
                    identity.as_ref(),
                    allow_identity_switch,
                    true,
                    &access,
                    metastore.as_ref(),
                );
                scoped.db.begin_query(id, req_client, cancellation);
                let run = scoped.db.query_with_settings(sql, &settings);
                scoped.db.finish_query();
                run
            }) {
                Ok(res) => match result_response_with_limit(&res, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxSavepoint { gtx_id, op, name }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.savepoint(gtx_id, op, name) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxPrepare { gtx_id, timeout_ms }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.prepare(gtx_id, timeout_ms) {
                Ok(dirty) => tx_prepare_response(dirty),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxCommit { gtx_id }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.commit(gtx_id) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxAbort { gtx_id }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.abort(gtx_id) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::BackupShard(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed backup shard RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            match run_connection_shard_backup(&mut client.db, &req) {
                Ok(report) => match backup_shard_response(&report, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::RestoreShard(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed restore shard RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            match run_connection_shard_restore(&mut client.db, &req) {
                Ok(report) => match restore_shard_response(&report, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::SearchTermStats(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            let id = QueryId::random();
            let _error_query = ErrorQueryContext::enter(id.to_string());
            client
                .db
                .begin_query(id, client.process_client.clone(), cancellation);
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            let probes: Vec<(String, String)> = req
                .probes
                .iter()
                .map(|p| (p.column.clone(), p.query.clone()))
                .collect();
            match client
                .db
                .collect_bm25_term_stats(&req.database, &req.table, &probes)
            {
                Ok(stats) => {
                    let resp = SearchTermStatsResponse {
                        stats: stats
                            .into_iter()
                            .map(|opt| opt.map(Bm25TermStatsDto::from))
                            .collect(),
                    };
                    match search_term_stats_response(&resp, max_message_size) {
                        Ok(payload) => payload,
                        Err(err) => refuse(peer, &err, max_message_size),
                    }
                }
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::Hello { .. }) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "the session has already started"),
            max_message_size,
        ),
        Ok(_) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "unexpected request kind"),
            max_message_size,
        ),
        Err(error) => refuse(peer, &error, max_message_size),
    }
}
