/*!
 * Streaming formatted and binary `INSERT` ingestion over the native wire protocol.
 */

use super::admission::Permit;
use super::connection::{ClientSession, ScopedShardIdentity, process_client_for_identity};
use super::{refuse, reject};
use crate::cluster_transport::ConnectionLocalExecutor;
use crate::log::QueryId;
use crate::protocol::{
    Request, decode_request, read_frame_with_limit_async, result_response_with_limit,
};
use crate::tls::AsyncServerStream;
use coordinator::{
    Connection, Error, ErrorCode, ErrorQueryContext, QueryCancellation, QueryResult,
};
use coordinator_cluster::{StreamingInsertTarget, is_transport_error};
use coordinator_fileformat::format::{InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputRecord, RecordDecoder};
use std::io;
use std::time::Instant;
use tokio::sync::mpsc as async_mpsc;

pub(super) async fn drain_insert_async(
    stream: &mut AsyncServerStream,
    max_message_size: usize,
) -> io::Result<()> {
    while let Some(frame) = read_frame_with_limit_async(stream, max_message_size).await? {
        if matches!(decode_request(&frame), Ok(Request::InsertEnd)) {
            break;
        }
    }
    Ok(())
}

pub(super) fn drain_insert_channel(rx: &mut async_mpsc::Receiver<Vec<u8>>) {
    while let Some(frame) = rx.blocking_recv() {
        if matches!(decode_request(&frame), Ok(Request::InsertEnd)) {
            break;
        }
    }
}

pub(crate) enum InsertDecoder {
    Records(Box<RecordDecoder>),
    Binary,
}

impl InsertDecoder {
    pub(crate) fn new(format: &str) -> coordinator::Result<Self> {
        let format = InputFormat::resolve(format)?;
        if format.uses_binary_input() {
            return Ok(Self::Binary);
        }
        match format.kind() {
            InputKind::Rows { .. } => Ok(Self::Records(Box::new(RecordDecoder::new(
                format,
                InputConfig::default(),
            )))),
            InputKind::Arrow | InputKind::Parquet => Err(coordinator::Error::new(
                coordinator::ErrorCode::UnsupportedFeature,
                "Block input requires its dedicated INSERT adapter",
            )),
            InputKind::BinaryBlocks | InputKind::Npy | InputKind::Xlsx => {
                unreachable!("binary input returned above")
            }
        }
    }

    pub(crate) fn push(&mut self, data: &[u8]) -> coordinator::Result<Vec<InputRecord>> {
        match self {
            Self::Records(decoder) => decoder.push(data),
            Self::Binary => Ok(Vec::new()),
        }
    }

    pub(crate) fn finish(&mut self) -> coordinator::Result<Vec<InputRecord>> {
        match self {
            Self::Records(decoder) => decoder.finish(),
            Self::Binary => Ok(Vec::new()),
        }
    }

    pub(crate) fn is_binary(&self) -> bool {
        matches!(self, Self::Binary)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_insert(
    frames: &mut async_mpsc::Receiver<Vec<u8>>,
    client: &mut ClientSession,
    peer: &str,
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
    let started = Instant::now();

    let insert_sql = format!("{prefix} FORMAT {format}");
    if *local_only
        && let Some(nodes) = nodes.as_ref()
        && let Err(err) = nodes.ensure_catalog_caught_up()
    {
        db.record_query_log_error(&insert_sql, "Insert", &err);
        return Ok(refuse(peer, &err, max_message_size));
    }

    let mut coord_gov: Option<coordinator::CoordinatorGovernance> = None;
    if !*local_only && let Some(nodes) = nodes.as_ref() {
        let gov = match db.begin_coordinator_governance(settings, None) {
            Ok(gov) => gov,
            Err(error) => {
                drain_insert_channel(frames);
                db.record_query_log_error(&insert_sql, "Insert", &error);
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    false,
                    Some(error.error_code()),
                    started.elapsed(),
                );
                return Ok(reject(&error, max_message_size, |_| {}));
            }
        };
        let target = {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            nodes.begin_streaming_insert(&mut local_exec, prefix, format, settings)
        };
        match target {
            Ok(StreamingInsertTarget::Remote {
                member,
                stream: remote,
            }) => {
                let mut remote = Some(remote);
                let mut failure: Option<Error> = None;
                let mut total_bytes = 0u64;
                loop {
                    let Some(frame) = frames.blocking_recv() else {
                        let cancelled = Error::new(
                            ErrorCode::QueryWasCancelled,
                            "client closed the connection during INSERT",
                        );
                        db.finish_coordinator_governance(
                            gov,
                            0,
                            Some(ErrorCode::QueryWasCancelled),
                        );
                        db.record_external_query_log(
                            started.elapsed(),
                            &insert_sql,
                            "Insert",
                            settings,
                            0,
                            0,
                            total_bytes,
                            Err(&cancelled),
                        );
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "client closed the connection during INSERT",
                        ));
                    };
                    match decode_request(&frame) {
                        Ok(Request::InsertData(data)) if failure.is_none() => {
                            total_bytes = total_bytes.saturating_add(data.len() as u64);
                            if let Some(remote_stream) = remote.as_mut()
                                && let Err(error) = remote_stream.send_chunk(data)
                            {
                                if is_transport_error(&error) {
                                    nodes.mark_remote_offline(&member, &error);
                                }
                                failure = Some(error);
                            }
                        }
                        Ok(Request::InsertData(_)) => {}
                        Ok(Request::InsertEnd) => {
                            if failure.is_none()
                                && let Some(remote_stream) = remote.take()
                            {
                                match remote_stream.finish() {
                                    Ok(()) => {
                                        nodes.note_remote_written_bytes(&member, total_bytes);
                                    }
                                    Err(error) => {
                                        if is_transport_error(&error) {
                                            nodes.mark_remote_offline(&member, &error);
                                        }
                                        failure = Some(error);
                                    }
                                }
                            }
                            if failure.is_some()
                                && let Some(gtx) = db.active_dtx_id()
                            {
                                nodes.dtx_manager().mark_aborted(gtx);
                            }
                            let elapsed = started.elapsed();
                            let (success, error_code) = match &failure {
                                Some(error) => (false, Some(error.error_code())),
                                None => (true, None),
                            };
                            db.finish_coordinator_governance(gov, 0, error_code);
                            db.record_external_query_log(
                                elapsed,
                                &insert_sql,
                                "Insert",
                                settings,
                                0,
                                0,
                                total_bytes,
                                failure.as_ref().map_or(Ok(()), Err),
                            );
                            crate::audit::query(
                                "native", user, peer, id, "Insert", success, error_code, elapsed,
                            );
                            return Ok(match failure {
                                Some(error) => reject(&error, max_message_size, |_| {}),
                                None => result_response_with_limit(
                                    &QueryResult {
                                        columns: Vec::new(),
                                        types: Vec::new(),
                                        rows: Vec::new(),
                                    },
                                    max_message_size,
                                )
                                .unwrap_or_else(|error| reject(&error, max_message_size, |_| {})),
                            });
                        }
                        Ok(_) => {
                            failure.get_or_insert_with(|| {
                                Error::new(ErrorCode::ProtocolError, "expected INSERT data or end")
                            });
                        }
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }
            }
            Ok(StreamingInsertTarget::Local) => {
                coord_gov = Some(gov);
            }
            Err(error) => {
                if let Some(gtx) = db.active_dtx_id() {
                    nodes.dtx_manager().mark_aborted(gtx);
                }
                db.finish_coordinator_governance(gov, 0, Some(error.error_code()));
                drain_insert_channel(frames);
                db.record_query_log_error(&insert_sql, "Insert", &error);
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    false,
                    Some(error.error_code()),
                    started.elapsed(),
                );
                return Ok(reject(&error, max_message_size, |_| {}));
            }
        }
    }

    let mut decoder = InsertDecoder::new(format);
    let mut local_total_bytes = 0u64;
    let mut failure = match &decoder {
        Ok(decoder) if decoder.is_binary() => {
            match db.query_batch_bytes_with_settings(prefix, format, &[], settings, false) {
                Err(error) if error.error_code() == ErrorCode::UnsupportedFeature => None,
                Err(error) => Some(error),
                Ok(_) => None,
            }
        }
        Ok(_) => {
            match db.query_batch_raw_records_with_settings(prefix, format, &[], settings, false) {
                Err(error) if error.error_code() == ErrorCode::UnsupportedFeature => None,
                Err(error) => Some(error),
                Ok(_) => None,
            }
        }
        Err(error) => Some(error.clone()),
    };
    let mut rows = Vec::new();
    let mut batch_bytes = 0usize;
    loop {
        let Some(frame) = frames.blocking_recv() else {
            db.abort_batch();
            if let Some(gov) = coord_gov.take() {
                db.finish_coordinator_governance(gov, 0, Some(ErrorCode::QueryWasCancelled));
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "client closed the connection during INSERT",
            ));
        };
        match decode_request(&frame) {
            Ok(Request::InsertData(data)) if failure.is_none() => {
                local_total_bytes = local_total_bytes.saturating_add(data.len() as u64);
                if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                    if let Err(error) =
                        db.query_batch_bytes_with_settings(prefix, format, data, settings, false)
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
                        if let Err(error) =
                            db.query_batch_bytes_with_settings(prefix, format, &[], settings, true)
                        {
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
                if let Some(error) = failure.as_ref() {
                    db.abort_batch_with_error(prefix, format, error);
                    if !*local_only
                        && let Some(nodes) = nodes.as_ref()
                        && let Some(gtx) = db.active_dtx_id()
                    {
                        nodes.dtx_manager().mark_aborted(gtx);
                    }
                } else if !*local_only && let Some(nodes) = nodes.as_ref() {
                    nodes.note_local_written_bytes(local_total_bytes);
                }
                let (success, error_code) = match &failure {
                    Some(error) => (false, Some(error.error_code())),
                    None => (true, None),
                };
                if let Some(gov) = coord_gov.take() {
                    db.finish_coordinator_governance(gov, 0, error_code);
                }
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    success,
                    error_code,
                    started.elapsed(),
                );
                return Ok(match failure {
                    Some(error) => reject(&error, max_message_size, |_| {}),
                    None => result_response_with_limit(
                        &QueryResult {
                            columns: Vec::new(),
                            types: Vec::new(),
                            rows: Vec::new(),
                        },
                        max_message_size,
                    )
                    .unwrap_or_else(|error| reject(&error, max_message_size, |_| {})),
                });
            }
            Ok(_) => {
                failure.get_or_insert_with(|| {
                    Error::new(ErrorCode::ProtocolError, "expected INSERT data or end")
                });
            }
            Err(error) => {
                failure.get_or_insert(error);
            }
        };
    }
}

pub(crate) fn append_insert_rows(
    db: &mut Connection,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    rows: &mut Vec<InputRecord>,
    batch_bytes: &mut usize,
    decoded: Vec<InputRecord>,
) -> coordinator::Result<()> {
    for row in decoded {
        let row_bytes = row.byte_len();
        if rows.len() >= 1000 || (*batch_bytes > 0 && *batch_bytes + row_bytes > 1_000_000) {
            flush_insert_rows(db, prefix, format, settings, rows, false)?;
            *batch_bytes = 0;
        }
        *batch_bytes += row_bytes + 1;
        rows.push(row);
    }
    Ok(())
}

pub(crate) fn flush_insert_rows(
    db: &mut Connection,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    rows: &mut Vec<InputRecord>,
    finish: bool,
) -> coordinator::Result<()> {
    if rows.is_empty() && !finish {
        return Ok(());
    }
    let result = db.query_batch_raw_records_with_settings(prefix, format, rows, settings, finish);
    rows.clear();
    result.map(|_| ())
}
