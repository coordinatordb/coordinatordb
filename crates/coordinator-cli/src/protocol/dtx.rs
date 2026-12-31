/*!
 * Wire codecs for distributed two-phase commit (2PC) participant transaction RPCs.
 */

use super::session::{
    append_execution_identity, append_settings, decode_optional_execution_identity,
    decode_query_settings,
};
use super::wire::{
    decode_error, push_long_str, push_short_str, take_be_u64, take_be_u128, take_long_str,
    take_str_ref, take_u8, write_parts,
};
use super::{
    REQUEST_TX_ABORT, REQUEST_TX_BEGIN, REQUEST_TX_COMMIT, REQUEST_TX_INSERT, REQUEST_TX_PREPARE,
    REQUEST_TX_QUERY, REQUEST_TX_QUERY_STREAM, REQUEST_TX_SAVEPOINT, Request, STATUS_ERROR,
    STATUS_OK,
};
use coordinator::{Error, ErrorCode};
use coordinator_cluster::TxSavepointOp;
use std::io::{self, Write};

/** Send a [`REQUEST_TX_BEGIN`] frame enlisting a participant transaction for `gtx_id`. */
pub fn write_tx_begin_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    read_only: bool,
    current_db: &str,
    idle_timeout_ms: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(28 + current_db.len());
    payload.push(REQUEST_TX_BEGIN);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.push(u8::from(read_only));
    push_short_str(&mut payload, current_db);
    payload.extend_from_slice(&idle_timeout_ms.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_QUERY`] frame executing `sql` inside participant transaction `gtx_id`. */
pub fn write_tx_query_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + sql.len());
    payload.push(REQUEST_TX_QUERY);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, sql);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_QUERY_STREAM`] frame streaming `sql` inside participant transaction `gtx_id`. */
pub fn write_tx_query_stream_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + sql.len());
    payload.push(REQUEST_TX_QUERY_STREAM);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, sql);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_INSERT`] frame starting a streaming `INSERT` inside `gtx_id`. */
#[allow(clippy::too_many_arguments)]
pub fn write_tx_insert_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    current_db: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(48 + current_db.len() + prefix.len() + format.len());
    payload.push(REQUEST_TX_INSERT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    push_short_str(&mut payload, current_db);
    push_long_str(&mut payload, prefix);
    push_short_str(&mut payload, format);
    append_settings(&mut payload, settings)?;
    append_execution_identity(&mut payload, identity);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_SAVEPOINT`] frame inside `gtx_id`. */
pub fn write_tx_savepoint_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    op: TxSavepointOp,
    name: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(20 + name.len());
    payload.push(REQUEST_TX_SAVEPOINT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.push(op.code());
    push_short_str(&mut payload, name);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_PREPARE`] frame for Phase 1 of distributed 2PC. */
pub fn write_tx_prepare_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    timeout_ms: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(25);
    payload.push(REQUEST_TX_PREPARE);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    payload.extend_from_slice(&timeout_ms.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_COMMIT`] frame for Phase 3 (or 1PC) of distributed 2PC. */
pub fn write_tx_commit_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(17);
    payload.push(REQUEST_TX_COMMIT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_TX_ABORT`] frame aborting participant transaction `gtx_id`. */
pub fn write_tx_abort_with_limit(
    writer: &mut impl Write,
    gtx_id: u128,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(17);
    payload.push(REQUEST_TX_ABORT);
    payload.extend_from_slice(&gtx_id.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a successful [`REQUEST_TX_PREPARE`] response payload (`STATUS_OK` + `dirty` flag byte). */
pub fn tx_prepare_response(dirty: bool) -> Vec<u8> {
    vec![STATUS_OK, u8::from(dirty)]
}

/** Decode a [`REQUEST_TX_PREPARE`] response payload (`Ok(dirty)` or server error). */
pub fn decode_tx_prepare_response(payload: &[u8]) -> Result<bool, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 2 => Ok(payload[1] != 0),
        Some(STATUS_ERROR) => {
            if let Some((code_num, text)) = decode_error(&payload[1..]) {
                let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
                let message = text
                    .strip_prefix("CoordinatorDB::Exception [")
                    .and_then(|rest| rest.split_once("]: ").map(|(_, msg)| msg))
                    .unwrap_or(text);
                Err(Error::new(code, message.to_owned()))
            } else {
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    "invalid distributed tx prepare error response",
                ))
            }
        }
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid distributed tx prepare response",
        )),
    }
}

pub(super) fn decode_tx_begin(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
    let read_only = match take_u8(&mut r) {
        Some(0) => false,
        Some(1) => true,
        _ => return Err(invalid("invalid tx begin")),
    };
    let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
    let idle_timeout_ms = take_be_u64(&mut r).ok_or_else(|| invalid("invalid tx begin"))?;
    if !r.is_empty() {
        return Err(invalid("invalid tx begin"));
    }
    Ok(Request::TxBegin {
        gtx_id,
        read_only,
        current_db,
        idle_timeout_ms,
    })
}

pub(super) fn decode_tx_query(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
    let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
    let sql = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx query"))?;
    let (settings, mut tail) = decode_query_settings(r)?;
    let identity = decode_optional_execution_identity(&mut tail)?;
    if !tail.is_empty() {
        return Err(invalid("invalid tx query"));
    }
    Ok(Request::TxQuery {
        gtx_id,
        current_db,
        sql,
        settings,
        identity,
    })
}

pub(super) fn decode_tx_query_stream(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
    let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
    let sql = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx query stream"))?;
    let (settings, mut tail) = decode_query_settings(r)?;
    let identity = decode_optional_execution_identity(&mut tail)?;
    if !tail.is_empty() {
        return Err(invalid("invalid tx query stream"));
    }
    Ok(Request::TxQueryStream {
        gtx_id,
        current_db,
        sql,
        settings,
        identity,
    })
}

pub(super) fn decode_tx_insert(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
    let current_db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
    let prefix = take_long_str(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
    let format = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx insert"))?;
    let (settings, mut tail) = decode_query_settings(r)?;
    let identity = if tail.is_empty() {
        None
    } else {
        let id = decode_optional_execution_identity(&mut tail)?;
        if !tail.is_empty() {
            return Err(invalid("invalid tx insert"));
        }
        id
    };
    Ok(Request::TxInsert {
        gtx_id,
        current_db,
        prefix,
        format,
        settings,
        identity,
    })
}

pub(super) fn decode_tx_savepoint(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
    let op_code = take_u8(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
    let op = TxSavepointOp::from_code(op_code).ok_or_else(|| invalid("invalid tx savepoint"))?;
    let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid tx savepoint"))?;
    if !r.is_empty() {
        return Err(invalid("invalid tx savepoint"));
    }
    Ok(Request::TxSavepoint { gtx_id, op, name })
}

pub(super) fn decode_tx_prepare(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx prepare"))?;
    let timeout_ms = take_be_u64(&mut r).ok_or_else(|| invalid("invalid tx prepare"))?;
    if !r.is_empty() {
        return Err(invalid("invalid tx prepare"));
    }
    Ok(Request::TxPrepare { gtx_id, timeout_ms })
}

pub(super) fn decode_tx_commit(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx commit"))?;
    if !r.is_empty() {
        return Err(invalid("invalid tx commit"));
    }
    Ok(Request::TxCommit { gtx_id })
}

pub(super) fn decode_tx_abort(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let gtx_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid tx abort"))?;
    if !r.is_empty() {
        return Err(invalid("invalid tx abort"));
    }
    Ok(Request::TxAbort { gtx_id })
}
