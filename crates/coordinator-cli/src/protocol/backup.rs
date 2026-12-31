/*!
 * Wire codecs for cluster shard backup, restore, and backup cancellation RPCs.
 */

use super::wire::{decode_wire_error, push_short_str, result_too_large, take_str_ref, write_parts};
use super::{
    REQUEST_BACKUP_SHARD, REQUEST_KILL_BACKUP, REQUEST_RESTORE_SHARD, Request, STATUS_ERROR,
    STATUS_OK,
};
use coordinator::{Error, ErrorCode};
use coordinator_cluster::{
    ShardBackupRequest, ShardBackupResult, ShardRestoreRequest, ShardRestoreResult,
};
use std::io::{self, Write};

/** Send a [`REQUEST_BACKUP_SHARD`] frame executing one shard's portion of a cluster backup. */
pub fn write_backup_shard_with_limit(
    writer: &mut impl Write,
    req: &ShardBackupRequest,
    max_message: usize,
) -> io::Result<()> {
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_BACKUP_SHARD];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_RESTORE_SHARD`] frame executing one shard's portion of a cluster restore. */
pub fn write_restore_shard_with_limit(
    writer: &mut impl Write,
    req: &ShardRestoreRequest,
    max_message: usize,
) -> io::Result<()> {
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_RESTORE_SHARD];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_KILL_BACKUP`] frame cancelling an active backup/restore job on a shard. */
pub fn write_kill_backup_with_limit(
    writer: &mut impl Write,
    backup_id: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(3 + backup_id.len());
    payload.push(REQUEST_KILL_BACKUP);
    push_short_str(&mut payload, backup_id);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a successful [`REQUEST_BACKUP_SHARD`] JSON response payload. */
pub fn backup_shard_response(
    report: &ShardBackupResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    let json = serde_json::to_vec(report)
        .map_err(|err| Error::internal(format!("failed encoding shard backup response: {err}")))?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/** Decode a [`REQUEST_BACKUP_SHARD`] JSON response payload (`Ok(report)` or server error). */
pub fn decode_backup_shard_response(payload: &[u8]) -> Result<ShardBackupResult, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => serde_json::from_slice(&payload[1..]).map_err(|err| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("invalid shard backup response payload: {err}"),
            )
        }),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "shard backup")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid shard backup response",
        )),
    }
}

/** Encode a successful [`REQUEST_RESTORE_SHARD`] JSON response payload. */
pub fn restore_shard_response(
    report: &ShardRestoreResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    let json = serde_json::to_vec(report)
        .map_err(|err| Error::internal(format!("failed encoding shard restore response: {err}")))?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/** Decode a [`REQUEST_RESTORE_SHARD`] JSON response payload (`Ok(report)` or server error). */
pub fn decode_restore_shard_response(payload: &[u8]) -> Result<ShardRestoreResult, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => serde_json::from_slice(&payload[1..]).map_err(|err| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("invalid shard restore response payload: {err}"),
            )
        }),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "shard restore")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid shard restore response",
        )),
    }
}

/** Encode a successful [`REQUEST_KILL_BACKUP`] response (`STATUS_OK` + `cancelled` byte). */
pub fn kill_backup_response(cancelled: bool) -> Vec<u8> {
    vec![STATUS_OK, u8::from(cancelled)]
}

/** Decode a [`REQUEST_KILL_BACKUP`] response (`Ok(cancelled)` or server error). */
pub fn decode_kill_backup_response(payload: &[u8]) -> Result<bool, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 2 => Ok(payload[1] != 0),
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "kill backup")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid kill backup response",
        )),
    }
}

pub(super) fn decode_backup_shard(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let req: ShardBackupRequest =
        serde_json::from_slice(body).map_err(|_| invalid("invalid backup shard request"))?;
    Ok(Request::BackupShard(Box::new(req)))
}

pub(super) fn decode_restore_shard(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let req: ShardRestoreRequest =
        serde_json::from_slice(body).map_err(|_| invalid("invalid restore shard request"))?;
    Ok(Request::RestoreShard(Box::new(req)))
}

pub(super) fn decode_kill_backup(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let backup_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid kill backup"))?;
    if !r.is_empty() {
        return Err(invalid("invalid kill backup"));
    }
    Ok(Request::KillBackup { backup_id })
}
