/*!
 * Wire codecs for primary-to-replica log shipping, shared-bucket remote blob
 * references, and online snapshot bootstrap.
 */

use super::wire::{
    push_short_str, read_short_str, take_be_u32, take_be_u64, take_be_u128, take_byte,
    take_str_ref, write_parts,
};
use super::{
    REQUEST_REPL_BLOB_REF, REQUEST_REPL_BOOTSTRAP_BEGIN, REQUEST_REPL_BOOTSTRAP_END,
    REQUEST_REPL_BOOTSTRAP_FILE, REQUEST_REPL_CHUNK, REQUEST_REPL_COMMIT, REQUEST_REPL_ENTRY,
    REQUEST_REPL_HANDSHAKE, Request, STATUS_OK,
};
use coordinator::{Error, ErrorCode};
use std::io::{self, Write};

/** Replica handshake reply decoded from a [`REQUEST_REPL_HANDSHAKE`] response. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplHandshakeReply {
    pub replica_id: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub needs_bootstrap: bool,
}

/** Send a [`REQUEST_REPL_HANDSHAKE`] frame. */
pub fn write_repl_handshake(
    writer: &mut impl Write,
    shard_id: &str,
    primary_id: &str,
    epoch: u64,
    head_lsn: u64,
    min_lsn: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(32 + shard_id.len() + primary_id.len());
    body.push(REQUEST_REPL_HANDSHAKE);
    push_short_str(&mut body, shard_id);
    push_short_str(&mut body, primary_id);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&head_lsn.to_be_bytes());
    body.extend_from_slice(&min_lsn.to_be_bytes());
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a [`STATUS_OK`] response to [`REQUEST_REPL_HANDSHAKE`]. */
pub fn repl_handshake_response(reply: &ReplHandshakeReply) -> Vec<u8> {
    let mut out = Vec::with_capacity(24 + reply.replica_id.len());
    out.push(STATUS_OK);
    push_short_str(&mut out, &reply.replica_id);
    out.extend_from_slice(&reply.epoch.to_be_bytes());
    out.extend_from_slice(&reply.applied_lsn.to_be_bytes());
    out.push(u8::from(reply.needs_bootstrap));
    out
}

/** Decode the body after [`STATUS_OK`] of a [`REQUEST_REPL_HANDSHAKE`] response. */
pub fn decode_repl_handshake_response(mut body: &[u8]) -> Option<ReplHandshakeReply> {
    let replica_id = read_short_str(&mut body)?;
    let epoch = take_be_u64(&mut body)?;
    let applied_lsn = take_be_u64(&mut body)?;
    let needs_bootstrap = take_byte(&mut body)? != 0;
    if !body.is_empty() {
        return None;
    }
    Some(ReplHandshakeReply {
        replica_id,
        epoch,
        applied_lsn,
        needs_bootstrap,
    })
}

/** Send a [`REQUEST_REPL_ENTRY`] frame. */
pub fn write_repl_entry(
    writer: &mut impl Write,
    epoch: u64,
    lsn: u64,
    ack_durable: bool,
    has_files: bool,
    entry_bytes: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(18);
    hdr.push(REQUEST_REPL_ENTRY);
    hdr.extend_from_slice(&epoch.to_be_bytes());
    hdr.extend_from_slice(&lsn.to_be_bytes());
    let flags = u8::from(ack_durable) | (u8::from(has_files) << 1);
    hdr.push(flags);
    write_parts(
        writer,
        &[&hdr, entry_bytes],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_CHUNK`] frame. */
#[allow(clippy::too_many_arguments)]
pub fn write_repl_chunk(
    writer: &mut impl Write,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    offset: u64,
    total_len: u64,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(40 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_CHUNK);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    hdr.extend_from_slice(&offset.to_be_bytes());
    hdr.extend_from_slice(&total_len.to_be_bytes());
    write_parts(
        writer,
        &[&hdr, data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BLOB_REF`] frame for zero-copy shared-bucket replication. */
pub fn write_repl_blob_ref(
    writer: &mut impl Write,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    blob_ref: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(24 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_BLOB_REF);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    write_parts(
        writer,
        &[&hdr, blob_ref],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Encode a [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) into compact binary wire bytes. */
pub fn encode_remote_blob_ref(blob: &coordinator_files::RemoteBlobRef) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        32 + blob.bucket_identity.len() + blob.disk_name.len() + blob.remote_key.len(),
    );
    push_short_str(&mut out, &blob.bucket_identity);
    push_short_str(&mut out, &blob.disk_name);
    out.extend_from_slice(&blob.blob_id.to_be_bytes());
    push_short_str(&mut out, &blob.remote_key);
    out.extend_from_slice(&blob.size.to_be_bytes());
    out.extend_from_slice(&blob.crc32c.to_be_bytes());
    out
}

/** Decode a [`RemoteBlobRef`](coordinator_files::RemoteBlobRef) from compact binary wire bytes. */
pub fn decode_remote_blob_ref(mut body: &[u8]) -> Option<coordinator_files::RemoteBlobRef> {
    let bucket_identity = take_str_ref(&mut body)?.to_owned();
    let disk_name = take_str_ref(&mut body)?.to_owned();
    let blob_id = take_be_u128(&mut body)?;
    let remote_key = take_str_ref(&mut body)?.to_owned();
    let size = take_be_u64(&mut body)?;
    let crc32c = take_be_u32(&mut body)?;
    if !body.is_empty() {
        return None;
    }
    Some(coordinator_files::RemoteBlobRef {
        bucket_identity,
        disk_name,
        blob_id,
        remote_key,
        size,
        crc32c,
    })
}

/** Send a [`REQUEST_REPL_COMMIT`] frame. */
pub fn write_repl_commit(
    writer: &mut impl Write,
    epoch: u64,
    lsn: u64,
    ack_durable: bool,
    sha256: &[u8; 32],
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(50);
    body.push(REQUEST_REPL_COMMIT);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&lsn.to_be_bytes());
    body.push(u8::from(ack_durable));
    body.extend_from_slice(sha256);
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

/** Encode a [`STATUS_OK`] replication ACK `(epoch, acked_lsn)`. */
pub fn repl_ack_response(epoch: u64, acked_lsn: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(STATUS_OK);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.extend_from_slice(&acked_lsn.to_be_bytes());
    out
}

/** Decode `(epoch, acked_lsn)` from the body after [`STATUS_OK`] of a replication ACK. */
pub fn decode_repl_ack(mut body: &[u8]) -> Option<(u64, u64)> {
    let epoch = take_be_u64(&mut body)?;
    let acked_lsn = take_be_u64(&mut body)?;
    if !body.is_empty() {
        return None;
    }
    Some((epoch, acked_lsn))
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_BEGIN`] frame. */
pub fn write_repl_bootstrap_begin(
    writer: &mut impl Write,
    shard_id: &str,
    epoch: u64,
    snapshot_lsn: u64,
    catalog_blob: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(20 + shard_id.len());
    hdr.push(REQUEST_REPL_BOOTSTRAP_BEGIN);
    push_short_str(&mut hdr, shard_id);
    hdr.extend_from_slice(&epoch.to_be_bytes());
    hdr.extend_from_slice(&snapshot_lsn.to_be_bytes());
    write_parts(
        writer,
        &[&hdr, catalog_blob],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_FILE`] frame. */
#[allow(clippy::too_many_arguments)]
pub fn write_repl_bootstrap_file(
    writer: &mut impl Write,
    kind: u8,
    table_id: u128,
    part_name: &str,
    rel_path: &str,
    offset: u64,
    total_len: u64,
    finish_part: bool,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut hdr = Vec::with_capacity(42 + part_name.len() + rel_path.len());
    hdr.push(REQUEST_REPL_BOOTSTRAP_FILE);
    hdr.push(kind);
    hdr.extend_from_slice(&table_id.to_be_bytes());
    push_short_str(&mut hdr, part_name);
    push_short_str(&mut hdr, rel_path);
    hdr.extend_from_slice(&offset.to_be_bytes());
    hdr.extend_from_slice(&total_len.to_be_bytes());
    hdr.push(u8::from(finish_part));
    write_parts(
        writer,
        &[&hdr, data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_REPL_BOOTSTRAP_END`] frame. */
pub fn write_repl_bootstrap_end(
    writer: &mut impl Write,
    epoch: u64,
    snapshot_lsn: u64,
    sha256: &[u8; 32],
    max_message: usize,
) -> io::Result<()> {
    let mut body = Vec::with_capacity(49);
    body.push(REQUEST_REPL_BOOTSTRAP_END);
    body.extend_from_slice(&epoch.to_be_bytes());
    body.extend_from_slice(&snapshot_lsn.to_be_bytes());
    body.extend_from_slice(sha256);
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, max_message)
}

pub(super) fn decode_repl_handshake(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let shard_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
    let primary_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
    let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
    let head_lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
    let min_lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl handshake"))?;
    if !r.is_empty() {
        return Err(invalid("invalid repl handshake"));
    }
    Ok(Request::ReplHandshake {
        shard_id,
        primary_id,
        epoch,
        head_lsn,
        min_lsn,
    })
}

pub(super) fn decode_repl_entry(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
    let lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
    let flags = take_byte(&mut r).ok_or_else(|| invalid("invalid repl entry"))?;
    Ok(Request::ReplEntry {
        epoch,
        lsn,
        ack_durable: (flags & 0x01) != 0,
        has_files: (flags & 0x02) != 0,
        entry_bytes: r,
    })
}

pub(super) fn decode_repl_chunk(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let table_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
    let part_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
    let rel_path = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
    let offset = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
    let total_len = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl chunk"))?;
    Ok(Request::ReplChunk {
        table_id,
        part_name,
        rel_path,
        offset,
        total_len,
        data: r,
    })
}

pub(super) fn decode_repl_blob_ref(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let table_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
    let part_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
    let rel_path = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl blob ref"))?;
    Ok(Request::ReplBlobRef {
        table_id,
        part_name,
        rel_path,
        blob_ref: r,
    })
}

pub(super) fn decode_repl_commit(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl commit"))?;
    let lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl commit"))?;
    let ack_durable = take_byte(&mut r).ok_or_else(|| invalid("invalid repl commit"))? != 0;
    let sha256: [u8; 32] = r.try_into().map_err(|_| invalid("invalid repl commit"))?;
    Ok(Request::ReplCommit {
        epoch,
        lsn,
        ack_durable,
        sha256,
    })
}

pub(super) fn decode_repl_bootstrap_begin(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let shard_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
    let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
    let snapshot_lsn =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap begin"))?;
    Ok(Request::ReplBootstrapBegin {
        shard_id,
        epoch,
        snapshot_lsn,
        catalog_blob: r,
    })
}

pub(super) fn decode_repl_bootstrap_file(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let kind = take_byte(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let table_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let part_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let rel_path = take_str_ref(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let offset = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let total_len = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))?;
    let finish_part = take_byte(&mut r).ok_or_else(|| invalid("invalid repl bootstrap file"))? != 0;
    Ok(Request::ReplBootstrapFile {
        kind,
        table_id,
        part_name,
        rel_path,
        offset,
        total_len,
        finish_part,
        data: r,
    })
}

pub(super) fn decode_repl_bootstrap_end(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let epoch = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap end"))?;
    let snapshot_lsn = take_be_u64(&mut r).ok_or_else(|| invalid("invalid repl bootstrap end"))?;
    let sha256: [u8; 32] = r
        .try_into()
        .map_err(|_| invalid("invalid repl bootstrap end"))?;
    Ok(Request::ReplBootstrapEnd {
        epoch,
        snapshot_lsn,
        sha256,
    })
}
