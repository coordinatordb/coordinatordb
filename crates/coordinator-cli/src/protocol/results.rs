/*!
 * Result-set and streaming query frame codecs: RowBinary row serialization,
 * [`ResultSet`] / [`Rows`] lazy cursors, and compressed columnar [`STATUS_STREAM_BLOCK`]
 * and RowBinary [`STATUS_STREAM_BATCH`] streaming frames.
 */

#[cfg(test)]
use super::MAX_FRAME;
use super::wire::{result_too_large, split_record, split_text, split_varint, write_varint};
use super::{
    STATUS_OK, STATUS_STREAM_BATCH, STATUS_STREAM_BLOCK, STATUS_STREAM_END, STATUS_STREAM_HEADER,
};
use coordinator::{DataType, Error, ErrorCode, QueryResult, Value};
use coordinator_columns::{
    Block, BlockSchema, WireCompression, decode_block_wire, encode_block_wire_chunked,
};
use coordinator_fileformat::value_codec;
use coordinator_memory::MemoryTracker;
use std::sync::Arc;

#[derive(Debug)]
struct RowBinaryLayout {
    types: Vec<DataType>,
}
impl RowBinaryLayout {
    fn new(types: &[DataType]) -> Self {
        Self {
            types: types.to_vec(),
        }
    }
    fn encode(&self, row: &[Value], out: &mut Vec<u8>) -> Result<(), Error> {
        if row.len() != self.types.len() {
            return Err(Error::internal(
                "Result row has a different number of columns",
            ));
        }
        for (ty, value) in self.types.iter().zip(row) {
            value_codec::write_value(ty, value, out)?;
        }
        Ok(())
    }
}

/**
 * Build the success response to a [`REQUEST_QUERY`]: [`STATUS_OK`] and the result
 * set of `result`.
 *
 * The body is the column count as a varint; for each column its name and its type's
 * canonical name (`Nullable(Int64)`, `DateTime('UTC')`), each as a varint byte length
 * and UTF-8; then each row as a varint byte length and its RowBinary values laid out
 * by the column types. A statement without a result set has zero columns and no rows.
 * Lengths use unsigned LEB128, and numbers use their type's fixed width, so
 * every value keeps its type: the client aligns numbers, prints a `Date` as a date,
 * and tells NULL from the text `'NULL'`.
 *
 * # Returns
 *
 * The payload.
 *
 * # Errors
 *
 * * [`ErrorCode::ResponseTooLarge`] (`result exceeds the 16 MiB response limit`) when
 *   the payload would exceed [`MAX_FRAME`]. The check runs after each row, so a huge
 *   result is abandoned early instead of being encoded in full.
 * * [`ErrorCode::InternalError`] when `result` has another number of types than
 *   columns, or a row holds a value that is not one of its column's type: the result's
 *   producer broke the [`QueryResult`] contract.
 *
 * # Examples
 *
 * ```text
 * result_response(SELECT 1 AS one)              -> Ok(00  01  03 "one" 05 "UInt8"  01 01)
 * result_response(CREATE TABLE t(x UInt8))     -> Ok(00  00)
 * ```
 */
#[cfg(test)]
pub fn result_response(result: &QueryResult) -> Result<Vec<u8>, Error> {
    result_response_with_limit(result, MAX_FRAME)
}

/** [`result_response`] with `max_message` as the payload ceiling. */
pub fn result_response_with_limit(
    result: &QueryResult,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if result.types.len() != result.columns.len() {
        return Err(Error::internal(format!(
            "a result of {} columns has {} types",
            result.columns.len(),
            result.types.len()
        )));
    }
    let names: Vec<String> = result.types.iter().map(DataType::to_string).collect();
    let header: usize = result
        .columns
        .iter()
        .zip(&names)
        .map(|(name, ty)| name.len() + ty.len() + 2)
        .sum();
    let mut payload = Vec::with_capacity((2 + header).min(max_message));
    payload.push(STATUS_OK);
    write_varint(result.columns.len() as u64, &mut payload);
    for (name, ty) in result.columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    let layout = RowBinaryLayout::new(&result.types);
    // The length prefix comes before the row, but the codec learns the length only
    // while encoding: each row goes through one reused buffer.
    let mut encoded = Vec::new();
    for row in &result.rows {
        encoded.clear();
        layout.encode(row, &mut encoded)?;
        write_varint(encoded.len() as u64, &mut payload);
        payload.extend_from_slice(&encoded);
        if payload.len() > max_message {
            return Err(Error::new(
                ErrorCode::ResponseTooLarge,
                result_too_large(max_message),
            ));
        }
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * A decoded result set: the body of a successful query response (see
 * [`result_response`]). The column names and the rows borrow from the payload.
 */
#[derive(Debug)]
pub struct ResultSet<'a> {
    /** The column names in `SELECT` order; empty for a statement without a result set. */
    pub columns: Vec<&'a str>,
    /** The type of each column, parallel to `columns`. */
    pub types: Vec<DataType>,
    /** The number of rows. */
    pub row_count: usize,
    /** The layout of the rows, by `types`. */
    layout: RowBinaryLayout,
    /** The encoded rows, each already checked by [`decode_result`]. */
    rows: &'a [u8],
}

impl<'a> ResultSet<'a> {
    /**
     * A cursor at the first row. Every call starts over, so a renderer can pass over
     * the rows more than once without keeping them decoded.
     *
     * # Examples
     *
     * ```text
     * let mut rows = result.rows();
     * let mut row = Vec::new();
     * while rows.next_into(&mut row) {
     *     // row.len() == result.columns.len(), row[i] a value of result.types[i]
     * }
     * ```
     */
    pub fn rows(&self) -> Rows<'_> {
        Rows {
            rest: self.rows,
            layout: &self.layout,
        }
    }
}

/** A cursor over the rows of a [`ResultSet`]. */
pub struct Rows<'a> {
    /** The rows not read yet. */
    rest: &'a [u8],
    /** The layout of the rows. */
    layout: &'a RowBinaryLayout,
}

impl Rows<'_> {
    /**
     * Decode the next row into `row`, replacing what it held.
     *
     * # Returns
     *
     * `true` with the row in `row`, which has one value per column; `false` after
     * the last row.
     */
    pub fn next_into(&mut self, row: &mut Vec<Value>) -> bool {
        let Some((encoded, rest)) = split_record(self.rest) else {
            return false;
        };
        *row = decode_row(self.layout, encoded).expect("decode_result checked every row");
        self.rest = rest;
        true
    }
}

/**
 * Decode the body of a successful query response (everything after the
 * [`STATUS_OK`] byte).
 *
 * Every row is checked here, once: its length prefix fits in the body, and it decodes
 * by the column types to one value per column. Reading the rows afterwards cannot
 * fail, so a renderer never stops halfway through its output.
 *
 * # Returns
 *
 * The result set, or `None` when the body is truncated, a name is not UTF-8, a type
 * name names no type this build knows, or a row is malformed or has another number
 * of values than there are columns.
 *
 * # Examples
 *
 * ```text
 * decode_result(b"\x01\x03one\x05UInt8\x02\x04\x01") -> Some(ResultSet { columns: ["one"], row_count: 1, .. })
 * decode_result(b"\x00")                              -> Some(ResultSet { columns: [], row_count: 0, .. })
 * decode_result(b"\x01\x03on")                        -> None
 * ```
 */
pub fn decode_result(body: &[u8]) -> Option<ResultSet<'_>> {
    let (count, mut rest) = split_varint(body)?;
    // Every column takes at least its two length bytes, so a corrupt count cannot
    // reserve more than the body holds.
    let mut columns = Vec::with_capacity(count.min(rest.len()));
    let mut types = Vec::with_capacity(count.min(rest.len()));
    for _ in 0..count {
        let (name, tail) = split_text(rest)?;
        let (ty, tail) = split_text(tail)?;
        columns.push(name);
        types.push(DataType::from_name(ty).ok()?);
        rest = tail;
    }
    let layout = RowBinaryLayout::new(&types);
    let rows = rest;
    let mut row_count = 0;
    while !rest.is_empty() {
        let (encoded, tail) = split_record(rest)?;
        decode_row(&layout, encoded)?;
        row_count += 1;
        rest = tail;
    }
    Some(ResultSet {
        columns,
        types,
        row_count,
        layout,
        rows,
    })
}

/** Target per-frame payload size when chunking streaming result batches (4 MiB). */
const STREAM_BATCH_TARGET_BYTES: usize = 4 * 1024 * 1024;

/** Build the opening [`STATUS_STREAM_HEADER`] frame advertising column names and types. */
pub fn stream_header_response(
    columns: &[String],
    types: &[DataType],
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if types.len() != columns.len() {
        return Err(Error::internal(format!(
            "a stream header of {} columns has {} types",
            columns.len(),
            types.len()
        )));
    }
    let names: Vec<String> = types.iter().map(DataType::to_string).collect();
    let mut payload = Vec::with_capacity(64);
    payload.push(STATUS_STREAM_HEADER);
    write_varint(columns.len() as u64, &mut payload);
    for (name, ty) in columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * Encode a columnar [`Block`] into one or more compressed [`STATUS_STREAM_BLOCK`] frames,
 * each strictly bounded by `max_message`, and pass each frame to `emit`.
 */
pub fn emit_stream_block_frames<F>(
    block: &Block,
    compression: WireCompression,
    max_message: usize,
    mut emit: F,
) -> Result<(), Error>
where
    F: FnMut(&[u8]) -> Result<(), Error>,
{
    if block.rows() == 0 {
        return Ok(());
    }
    let body_limit = max_message.saturating_sub(1).max(64);
    let mut frame = Vec::new();
    encode_block_wire_chunked(block, compression, body_limit, |wire| {
        frame.clear();
        frame.reserve(1 + wire.len());
        frame.push(STATUS_STREAM_BLOCK);
        frame.extend_from_slice(wire);
        emit(&frame)
    })
}

/** Decode the body of a [`STATUS_STREAM_BLOCK`] frame directly into a typed [`Block`]. */
pub fn decode_stream_block(
    schema: &Arc<BlockSchema>,
    body: &[u8],
    memory: &MemoryTracker,
) -> Result<Block, Error> {
    decode_block_wire(schema, body, memory)
}

/**
 * Encode `rows` into one or more [`STATUS_STREAM_BATCH`] frames, each strictly bounded by
 * `max_message`, and pass each frame to `emit`.
 */
#[allow(dead_code)]
pub fn emit_stream_batch_frames<F>(
    types: &[DataType],
    rows: &[Vec<Value>],
    max_message: usize,
    mut emit: F,
) -> Result<(), Error>
where
    F: FnMut(&[u8]) -> Result<(), Error>,
{
    if rows.is_empty() {
        return Ok(());
    }
    let chunk_limit = max_message.clamp(1024, STREAM_BATCH_TARGET_BYTES);
    let layout = RowBinaryLayout::new(types);
    let mut payload = Vec::with_capacity(chunk_limit.min(64 * 1024));
    payload.push(STATUS_STREAM_BATCH);
    let mut encoded = Vec::new();
    let mut len_prefix = Vec::new();

    for row in rows {
        encoded.clear();
        layout.encode(row, &mut encoded)?;
        len_prefix.clear();
        write_varint(encoded.len() as u64, &mut len_prefix);
        let row_bytes = len_prefix.len() + encoded.len();
        if 1 + row_bytes > max_message {
            return Err(Error::new(
                ErrorCode::ResponseTooLarge,
                result_too_large(max_message),
            ));
        }
        if payload.len() > 1 && payload.len() + row_bytes > chunk_limit {
            emit(&payload)?;
            payload.clear();
            payload.push(STATUS_STREAM_BATCH);
        }
        payload.extend_from_slice(&len_prefix);
        payload.extend_from_slice(&encoded);
    }

    if payload.len() > 1 {
        emit(&payload)?;
    }
    Ok(())
}

/** Build the closing [`STATUS_STREAM_END`] frame marking clean EOF of a streaming query. */
pub fn stream_end_response() -> Vec<u8> {
    vec![STATUS_STREAM_END]
}

/** Decode the body of a [`STATUS_STREAM_HEADER`] frame (everything after the status byte). */
pub fn decode_stream_header(body: &[u8]) -> Option<(Vec<String>, Vec<DataType>)> {
    let (count, mut rest) = split_varint(body)?;
    let mut columns = Vec::with_capacity(count.min(rest.len()));
    let mut types = Vec::with_capacity(count.min(rest.len()));
    for _ in 0..count {
        let (name, tail) = split_text(rest)?;
        let (ty, tail) = split_text(tail)?;
        columns.push(name.to_owned());
        types.push(DataType::from_name(ty).ok()?);
        rest = tail;
    }
    if !rest.is_empty() {
        return None;
    }
    Some((columns, types))
}

/** Decode the body of a [`STATUS_STREAM_BATCH`] frame using the stream's column `types`. */
pub fn decode_stream_batch(body: &[u8], types: &[DataType]) -> Option<Vec<Vec<Value>>> {
    let layout = RowBinaryLayout::new(types);
    let mut rest = body;
    let mut rows = Vec::new();
    while !rest.is_empty() {
        let (encoded, tail) = split_record(rest)?;
        rows.push(decode_row(&layout, encoded)?);
        rest = tail;
    }
    Some(rows)
}

/**
 * The values of the encoded row `encoded`, one per column of `layout`, or `None` when
 * it does not decode or stores another number of columns.
 */
fn decode_row(layout: &RowBinaryLayout, encoded: &[u8]) -> Option<Vec<Value>> {
    let mut rest = encoded;
    let mut row = Vec::with_capacity(layout.types.len());
    for ty in &layout.types {
        row.push(value_codec::read_value(ty, &mut rest).ok()?);
    }
    rest.is_empty().then_some(row)
}
