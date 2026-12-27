/*!
 * The `memory.bin` encoding: an indexed immutable base followed by complete physical
 * deltas. A frame is decoded only when its recorded length is present in full.
 */

use std::sync::Arc;

use coordinator_blocks::{Method, read_block, write_block};
use coordinator_columns::ColumnBuffer;
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_types::{DataType, Error, Result};
use roaring::RoaringTreemap;

use crate::block::{Block, BlockRef, BlockSchema};
use crate::version::VersionChange;

const MAGIC: &[u8; 8] = b"CMEMORY\0";
const VERSION: u32 = 1;
pub const BASE_SIZE: usize = 64;
pub const INDEX_ENTRY_SIZE: u64 = 16;
pub const FRAME_HEADER_SIZE: usize = 16;

/** The immutable base's commit and the location of its journal and block index. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Base {
    pub journal: u64,
    pub commit: u64,
    pub next_block: u64,
    pub blocks: u64,
}

/** Encode a fixed header; only an unpublished temporary snapshot may rewrite it. */
pub fn base_header(
    table_id: u128,
    journal: u64,
    commit: u64,
    next_block: u64,
    blocks: u64,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(BASE_SIZE);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&[0; 4]);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&journal.to_le_bytes());
    out.extend_from_slice(&commit.to_le_bytes());
    out.extend_from_slice(&next_block.to_le_bytes());
    out.extend_from_slice(&blocks.to_le_bytes());
    out
}

/** The fixed initial header: no live blocks, commit zero, and the first block ID. */
pub fn empty_base(table_id: u128) -> Vec<u8> {
    base_header(table_id, BASE_SIZE as u64, 0, 1, 0)
}

/** Validate a base header and locate its index and journal, returning its embedded table UUID. */
pub fn read_base_any_uuid(bytes: &[u8]) -> Result<(u128, Base)> {
    if bytes.len() != BASE_SIZE || &bytes[..8] != MAGIC {
        return Err(Error::format("invalid Memory base header"));
    }
    if u32::from_le_bytes(bytes[8..12].try_into().unwrap_or_default()) != VERSION {
        return Err(Error::format(
            "unsupported Memory persistence format version",
        ));
    }
    if bytes[12..16] != [0; 4] {
        return Err(Error::format(
            "Memory persistence file has invalid reserved bytes",
        ));
    }
    let embedded_id = u128::from_be_bytes(bytes[16..32].try_into().unwrap_or_default());
    let base = Base {
        journal: u64::from_le_bytes(bytes[32..40].try_into().unwrap_or_default()),
        commit: u64::from_le_bytes(bytes[40..48].try_into().unwrap_or_default()),
        next_block: u64::from_le_bytes(bytes[48..56].try_into().unwrap_or_default()),
        blocks: u64::from_le_bytes(bytes[56..64].try_into().unwrap_or_default()),
    };
    let index = base
        .blocks
        .checked_mul(INDEX_ENTRY_SIZE)
        .and_then(|bytes| base.journal.checked_sub(bytes));
    if base.journal < BASE_SIZE as u64
        || index.is_none_or(|index| index < BASE_SIZE as u64)
        || base.next_block == 0
        || (base.blocks == 0 && base.commit == 0 && base.next_block != 1)
    {
        return Err(Error::format("invalid Memory base"));
    }
    Ok((embedded_id, base))
}

/** Validate a base header and locate its index and journal. */
pub fn read_base(bytes: &[u8], table_id: u128) -> Result<Base> {
    let (embedded_id, base) = read_base_any_uuid(bytes)?;
    if embedded_id != table_id {
        return Err(Error::format(
            "Memory persistence file has invalid reserved bytes or table UUID",
        ));
    }
    Ok(base)
}

fn put_u64(value: u64, out: &mut Vec<u8>) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn take_u64(input: &mut &[u8]) -> Result<u64> {
    let bytes = take(input, 8)?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap_or_default()))
}

fn put_string(value: &str, out: &mut Vec<u8>) {
    write_var_uint(value.len() as u64, out);
    out.extend_from_slice(value.as_bytes());
}

fn read_string<'a>(input: &mut &'a [u8]) -> Result<&'a str> {
    let len = usize::try_from(read_var_uint(input)?)
        .map_err(|_| Error::format("Memory string length is out of range"))?;
    let bytes = take(input, len)?;
    std::str::from_utf8(bytes).map_err(|_| Error::format("Memory schema name is not UTF-8"))
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        return Err(Error::format("Memory frame ends inside its payload"));
    }
    let (bytes, rest) = input.split_at(len);
    *input = rest;
    Ok(bytes)
}

fn write_block_ref(block: &BlockRef, out: &mut Vec<u8>) -> Result<()> {
    write_var_uint(block.id(), out);
    write_var_uint(block.block.rows, out);
    write_var_uint(block.block.schema.names.len() as u64, out);
    for (name, ty) in block
        .block
        .schema
        .names
        .iter()
        .zip(&block.block.schema.types)
    {
        put_string(name, out);
        put_string(&ty.to_string(), out);
    }
    write_var_uint(block.deleted, out);
    if let Some(removed) = &block.removed {
        for row in removed.iter() {
            write_var_uint(row, out);
        }
    }
    write_var_uint(block.block.columns.len() as u64, out);
    let rows = (0..u32::try_from(block.block.rows)
        .map_err(|_| Error::internal(format!("Memory block {} has too many rows", block.id())))?)
        .collect::<Vec<_>>();
    for column in &block.block.columns {
        let mut streams = vec![Vec::new(); coordinator_columns::streams(column.data_type()).len()];
        column.encode_streams(&rows, &mut streams)?;
        write_var_uint(streams.len() as u64, out);
        for stream in streams {
            let mut compressed = Vec::new();
            write_block(Method::Lz4, &stream, &mut compressed)?;
            write_var_uint(compressed.len() as u64, out);
            out.extend_from_slice(&compressed);
        }
    }
    Ok(())
}

fn read_block_ref(input: &mut &[u8]) -> Result<BlockRef> {
    let id = read_var_uint(input)?;
    let rows = read_var_uint(input)?;
    let row_count =
        usize::try_from(rows).map_err(|_| Error::format("Memory block is too large"))?;
    let schema_count = usize::try_from(read_var_uint(input)?)
        .map_err(|_| Error::format("Memory schema is too large"))?;
    let mut names = Vec::with_capacity(schema_count.min(input.len()));
    let mut types = Vec::with_capacity(schema_count.min(input.len()));
    for _ in 0..schema_count {
        names.push(read_string(input)?.to_owned());
        let name = read_string(input)?;
        let ty = DataType::from_name(name)
            .map_err(|e| Error::format(format!("invalid Memory column type: {}", e.message())))?;
        types.push(ty);
    }
    let deleted = read_var_uint(input)?;
    if deleted > rows || (rows != 0 && deleted == rows) {
        return Err(Error::format(
            "Memory journal has an invalid deleted row count",
        ));
    }
    let mut removed = RoaringTreemap::new();
    for _ in 0..deleted {
        let row = read_var_uint(input)?;
        if row >= rows || !removed.insert(row) {
            return Err(Error::format(
                "Memory journal has an out-of-range or duplicate deleted row index",
            ));
        }
    }
    let column_count = usize::try_from(read_var_uint(input)?)
        .map_err(|_| Error::format("Memory column count is out of range"))?;
    if column_count != schema_count {
        return Err(Error::format(
            "Memory block schema and column counts differ",
        ));
    }
    let mut columns = Vec::with_capacity(column_count);
    for ty in &types {
        let stream_count = usize::try_from(read_var_uint(input)?)
            .map_err(|_| Error::format("Memory stream count is out of range"))?;
        if stream_count != coordinator_columns::streams(ty).len() {
            return Err(Error::format("Memory column has the wrong stream count"));
        }
        let mut buffers = Vec::with_capacity(stream_count);
        for _ in 0..stream_count {
            let len = usize::try_from(read_var_uint(input)?)
                .map_err(|_| Error::format("Memory stream is too large"))?;
            let encoded = take(input, len)?;
            let mut decoded = Vec::new();
            let used = read_block(encoded, &mut decoded)?;
            if used != encoded.len() {
                return Err(Error::format("bytes follow a compressed Memory stream"));
            }
            buffers.push(decoded);
        }
        let mut slices = buffers.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let mut column = ColumnBuffer::new(ty);
        column.read_streams(row_count, &mut slices)?;
        if slices.iter().any(|input| !input.is_empty()) {
            return Err(Error::format("Memory column stream has trailing bytes"));
        }
        columns.push(Arc::new(column));
    }
    if deleted >= rows && rows != 0 {
        return Err(Error::format("Memory journal keeps a fully deleted block"));
    }
    let schema = Arc::new(BlockSchema { names, types });
    let block = Block::of_shared(id, schema, columns);
    if block.rows != rows {
        return Err(Error::format(
            "Memory block row count differs from its columns",
        ));
    }
    Ok(BlockRef {
        block: Arc::new(block),
        removed: (deleted != 0).then(|| Arc::new(removed)),
        deleted,
    })
}

/** Encode one independently readable snapshot block. */
pub fn encode_block(block: &BlockRef) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    write_block_ref(block, &mut out)?;
    Ok(out)
}

/** Decode exactly one independently readable snapshot block. */
pub fn decode_block(bytes: &[u8]) -> Result<BlockRef> {
    let mut input = bytes;
    let block = read_block_ref(&mut input)?;
    if !input.is_empty() {
        return Err(Error::format("bytes follow a MemoryStore snapshot block"));
    }
    Ok(block)
}

/** Append one complete journal frame for `change` at `commit`. */
pub fn encode_frame(commit: u64, change: &VersionChange) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    put_u64(0, &mut out);
    put_u64(commit, &mut out);
    put_u64(change.next_block, &mut out);
    write_var_uint(change.adds.len() as u64, &mut out);
    write_var_uint(change.replacements.len() as u64, &mut out);
    write_var_uint(change.removals.len() as u64, &mut out);
    for block in change.adds.iter().chain(&change.replacements) {
        write_block_ref(block, &mut out)?;
    }
    for &id in &change.removals {
        write_var_uint(id, &mut out);
    }
    let len = u64::try_from(out.len()).map_err(|_| Error::internal("Memory frame is too large"))?;
    out[..8].copy_from_slice(&len.to_le_bytes());
    Ok(out)
}

/** The result of looking at the bytes left in a journal. */
#[derive(Debug)]
pub enum Frame {
    Complete(VersionChange),
    Incomplete,
}

/** Read the length of a frame from its fixed prefix. */
pub fn frame_len(prefix: &[u8]) -> Result<u64> {
    if prefix.len() < FRAME_HEADER_SIZE {
        return Err(Error::format("Memory frame header is truncated"));
    }
    Ok(u64::from_le_bytes(
        prefix[..8].try_into().unwrap_or_default(),
    ))
}

/**
 * Decode a frame, or report that its final bytes are not all present. Errors in a complete
 * frame are corruption and are never reclassified as a crash-truncated tail.
 */
pub fn decode_frame(mut bytes: &[u8], expected_commit: u64) -> Result<Frame> {
    if bytes.len() < FRAME_HEADER_SIZE {
        return Ok(Frame::Incomplete);
    }
    let len = frame_len(bytes)?;
    if len < FRAME_HEADER_SIZE as u64 || len > bytes.len() as u64 {
        return Ok(Frame::Incomplete);
    }
    let len = usize::try_from(len).map_err(|_| Error::format("Memory frame is too large"))?;
    if len != bytes.len() {
        return Err(Error::format(
            "Memory frame decoder was not given exactly one frame",
        ));
    }
    let _recorded_len = take_u64(&mut bytes)?;
    let commit = take_u64(&mut bytes)?;
    if commit != expected_commit {
        return Err(Error::format(format!(
            "Memory journal commit {commit} does not follow the recovered sequence"
        )));
    }
    let next_block = take_u64(&mut bytes)?;
    let adds = usize::try_from(read_var_uint(&mut bytes)?)
        .map_err(|_| Error::format("Memory addition count is out of range"))?;
    let replacements = usize::try_from(read_var_uint(&mut bytes)?)
        .map_err(|_| Error::format("Memory replacement count is out of range"))?;
    let removals = usize::try_from(read_var_uint(&mut bytes)?)
        .map_err(|_| Error::format("Memory removal count is out of range"))?;
    let mut change = VersionChange {
        adds: Vec::with_capacity(adds.min(bytes.len())),
        replacements: Vec::with_capacity(replacements.min(bytes.len())),
        removals: Vec::with_capacity(removals.min(bytes.len())),
        next_block,
    };
    for _ in 0..adds {
        change.adds.push(read_block_ref(&mut bytes)?);
    }
    for _ in 0..replacements {
        change.replacements.push(read_block_ref(&mut bytes)?);
    }
    for _ in 0..removals {
        change.removals.push(read_var_uint(&mut bytes)?);
    }
    if !bytes.is_empty() {
        return Err(Error::format("bytes follow a Memory delta payload"));
    }
    Ok(Frame::Complete(change))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::Value;

    fn block(id: u64) -> BlockRef {
        let ty = DataType::from_name("Nullable(String)").unwrap();
        let mut column = ColumnBuffer::new(&ty);
        column.push(Value::string("x")).unwrap();
        column.push(Value::Null).unwrap();
        BlockRef::whole(Block::new(
            id,
            Arc::new(BlockSchema {
                names: vec!["s".into()],
                types: vec![ty],
            }),
            vec![column],
        ))
    }

    #[test]
    fn empty_base_is_checked() {
        let base = empty_base(17);
        assert_eq!(read_base(&base, 17).unwrap().journal, BASE_SIZE as u64);
        for error in [read_base(&base, 18), read_base(&base[..20], 17)] {
            assert_eq!(
                error.unwrap_err().error_code(),
                coordinator_types::ErrorCode::FormatError
            );
        }
    }

    #[test]
    fn frames_round_trip_and_classify_every_truncation() {
        let change = VersionChange {
            adds: vec![block(3)],
            replacements: Vec::new(),
            removals: vec![2],
            next_block: 4,
        };
        let frame = encode_frame(8, &change).unwrap();
        for cut in 0..frame.len() {
            assert!(matches!(
                decode_frame(&frame[..cut], 8).unwrap(),
                Frame::Incomplete
            ));
        }
        let Frame::Complete(decoded) = decode_frame(&frame, 8).unwrap() else {
            panic!("complete frame")
        };
        assert_eq!(decoded.adds[0].block.rows, 2);
        assert_eq!(decoded.removals, [2]);
        assert_eq!(
            decode_frame(&frame, 9).unwrap_err().error_code(),
            coordinator_types::ErrorCode::FormatError
        );
    }
}
