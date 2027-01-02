/*!
 * Compressed columnar wire codec for [`Block`] values exchanged between cluster nodes.
 *
 * Encodes every materialized [`Column`] directly from its typed [`ColumnBuffer`] streams
 * (or compact constant representation for [`Column::Constant`]) and wraps the columnar
 * payload in a CRC32C-verified [`coordinator_blocks`] frame using `None`, `LZ4`, or
 * `Zstd` compression. Decoding reconstructs typed [`ColumnBuffer`]s directly through
 * [`ColumnBuffer::read_streams`] without creating per-row [`Value`] allocations.
 */

use std::sync::Arc;

use coordinator_blocks::{BlockHeader, Method, read_block, write_block};
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{Error, ErrorCode, Result};

use crate::{Block, BlockSchema, Column, ColumnBuffer, RowSelection, streams};

/** Column encoding tag: the register is absent (`None`) in this block. */
const COL_TAG_ABSENT: u8 = 0;
/** Column encoding tag: repeated single constant value (`Column::Constant`). */
const COL_TAG_CONSTANT: u8 = 1;
/** Column encoding tag: native column streams (`Column::Buffer`). */
const COL_TAG_STREAMS: u8 = 2;

/**
 * Safety ceiling on the decompressed size of one wire block (256 MiB) to guard against
 * malformed or hostile compressed headers.
 */
pub const MAX_WIRE_DECOMPRESSED_BYTES: usize = 256 * 1024 * 1024;

/** Wire compression algorithm for inter-shard columnar block transfers. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum WireCompression {
    /** Transmit raw columnar streams with CRC32C checksum only. */
    None,
    /** Fast LZ4 block compression with CRC32C checksum (default). */
    #[default]
    Lz4,
    /** Higher-ratio Zstd block compression with CRC32C checksum. */
    Zstd,
}

impl WireCompression {
    /** Parse a case-insensitive compression name (`none`, `lz4`, `zstd`). */
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("none") {
            Some(Self::None)
        } else if name.eq_ignore_ascii_case("lz4") {
            Some(Self::Lz4)
        } else if name.eq_ignore_ascii_case("zstd") {
            Some(Self::Zstd)
        } else {
            None
        }
    }

    /** Canonical lowercase configuration spelling. */
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }

    /** Underlying [`coordinator_blocks::Method`] used to frame the compressed payload. */
    pub fn method(self) -> Method {
        match self {
            Self::None => Method::None,
            Self::Lz4 => Method::Lz4,
            Self::Zstd => Method::Zstd,
        }
    }
}

/**
 * Encode `block` into a single CRC32C-verified, optionally compressed columnar wire frame
 * appended to `out`.
 *
 * # Errors
 *
 * Returns `FORMAT_ERROR` or `INTERNAL_ERROR` when any column fails stream serialization or
 * block compression.
 */
pub fn encode_block_wire(
    block: &Block,
    compression: WireCompression,
    out: &mut Vec<u8>,
) -> Result<()> {
    let row_count = block.rows();
    let cols = block.columns();
    let types = block.schema().types();

    let est = (block.estimated_bytes() as usize).clamp(64, 4 * 1024 * 1024);
    let mut raw = Vec::with_capacity(est);
    write_var_uint(row_count as u64, &mut raw);
    write_var_uint(cols.len() as u64, &mut raw);

    let mut dense_rows: Option<Vec<u32>> = None;
    let mut range_rows: Vec<u32> = Vec::new();
    let mut stream_bufs: Vec<Vec<u8>> = Vec::new();

    for (col_opt, ty) in cols.iter().zip(types.iter()) {
        match col_opt {
            None => {
                raw.push(COL_TAG_ABSENT);
            }
            Some(Column::Constant {
                ty: col_ty, value, ..
            }) => {
                raw.push(COL_TAG_CONSTANT);
                write_value(col_ty, value, &mut raw)?;
            }
            Some(Column::Buffer { values, selection }) => {
                raw.push(COL_TAG_STREAMS);
                if row_count == 0 {
                    continue;
                }
                let stream_count = streams::count(ty);
                if stream_bufs.len() < stream_count {
                    stream_bufs.resize_with(stream_count, Vec::new);
                }
                for buf in &mut stream_bufs[..stream_count] {
                    buf.clear();
                }

                let row_slice: &[u32] = match selection {
                    RowSelection::All => {
                        let rows = dense_rows
                            .get_or_insert_with(|| (0..row_count as u32).collect::<Vec<_>>());
                        rows.as_slice()
                    }
                    RowSelection::Range { start, end } => {
                        range_rows.clear();
                        range_rows.extend(*start..*end);
                        range_rows.as_slice()
                    }
                    RowSelection::Indices(indices) => indices,
                };

                values.encode_streams(row_slice, &mut stream_bufs[..stream_count])?;
                for buf in &stream_bufs[..stream_count] {
                    write_var_uint(buf.len() as u64, &mut raw);
                    raw.extend_from_slice(buf);
                }
            }
        }
    }

    write_block(compression.method(), &raw, out)
}

/**
 * Encode `block` into one or more compressed wire frames, each strictly bounded by
 * `max_frame_bytes`, splitting `block` recursively in half whenever a compressed frame
 * exceeds the limit.
 *
 * # Errors
 *
 * Returns `RESPONSE_TOO_LARGE` when even a single row cannot fit in `max_frame_bytes`, or
 * propagates any error returned by `emit`.
 */
pub fn encode_block_wire_chunked<F>(
    block: &Block,
    compression: WireCompression,
    max_frame_bytes: usize,
    mut emit: F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<()>,
{
    if block.rows() == 0 {
        return Ok(());
    }
    let mut encoded = Vec::new();
    encode_block_wire_chunked_inner(block, compression, max_frame_bytes, &mut encoded, &mut emit)
}

fn encode_block_wire_chunked_inner<F>(
    block: &Block,
    compression: WireCompression,
    max_frame_bytes: usize,
    scratch: &mut Vec<u8>,
    emit: &mut F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<()>,
{
    scratch.clear();
    encode_block_wire(block, compression, scratch)?;
    if scratch.len() <= max_frame_bytes {
        return emit(scratch);
    }
    let rows = block.rows();
    if rows <= 1 {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            format!(
                "single columnar row ({} bytes compressed) exceeds the {max_frame_bytes}-byte frame limit",
                scratch.len()
            ),
        ));
    }
    let mid = rows / 2;
    let left = block.slice(0..mid)?;
    let right = block.slice(mid..rows)?;
    encode_block_wire_chunked_inner(&left, compression, max_frame_bytes, scratch, emit)?;
    encode_block_wire_chunked_inner(&right, compression, max_frame_bytes, scratch, emit)
}

/**
 * Decode a single CRC32C-verified columnar wire frame produced by [`encode_block_wire`]
 * directly into a typed [`Block`] matching `schema`, charging allocated column memory to
 * `memory`.
 *
 * # Errors
 *
 * Returns `FORMAT_ERROR` on corrupted checksums, truncated streams, unexpected column
 * counts, or payloads exceeding [`MAX_WIRE_DECOMPRESSED_BYTES`]; returns
 * `MEMORY_LIMIT_EXCEEDED` when `memory` cannot accommodate the decoded columns.
 */
pub fn decode_block_wire(
    schema: &Arc<BlockSchema>,
    bytes: &[u8],
    memory: &MemoryTracker,
) -> Result<Block> {
    let header = BlockHeader::read(bytes)?;
    if header.decompressed as usize > MAX_WIRE_DECOMPRESSED_BYTES {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!(
                "wire block decompressed length {} exceeds limit {}",
                header.decompressed, MAX_WIRE_DECOMPRESSED_BYTES
            ),
        ));
    }

    let mut raw_res = Reservation::new(memory);
    raw_res.grow(header.decompressed as u64)?;
    let mut reservation = Reservation::new(memory);

    let mut raw = Vec::new();
    let used = read_block(bytes, &mut raw)?;
    if used != bytes.len() {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!(
                "wire block has {} trailing bytes after frame end",
                bytes.len().saturating_sub(used)
            ),
        ));
    }

    let mut cursor = raw.as_slice();
    let row_count_u64 = read_var_uint(&mut cursor)?;
    let row_count = u32::try_from(row_count_u64)
        .map(|n| n as usize)
        .map_err(|_| {
            Error::new(
                ErrorCode::FormatError,
                format!("wire block row count {row_count_u64} exceeds u32::MAX"),
            )
        })?;
    let col_count_u64 = read_var_uint(&mut cursor)?;
    let col_count = usize::try_from(col_count_u64).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            format!("wire block column count {col_count_u64} overflows usize"),
        )
    })?;
    if col_count != schema.len() {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!(
                "wire block has {col_count} columns, expected {}",
                schema.len()
            ),
        ));
    }

    let mut columns = Vec::with_capacity(col_count);

    for ty in schema.types() {
        let Some((&tag, rest)) = cursor.split_first() else {
            return Err(Error::new(
                ErrorCode::FormatError,
                "truncated wire block before column tag",
            ));
        };
        cursor = rest;

        match tag {
            COL_TAG_ABSENT => {
                columns.push(None);
            }
            COL_TAG_CONSTANT => {
                let value = read_value(ty, &mut cursor)?;
                reservation.grow(coordinator_types::value_bytes(&value) as u64)?;
                columns.push(Some(Column::constant(ty.clone(), value, row_count)));
            }
            COL_TAG_STREAMS => {
                let mut buf = ColumnBuffer::new(ty);
                if row_count > 0 {
                    let stream_count = streams::count(ty);
                    let mut slices: Vec<&[u8]> = Vec::with_capacity(stream_count);
                    for _ in 0..stream_count {
                        let len_u64 = read_var_uint(&mut cursor)?;
                        let len = usize::try_from(len_u64).map_err(|_| {
                            Error::new(
                                ErrorCode::FormatError,
                                format!("wire stream length {len_u64} overflows usize"),
                            )
                        })?;
                        let Some((slice, tail)) = cursor.split_at_checked(len) else {
                            return Err(Error::new(
                                ErrorCode::FormatError,
                                format!(
                                    "truncated wire column stream: expected {len} bytes, got {}",
                                    cursor.len()
                                ),
                            ));
                        };
                        slices.push(slice);
                        cursor = tail;
                    }
                    let stream_bytes: usize = slices.iter().map(|s| s.len()).sum();
                    // Every encoded column stream uses at least one byte per row.
                    if row_count > stream_bytes {
                        return Err(Error::new(
                            ErrorCode::FormatError,
                            format!(
                                "wire column stream has {stream_bytes} bytes for {row_count} rows of {ty}"
                            ),
                        ));
                    }
                    buf.reserve(row_count);
                    buf.read_streams(row_count, &mut slices)?;
                    if slices.iter().any(|s| !s.is_empty()) {
                        return Err(Error::new(
                            ErrorCode::FormatError,
                            "wire column stream has unconsumed trailing bytes",
                        ));
                    }
                }
                let alloc = buf.allocated_bytes();
                reservation.grow(alloc)?;
                columns.push(Some(Column::new(Arc::new(buf))));
            }
            other => {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    format!("unknown wire column tag {other}"),
                ));
            }
        }
    }

    if !cursor.is_empty() {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!(
                "wire block has {} trailing bytes after columns",
                cursor.len()
            ),
        ));
    }

    // Release temporary decompression buffer accounting; retain only the owned column bytes.
    drop(raw);
    drop(raw_res);

    Ok(Block::new(Arc::clone(schema), columns, row_count)?.with_reservation(reservation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{DataType, Value};

    fn roundtrip_all_methods(block: &Block) {
        #[cfg(not(miri))]
        let methods = [
            WireCompression::None,
            WireCompression::Lz4,
            WireCompression::Zstd,
        ];
        // Miri cannot invoke C FFI (`libzstd`); exercise `None` and pure-Rust `Lz4`
        // under Miri while native CI and AddressSanitizer cover `Zstd`.
        #[cfg(miri)]
        let methods = [WireCompression::None, WireCompression::Lz4];
        for method in methods {
            let mut bytes = Vec::new();
            encode_block_wire(block, method, &mut bytes).unwrap();
            let decoded =
                decode_block_wire(block.schema(), &bytes, &MemoryTracker::unlimited()).unwrap();
            assert_eq!(decoded.rows(), block.rows());
            assert_eq!(decoded.to_rows().unwrap(), block.to_rows().unwrap());
        }
    }

    #[test]
    fn roundtrip_mixed_types_and_selections() {
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::UInt64,
            DataType::Nullable(Arc::new(DataType::Int64)),
            DataType::String,
            DataType::LowCardinality(Arc::new(DataType::String)),
            DataType::Float64,
            DataType::Array(Arc::new(DataType::UInt32)),
        ]));
        let rows = vec![
            vec![
                Value::UInt64(1),
                Value::Int64(-10),
                Value::string("alpha"),
                Value::string("hot"),
                Value::Float64(1.5),
                Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Null,
                Value::string("beta"),
                Value::string("cold"),
                Value::Float64(f64::NAN),
                Value::Array(vec![].into()),
            ],
            vec![
                Value::UInt64(3),
                Value::Int64(42),
                Value::string("gamma"),
                Value::string("hot"),
                Value::Float64(-0.0),
                Value::Array(vec![Value::UInt64(99)].into()),
            ],
        ];
        let block = Block::from_rows(Arc::clone(&schema), rows).unwrap();
        roundtrip_all_methods(&block);

        // Sliced and indexed selections must encode only visible rows accurately.
        let sliced = block.slice(1..3).unwrap();
        roundtrip_all_methods(&sliced);

        let indexed = block.selected(RowSelection::indices(vec![2, 0])).unwrap();
        roundtrip_all_methods(&indexed);
    }

    #[test]
    fn roundtrip_absent_and_constant_columns() {
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::UInt64,
            DataType::String,
            DataType::Int32,
        ]));
        let block = Block::new(
            Arc::clone(&schema),
            vec![
                None,
                Some(Column::constant(
                    DataType::String,
                    Value::string("const"),
                    4,
                )),
                Some(Column::constant(DataType::Int32, Value::Int64(7), 4)),
            ],
            4,
        )
        .unwrap();

        let mut encoded = Vec::new();
        encode_block_wire(&block, WireCompression::Lz4, &mut encoded).unwrap();
        let decoded = decode_block_wire(&schema, &encoded, &MemoryTracker::unlimited()).unwrap();
        assert!(decoded.columns()[0].is_none());
        assert_eq!(decoded.rows(), 4);
        for row in 0..4 {
            assert_eq!(decoded.value(1, row).unwrap(), Value::string("const"));
            assert_eq!(decoded.value(2, row).unwrap(), Value::Int64(7));
        }
    }

    #[test]
    fn chunked_encoder_splits_large_blocks() {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
        let rows: Vec<_> = (0..128u64)
            .map(|i| vec![Value::UInt64(i), Value::string(format!("payload-{i:040}"))])
            .collect();
        let block = Block::from_rows(Arc::clone(&schema), rows.clone()).unwrap();

        let mut frames = Vec::new();
        encode_block_wire_chunked(&block, WireCompression::None, 512, |frame| {
            assert!(frame.len() <= 512);
            frames.push(frame.to_vec());
            Ok(())
        })
        .unwrap();
        assert!(frames.len() > 1);

        let mut reconstructed = Vec::new();
        for frame in &frames {
            let part = decode_block_wire(&schema, frame, &MemoryTracker::unlimited()).unwrap();
            reconstructed.extend(part.to_rows().unwrap());
        }
        assert_eq!(reconstructed, rows);
    }

    #[test]
    fn wire_decode_rejects_oversized_row_count_before_stream_allocation() {
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::from_name("Tuple(UInt8, String)").unwrap(),
        ]));
        let mut raw = Vec::new();
        write_var_uint(u64::from(u32::MAX), &mut raw);
        write_var_uint(1, &mut raw);
        raw.push(COL_TAG_STREAMS);
        write_var_uint(0, &mut raw);
        write_var_uint(0, &mut raw);

        let mut frame = Vec::new();
        write_block(Method::None, &raw, &mut frame).unwrap();
        let err = decode_block_wire(&schema, &frame, &MemoryTracker::unlimited()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }
}
