/*!
 * Run-Length Encoding (`Method::Rle = 0x94`) for fixed-width streams of width
 * `1 | 2 | 4 | 8 | 16` bytes, including 1-byte null maps.
 *
 * Wire format inside the block payload:
 * ```text
 * offset  size  field
 *      0     1  elem_width   1, 2, 4, 8, or 16
 *      1     1  mode_flags   bits 0..2: rle_mode (0 = Constant, 1 = Runs)
 *                            bits 2..4: len_width (0 = VarUInt, 1 = u8, 2 = u16, 3 = u32)
 *                            bits 4..8: reserved (must be 0)
 *      2     1  outer_codec  0x02 (None), 0x82 (Lz4), 0x90 (Zstd), 0x97 (ZstdDict)
 *                            (must be 0x02 for Constant mode)
 *      3     4  row_count    u32 LE total logical elements
 *
 * If rle_mode == Constant:
 *      7  elem_width  single repeated value (omitted if row_count == 0)
 *
 * If rle_mode == Runs:
 *      7     4  run_count    u32 LE number of runs
 *     11     -  framed body (via outer_codec) containing:
 *                 run_lengths (run_count positive ints >= 1 per len_width)
 *                 run_values  (run_count * elem_width raw LE bytes)
 * ```
 */

use std::borrow::Cow;
use std::ops::Range;

use coordinator_types::{Error, ErrorCode, Result};

use crate::{
    BlockHeader, Method, cannot_decompress, checked_payload,
    framing::{
        parse_outer_codec, read_substream, read_u8, read_u16_le, read_u32_le, read_var_uint,
        validate_outer_codec, var_uint_len, write_frame, write_substream, write_var_uint,
    },
    zstd_dict::CompiledZstdDict,
};

const MODE_CONSTANT: u8 = 0;
const MODE_RUNS: u8 = 1;

const LEN_VARUINT: u8 = 0;
const LEN_U8: u8 = 1;
const LEN_U16: u8 = 2;
const LEN_U32: u8 = 3;

#[inline]
fn validate_elem_width(elem_width: usize) -> Result<()> {
    if matches!(elem_width, 1 | 2 | 4 | 8 | 16) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("RLE element width must be 1, 2, 4, 8, or 16, not {elem_width}"),
        ))
    }
}

struct RleHeader {
    elem_width: usize,
    rle_mode: u8,
    len_width: u8,
    outer_codec: Method,
    row_count: u32,
}

fn parse_rle_header(payload: &[u8], decompressed: usize) -> Result<RleHeader> {
    if payload.len() < 7 {
        return Err(cannot_decompress("RLE payload is shorter than its header"));
    }
    let elem_width = payload[0] as usize;
    if !matches!(elem_width, 1 | 2 | 4 | 8 | 16) {
        return Err(cannot_decompress(format!(
            "invalid RLE element width {elem_width}"
        )));
    }
    let mode_flags = payload[1];
    if mode_flags & 0xf0 != 0 {
        return Err(cannot_decompress("reserved RLE mode flags must be zero"));
    }
    let rle_mode = mode_flags & 0x03;
    let len_width = (mode_flags >> 2) & 0x03;
    if rle_mode > MODE_RUNS {
        return Err(cannot_decompress(format!("unknown RLE mode {rle_mode}")));
    }
    let outer_codec = parse_outer_codec(payload[2])?;
    let row_count = u32::from_le_bytes([payload[3], payload[4], payload[5], payload[6]]);
    let expected_decompressed = (row_count as usize)
        .checked_mul(elem_width)
        .ok_or_else(|| cannot_decompress("RLE row_count * elem_width overflow"))?;
    if expected_decompressed != decompressed {
        return Err(cannot_decompress(format!(
            "RLE logical size {expected_decompressed} does not match recorded {decompressed}"
        )));
    }
    if rle_mode == MODE_CONSTANT {
        if outer_codec != Method::None {
            return Err(cannot_decompress(
                "constant RLE block must use Method::None outer codec",
            ));
        }
        if len_width != 0 {
            return Err(cannot_decompress(
                "constant RLE block must have zero length-width bits",
            ));
        }
    }
    Ok(RleHeader {
        elem_width,
        rle_mode,
        len_width,
        outer_codec,
        row_count,
    })
}

/**
 * Encode `data` (containing `data.len() / elem_width` fixed-width elements) into a raw RLE
 * payload (without the 13-byte block header).
 *
 * # Errors
 *
 * `INVALID_DEFINITION` if `elem_width` is invalid or `data.len()` is not a multiple of
 * `elem_width`.
 */
pub(crate) fn encode_rle_payload(
    elem_width: usize,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    payload: &mut Vec<u8>,
) -> Result<()> {
    validate_elem_width(elem_width)?;
    validate_outer_codec(outer)?;
    if !data.len().is_multiple_of(elem_width) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "RLE input length is not a multiple of element width",
        ));
    }
    let row_count = u32::try_from(data.len() / elem_width)
        .map_err(|_| Error::internal("RLE row count exceeds u32::MAX"))?;

    if row_count == 0 {
        payload.push(elem_width as u8);
        payload.push(MODE_CONSTANT);
        payload.push(Method::None as u8);
        payload.extend_from_slice(&0u32.to_le_bytes());
        return Ok(());
    }

    // Collect runs in a single pass.
    let mut run_lengths: Vec<u32> = Vec::new();
    let mut run_values: Vec<u8> = Vec::new();
    let mut max_run_len = 0u32;
    let mut varuint_bytes = 0usize;

    let mut cur_val = &data[..elem_width];
    let mut cur_len = 1u32;
    for chunk in data[elem_width..].chunks_exact(elem_width) {
        if chunk == cur_val {
            cur_len += 1;
        } else {
            run_lengths.push(cur_len);
            run_values.extend_from_slice(cur_val);
            max_run_len = max_run_len.max(cur_len);
            varuint_bytes += var_uint_len(u64::from(cur_len));
            cur_val = chunk;
            cur_len = 1;
        }
    }
    run_lengths.push(cur_len);
    run_values.extend_from_slice(cur_val);
    max_run_len = max_run_len.max(cur_len);
    varuint_bytes += var_uint_len(u64::from(cur_len));

    if run_lengths.len() == 1 {
        // Constant block: 7-byte header + 1 value, zero run array.
        payload.push(elem_width as u8);
        payload.push(MODE_CONSTANT);
        payload.push(Method::None as u8);
        payload.extend_from_slice(&row_count.to_le_bytes());
        payload.extend_from_slice(&run_values);
        return Ok(());
    }

    let run_count = run_lengths.len() as u32;
    let len_width = if max_run_len <= u32::from(u8::MAX) {
        LEN_U8
    } else if max_run_len <= u32::from(u16::MAX) && run_lengths.len() * 2 <= varuint_bytes {
        LEN_U16
    } else if run_lengths.len() * 4 < varuint_bytes {
        LEN_U32
    } else {
        LEN_VARUINT
    };

    let body_cap = match len_width {
        LEN_U8 => run_lengths.len(),
        LEN_U16 => run_lengths.len() * 2,
        LEN_U32 => run_lengths.len() * 4,
        _ => varuint_bytes,
    } + run_values.len();

    let mut body = Vec::with_capacity(body_cap);
    match len_width {
        LEN_U8 => {
            for &len in &run_lengths {
                body.push(len as u8);
            }
        }
        LEN_U16 => {
            for &len in &run_lengths {
                body.extend_from_slice(&(len as u16).to_le_bytes());
            }
        }
        LEN_U32 => {
            for &len in &run_lengths {
                body.extend_from_slice(&len.to_le_bytes());
            }
        }
        _ => {
            for &len in &run_lengths {
                write_var_uint(u64::from(len), &mut body);
            }
        }
    }
    body.extend_from_slice(&run_values);

    payload.push(elem_width as u8);
    payload.push(MODE_RUNS | (len_width << 2));
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    payload.extend_from_slice(&run_count.to_le_bytes());
    write_substream(outer, level, dict, &body, payload)?;
    Ok(())
}

/**
 * Append a checksummed `Method::Rle` block for `data` to `out`.
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` if `elem_width` is not in `{1, 2, 4, 8, 16}`, `data.len()` is not
 *   a multiple of `elem_width`, or `outer` is not a valid outer codec.
 * * `INTERNAL_ERROR` if compression fails or lengths overflow `u32`.
 */
pub fn write_rle_block(
    elem_width: usize,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut payload = Vec::new();
    encode_rle_payload(elem_width, outer, level, dict, data, &mut payload)?;
    write_frame(Method::Rle, data.len(), &payload, out)
}

/**
 * Replace `block` with a `Method::Rle` block only if RLE is strictly smaller than `block`.
 *
 * Constant streams always collapse to a ~21-byte block. For non-constant streams, this tries
 * raw RLE (for fast zero-copy pushdown) and LZ4-framed RLE, keeping the smallest block that
 * strictly beats the existing `block.len()`.
 *
 * # Returns
 *
 * `true` if `block` was replaced with a smaller RLE block, `false` otherwise.
 */
pub fn try_pack_rle(elem_width: usize, data: &[u8], block: &mut Vec<u8>) -> bool {
    if !matches!(elem_width, 1 | 2 | 4 | 8 | 16)
        || data.is_empty()
        || !data.len().is_multiple_of(elem_width)
    {
        return false;
    }

    let mut raw_candidate = Vec::new();
    if write_rle_block(elem_width, Method::None, 0, None, data, &mut raw_candidate).is_err() {
        return false;
    }

    // Constant blocks already use Method::None and have minimal size.
    let is_constant = raw_candidate.len() == crate::HEADER_SIZE + 7 + elem_width
        && (raw_candidate[crate::HEADER_SIZE + 1] & 0x03) == MODE_CONSTANT;

    let mut best = raw_candidate;
    if !is_constant {
        let mut lz4_candidate = Vec::new();
        if write_rle_block(elem_width, Method::Lz4, 0, None, data, &mut lz4_candidate).is_ok()
            && lz4_candidate.len() < best.len()
        {
            best = lz4_candidate;
        }
    }

    if best.len() < block.len() {
        *block = best;
        true
    } else {
        false
    }
}

struct ParsedRuns<'a> {
    elem_width: usize,
    len_width: u8,
    row_count: u32,
    run_count: u32,
    body: Cow<'a, [u8]>,
}

fn decode_runs_body<'a>(
    payload: &'a [u8],
    header: &RleHeader,
    dict: Option<&CompiledZstdDict>,
) -> Result<ParsedRuns<'a>> {
    let mut at = 7usize;
    let run_count = read_u32_le(payload, &mut at)?;
    if header.row_count == 0 {
        if run_count != 0 {
            return Err(cannot_decompress("non-zero run_count in empty RLE block"));
        }
    } else if run_count == 0 || run_count > header.row_count {
        return Err(cannot_decompress(format!(
            "invalid RLE run_count {run_count} for row_count {}",
            header.row_count
        )));
    }
    let max_len_bytes = match header.len_width {
        LEN_U8 => 1usize,
        LEN_U16 => 2usize,
        LEN_U32 => 4usize,
        _ => 5usize, // u32 VarUInt is at most 5 bytes.
    };
    let max_body = (run_count as usize)
        .checked_mul(max_len_bytes + header.elem_width)
        .ok_or_else(|| cannot_decompress("RLE body bound overflow"))?;
    let body = read_substream(payload, &mut at, header.outer_codec, max_body, dict)?;
    if at != payload.len() {
        return Err(cannot_decompress("trailing bytes in RLE payload"));
    }
    Ok(ParsedRuns {
        elem_width: header.elem_width,
        len_width: header.len_width,
        row_count: header.row_count,
        run_count,
        body,
    })
}

fn read_run_lengths(runs: &ParsedRuns<'_>) -> Result<(Vec<u32>, usize)> {
    let run_count = runs.run_count as usize;
    let mut lengths = Vec::with_capacity(run_count);
    let mut at = 0usize;
    let mut total_rows = 0u64;
    for _ in 0..run_count {
        let len = match runs.len_width {
            LEN_U8 => u32::from(read_u8(&runs.body, &mut at)?),
            LEN_U16 => u32::from(read_u16_le(&runs.body, &mut at)?),
            LEN_U32 => read_u32_le(&runs.body, &mut at)?,
            LEN_VARUINT => {
                let v = read_var_uint(&runs.body, &mut at)?;
                u32::try_from(v).map_err(|_| cannot_decompress("RLE run length exceeds u32"))?
            }
            _ => unreachable!(),
        };
        if len == 0 {
            return Err(cannot_decompress("RLE run length must be at least 1"));
        }
        total_rows = total_rows
            .checked_add(u64::from(len))
            .ok_or_else(|| cannot_decompress("RLE total row count overflow"))?;
        lengths.push(len);
    }
    if total_rows != u64::from(runs.row_count) {
        return Err(cannot_decompress(format!(
            "RLE run lengths sum to {total_rows}, expected {}",
            runs.row_count
        )));
    }
    let values_len = run_count
        .checked_mul(runs.elem_width)
        .ok_or_else(|| cannot_decompress("RLE values byte length overflow"))?;
    if at.checked_add(values_len) != Some(runs.body.len()) {
        return Err(cannot_decompress("RLE values section length mismatch"));
    }
    Ok((lengths, at))
}

/**
 * Decode a raw RLE payload into `out`, appending exactly `decompressed` canonical bytes.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` if the payload is malformed, truncated, or inconsistent.
 */
pub(crate) fn decode_rle_payload(
    payload: &[u8],
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let header = parse_rle_header(payload, decompressed)?;
    let start = out.len();
    if header.rle_mode == MODE_CONSTANT {
        if header.row_count == 0 {
            if payload.len() != 7 {
                return Err(cannot_decompress(
                    "trailing bytes in empty constant RLE block",
                ));
            }
            return Ok(());
        }
        if payload.len() != 7 + header.elem_width {
            return Err(cannot_decompress("invalid constant RLE payload length"));
        }
        let value = &payload[7..7 + header.elem_width];
        out.reserve(decompressed);
        if header.elem_width == 1 {
            out.resize(start + decompressed, value[0]);
        } else {
            for _ in 0..header.row_count {
                out.extend_from_slice(value);
            }
        }
        return Ok(());
    }

    let runs = decode_runs_body(payload, &header, dict)?;
    let (lengths, values_at) = read_run_lengths(&runs)?;
    let values = &runs.body[values_at..];

    out.reserve(decompressed);
    if header.elem_width == 1 {
        for (i, &len) in lengths.iter().enumerate() {
            let new_len = out.len() + len as usize;
            out.resize(new_len, values[i]);
        }
    } else {
        for (i, &len) in lengths.iter().enumerate() {
            let val = &values[i * header.elem_width..(i + 1) * header.elem_width];
            for _ in 0..len {
                out.extend_from_slice(val);
            }
        }
    }
    debug_assert_eq!(out.len() - start, decompressed);
    Ok(())
}

/**
 * Decode a complete checksummed `Method::Rle` block into canonical raw bytes appended to `out`.
 *
 * # Returns
 *
 * The total byte length of the consumed block.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn decode_rle(
    block_bytes: &[u8],
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let header = BlockHeader::read(block_bytes)?;
    if header.method != Method::Rle as u8 {
        return Err(cannot_decompress(format!(
            "expected RLE block (0x94), got {:#04x}",
            header.method
        )));
    }
    let payload = checked_payload(block_bytes, &header)?;
    let start = out.len();
    if let Err(err) = decode_rle_payload(payload, header.decompressed as usize, dict, out) {
        out.truncate(start);
        return Err(err);
    }
    Ok(header.block_len())
}

/**
 * Inspect a block in O(1) to check whether it is a constant `Method::Rle` block.
 *
 * Verifies the block's CRC32C checksum before trusting any payload bytes.
 *
 * # Returns
 *
 * `Ok(Some((row_count, value_bytes)))` for a constant RLE block (`value_bytes` is empty if
 * `row_count == 0`), or `Ok(None)` if the block is not `Method::Rle` or uses `Runs` mode.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` on corrupt RLE headers.
 */
pub fn rle_constant_value<'a>(
    block_bytes: &'a [u8],
    header: &BlockHeader,
) -> Result<Option<(u32, &'a [u8])>> {
    if header.method != Method::Rle as u8 {
        return Ok(None);
    }
    let payload = checked_payload(block_bytes, header)?;
    let rle = parse_rle_header(payload, header.decompressed as usize)?;
    if rle.rle_mode != MODE_CONSTANT {
        return Ok(None);
    }
    if rle.row_count == 0 {
        if payload.len() != 7 {
            return Err(cannot_decompress(
                "trailing bytes in empty constant RLE block",
            ));
        }
        return Ok(Some((0, &[])));
    }
    if payload.len() != 7 + rle.elem_width {
        return Err(cannot_decompress("invalid constant RLE payload length"));
    }
    Ok(Some((rle.row_count, &payload[7..7 + rle.elem_width])))
}

/**
 * O(1) null-map check: returns `true` iff the block is a verified constant 1-byte
 * `Method::Rle` block whose every byte is `0` (all non-NULL) or is empty.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` if the block is corrupt.
 */
pub fn rle_is_all_zero(block_bytes: &[u8], header: &BlockHeader) -> Result<bool> {
    let Some((rows, val)) = rle_constant_value(block_bytes, header)? else {
        return Ok(false);
    };
    Ok(rows == 0 || val == [0])
}

/**
 * O(1) null-map check: returns `true` iff the block is a verified constant 1-byte
 * `Method::Rle` block with at least one row whose every byte is `1` (all NULL).
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` if the block is corrupt.
 */
pub fn rle_is_all_one(block_bytes: &[u8], header: &BlockHeader) -> Result<bool> {
    let Some((rows, val)) = rle_constant_value(block_bytes, header)? else {
        return Ok(false);
    };
    Ok(rows > 0 && val == [1])
}

/**
 * Decode only the elements in `row_range` from a `Method::Rle` block without expanding
 * elements outside the range.
 *
 * # Returns
 *
 * `Ok(true)` if the block was `Method::Rle` and `row_range` was appended to `out`;
 * `Ok(false)` if the block is not `Method::Rle`.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` on invalid range or
 * corrupt block data.
 */
pub fn read_rle_range(
    block_bytes: &[u8],
    header: &BlockHeader,
    row_range: Range<usize>,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<bool> {
    if header.method != Method::Rle as u8 {
        return Ok(false);
    }
    let payload = checked_payload(block_bytes, header)?;
    let rle = parse_rle_header(payload, header.decompressed as usize)?;
    if row_range.start > row_range.end || row_range.end > rle.row_count as usize {
        return Err(cannot_decompress(format!(
            "RLE row range {:?} out of bounds for {} rows",
            row_range, rle.row_count
        )));
    }
    let want = row_range.len();
    let start = out.len();
    if rle.rle_mode == MODE_CONSTANT {
        if rle.row_count == 0 {
            if payload.len() != 7 {
                return Err(cannot_decompress(
                    "trailing bytes in empty constant RLE block",
                ));
            }
            return Ok(true);
        }
        if payload.len() != 7 + rle.elem_width {
            return Err(cannot_decompress("invalid constant RLE payload length"));
        }
        let val = &payload[7..7 + rle.elem_width];
        out.reserve(want * rle.elem_width);
        if rle.elem_width == 1 {
            out.resize(start + want, val[0]);
        } else {
            for _ in 0..want {
                out.extend_from_slice(val);
            }
        }
        return Ok(true);
    }

    let runs = decode_runs_body(payload, &rle, dict)?;
    let (lengths, values_at) = read_run_lengths(&runs)?;
    let values = &runs.body[values_at..];

    out.reserve(want * rle.elem_width);
    let mut row = 0usize;
    for (i, &len) in lengths.iter().enumerate() {
        let len = len as usize;
        let run_end = row + len;
        if run_end > row_range.start && row < row_range.end {
            let lo = row.max(row_range.start);
            let hi = run_end.min(row_range.end);
            let take = hi - lo;
            if rle.elem_width == 1 {
                let new_len = out.len() + take;
                out.resize(new_len, values[i]);
            } else {
                let val = &values[i * rle.elem_width..(i + 1) * rle.elem_width];
                for _ in 0..take {
                    out.extend_from_slice(val);
                }
            }
        }
        row = run_end;
        if row >= row_range.end {
            break;
        }
    }
    Ok(true)
}

/**
 * Iterate every `(value_bytes, start_row, run_len)` run in a `Method::Rle` block directly
 * without expanding values row-by-row.
 *
 * Returning `Ok(false)` from `visit` stops iteration early.
 *
 * # Returns
 *
 * `Ok(true)` if the block was `Method::Rle` and visited, `Ok(false)` if it is another method.
 *
 * # Errors
 *
 * Propagates checksum, corruption, or visitor errors.
 */
pub fn filter_rle_runs<F>(
    block_bytes: &[u8],
    header: &BlockHeader,
    dict: Option<&CompiledZstdDict>,
    mut visit: F,
) -> Result<bool>
where
    F: FnMut(&[u8], u32, u32) -> Result<bool>,
{
    if header.method != Method::Rle as u8 {
        return Ok(false);
    }
    let payload = checked_payload(block_bytes, header)?;
    let rle = parse_rle_header(payload, header.decompressed as usize)?;
    if rle.rle_mode == MODE_CONSTANT {
        if rle.row_count == 0 {
            if payload.len() != 7 {
                return Err(cannot_decompress(
                    "trailing bytes in empty constant RLE block",
                ));
            }
            return Ok(true);
        }
        if payload.len() != 7 + rle.elem_width {
            return Err(cannot_decompress("invalid constant RLE payload length"));
        }
        let value = &payload[7..7 + rle.elem_width];
        let _ = visit(value, 0, rle.row_count)?;
        return Ok(true);
    }

    let runs = decode_runs_body(payload, &rle, dict)?;
    let (lengths, values_at) = read_run_lengths(&runs)?;
    let values = &runs.body[values_at..];

    let mut start_row = 0u32;
    for (i, &len) in lengths.iter().enumerate() {
        let val = &values[i * rle.elem_width..(i + 1) * rle.elem_width];
        if !visit(val, start_row, len)? {
            break;
        }
        start_row += len;
    }
    Ok(true)
}
