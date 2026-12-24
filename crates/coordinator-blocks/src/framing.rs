/*!
 * Shared framing, checked cursor readers, VarUInt helpers, and sub-stream compression
 * used across dense block codecs (`StringPacked`, `Rle`, `BitPacked`, `Alp`).
 */

use std::borrow::Cow;

use coordinator_types::{Error, ErrorCode, Result};

use crate::{HEADER_SIZE, Method, cannot_decompress, zstd_dict::CompiledZstdDict};

/**
 * Append a complete checksummed block with the given `method`, `decompressed` byte count,
 * and raw `payload` to `out`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` if `decompressed` or `payload.len()` exceeds `u32::MAX`.
 */
pub(crate) fn write_frame(
    method: Method,
    decompressed: usize,
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let decompressed = u32::try_from(decompressed).map_err(|_| {
        Error::internal(format!(
            "a block of {decompressed} bytes is longer than 4 GiB"
        ))
    })?;
    let compressed = u32::try_from(payload.len()).map_err(|_| {
        Error::internal(format!(
            "a compressed block payload of {} bytes is longer than 4 GiB",
            payload.len()
        ))
    })?;
    let start = out.len();
    out.reserve(HEADER_SIZE + payload.len());
    out.resize(start + HEADER_SIZE, 0);
    out.extend_from_slice(payload);
    out[start + 4] = method as u8;
    out[start + 5..start + 9].copy_from_slice(&compressed.to_le_bytes());
    out[start + 9..start + 13].copy_from_slice(&decompressed.to_le_bytes());
    let checksum = crc32c::crc32c(&out[start + 4..]);
    out[start..start + 4].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

/**
 * Validate and parse an outer entropy codec byte used inside dense block headers.
 *
 * Only `None (0x02)`, `Lz4 (0x82)`, `Zstd (0x90)`, and `ZstdDict (0x97)` are allowed.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` if `byte` is not a valid outer entropy codec.
 */
#[inline]
pub(crate) fn parse_outer_codec(byte: u8) -> Result<Method> {
    match byte {
        0x02 => Ok(Method::None),
        0x82 => Ok(Method::Lz4),
        0x90 => Ok(Method::Zstd),
        0x97 => Ok(Method::ZstdDict),
        _ => Err(cannot_decompress(format!(
            "invalid outer codec byte {byte:#04x}"
        ))),
    }
}

/**
 * Validate that `outer` is one of the allowed outer entropy codecs when encoding.
 *
 * # Errors
 *
 * `INVALID_DEFINITION` if `outer` is not `None`, `Lz4`, `Zstd`, or `ZstdDict`.
 */
#[inline]
pub(crate) fn validate_outer_codec(outer: Method) -> Result<()> {
    match outer {
        Method::None | Method::Lz4 | Method::Zstd | Method::ZstdDict => Ok(()),
        other => Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("unsupported outer entropy codec {other:?}"),
        )),
    }
}

/**
 * Frame a raw sub-stream using `outer` and append it to `out`.
 *
 * Layout:
 * - When `outer == Method::None`: `[raw_len: u32 LE][raw_bytes: raw_len]`
 * - Otherwise: `[raw_len: u32 LE][comp_len: u32 LE][comp_bytes: comp_len]`
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` if `outer` is not a supported outer entropy codec.
 * * `INTERNAL_ERROR` if compression fails, `ZstdDict` is missing a dictionary, or a length
 *   exceeds `u32::MAX`.
 */
pub(crate) fn write_substream(
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    raw: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    validate_outer_codec(outer)?;
    let raw_len =
        u32::try_from(raw.len()).map_err(|_| Error::internal("sub-stream length exceeds 4 GiB"))?;
    out.extend_from_slice(&raw_len.to_le_bytes());
    match outer {
        Method::None => {
            out.extend_from_slice(raw);
            Ok(())
        }
        Method::Lz4 => {
            let compressed = lz4_flex::block::compress(raw);
            let comp_len = u32::try_from(compressed.len())
                .map_err(|_| Error::internal("compressed sub-stream length exceeds 4 GiB"))?;
            out.extend_from_slice(&comp_len.to_le_bytes());
            out.extend_from_slice(&compressed);
            Ok(())
        }
        Method::Zstd => {
            let compressed = zstd::bulk::compress(raw, level)
                .map_err(|err| Error::internal(format!("cannot compress sub-stream: {err}")))?;
            let comp_len = u32::try_from(compressed.len())
                .map_err(|_| Error::internal("compressed sub-stream length exceeds 4 GiB"))?;
            out.extend_from_slice(&comp_len.to_le_bytes());
            out.extend_from_slice(&compressed);
            Ok(())
        }
        Method::ZstdDict => {
            let Some(dict) = dict else {
                return Err(Error::internal(
                    "ZstdDict outer codec requires a compiled dictionary",
                ));
            };
            let compressed = dict.compress(raw)?;
            let comp_len = u32::try_from(compressed.len())
                .map_err(|_| Error::internal("compressed sub-stream length exceeds 4 GiB"))?;
            out.extend_from_slice(&comp_len.to_le_bytes());
            out.extend_from_slice(&compressed);
            Ok(())
        }
        _ => unreachable!("validated above"),
    }
}

/**
 * Decode a framed sub-stream from `payload[*at..]`, advancing `*at` past it.
 *
 * Enforces `raw_len <= max_raw_len` before allocating any memory so corrupted payloads
 * cannot trigger out-of-memory allocations.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` on truncation, `raw_len > max_raw_len`, missing ZSTD dictionary,
 * decompression failure, or decompressed length mismatch.
 */
pub(crate) fn read_substream<'a>(
    payload: &'a [u8],
    at: &mut usize,
    outer: Method,
    max_raw_len: usize,
    dict: Option<&CompiledZstdDict>,
) -> Result<Cow<'a, [u8]>> {
    let raw_len = read_u32_le(payload, at)? as usize;
    if raw_len > max_raw_len {
        return Err(cannot_decompress(format!(
            "sub-stream raw length {raw_len} exceeds bound {max_raw_len}"
        )));
    }
    match outer {
        Method::None => {
            let slice = read_slice(payload, at, raw_len)?;
            Ok(Cow::Borrowed(slice))
        }
        Method::Lz4 => {
            let comp_len = read_u32_le(payload, at)? as usize;
            let comp = read_slice(payload, at, comp_len)?;
            let mut decoded = vec![0u8; raw_len];
            let written =
                lz4_flex::block::decompress_into(comp, &mut decoded).map_err(cannot_decompress)?;
            if written != raw_len {
                return Err(cannot_decompress(format!(
                    "LZ4 sub-stream decompressed {written} bytes, expected {raw_len}"
                )));
            }
            Ok(Cow::Owned(decoded))
        }
        Method::Zstd => {
            let comp_len = read_u32_le(payload, at)? as usize;
            let comp = read_slice(payload, at, comp_len)?;
            let decoded = zstd::bulk::decompress(comp, raw_len).map_err(cannot_decompress)?;
            if decoded.len() != raw_len {
                return Err(cannot_decompress(format!(
                    "ZSTD sub-stream decompressed {} bytes, expected {raw_len}",
                    decoded.len()
                )));
            }
            Ok(Cow::Owned(decoded))
        }
        Method::ZstdDict => {
            let Some(dict) = dict else {
                return Err(cannot_decompress("sub-stream requires a ZSTD dictionary"));
            };
            let comp_len = read_u32_le(payload, at)? as usize;
            let comp = read_slice(payload, at, comp_len)?;
            let decoded = dict.decompress(comp, raw_len)?;
            Ok(Cow::Owned(decoded))
        }
        other => Err(cannot_decompress(format!(
            "invalid outer codec {other:?} in sub-stream"
        ))),
    }
}

/** Read one byte at `*at` and advance `*at`. */
#[inline]
pub(crate) fn read_u8(data: &[u8], at: &mut usize) -> Result<u8> {
    let Some(&byte) = data.get(*at) else {
        return Err(cannot_decompress("unexpected end of block payload"));
    };
    *at += 1;
    Ok(byte)
}

/** Read a little-endian `u16` at `*at` and advance `*at`. */
#[inline]
pub(crate) fn read_u16_le(data: &[u8], at: &mut usize) -> Result<u16> {
    let bytes = read_slice(data, at, 2)?;
    Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
}

/** Read a little-endian `u32` at `*at` and advance `*at`. */
#[inline]
pub(crate) fn read_u32_le(data: &[u8], at: &mut usize) -> Result<u32> {
    let bytes = read_slice(data, at, 4)?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/** Read a little-endian `u64` at `*at` and advance `*at`. */
#[inline]
pub(crate) fn read_u64_le(data: &[u8], at: &mut usize) -> Result<u64> {
    let bytes = read_slice(data, at, 8)?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

/** Read `len` bytes starting at `*at` and advance `*at`. */
#[inline]
pub(crate) fn read_slice<'a>(data: &'a [u8], at: &mut usize, len: usize) -> Result<&'a [u8]> {
    let Some(end) = at.checked_add(len) else {
        return Err(cannot_decompress("payload slice length overflow"));
    };
    let Some(slice) = data.get(*at..end) else {
        return Err(cannot_decompress("unexpected end of block payload"));
    };
    *at = end;
    Ok(slice)
}

/** Write an unsigned LEB128 `VarUInt` matching canonical `RowBinary` length prefixes. */
#[inline]
pub(crate) fn write_var_uint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

/** Exact encoded byte length of `value` as an unsigned LEB128 `VarUInt`. */
#[inline]
pub(crate) fn var_uint_len(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        let bits = 64 - value.leading_zeros() as usize;
        bits.div_ceil(7)
    }
}

/** Read an unsigned LEB128 `VarUInt` from `data[*at..]` and advance `*at`. */
#[inline]
pub(crate) fn read_var_uint(data: &[u8], at: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = read_u8(data, at)?;
        if shift == 63 && byte > 1 {
            return Err(cannot_decompress("VarUInt overflows u64"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift > 63 {
            return Err(cannot_decompress("VarUInt exceeds 10 bytes"));
        }
    }
}
