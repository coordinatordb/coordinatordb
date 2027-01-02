/*!
 * Compressed, checksummed blocks: the unit in which file-based table engines write
 * column data.
 *
 * A block is a 13-byte header followed by its data:
 *
 * ```text
 * offset  size  field
 *      0     4  checksum      CRC32C (Castagnoli) of every byte after it, little-endian
 *      4     1  method        how `data` is compressed: 0x02 None, 0x82 LZ4, 0x90 Zstd,
 *                             0x91 Chain, 0x92 Packed, 0x93 StringPacked, 0x94 Rle,
 *                             0x95 BitPacked, 0x96 Alp, 0x97 ZstdDict
 *      5     4  compressed    the length of `data`, little-endian
 *      9     4  decompressed  the length `data` decompresses to, little-endian
 *     13     -  data
 * ```
 *
 * The checksum covers the method and both lengths as well as the data, so a damaged
 * header is caught before its lengths are trusted. Blocks follow each other in a file
 * with no framing beyond their headers: [`BlockHeader::block_len`] gives the offset of
 * the next one.
 *
 * The compressed size counts only payload bytes; the checksum also protects the header.
 *
 * # Examples
 *
 * ```
 * use coordinator_blocks::{read_block, write_block, Method};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let data = b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
 * let mut file = Vec::new();
 * write_block(Method::Lz4, data, &mut file)?;
 * assert!(file.len() < data.len());
 * let mut out = Vec::new();
 * let used = read_block(&file, &mut out)?;
 * assert_eq!((used, &out[..]), (file.len(), &data[..]));
 * # Ok(())
 * # }
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

use coordinator_types::{Error, ErrorCode, Result};

mod alp;
mod bitpack;
mod framing;
mod numeric;
mod rle;
mod strings;
mod transform;
mod zstd_dict;

pub use alp::{decode_alp, try_pack_alp, write_alp_block};
pub use bitpack::{BitPackMode, decode_bitpack, try_pack_bitpack, write_bitpack_block};
pub use numeric::{
    NumericStream, is_progression_stream, pack_numeric, read_progression, read_progression_indices,
};
pub use rle::{
    decode_rle, filter_rle_runs, read_rle_range, rle_constant_value, rle_is_all_one,
    rle_is_all_zero, try_pack_rle, write_rle_block,
};
pub use strings::{
    DecodedStringDict, DictCodes, StringBlockInfo, StringPackMode, StringSubMode,
    decode_string_block_dict, decode_string_block_selected, decode_string_block_to_rowbinary,
    decode_string_block_uncompressed_lengths, filter_string_block_eq_or_in, inspect_string_block,
    parse_rowbinary_strings, try_pack_strings, write_string_block,
    write_string_block_from_rowbinary,
};
pub use transform::{Transform, TransformKind};
pub use zstd_dict::{
    CompiledZstdDict, MAX_DICT_BYTES, MIN_DICT_BYTES, read_zstd_dict_block, train_zstd_dict,
    write_zstd_dict_block,
};

/** The length of a block header in bytes. */
pub const HEADER_SIZE: usize = 13;

/** How the data of a block is compressed. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Method {
    /** Stored as is. */
    None = 0x02,
    /** LZ4 block format (no frame). */
    Lz4 = 0x82,
    /** ZSTD block format (no frame). */
    Zstd = 0x90,
    /** A transform chain around an inner compressed block. */
    Chain = 0x91,
    /** Narrow offsets or a constant stride in a numeric column. */
    Packed = 0x92,
    /** Dense whole-string-aligned block (`Split`, `Dict`, or `Fsst`). */
    StringPacked = 0x93,
    /** Run-length encoded fixed-width values or null maps. */
    Rle = 0x94,
    /** FastLanes SIMD 1024-element FoR / Delta bit-packing. */
    BitPacked = 0x95,
    /** Lossless bit-exact ALP + ALP-RD floating-point compression. */
    Alp = 0x96,
    /** ZSTD raw block compressed with an external trained dictionary. */
    ZstdDict = 0x97,
}

impl Method {
    /** The method of a header's method byte, or `None` for one this version cannot read. */
    pub fn from_byte(byte: u8) -> Option<Method> {
        match byte {
            0x02 => Some(Method::None),
            0x82 => Some(Method::Lz4),
            0x90 => Some(Method::Zstd),
            0x91 => Some(Method::Chain),
            0x92 => Some(Method::Packed),
            0x93 => Some(Method::StringPacked),
            0x94 => Some(Method::Rle),
            0x95 => Some(Method::BitPacked),
            0x96 => Some(Method::Alp),
            0x97 => Some(Method::ZstdDict),
            _ => None,
        }
    }
}

/** The parsed header of a block. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHeader {
    /** The CRC32C recorded for the bytes after it. */
    pub checksum: u32,
    /** The raw method byte; see [`Method::from_byte`]. */
    pub method: u8,
    /** The length of the block's data. */
    pub compressed: u32,
    /** The length the data decompresses to. */
    pub decompressed: u32,
}

impl BlockHeader {
    /**
     * Read the header at the start of `bytes`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when `bytes` is shorter than a header: the file ends inside a
     * block.
     */
    pub fn read(bytes: &[u8]) -> Result<BlockHeader> {
        let Some(head) = bytes.get(..HEADER_SIZE) else {
            return Err(truncated(bytes.len(), HEADER_SIZE));
        };
        let u32_at =
            |at: usize| u32::from_le_bytes([head[at], head[at + 1], head[at + 2], head[at + 3]]);
        Ok(BlockHeader {
            checksum: u32_at(0),
            method: head[4],
            compressed: u32_at(5),
            decompressed: u32_at(9),
        })
    }

    /** The length of the whole block: header and data. */
    pub fn block_len(&self) -> usize {
        HEADER_SIZE + self.compressed as usize
    }
}

/** The error of a block that ends early: `have` of the `need` bytes are there. */
fn truncated(have: usize, need: usize) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!("compressed block is truncated: {have} of {need} bytes"),
    )
}

/** An error of a block whose checksum holds but whose data cannot be decompressed. */
pub(crate) fn cannot_decompress(detail: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::CannotDecompress,
        format!("cannot decompress block: {detail}"),
    )
}

/**
 * Append a block holding `data` to `out`.
 *
 * LZ4 that does not make the data smaller is not worth decompressing, so such a block
 * is stored with [`Method::None`] instead.
 *
 * # Arguments
 *
 * * `method` - The compression to use.
 * * `data` - The bytes to store; at most `u32::MAX` of them.
 * * `out` - The buffer the block is appended to.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when `data` is longer than a block can hold: engines cut their data
 * into blocks far smaller than that.
 */
pub fn write_block(method: Method, data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    write_block_with_level(method, 3, data, out)
}

/** Append one block using an explicit codec writer level. */
pub fn write_block_with_level(
    method: Method,
    level: i32,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    write_block_with_dict(method, level, None, data, out)
}

/**
 * Append one block using an explicit codec writer level and optional ZSTD dictionary.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when `data` exceeds 4 GiB, a structural codec is passed directly, or
 * `Method::ZstdDict` is requested without a dictionary.
 */
pub fn write_block_with_dict(
    method: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let decompressed = u32::try_from(data.len()).map_err(|_| {
        Error::internal(format!(
            "a block of {} bytes is longer than 4 GiB",
            data.len()
        ))
    })?;
    match method {
        Method::Packed => return Err(Error::internal("packed blocks require a numeric stream")),
        Method::StringPacked => {
            return Err(Error::internal(
                "string-packed blocks require write_string_block",
            ));
        }
        Method::Rle => return Err(Error::internal("RLE blocks require write_rle_block")),
        Method::BitPacked => {
            return Err(Error::internal(
                "bit-packed blocks require write_bitpack_block",
            ));
        }
        Method::Alp => return Err(Error::internal("ALP blocks require write_alp_block")),
        Method::Chain => {
            return Err(Error::internal(
                "a transform chain requires write_block_chain",
            ));
        }
        Method::ZstdDict => {
            let Some(dict) = dict else {
                return Err(Error::internal(
                    "ZstdDict blocks require a compiled ZSTD dictionary",
                ));
            };
            return write_zstd_dict_block(dict, level, data, out);
        }
        _ => {}
    }
    let start = out.len();
    out.resize(start + HEADER_SIZE, 0);
    let mut used = Method::None;
    match method {
        Method::None => {}
        Method::Packed
        | Method::Chain
        | Method::StringPacked
        | Method::Rle
        | Method::BitPacked
        | Method::Alp
        | Method::ZstdDict => unreachable!(),
        Method::Lz4 => {
            let bound = lz4_flex::block::get_maximum_output_size(data.len());
            out.resize(start + HEADER_SIZE + bound, 0);
            match lz4_flex::block::compress_into(data, &mut out[start + HEADER_SIZE..]) {
                Ok(n) if n < data.len() => {
                    out.truncate(start + HEADER_SIZE + n);
                    used = Method::Lz4;
                }
                _ => out.truncate(start + HEADER_SIZE),
            }
        }
        Method::Zstd => {
            let compressed = zstd::bulk::compress(data, level).map_err(|error| {
                out.truncate(start);
                Error::internal(format!("cannot compress block: {error}"))
            })?;
            if compressed.len() < data.len() {
                out.extend_from_slice(&compressed);
                used = Method::Zstd;
            }
        }
    }
    if used == Method::None {
        out.extend_from_slice(data);
    }
    let compressed = (out.len() - start - HEADER_SIZE) as u32;
    out[start + 4] = used as u8;
    out[start + 5..start + 9].copy_from_slice(&compressed.to_le_bytes());
    out[start + 9..start + 13].copy_from_slice(&decompressed.to_le_bytes());
    let checksum = crc32c::crc32c(&out[start + 4..]);
    out[start..start + 4].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

/** Append a block transformed in chain order and then compressed by `method`. */
pub fn write_block_chain(
    transforms: &[Transform],
    method: Method,
    level: i32,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    write_block_chain_with_dict(transforms, method, level, None, data, out)
}

/**
 * Append a block transformed in chain order and then compressed by `method` with an
 * optional ZSTD dictionary.
 */
pub fn write_block_chain_with_dict(
    transforms: &[Transform],
    method: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    if transforms.is_empty() {
        return write_block_with_dict(method, level, dict, data, out);
    }
    if transforms.len() > 8 || matches!(method, Method::Chain) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a block codec chain has at most eight transforms and one outer compression",
        ));
    }
    let mut transformed = data.to_vec();
    for &transform in transforms {
        transformed = transform::encode(transform, &transformed)?;
    }
    let mut inner = Vec::new();
    write_block_with_dict(method, level, dict, &transformed, &mut inner)?;
    write_chain_wrapper(transforms, data.len(), &inner, out)
}

/**
 * Apply a non-empty sequence of transforms in chain order and return the transformed bytes.
 *
 * Used by writers that compose Stage A byte transforms with a structural inner block
 * (such as `Method::Rle`) wrapped via [`write_chain_wrapper`].
 *
 * # Errors
 *
 * `INVALID_DEFINITION` if `transforms` exceeds 8 elements; `CANNOT_DECOMPRESS` if `data`
 * is not aligned to a transform's element width.
 */
pub fn encode_transforms(transforms: &[Transform], data: &[u8]) -> Result<Vec<u8>> {
    if transforms.len() > 8 {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a block codec chain has at most eight transforms",
        ));
    }
    let mut transformed = data.to_vec();
    for &transform in transforms {
        transformed = transform::encode(transform, &transformed)?;
    }
    Ok(transformed)
}

/**
 * Wrap an already-encoded inner block (such as `Rle` or `BitPacked`) inside a
 * `Method::Chain` transform block.
 */
pub fn write_chain_wrapper(
    transforms: &[Transform],
    decompressed: usize,
    inner_block: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    if transforms.is_empty() || transforms.len() > 8 {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a block codec chain requires between one and eight transforms",
        ));
    }
    let inner_header = BlockHeader::read(inner_block)?;
    if matches!(Method::from_byte(inner_header.method), Some(Method::Chain)) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "a transform chain cannot nest another chain",
        ));
    }
    let decompressed = u32::try_from(decompressed)
        .map_err(|_| Error::internal("a transformed block is longer than 4 GiB"))?;
    let start = out.len();
    out.resize(start + HEADER_SIZE, 0);
    out.push(transforms.len() as u8);
    for transform in transforms {
        out.push(transform.kind as u8);
        out.push(transform.width);
    }
    out.extend_from_slice(inner_block);
    let compressed = u32::try_from(out.len() - start - HEADER_SIZE).map_err(|_| {
        out.truncate(start);
        Error::internal("a transformed block is longer than 4 GiB")
    })?;
    out[start + 4] = Method::Chain as u8;
    out[start + 5..start + 9].copy_from_slice(&compressed.to_le_bytes());
    out[start + 9..start + 13].copy_from_slice(&decompressed.to_le_bytes());
    let checksum = crc32c::crc32c(&out[start + 4..]);
    out[start..start + 4].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

/**
 * Check the block at the start of `bytes` and append its decompressed data to `out`.
 *
 * Transparently decodes `None`, `Lz4`, `Zstd`, `Chain`, `Packed`, `StringPacked`, `Rle`,
 * `BitPacked`, and `Alp`. Blocks using `ZstdDict` require [`read_block_with_dict`] and
 * return `CANNOT_DECOMPRESS` if read without a dictionary.
 *
 * # Returns
 *
 * The length of the block, where the next one starts.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `bytes` ends inside the block.
 * * `CHECKSUM_DOESNT_MATCH` - the block's bytes are not the ones written.
 * * `CANNOT_DECOMPRESS` - the checksum holds, but the method is unknown, requires a
 *   dictionary, or the data does not decompress to exactly the recorded length.
 *
 * On an error `out` holds what it held before.
 */
pub fn read_block(bytes: &[u8], out: &mut Vec<u8>) -> Result<usize> {
    read_block_with_dict(bytes, None, out)
}

/**
 * Check the block at the start of `bytes` and append its decompressed data to `out`,
 * supplying an optional compiled ZSTD dictionary for `Method::ZstdDict` blocks or
 * dictionary-framed sub-streams.
 *
 * # Returns
 *
 * The length of the block, where the next one starts.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `bytes` ends inside the block.
 * * `CHECKSUM_DOESNT_MATCH` - the block's bytes are not the ones written.
 * * `CANNOT_DECOMPRESS` - unknown method, missing dictionary, or corrupted payload.
 *
 * On an error `out` holds what it held before.
 */
pub fn read_block_with_dict(
    bytes: &[u8],
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let header = BlockHeader::read(bytes)?;
    let len = header.block_len();
    let data = checked_payload(bytes, &header)?;
    let size = header.decompressed as usize;
    let start = out.len();
    let result: Result<()> = match Method::from_byte(header.method) {
        Some(Method::None) if data.len() == size => {
            out.extend_from_slice(data);
            Ok(())
        }
        Some(Method::None) => Err(cannot_decompress(format!(
            "{} stored bytes, {size} recorded",
            data.len()
        ))),
        // Under Miri, fall through to the pure-Rust `lz4_flex` arm below because
        // Miri cannot invoke foreign C functions (`lz4_sys::LZ4_decompress_safe`).
        #[cfg(not(miri))]
        Some(Method::Lz4)
            if let (Ok(input_len), Ok(output_len)) =
                (i32::try_from(data.len()), i32::try_from(size)) =>
        {
            out.reserve(size);
            // SAFETY: the bounded decoder accepts uninitialized output. Its destination
            // has at least size writable bytes, and does not overlap the compressed input.
            let decoded = unsafe {
                lz4_sys::LZ4_decompress_safe(
                    data.as_ptr().cast(),
                    out.spare_capacity_mut().as_mut_ptr().cast(),
                    input_len,
                    output_len,
                )
            };
            if decoded != output_len {
                Err(cannot_decompress(format!(
                    "invalid LZ4 block: decoded {decoded}, expected {size}"
                )))
            } else {
                // SAFETY: success initialized exactly size bytes after the old end.
                unsafe {
                    out.set_len(start + size);
                }
                Ok(())
            }
        }
        Some(Method::Lz4) => {
            out.resize(start + size, 0);
            match lz4_flex::block::decompress_into(data, &mut out[start..]) {
                Ok(n) if n == size => Ok(()),
                Ok(n) => Err(cannot_decompress(format!(
                    "{n} bytes decompressed, {size} recorded"
                ))),
                Err(e) => Err(cannot_decompress(e)),
            }
        }
        Some(Method::Zstd) => match zstd::bulk::decompress(data, size) {
            Ok(decoded) if decoded.len() == size => {
                out.extend_from_slice(&decoded);
                Ok(())
            }
            Ok(decoded) => Err(cannot_decompress(format!(
                "{} bytes decompressed, {size} recorded",
                decoded.len()
            ))),
            Err(error) => Err(cannot_decompress(error)),
        },
        Some(Method::ZstdDict) => {
            let Some(dict) = dict else {
                return Err(cannot_decompress("block requires a ZSTD dictionary"));
            };
            let decoded = dict.decompress(data, size)?;
            out.extend_from_slice(&decoded);
            Ok(())
        }
        Some(Method::Packed) => numeric::unpack(data, size, out),
        Some(Method::StringPacked) => {
            strings::decode_string_payload_to_rowbinary(data, size, dict, out)
        }
        Some(Method::Rle) => rle::decode_rle_payload(data, size, dict, out),
        Some(Method::BitPacked) => bitpack::decode_bitpack_payload(data, size, dict, out),
        Some(Method::Alp) => alp::decode_alp_payload(data, size, dict, out),
        Some(Method::Chain) => {
            let Some(&count) = data.first() else {
                return Err(cannot_decompress("a transform chain has no header"));
            };
            if count == 0 || count > 8 {
                return Err(cannot_decompress(format!(
                    "a transform chain has {count} transforms, expected 1..=8"
                )));
            }
            let mut at = 1;
            let mut transforms = Vec::with_capacity(count as usize);
            for _ in 0..count {
                if at + 2 > data.len() {
                    return Err(cannot_decompress("a transform chain ends in its header"));
                }
                let kind = TransformKind::from_byte(data[at]).ok_or_else(|| {
                    cannot_decompress(format!("unknown transform {:#04x}", data[at]))
                })?;
                let transform = Transform::new(kind, data[at + 1])
                    .map_err(|error| cannot_decompress(error.message()))?;
                transforms.push(transform);
                at += 2;
            }
            let inner = &data[at..];
            let inner_header = BlockHeader::read(inner)?;
            if matches!(Method::from_byte(inner_header.method), Some(Method::Chain)) {
                return Err(cannot_decompress(
                    "a transform chain cannot nest another chain",
                ));
            }
            // Compute tight forward length upper bounds for each layer starting from the
            // declared final `size` before decompressing `inner`, so a crafted chain cannot
            // allocate gigabytes of RAM via an oversized inner block or exponentially expand
            // stacked transforms before length bounds are checked.
            let mut max_lens = Vec::with_capacity(transforms.len());
            let mut cur_max = size;
            for &transform in &transforms {
                max_lens.push(cur_max);
                cur_max = transform::max_encoded_len(transform, cur_max)?;
            }
            let inner_len = inner_header.block_len();
            if inner.len() < inner_len {
                return Err(truncated(inner.len(), inner_len));
            }
            if at.checked_add(inner_len) != Some(data.len()) {
                return Err(cannot_decompress("bytes follow an inner transformed block"));
            }
            if (inner_header.decompressed as usize) > cur_max {
                return Err(cannot_decompress(format!(
                    "transformed payload length {} exceeds chain bound {cur_max}",
                    inner_header.decompressed
                )));
            }
            let mut decoded = Vec::new();
            let used = read_block_with_dict(inner, dict, &mut decoded)?;
            if at + used != data.len() {
                return Err(cannot_decompress("bytes follow an inner transformed block"));
            }
            if decoded.len() > cur_max {
                return Err(cannot_decompress(format!(
                    "transformed payload length {} exceeds chain bound {cur_max}",
                    decoded.len()
                )));
            }
            for (&transform, &max_out) in transforms.iter().rev().zip(max_lens.iter().rev()) {
                decoded = transform::decode_bounded(transform, &decoded, max_out)?;
            }
            if decoded.len() != size {
                return Err(cannot_decompress(format!(
                    "{} transformed bytes, {size} recorded",
                    decoded.len()
                )));
            }
            out.extend_from_slice(&decoded);
            Ok(())
        }
        None => Err(cannot_decompress(format!(
            "unknown method {:#04x}",
            header.method
        ))),
    };
    if let Err(err) = result {
        out.truncate(start);
        return Err(err);
    }
    Ok(len)
}

/**
 * Verify the CRC32C checksum and length of the block at the start of `bytes`, returning
 * its payload slice on success.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` if `bytes` is shorter than `header.block_len()`.
 * * `CHECKSUM_DOESNT_MATCH` if the computed CRC32C disagrees with `header.checksum`.
 */
pub fn checked_payload<'a>(bytes: &'a [u8], header: &BlockHeader) -> Result<&'a [u8]> {
    let len = header.block_len();
    let Some(block) = bytes.get(..len) else {
        return Err(truncated(bytes.len(), len));
    };
    let actual = crc32c::crc32c(&block[4..]);
    if actual != header.checksum {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            format!(
                "checksum doesn't match: block has {:#010x}, its bytes have {actual:#010x}",
                header.checksum
            ),
        ));
    }
    Ok(&block[HEADER_SIZE..])
}

#[cfg(test)]
mod tests;
