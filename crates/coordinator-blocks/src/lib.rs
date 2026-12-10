/*!
 * Compressed, checksummed blocks: the unit in which file-based table engines write
 * column data.
 *
 * A block is a 13-byte header followed by its data:
 *
 * ```text
 * offset  size  field
 *      0     4  checksum      CRC32C (Castagnoli) of every byte after it, little-endian
 *      4     1  method        how `data` is compressed: 0x02 none, 0x82 LZ4, 0x90 Zstd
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

use coordinator_types::{Error, ErrorCode, Result};

mod numeric;
pub use numeric::{NumericStream, is_progression_stream, pack_numeric, read_progression};
mod transform;
pub use transform::{Transform, TransformKind};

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
fn cannot_decompress(detail: impl std::fmt::Display) -> Error {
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
    let decompressed = u32::try_from(data.len()).map_err(|_| {
        Error::internal(format!(
            "a block of {} bytes is longer than 4 GiB",
            data.len()
        ))
    })?;
    match method {
        Method::Packed => return Err(Error::internal("packed blocks require a numeric stream")),
        Method::Chain => {
            return Err(Error::internal(
                "a transform chain requires write_block_chain",
            ));
        }
        _ => {}
    }
    let start = out.len();
    out.resize(start + HEADER_SIZE, 0);
    let mut used = Method::None;
    match method {
        Method::None => {}
        Method::Packed | Method::Chain => unreachable!(),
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
    if transforms.is_empty() {
        return write_block_with_level(method, level, data, out);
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
    write_block_with_level(method, level, &transformed, &mut inner)?;
    let decompressed = u32::try_from(data.len())
        .map_err(|_| Error::internal("a transformed block is longer than 4 GiB"))?;
    let start = out.len();
    out.resize(start + HEADER_SIZE, 0);
    out.push(transforms.len() as u8);
    for transform in transforms {
        out.push(transform.kind as u8);
        out.push(transform.width);
    }
    out.extend_from_slice(&inner);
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
 * # Returns
 *
 * The length of the block, where the next one starts.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `bytes` ends inside the block.
 * * `CHECKSUM_DOESNT_MATCH` - the block's bytes are not the ones written.
 * * `CANNOT_DECOMPRESS` - the checksum holds, but the method is unknown, or the data
 *   does not decompress to exactly the recorded length.
 *
 * On an error `out` holds what it held before.
 */
pub fn read_block(bytes: &[u8], out: &mut Vec<u8>) -> Result<usize> {
    let header = BlockHeader::read(bytes)?;
    let len = header.block_len();
    let data = checked_payload(bytes, &header)?;
    let size = header.decompressed as usize;
    match Method::from_byte(header.method) {
        Some(Method::None) if data.len() == size => out.extend_from_slice(data),
        Some(Method::None) => {
            return Err(cannot_decompress(format!(
                "{} stored bytes, {size} recorded",
                data.len()
            )));
        }
        Some(Method::Lz4)
            if let (Ok(input_len), Ok(output_len)) =
                (i32::try_from(data.len()), i32::try_from(size)) =>
        {
            let start = out.len();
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
                return Err(cannot_decompress(format!(
                    "invalid LZ4 block: decoded {decoded}, expected {size}"
                )));
            }
            // SAFETY: success initialized exactly size bytes after the old end.
            unsafe {
                out.set_len(start + size);
            }
        }
        Some(Method::Lz4) => {
            let start = out.len();
            out.resize(start + size, 0);
            match lz4_flex::block::decompress_into(data, &mut out[start..]) {
                Ok(n) if n == size => {}
                Ok(n) => {
                    out.truncate(start);
                    return Err(cannot_decompress(format!(
                        "{n} bytes decompressed, {size} recorded"
                    )));
                }
                Err(e) => {
                    out.truncate(start);
                    return Err(cannot_decompress(e));
                }
            }
        }
        Some(Method::Zstd) => match zstd::bulk::decompress(data, size) {
            Ok(decoded) if decoded.len() == size => out.extend_from_slice(&decoded),
            Ok(decoded) => {
                return Err(cannot_decompress(format!(
                    "{} bytes decompressed, {size} recorded",
                    decoded.len()
                )));
            }
            Err(error) => return Err(cannot_decompress(error)),
        },
        Some(Method::Packed) => numeric::unpack(data, size, out)?,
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
            let mut decoded = Vec::new();
            let used = read_block(inner, &mut decoded)?;
            if at + used != data.len() {
                return Err(cannot_decompress("bytes follow an inner transformed block"));
            }
            for transform in transforms.iter().rev() {
                decoded = transform::decode(*transform, &decoded)?;
            }
            if decoded.len() != size {
                return Err(cannot_decompress(format!(
                    "{} transformed bytes, {size} recorded",
                    decoded.len()
                )));
            }
            out.extend_from_slice(&decoded);
        }
        None => {
            return Err(cannot_decompress(format!(
                "unknown method {:#04x}",
                header.method
            )));
        }
    }
    Ok(len)
}

fn checked_payload<'a>(bytes: &'a [u8], header: &BlockHeader) -> Result<&'a [u8]> {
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
mod tests {
    use super::*;

    /** Rewrite the checksum of the block at the start of `block` to match its bytes. */
    fn reseal(block: &mut [u8]) {
        let crc = crc32c::crc32c(&block[4..]);
        block[..4].copy_from_slice(&crc.to_le_bytes());
    }

    fn sample(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i % 7) as u8).collect()
    }

    #[test]
    fn round_trip_all_methods_and_sizes() {
        for method in [Method::None, Method::Lz4, Method::Zstd] {
            for n in [0, 1, 13, 1000, 70_000] {
                let data = sample(n);
                let mut file = b"prefix".to_vec();
                write_block(method, &data, &mut file).unwrap();
                let mut out = b"kept".to_vec();
                let used = read_block(&file[6..], &mut out).unwrap();
                assert_eq!(used, file.len() - 6);
                assert_eq!(&out[..4], b"kept");
                assert_eq!(&out[4..], &data[..], "{method:?} {n}");
            }
        }
    }

    #[test]
    fn layout_of_a_stored_block() {
        let mut file = Vec::new();
        write_block(Method::None, b"abc", &mut file).unwrap();
        assert_eq!(file.len(), HEADER_SIZE + 3);
        assert_eq!(file[4], 0x02);
        assert_eq!(&file[5..9], &3u32.to_le_bytes());
        assert_eq!(&file[9..13], &3u32.to_le_bytes());
        assert_eq!(&file[13..], b"abc");
        assert_eq!(&file[..4], &crc32c::crc32c(&file[4..]).to_le_bytes());
        let header = BlockHeader::read(&file).unwrap();
        assert_eq!(
            (
                header.method,
                header.compressed,
                header.decompressed,
                header.block_len()
            ),
            (2, 3, 3, 16)
        );
    }

    #[test]
    fn incompressible_lz4_is_stored() {
        let data: Vec<u8> = (0..64u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        let mut file = Vec::new();
        write_block(Method::Lz4, &data, &mut file).unwrap();
        assert_eq!(file[4], Method::None as u8);
        let mut out = Vec::new();
        read_block(&file, &mut out).unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn consecutive_blocks() {
        let mut file = Vec::new();
        write_block(Method::Lz4, &sample(500), &mut file).unwrap();
        write_block(Method::None, b"tail", &mut file).unwrap();
        let mut out = Vec::new();
        let first = read_block(&file, &mut out).unwrap();
        let second = read_block(&file[first..], &mut out).unwrap();
        assert_eq!(first + second, file.len());
        assert_eq!(&out[500..], b"tail");
    }

    #[test]
    fn every_flipped_byte_is_caught_by_the_checksum() {
        let mut file = Vec::new();
        write_block(Method::Lz4, &sample(300), &mut file).unwrap();
        for i in 0..file.len() {
            // A flipped length byte can make the block look longer than the bytes there.
            if (5..9).contains(&i) {
                continue;
            }
            let mut bad = file.clone();
            bad[i] ^= 0x10;
            let mut out = Vec::new();
            let err = read_block(&bad, &mut out).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ChecksumDoesntMatch, "byte {i}");
            assert!(out.is_empty());
        }
    }

    #[test]
    fn truncated_blocks_are_format_errors() {
        let mut file = Vec::new();
        write_block(Method::None, b"abcdef", &mut file).unwrap();
        for cut in [0, 5, HEADER_SIZE - 1, HEADER_SIZE, file.len() - 1] {
            let err = read_block(&file[..cut], &mut Vec::new()).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::FormatError, "cut at {cut}");
        }
        let err = read_block(&file[..HEADER_SIZE + 2], &mut Vec::new()).unwrap_err();
        assert_eq!(
            err.message(),
            "compressed block is truncated: 15 of 19 bytes"
        );
    }

    #[test]
    fn garbage_lz4_with_a_valid_checksum_cannot_be_decompressed() {
        let mut file = Vec::new();
        write_block(Method::Lz4, &sample(1000), &mut file).unwrap();
        // Replace the data with bytes that are not an LZ4 stream: a literal run whose
        // length points past the end of the input.
        for b in &mut file[HEADER_SIZE..] {
            *b = 0xff;
        }
        reseal(&mut file);
        let mut out = vec![1];
        let err = read_block(&file, &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
        assert_eq!(out, [1], "a failed read leaves the output as it was");
    }

    #[test]
    fn wrong_recorded_size_cannot_be_decompressed() {
        for method in [Method::None, Method::Lz4] {
            let mut file = Vec::new();
            write_block(method, &sample(1000), &mut file).unwrap();
            file[9..13].copy_from_slice(&999u32.to_le_bytes());
            reseal(&mut file);
            let err = read_block(&file, &mut Vec::new()).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::CannotDecompress, "{method:?}");
        }
    }

    #[test]
    fn unknown_method_cannot_be_decompressed() {
        let mut file = Vec::new();
        write_block(Method::None, b"abc", &mut file).unwrap();
        file[4] = 0xff; // An unassigned method byte.
        reseal(&mut file);
        let err = read_block(&file, &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
        assert_eq!(
            err.message(),
            "cannot decompress block: unknown method 0xff"
        );
    }

    #[test]
    fn chain_rejects_zero_transforms_too_many_transforms_and_nested_chains() {
        let mut inner = Vec::new();
        write_block(Method::None, &[1, 0, 0, 0], &mut inner).unwrap();

        let wrap_chain = |payload: &[u8], decompressed: u32| {
            let mut block = vec![0; HEADER_SIZE];
            block.extend_from_slice(payload);
            block[4] = Method::Chain as u8;
            block[5..9].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            block[9..13].copy_from_slice(&decompressed.to_le_bytes());
            reseal(&mut block);
            block
        };

        let mut zero_payload = vec![0u8];
        zero_payload.extend_from_slice(&inner);
        let err = read_block(&wrap_chain(&zero_payload, 4), &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

        let mut too_many = vec![9u8];
        for _ in 0..9 {
            too_many.push(TransformKind::Delta as u8);
            too_many.push(4);
        }
        too_many.extend_from_slice(&inner);
        let err = read_block(&wrap_chain(&too_many, 4), &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

        let transform = Transform::new(TransformKind::Delta, 4).unwrap();
        let mut inner_chain = Vec::new();
        write_block_chain(
            &[transform],
            Method::None,
            0,
            &[1, 0, 0, 0],
            &mut inner_chain,
        )
        .unwrap();
        let mut nested_payload = vec![1u8, TransformKind::Delta as u8, 4];
        nested_payload.extend_from_slice(&inner_chain);
        let err = read_block(&wrap_chain(&nested_payload, 4), &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
    }
}
