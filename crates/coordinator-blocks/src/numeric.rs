use super::{HEADER_SIZE, Method, alp, bitpack, cannot_decompress, rle};
use coordinator_types::Result;

/** Physical fixed-width words eligible for lossless packing in a numeric or null-map stream. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NumericStream {
    /** 1-byte boolean / null-map stream (`0` or `1`). */
    NullMap,
    /** 1-byte integer stream (`Int8`, `UInt8`, `Bool`, `Enum8`). */
    Integer8,
    /** 2-byte integer stream (`Int16`, `UInt16`, `Date`, `Enum16`). */
    Integer16,
    /** 4-byte integer stream (`Int32`, `UInt32`, `Date32`, `DateTime`, `IPv4`, `Decimal32`). */
    Integer32,
    /** 8-byte integer stream (`Int64`, `UInt64`, `DateTime64`, `Time64`, `Decimal64`). */
    Integer64,
    /** 4-byte IEEE-754 floating-point stream (`Float32`). */
    Float32,
    /** 8-byte IEEE-754 floating-point stream (`Float64`). */
    Float64,
}

impl NumericStream {
    /** Compatibility alias for 8-byte integers (`Integer64`). */
    #[allow(non_upper_case_globals)]
    pub const Integer: Self = Self::Integer64;

    /** Compatibility alias for 8-byte floats (`Float64`). */
    #[allow(non_upper_case_globals)]
    pub const Float: Self = Self::Float64;

    /** Width of one physical element in bytes. */
    pub const fn elem_width(self) -> usize {
        match self {
            Self::NullMap | Self::Integer8 => 1,
            Self::Integer16 => 2,
            Self::Integer32 | Self::Float32 => 4,
            Self::Integer64 | Self::Float64 => 8,
        }
    }
}

const POWERS: [f64; 10] = [
    1.,
    10.,
    100.,
    1_000.,
    10_000.,
    100_000.,
    1_000_000.,
    10_000_000.,
    100_000_000.,
    1_000_000_000.,
];
const INTEGER: u8 = 255;
const INTEGER32: u8 = 254;
const DELTA_BITS: usize = 3;
const MODULAR: usize = 5;

fn decimal(word: &[u8; 8], scale: f64) -> Option<i64> {
    let value = f64::from_le_bytes(*word);
    let rounded = (value * scale).round();
    if rounded.abs() > (1u64 << 52) as f64 {
        return None;
    }
    let integer = rounded as i64;
    ((integer as f64 / scale).to_bits() == value.to_bits()).then_some(integer)
}

/** Whether `block` already stores a seekable arithmetic or modular progression. */
fn is_seekable_progression_block(block: &[u8]) -> bool {
    let Ok(header) = super::BlockHeader::read(block) else {
        return false;
    };
    let layout = block.get(HEADER_SIZE + 1).copied().map(usize::from);
    header.method == Method::Packed as u8
        && matches!(
            (layout, header.compressed),
            (Some(0), 18) | (Some(MODULAR), 34)
        )
}

/**
 * Replace an already compressed block only if a specialized lossless representation is
 * strictly smaller.
 *
 * Strategy order:
 * 1. For `NullMap`: RLE (`Method::Rle`, collapses constant all-zero/all-one maps to 21 bytes).
 * 2. For `Integer32`, `Integer64`, `Float64` (`>= 128` elements): try seekable progression /
 *    modular / narrow-offset `Method::Packed` first so `read_progression` remains active.
 * 3. If the block is not a seekable progression: try RLE (`Method::Rle`), then ALP / ALP-RD
 *    (`Method::Alp`) for `Float32`/`Float64` or FastLanes `Method::BitPacked` for integers,
 *    always retaining whichever representation produces the fewest bytes.
 */
pub fn pack_numeric(stream: NumericStream, data: &[u8], block: &mut Vec<u8>) {
    let elem_width = stream.elem_width();
    if data.is_empty() || !data.len().is_multiple_of(elem_width) {
        return;
    }

    match stream {
        NumericStream::NullMap => {
            let _ = rle::try_pack_rle(1, data, block);
        }
        NumericStream::Integer8 | NumericStream::Integer16 => {
            let _ = rle::try_pack_rle(elem_width, data, block);
            let _ = bitpack::try_pack_bitpack(elem_width, data, block);
        }
        NumericStream::Integer32 => {
            let (words, tail) = data.as_chunks::<4>();
            if tail.is_empty() && words.len() >= 128 {
                pack_words(
                    words,
                    INTEGER32,
                    |w| Some(i64::from(u32::from_le_bytes(*w))),
                    block,
                );
                if is_seekable_progression_block(block) {
                    return;
                }
            }
            let _ = rle::try_pack_rle(4, data, block);
            let _ = bitpack::try_pack_bitpack(4, data, block);
        }
        NumericStream::Integer64 => {
            let (words, tail) = data.as_chunks::<8>();
            if tail.is_empty() && words.len() >= 128 {
                pack_words(words, INTEGER, |w| Some(i64::from_le_bytes(*w)), block);
                if is_seekable_progression_block(block) {
                    return;
                }
            }
            let _ = rle::try_pack_rle(8, data, block);
            let _ = bitpack::try_pack_bitpack(8, data, block);
        }
        NumericStream::Float32 => {
            let _ = rle::try_pack_rle(4, data, block);
            let _ = alp::try_pack_alp(4, data, block);
        }
        NumericStream::Float64 => {
            let (words, tail) = data.as_chunks::<8>();
            if tail.is_empty()
                && words.len() >= 128
                && let Some(exp) = POWERS.iter().position(|&scale| {
                    words
                        .iter()
                        .step_by(words.len().div_ceil(16))
                        .all(|word| decimal(word, scale).is_some())
                })
            {
                pack_words(words, exp as u8, |w| decimal(w, POWERS[exp]), block);
                if is_seekable_progression_block(block) {
                    return;
                }
            }
            let _ = rle::try_pack_rle(8, data, block);
            let _ = alp::try_pack_alp(8, data, block);
        }
    }
}

fn pack_words<const N: usize>(
    words: &[[u8; N]],
    exponent: u8,
    decode: impl Fn(&[u8; N]) -> Option<i64>,
    block: &mut Vec<u8>,
) {
    let Some(first) = decode(&words[0]) else {
        return;
    };
    let Some(second) = decode(&words[1]) else {
        return;
    };
    let step = second.wrapping_sub(first);
    let mut previous = first;
    let mut alternate = None;
    let mut binary_deltas = true;
    let (mut lo, mut hi) = (first, first);
    for (i, word) in words.iter().enumerate() {
        let Some(value) = decode(word) else {
            return;
        };
        lo = lo.min(value);
        hi = hi.max(value);
        let delta = value.wrapping_sub(previous);
        if i != 0 && delta != step && binary_deltas {
            binary_deltas = *alternate.get_or_insert(delta) == delta;
        }
        previous = value;
    }
    let span = hi.abs_diff(lo);
    // Both possible deltas are congruent modulo their difference. A range shorter
    // than the modulus has exactly one representative of each residue.
    let cycle = alternate.and_then(|other| {
        let modulus = step.abs_diff(other);
        let forward = step.max(other);
        (binary_deltas
            && step.min(other) < 0
            && forward > 0
            && modulus <= i64::MAX as u64
            && span < modulus)
            .then_some((forward as u64, modulus))
    });
    let binary_size = 26 + (words.len() - 1).div_ceil(8);
    let width = if binary_deltas && alternate.is_none() {
        0
    } else if cycle.is_some() {
        MODULAR
    } else if binary_deltas && binary_size < 10 + words.len() {
        DELTA_BITS
    } else if span <= u8::MAX.into() {
        1
    } else if span <= u16::MAX.into() {
        2
    } else if span <= u32::MAX.into() {
        4
    } else {
        return;
    };
    let size = match width {
        0 => 18,
        DELTA_BITS => binary_size,
        MODULAR => 34,
        _ => 10 + words.len() * width,
    };
    if HEADER_SIZE + size >= block.len() {
        return;
    }
    block.truncate(HEADER_SIZE);
    block.push(exponent);
    block.push(width as u8);
    block.extend_from_slice(
        &(if width == 0 || width == DELTA_BITS {
            first
        } else {
            lo
        })
        .to_le_bytes(),
    );
    if width == 0 {
        block.extend_from_slice(&step.to_le_bytes());
    } else if let Some((forward, modulus)) = cycle {
        block.extend_from_slice(&first.abs_diff(lo).to_le_bytes());
        block.extend_from_slice(&forward.to_le_bytes());
        block.extend_from_slice(&modulus.to_le_bytes());
    } else if width == DELTA_BITS {
        block.extend_from_slice(&step.to_le_bytes());
        block.extend_from_slice(&alternate.expect("two distinct steps").to_le_bytes());
        let mut previous = first;
        for chunk in words[1..].chunks(8) {
            let mut flags = 0;
            for (bit, word) in chunk.iter().enumerate() {
                let value = decode(word).expect("every word was verified");
                flags |= u8::from(value.wrapping_sub(previous) != step) << bit;
                previous = value;
            }
            block.push(flags);
        }
    } else {
        for word in words {
            let delta = decode(word)
                .expect("every word was verified")
                .wrapping_sub(lo) as u64;
            block.extend_from_slice(&delta.to_le_bytes()[..width]);
        }
    }
    block[4] = Method::Packed as u8;
    block[5..9].copy_from_slice(&(size as u32).to_le_bytes());
    let checksum = crc32c::crc32c(&block[4..]);
    block[..4].copy_from_slice(&checksum.to_le_bytes());
}

/** Whether every block stores only seekable arithmetic parameters. Decoding still
 * verifies the checksum and the parameters of each accessed block. */
pub fn is_progression_stream(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let Ok(header) = super::BlockHeader::read(bytes) else {
            return false;
        };
        let layout = bytes.get(HEADER_SIZE + 1).copied().map(usize::from);
        if header.method != Method::Packed as u8
            || !matches!(
                (layout, header.compressed),
                (Some(0), 18) | (Some(MODULAR), 34)
            )
        {
            return false;
        }
        let Some(rest) = bytes.get(header.block_len()..) else {
            return false;
        };
        bytes = rest;
    }
    true
}

/** Append the little-endian bytes of a packed progression to plain-data storage.
 * The selected range must contain whole output elements. Other layouts and
 * unaligned ranges use the ordinary block decoder. */
pub fn read_progression<T: bytemuck::Pod>(
    bytes: &[u8],
    header: &super::BlockHeader,
    range: std::ops::Range<usize>,
    out: &mut Vec<T>,
) -> Result<bool> {
    if header.method != Method::Packed as u8 || !matches!(header.compressed, 18 | 34) {
        return Ok(false);
    }
    let data = super::checked_payload(bytes, header)?;
    let layout = usize::from(data[1]);
    if !matches!((layout, data.len()), (0, 18) | (MODULAR, 34)) {
        return Ok(false);
    }
    let word = if data[0] == INTEGER32 { 4 } else { 8 };
    let size = header.decompressed as usize;
    if range.start > range.end
        || range.end > size
        || !size.is_multiple_of(word)
        || !range.start.is_multiple_of(word)
        || !range.end.is_multiple_of(word)
        || size_of::<T>() == 0
        || !range.len().is_multiple_of(size_of::<T>())
    {
        return Ok(false);
    }
    let mut parameters = [0; 34];
    parameters[..data.len()].copy_from_slice(data);
    let skip = (range.start / word) as u64;
    if layout == MODULAR {
        let first = read_le_u64(data, 10)?;
        let step = read_le_u64(data, 18)?;
        let modulus = read_le_u64(data, 26)?;
        if modulus > i64::MAX as u64 || first >= modulus || step >= modulus {
            return Err(cannot_decompress("invalid packed numeric block"));
        }
        let offset = ((u128::from(first) + u128::from(step) * u128::from(skip))
            % u128::from(modulus)) as u64;
        parameters[10..18].copy_from_slice(&offset.to_le_bytes());
    } else {
        let base = read_le_u64(data, 2)?;
        let step = read_le_u64(data, 10)?;
        parameters[2..10]
            .copy_from_slice(&base.wrapping_add(step.wrapping_mul(skip)).to_le_bytes());
    }
    unpack(&parameters[..data.len()], range.len(), out)?;
    Ok(true)
}

#[inline(always)]
fn read_le_u64(slice: &[u8], offset: usize) -> Result<u64> {
    let raw: [u8; 8] = slice
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| cannot_decompress("invalid packed numeric block"))?;
    Ok(u64::from_le_bytes(raw))
}

#[inline(always)]
fn read_le_i64(slice: &[u8], offset: usize) -> Result<i64> {
    let raw: [u8; 8] = slice
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| cannot_decompress("invalid packed numeric block"))?;
    Ok(i64::from_le_bytes(raw))
}

/**
 * Decode selected element offsets from a packed progression (`layout == 0` or `MODULAR`) in one
 * verified pass, appending raw little-endian element bytes to `out`.
 *
 * `base_byte_offset` is the byte offset of element `0` within the uncompressed block, and each
 * index in `indices` selects element `base_byte_offset / word + index`. Returns `Ok(false)` when
 * the block is not a seekable progression or any index falls outside the block.
 *
 * # Errors
 *
 * Returns a decompression error if the block checksum or modular parameters are invalid.
 */
pub fn read_progression_indices(
    bytes: &[u8],
    header: &super::BlockHeader,
    base_byte_offset: usize,
    indices: &[u32],
    out: &mut Vec<u8>,
) -> Result<bool> {
    if header.method != Method::Packed as u8 || !matches!(header.compressed, 18 | 34) {
        return Ok(false);
    }
    let data = super::checked_payload(bytes, header)?;
    let exp = data[0];
    let layout = usize::from(data[1]);
    if !matches!((layout, data.len()), (0, 18) | (MODULAR, 34))
        || (exp != INTEGER && exp != INTEGER32 && exp as usize >= POWERS.len())
    {
        return Ok(false);
    }
    let word = if exp == INTEGER32 { 4 } else { 8 };
    let size = header.decompressed as usize;
    if base_byte_offset > size
        || !size.is_multiple_of(word)
        || !base_byte_offset.is_multiple_of(word)
    {
        return Ok(false);
    }
    let total_words = size / word;
    let base_word = base_byte_offset / word;
    if indices
        .iter()
        .any(|&idx| base_word.saturating_add(idx as usize) >= total_words)
    {
        return Ok(false);
    }
    let base = read_le_i64(data, 2)?;
    out.reserve(indices.len() * word);

    macro_rules! emit_words {
        ($emit:expr) => {{
            let mut emit = $emit;
            if layout == 0 {
                let step = read_le_i64(data, 10)?;
                for &idx in indices {
                    let pos = (base_word + idx as usize) as i64;
                    emit(base.wrapping_add(step.wrapping_mul(pos)));
                }
            } else {
                let first = read_le_u64(data, 10)?;
                let step = read_le_u64(data, 18)?;
                let modulus = read_le_u64(data, 26)?;
                if modulus == 0 || modulus > i64::MAX as u64 || first >= modulus || step >= modulus
                {
                    return Err(cannot_decompress("invalid packed numeric block"));
                }
                let mut prev_pos: Option<u64> = None;
                let mut prev_offset = 0u64;
                let mut cached_delta = 0u64;
                let mut cached_step = 0u64;
                for &idx in indices {
                    let pos = (base_word + idx as usize) as u64;
                    let offset = match prev_pos {
                        Some(prev) if pos >= prev => {
                            let delta = pos - prev;
                            if delta == 0 {
                                prev_offset
                            } else if delta == cached_delta {
                                advance(prev_offset, cached_step, modulus)
                            } else {
                                let stride = if delta == 1 {
                                    step
                                } else {
                                    ((u128::from(step) * u128::from(delta)) % u128::from(modulus))
                                        as u64
                                };
                                cached_delta = delta;
                                cached_step = stride;
                                advance(prev_offset, stride, modulus)
                            }
                        }
                        _ => {
                            ((u128::from(first) + u128::from(step) * u128::from(pos))
                                % u128::from(modulus)) as u64
                        }
                    };
                    prev_pos = Some(pos);
                    prev_offset = offset;
                    emit(base.wrapping_add(offset as i64));
                }
            }
        }};
    }

    if exp == INTEGER {
        emit_words!(|word: i64| out.extend_from_slice(&word.to_le_bytes()));
    } else if exp == INTEGER32 {
        emit_words!(|word: i64| out.extend_from_slice(&(word as u32).to_le_bytes()));
    } else {
        let scale = POWERS[exp as usize];
        #[cfg(any(target_arch = "aarch64", target_feature = "fma"))]
        {
            let high = 1.0 / scale;
            let low = (-scale).mul_add(high, 1.0) / scale;
            emit_words!(|word: i64| {
                let value = word as f64;
                out.extend_from_slice(&value.mul_add(high, value * low).to_le_bytes());
            });
        }
        #[cfg(not(any(target_arch = "aarch64", target_feature = "fma")))]
        emit_words!(|word: i64| out.extend_from_slice(&(word as f64 / scale).to_le_bytes()));
    }
    Ok(true)
}

pub(super) fn unpack<T: bytemuck::Pod>(data: &[u8], size: usize, out: &mut Vec<T>) -> Result<()> {
    let bad = || cannot_decompress("invalid packed numeric block");
    if data.len() < 10 {
        return Err(bad());
    }
    let exp = data[0];
    let width = data[1] as usize;
    let word_size = if exp == INTEGER32 { 4 } else { 8 };
    if !size.is_multiple_of(word_size)
        || size_of::<T>() == 0
        || !size.is_multiple_of(size_of::<T>())
    {
        return Err(bad());
    }
    let count = size / word_size;
    let expected = match width {
        0 => 18,
        1 | 2 | 4 => 10 + count * width,
        MODULAR => 34,
        DELTA_BITS if count > 0 => 26 + (count - 1).div_ceil(8),
        _ => return Err(bad()),
    };
    if (exp != INTEGER && exp != INTEGER32 && exp as usize >= POWERS.len())
        || data.len() != expected
    {
        return Err(bad());
    }
    let base = read_le_i64(data, 2)?;
    let payload = &data[10..];
    let mut lanes = [0u64; 8];
    let mut stride = 0;
    let mut modulus = 0;
    let mut run_step = 0i64;
    if width == MODULAR {
        let first = read_le_u64(payload, 0)?;
        let step = read_le_u64(payload, 8)?;
        modulus = read_le_u64(payload, 16)?;
        if modulus > i64::MAX as u64 || first >= modulus || step >= modulus {
            return Err(bad());
        }
        if step != 0 && step.min(modulus - step) <= modulus / 32 {
            run_step = if step <= modulus / 32 {
                step as i64
            } else {
                -((modulus - step) as i64)
            };
        }
        stride = (u128::from(step) * 8 % u128::from(modulus)) as u64;
        let mut next = first;
        for lane in &mut lanes {
            *lane = next;
            next = advance(next, step, modulus);
        }
    }
    let start = out.len();
    let elements = size / size_of::<T>();
    out.reserve(elements);
    macro_rules! decode {
        ($width:literal, $value:expr) => {{
            // SAFETY: the reservation holds count whole words. MaybeUninit byte
            // arrays have alignment one and each branch below writes every word.
            let dest = unsafe {
                std::slice::from_raw_parts_mut(
                    out.spare_capacity_mut()
                        .as_mut_ptr()
                        .cast::<std::mem::MaybeUninit<[u8; $width]>>(),
                    count,
                )
            };
            let restore = $value;
            match width {
                0 => {
                    let step = read_le_i64(payload, 0)?;
                    for (i, dst) in dest.iter_mut().enumerate() {
                        dst.write(restore(base.wrapping_add(step.wrapping_mul(i as i64))));
                    }
                }
                MODULAR if run_step != 0 => {
                    // Between wraps the words form an ordinary progression. Decode
                    // that span without a dependent modular reduction for each lane.
                    let magnitude = run_step.unsigned_abs();
                    let mut offset = lanes[0];
                    let mut remaining = dest;
                    while !remaining.is_empty() {
                        let distance = if run_step > 0 {
                            modulus - 1 - offset
                        } else {
                            offset
                        };
                        let count = (distance / magnitude + 1).min(remaining.len() as u64);
                        let (run, rest) = remaining.split_at_mut(count as usize);
                        let first = base.wrapping_add(offset as i64);
                        for (i, slot) in run.iter_mut().enumerate() {
                            slot.write(restore(
                                first.wrapping_add(run_step.wrapping_mul(i as i64)),
                            ));
                        }
                        remaining = rest;
                        if !remaining.is_empty() {
                            let span = count * magnitude;
                            offset = if run_step > 0 {
                                offset + span - modulus
                            } else {
                                modulus + offset - span
                            };
                        }
                    }
                }
                MODULAR if modulus <= (1 << 31) => {
                    // Adding two offsets below this modulus fits a 32-bit lane.
                    // Widen only to restore the physical output type.
                    let mut offsets = lanes.map(|n| n as u32);
                    let (stride, modulus) = (stride as u32, modulus as u32);
                    let (chunks, tail) = dest.as_chunks_mut::<8>();
                    for chunk in chunks {
                        for (slot, offset) in chunk.iter_mut().zip(&mut offsets) {
                            slot.write(restore(base.wrapping_add(i64::from(*offset))));
                            let next = *offset + stride;
                            *offset = if next >= modulus {
                                next - modulus
                            } else {
                                next
                            };
                        }
                    }
                    for (slot, offset) in tail.iter_mut().zip(offsets) {
                        slot.write(restore(base.wrapping_add(i64::from(offset))));
                    }
                }
                MODULAR => {
                    let (chunks, tail) = dest.as_chunks_mut::<8>();
                    for chunk in chunks {
                        for (slot, lane) in chunk.iter_mut().zip(&mut lanes) {
                            slot.write(restore(base.wrapping_add(*lane as i64)));
                            *lane = advance(*lane, stride, modulus);
                        }
                    }
                    for (slot, lane) in tail.iter_mut().zip(lanes) {
                        slot.write(restore(base.wrapping_add(lane as i64)));
                    }
                }
                DELTA_BITS => {
                    let step = read_le_i64(payload, 0)?;
                    let alternate = read_le_i64(payload, 8)?;
                    let difference = alternate.wrapping_sub(step);
                    dest[0].write(restore(base));
                    let mut anchor = base;
                    for (chunk, &flags) in dest[1..].chunks_mut(8).zip(&payload[16..]) {
                        // Each byte describes eight differences. The next anchor is independent
                        // of decoding the individual values, shortening the addition chain.
                        for (i, slot) in chunk.iter_mut().enumerate() {
                            let alternatives = i64::from((flags << (7 - i)).count_ones());
                            let value = anchor
                                .wrapping_add(step.wrapping_mul(i as i64 + 1))
                                .wrapping_add(difference.wrapping_mul(alternatives));
                            slot.write(restore(value));
                        }
                        anchor = anchor
                            .wrapping_add(step.wrapping_mul(8))
                            .wrapping_add(difference.wrapping_mul(i64::from(flags.count_ones())));
                    }
                }
                1 => {
                    for (dst, &d) in dest.iter_mut().zip(payload) {
                        dst.write(restore(base.wrapping_add(i64::from(d))));
                    }
                }
                2 => {
                    for (dst, &d) in dest.iter_mut().zip(payload.as_chunks::<2>().0) {
                        dst.write(restore(base.wrapping_add(i64::from(u16::from_le_bytes(d)))));
                    }
                }
                _ => {
                    for (dst, &d) in dest.iter_mut().zip(payload.as_chunks::<4>().0) {
                        dst.write(restore(base.wrapping_add(i64::from(u32::from_le_bytes(d)))));
                    }
                }
            }
        }};
    }
    if exp == INTEGER {
        decode!(8, i64::to_le_bytes);
    } else if exp == INTEGER32 {
        decode!(4, |word: i64| (word as u32).to_le_bytes());
    } else {
        let scale = POWERS[exp as usize];
        #[cfg(any(target_arch = "aarch64", target_feature = "fma"))]
        {
            // Every scale has a zero low significand bit. The split reciprocal
            // therefore gives the correctly rounded quotient (Brisebarre,
            // Muller and Raina, Theorem 2), including for negative integers.
            let high = 1.0 / scale;
            let low = (-scale).mul_add(high, 1.0) / scale;
            decode!(8, |word: i64| {
                let value = word as f64;
                value.mul_add(high, value * low).to_le_bytes()
            });
        }
        #[cfg(not(any(target_arch = "aarch64", target_feature = "fma")))]
        decode!(8, |word: i64| (word as f64 / scale).to_le_bytes());
    }
    // SAFETY: the decoder initialized every byte of the new elements and all
    // bit patterns are valid for T (Pod).
    unsafe {
        out.set_len(start + elements);
    }
    Ok(())
}

/** Both operands are smaller than a modulus that fits a signed word. */
#[inline]
fn advance(offset: u64, step: u64, modulus: u64) -> u64 {
    let sum = offset + step;
    if sum >= modulus { sum - modulus } else { sum }
}
