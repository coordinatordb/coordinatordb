/*!
 * Lossless, bit-exact ALP (Adaptive Lossless Floating-Point) and ALP-RD (Real Doubles /
 * bit-split) compression (`Method::Alp = 0x96`) for `Float32` and `Float64` streams.
 *
 * Every IEEE-754 bit pattern — including `-0.0`, `+0.0`, quiet and signaling `NaN`
 * payloads, `±Inf`, and subnormals — is preserved bit-for-bit identically across x86_64
 * and aarch64 platforms via strict encode-time verification and exact exception patching.
 *
 * Wire format inside the block payload:
 * ```text
 * offset  size  field
 *      0     1  elem_width   4 (Float32) or 8 (Float64)
 *      1     1  outer_codec  0x02 (None), 0x82 (Lz4), 0x90 (Zstd), 0x97 (ZstdDict)
 *      2     4  row_count    u32 LE total floats
 *      6     1  flags        reserved (must be 0)
 *      7     -  framed body (via outer_codec):
 *                 chunks = row_count.div_ceil(1024), each starts with chunk_mode: u8
 *                   0 = Raw: [u8; chunk_len * elem_width]
 *                   1 = AlpDecimal: exp_e, fac_f, bit_width, for_base, packed_ints,
 *                                   exc_count, exc_positions, exc_bits
 *                   2 = AlpRd: right_bw, left_bw, dict_len, dict_bw, dict, left_codes,
 *                              right_bits, left_exc_count, left_exc_positions, left_exc_values
 * ```
 */

use coordinator_types::{Error, ErrorCode, Result};

use crate::{
    BlockHeader, Method,
    bitpack::{lane_u16, lane_u32, lane_u64, pack_tail_bits, unpack_tail_bits},
    cannot_decompress, checked_payload,
    framing::{
        parse_outer_codec, read_slice, read_substream, read_u8, read_u16_le, read_u32_le,
        read_u64_le, validate_outer_codec, write_frame, write_substream,
    },
    zstd_dict::CompiledZstdDict,
};

const ALP_VEC_SIZE: usize = 1024;
const CHUNK_RAW: u8 = 0;
const CHUNK_ALP_DECIMAL: u8 = 1;
const CHUNK_ALP_RD: u8 = 2;

const F64_MAX_EXP: usize = 18;
const F32_MAX_EXP: usize = 9;

/** Exact powers of 10 representable with zero rounding error in IEEE-754 `f64` (`10^0..=10^18`). */
const F64_POW10: [f64; 19] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];

/** Exact powers of 10 representable with zero rounding error in IEEE-754 `f32` (`10^0..=10^9`). */
const F32_POW10: [f32; 10] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];

const F64_MAX_SAFE_INT: f64 = (1u64 << 52) as f64;
const F32_MAX_SAFE_INT: f32 = (1u32 << 23) as f32;

const MAX_RD_DICT_LEN: usize = 16;

#[inline]
fn bits_needed_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
fn bits_needed_u32(max_val: u32) -> u8 {
    if max_val == 0 {
        0
    } else {
        (32 - max_val.leading_zeros()) as u8
    }
}

// ---------------------------------------------------------------------------
// Bit-exact decimal encode/decode primitives (strict IEEE-754, non-FMA).
// ---------------------------------------------------------------------------

#[inline]
fn decode_f64_decimal(int_val: i64, exp_e: usize, fac_f: usize) -> f64 {
    ((int_val as f64) * F64_POW10[fac_f]) / F64_POW10[exp_e]
}

#[inline]
fn encode_f64_decimal(val: f64, exp_e: usize, fac_f: usize) -> Option<i64> {
    let scaled = (val * F64_POW10[exp_e]) / F64_POW10[fac_f];
    if !scaled.is_finite() || scaled.abs() > F64_MAX_SAFE_INT {
        return None;
    }
    let rounded = scaled.round_ties_even();
    let int_val = rounded as i64;
    let reconstructed = decode_f64_decimal(int_val, exp_e, fac_f);
    (reconstructed.to_bits() == val.to_bits()).then_some(int_val)
}

#[inline]
fn decode_f32_decimal(int_val: i32, exp_e: usize, fac_f: usize) -> f32 {
    ((int_val as f32) * F32_POW10[fac_f]) / F32_POW10[exp_e]
}

#[inline]
fn encode_f32_decimal(val: f32, exp_e: usize, fac_f: usize) -> Option<i32> {
    let scaled = (val * F32_POW10[exp_e]) / F32_POW10[fac_f];
    if !scaled.is_finite() || scaled.abs() > F32_MAX_SAFE_INT {
        return None;
    }
    let rounded = scaled.round_ties_even();
    let int_val = rounded as i32;
    let reconstructed = decode_f32_decimal(int_val, exp_e, fac_f);
    (reconstructed.to_bits() == val.to_bits()).then_some(int_val)
}

// ---------------------------------------------------------------------------
// Float64 chunk encoders and decoders
// ---------------------------------------------------------------------------

fn find_best_f64_exp_fac(chunk: &[f64]) -> Option<(usize, usize)> {
    let n = chunk.len();
    if n == 0 {
        return None;
    }
    let step = (n / 32).max(1);
    let mut sample = Vec::with_capacity(32);
    let mut idx = 0;
    while idx < n && sample.len() < 32 {
        sample.push(chunk[idx]);
        idx += step;
    }
    let sample_len = sample.len();
    let mut best: Option<(usize, usize, usize)> = None;

    for e in 0..=F64_MAX_EXP {
        for f in 0..=e {
            let mut min_i = i64::MAX;
            let mut max_i = i64::MIN;
            let mut exc = 0usize;
            for &val in &sample {
                if let Some(iv) = encode_f64_decimal(val, e, f) {
                    min_i = min_i.min(iv);
                    max_i = max_i.max(iv);
                } else {
                    exc += 1;
                }
            }
            if exc == sample_len {
                continue;
            }
            let span = (max_i as u64).wrapping_sub(min_i as u64);
            let bw = bits_needed_u64(span) as usize;
            let est_exc = (exc * n).div_ceil(sample_len);
            let est_bits = n * bw + est_exc * (16 + 64);
            if best.is_none_or(|(_, _, best_bits)| est_bits < best_bits) {
                best = Some((e, f, est_bits));
            }
        }
    }
    best.map(|(e, f, _)| (e, f))
}

fn encode_f64_decimal_chunk(chunk: &[f64], out: &mut Vec<u8>) -> bool {
    let Some((exp_e, fac_f)) = find_best_f64_exp_fac(chunk) else {
        return false;
    };
    let n = chunk.len();
    let mut ints = [0i64; ALP_VEC_SIZE];
    let mut exc_positions: Vec<u16> = Vec::new();
    let mut exc_bits: Vec<u64> = Vec::new();
    let mut first_valid: Option<i64> = None;

    for (i, &val) in chunk.iter().enumerate() {
        if let Some(iv) = encode_f64_decimal(val, exp_e, fac_f) {
            ints[i] = iv;
            if first_valid.is_none() {
                first_valid = Some(iv);
            }
        } else {
            exc_positions.push(i as u16);
            exc_bits.push(val.to_bits());
        }
    }

    let fill = first_valid.unwrap_or(0);
    for &pos in &exc_positions {
        ints[pos as usize] = fill;
    }

    let mut min_i = i64::MAX;
    let mut max_i = i64::MIN;
    for &iv in &ints[..n] {
        min_i = min_i.min(iv);
        max_i = max_i.max(iv);
    }
    let span = (max_i as u64).wrapping_sub(min_i as u64);
    let bw = bits_needed_u64(span);

    out.push(CHUNK_ALP_DECIMAL);
    out.push(exp_e as u8);
    out.push(fac_f as u8);
    out.push(bw);
    out.extend_from_slice(&min_i.to_le_bytes());

    if n == ALP_VEC_SIZE {
        let mut u_vals = [0u64; ALP_VEC_SIZE];
        for i in 0..ALP_VEC_SIZE {
            u_vals[i] = ints[i] as u64;
        }
        lane_u64::for_pack_1024(bw, &u_vals, min_i as u64, out);
    } else {
        let deltas: Vec<u64> = ints[..n]
            .iter()
            .map(|&iv| (iv as u64).wrapping_sub(min_i as u64))
            .collect();
        pack_tail_bits(&deltas, bw, out);
    }

    out.extend_from_slice(&(exc_positions.len() as u16).to_le_bytes());
    for &pos in &exc_positions {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for &bits in &exc_bits {
        out.extend_from_slice(&bits.to_le_bytes());
    }
    true
}

fn find_best_rd_split(bits_slice: &[u64], elem_bits: usize) -> Option<(u8, u8, Vec<u16>)> {
    let n = bits_slice.len();
    if n == 0 {
        return None;
    }
    let mut best_cost = usize::MAX;
    let mut best_cfg: Option<(u8, u8, Vec<u16>)> = None;

    let mut lefts = Vec::with_capacity(n);
    let mut counts: Vec<(u16, u16)> = Vec::new();

    for left_bw in 4..=16usize {
        if left_bw >= elem_bits {
            continue;
        }
        let right_bw = elem_bits - left_bw;
        lefts.clear();
        for &b in bits_slice {
            lefts.push((b >> right_bw) as u16);
        }
        lefts.sort_unstable();
        counts.clear();
        let mut i = 0;
        while i < lefts.len() {
            let val = lefts[i];
            let mut j = i + 1;
            while j < lefts.len() && lefts[j] == val {
                j += 1;
            }
            counts.push((val, (j - i) as u16));
            i = j;
        }
        // Sort descending by frequency.
        counts.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        for dict_bw in 0..=4u8 {
            let cap = (1usize << dict_bw).min(MAX_RD_DICT_LEN).min(counts.len());
            if cap == 0 {
                continue;
            }
            let covered: usize = counts[..cap].iter().map(|&(_, c)| c as usize).sum();
            let exc_count = n - covered;
            let codes_bytes = if n == ALP_VEC_SIZE {
                128 * dict_bw as usize
            } else {
                (n * dict_bw as usize).div_ceil(8)
            };
            let right_bytes = if n == ALP_VEC_SIZE {
                128 * right_bw
            } else {
                (n * right_bw).div_ceil(8)
            };
            let cost = 1 + 4 + cap * 2 + codes_bytes + right_bytes + 2 + exc_count * 4;
            if cost < best_cost {
                best_cost = cost;
                let dict: Vec<u16> = counts[..cap].iter().map(|&(v, _)| v).collect();
                best_cfg = Some((right_bw as u8, dict_bw, dict));
            }
        }
    }
    best_cfg
}

fn encode_f64_rd_chunk(chunk: &[f64], out: &mut Vec<u8>) -> bool {
    let n = chunk.len();
    let bits: Vec<u64> = chunk.iter().map(|v| v.to_bits()).collect();
    let Some((right_bw, dict_bw, dict)) = find_best_rd_split(&bits, 64) else {
        return false;
    };
    let left_bw = 64u8 - right_bw;
    let right_mask = (1u64 << right_bw) - 1;

    let mut left_codes = [0u16; ALP_VEC_SIZE];
    let mut right_vals = [0u64; ALP_VEC_SIZE];
    let mut exc_positions: Vec<u16> = Vec::new();
    let mut exc_values: Vec<u16> = Vec::new();

    for (i, &b) in bits.iter().enumerate() {
        let left = (b >> right_bw) as u16;
        let right = b & right_mask;
        right_vals[i] = right;
        if let Some(code) = dict.iter().position(|&d| d == left) {
            left_codes[i] = code as u16;
        } else {
            left_codes[i] = 0;
            exc_positions.push(i as u16);
            exc_values.push(left);
        }
    }

    out.push(CHUNK_ALP_RD);
    out.push(right_bw);
    out.push(left_bw);
    out.push(dict.len() as u8);
    out.push(dict_bw);
    for &entry in &dict {
        out.extend_from_slice(&entry.to_le_bytes());
    }
    if n == ALP_VEC_SIZE {
        lane_u16::pack_1024(dict_bw, &left_codes, out);
        lane_u64::pack_1024(right_bw, &right_vals, out);
    } else {
        let codes_u64: Vec<u64> = left_codes[..n].iter().map(|&c| u64::from(c)).collect();
        pack_tail_bits(&codes_u64, dict_bw, out);
        pack_tail_bits(&right_vals[..n], right_bw, out);
    }
    out.extend_from_slice(&(exc_positions.len() as u16).to_le_bytes());
    for &pos in &exc_positions {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for &val in &exc_values {
        out.extend_from_slice(&val.to_le_bytes());
    }
    true
}

fn encode_f64_body(data: &[u8], body: &mut Vec<u8>) {
    let mut vals = Vec::with_capacity(ALP_VEC_SIZE);
    let mut dec_buf = Vec::new();
    let mut rd_buf = Vec::new();

    for raw_chunk in data.chunks(ALP_VEC_SIZE * 8) {
        vals.clear();
        for &w in raw_chunk.as_chunks::<8>().0 {
            vals.push(f64::from_le_bytes(w));
        }
        let raw_cost = 1 + raw_chunk.len();

        dec_buf.clear();
        let has_dec = encode_f64_decimal_chunk(&vals, &mut dec_buf);
        let dec_cost = if has_dec { dec_buf.len() } else { usize::MAX };

        // Try ALP-RD when ALP decimal leaves room for further savings.
        rd_buf.clear();
        let rd_cost = if dec_cost > raw_cost / 2 && encode_f64_rd_chunk(&vals, &mut rd_buf) {
            rd_buf.len()
        } else {
            usize::MAX
        };

        if dec_cost <= rd_cost && dec_cost < raw_cost {
            body.extend_from_slice(&dec_buf);
        } else if rd_cost < raw_cost {
            body.extend_from_slice(&rd_buf);
        } else {
            body.push(CHUNK_RAW);
            body.extend_from_slice(raw_chunk);
        }
    }
}

fn decode_f64_body(row_count: usize, body: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut at = 0usize;
    let mut remaining = row_count;
    out.reserve(row_count * 8);

    while remaining > 0 {
        let chunk_len = remaining.min(ALP_VEC_SIZE);
        let mode = read_u8(body, &mut at)?;
        match mode {
            CHUNK_RAW => {
                let raw = read_slice(body, &mut at, chunk_len * 8)?;
                out.extend_from_slice(raw);
            }
            CHUNK_ALP_DECIMAL => {
                let exp_e = read_u8(body, &mut at)? as usize;
                let fac_f = read_u8(body, &mut at)? as usize;
                let bw = read_u8(body, &mut at)?;
                if exp_e > F64_MAX_EXP || fac_f > exp_e || bw > 64 {
                    return Err(cannot_decompress(
                        "invalid ALP f64 decimal chunk parameters",
                    ));
                }
                let for_base = read_u64_le(body, &mut at)?;
                let mut ints = [0u64; ALP_VEC_SIZE];
                if chunk_len == ALP_VEC_SIZE {
                    let packed = read_slice(body, &mut at, 128 * bw as usize)?;
                    lane_u64::for_unpack_1024(bw, packed, for_base, &mut ints)?;
                } else {
                    let packed_len = (chunk_len * bw as usize).div_ceil(8);
                    let packed = read_slice(body, &mut at, packed_len)?;
                    let deltas = unpack_tail_bits(packed, chunk_len, bw)?;
                    for (i, d) in deltas.into_iter().enumerate() {
                        ints[i] = for_base.wrapping_add(d);
                    }
                }
                let exc_count = read_u16_le(body, &mut at)? as usize;
                if exc_count > chunk_len {
                    return Err(cannot_decompress(
                        "ALP exception count exceeds chunk length",
                    ));
                }
                let exc_pos_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let exc_val_bytes = read_slice(body, &mut at, exc_count * 8)?;

                let mut decoded = [0u64; ALP_VEC_SIZE];
                for i in 0..chunk_len {
                    decoded[i] = decode_f64_decimal(ints[i] as i64, exp_e, fac_f).to_bits();
                }

                let mut prev_pos: Option<usize> = None;
                for k in 0..exc_count {
                    let pos = u16::from_le_bytes([exc_pos_bytes[k * 2], exc_pos_bytes[k * 2 + 1]])
                        as usize;
                    if pos >= chunk_len || prev_pos.is_some_and(|p| pos <= p) {
                        return Err(cannot_decompress(
                            "ALP exception position out of bounds or not strictly ascending",
                        ));
                    }
                    prev_pos = Some(pos);
                    let b = &exc_val_bytes[k * 8..(k + 1) * 8];
                    decoded[pos] =
                        u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
                }
                for &bits in &decoded[..chunk_len] {
                    out.extend_from_slice(&bits.to_le_bytes());
                }
            }
            CHUNK_ALP_RD => {
                let right_bw = read_u8(body, &mut at)?;
                let left_bw = read_u8(body, &mut at)?;
                let dict_len = read_u8(body, &mut at)? as usize;
                let dict_bw = read_u8(body, &mut at)?;
                if right_bw == 0
                    || right_bw >= 64
                    || left_bw == 0
                    || left_bw > 16
                    || usize::from(right_bw) + usize::from(left_bw) != 64
                    || dict_len == 0
                    || dict_len > MAX_RD_DICT_LEN
                    || dict_bw > 4
                    || (1usize << dict_bw) < dict_len
                {
                    return Err(cannot_decompress("invalid ALP-RD f64 chunk parameters"));
                }
                let left_limit = 1u32 << left_bw;
                let mut dict = [0u16; MAX_RD_DICT_LEN];
                for entry in &mut dict[..dict_len] {
                    let v = read_u16_le(body, &mut at)?;
                    if u32::from(v) >= left_limit {
                        return Err(cannot_decompress(
                            "ALP-RD dictionary value exceeds left width",
                        ));
                    }
                    *entry = v;
                }
                let mut left_codes = [0u16; ALP_VEC_SIZE];
                let mut right_vals = [0u64; ALP_VEC_SIZE];
                if chunk_len == ALP_VEC_SIZE {
                    let codes_bytes = read_slice(body, &mut at, 128 * dict_bw as usize)?;
                    lane_u16::unpack_1024(dict_bw, codes_bytes, &mut left_codes)?;
                    let right_bytes = read_slice(body, &mut at, 128 * right_bw as usize)?;
                    lane_u64::unpack_1024(right_bw, right_bytes, &mut right_vals)?;
                } else {
                    let codes_bytes =
                        read_slice(body, &mut at, (chunk_len * dict_bw as usize).div_ceil(8))?;
                    let codes_u64 = unpack_tail_bits(codes_bytes, chunk_len, dict_bw)?;
                    for (i, c) in codes_u64.into_iter().enumerate() {
                        left_codes[i] = c as u16;
                    }
                    let right_bytes =
                        read_slice(body, &mut at, (chunk_len * right_bw as usize).div_ceil(8))?;
                    let r_u64 = unpack_tail_bits(right_bytes, chunk_len, right_bw)?;
                    right_vals[..chunk_len].copy_from_slice(&r_u64);
                }

                let mut left_vals = [0u16; ALP_VEC_SIZE];
                for i in 0..chunk_len {
                    let code = left_codes[i] as usize;
                    if code >= dict_len {
                        return Err(cannot_decompress(
                            "ALP-RD left code out of dictionary bounds",
                        ));
                    }
                    left_vals[i] = dict[code];
                }

                let exc_count = read_u16_le(body, &mut at)? as usize;
                if exc_count > chunk_len {
                    return Err(cannot_decompress(
                        "ALP-RD exception count exceeds chunk length",
                    ));
                }
                let exc_pos_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let exc_val_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let mut prev_pos: Option<usize> = None;
                for k in 0..exc_count {
                    let pos = u16::from_le_bytes([exc_pos_bytes[k * 2], exc_pos_bytes[k * 2 + 1]])
                        as usize;
                    if pos >= chunk_len || prev_pos.is_some_and(|p| pos <= p) {
                        return Err(cannot_decompress(
                            "ALP-RD exception position out of bounds or not strictly ascending",
                        ));
                    }
                    prev_pos = Some(pos);
                    let val = u16::from_le_bytes([exc_val_bytes[k * 2], exc_val_bytes[k * 2 + 1]]);
                    if u32::from(val) >= left_limit {
                        return Err(cannot_decompress(
                            "ALP-RD exception value exceeds left width",
                        ));
                    }
                    left_vals[pos] = val;
                }

                let right_mask = (1u64 << right_bw) - 1;
                for i in 0..chunk_len {
                    let bits = (u64::from(left_vals[i]) << right_bw) | (right_vals[i] & right_mask);
                    out.extend_from_slice(&bits.to_le_bytes());
                }
            }
            other => {
                return Err(cannot_decompress(format!(
                    "unknown ALP f64 chunk mode {other}"
                )));
            }
        }
        remaining -= chunk_len;
    }

    if at != body.len() {
        return Err(cannot_decompress("trailing bytes in ALP f64 body"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Float32 chunk encoders and decoders
// ---------------------------------------------------------------------------

fn find_best_f32_exp_fac(chunk: &[f32]) -> Option<(usize, usize)> {
    let n = chunk.len();
    if n == 0 {
        return None;
    }
    let step = (n / 32).max(1);
    let mut sample = Vec::with_capacity(32);
    let mut idx = 0;
    while idx < n && sample.len() < 32 {
        sample.push(chunk[idx]);
        idx += step;
    }
    let sample_len = sample.len();
    let mut best: Option<(usize, usize, usize)> = None;

    for e in 0..=F32_MAX_EXP {
        for f in 0..=e {
            let mut min_i = i32::MAX;
            let mut max_i = i32::MIN;
            let mut exc = 0usize;
            for &val in &sample {
                if let Some(iv) = encode_f32_decimal(val, e, f) {
                    min_i = min_i.min(iv);
                    max_i = max_i.max(iv);
                } else {
                    exc += 1;
                }
            }
            if exc == sample_len {
                continue;
            }
            let span = (max_i as u32).wrapping_sub(min_i as u32);
            let bw = bits_needed_u32(span) as usize;
            let est_exc = (exc * n).div_ceil(sample_len);
            let est_bits = n * bw + est_exc * (16 + 32);
            if best.is_none_or(|(_, _, best_bits)| est_bits < best_bits) {
                best = Some((e, f, est_bits));
            }
        }
    }
    best.map(|(e, f, _)| (e, f))
}

fn encode_f32_decimal_chunk(chunk: &[f32], out: &mut Vec<u8>) -> bool {
    let Some((exp_e, fac_f)) = find_best_f32_exp_fac(chunk) else {
        return false;
    };
    let n = chunk.len();
    let mut ints = [0i32; ALP_VEC_SIZE];
    let mut exc_positions: Vec<u16> = Vec::new();
    let mut exc_bits: Vec<u32> = Vec::new();
    let mut first_valid: Option<i32> = None;

    for (i, &val) in chunk.iter().enumerate() {
        if let Some(iv) = encode_f32_decimal(val, exp_e, fac_f) {
            ints[i] = iv;
            if first_valid.is_none() {
                first_valid = Some(iv);
            }
        } else {
            exc_positions.push(i as u16);
            exc_bits.push(val.to_bits());
        }
    }

    let fill = first_valid.unwrap_or(0);
    for &pos in &exc_positions {
        ints[pos as usize] = fill;
    }

    let mut min_i = i32::MAX;
    let mut max_i = i32::MIN;
    for &iv in &ints[..n] {
        min_i = min_i.min(iv);
        max_i = max_i.max(iv);
    }
    let span = (max_i as u32).wrapping_sub(min_i as u32);
    let bw = bits_needed_u32(span);

    out.push(CHUNK_ALP_DECIMAL);
    out.push(exp_e as u8);
    out.push(fac_f as u8);
    out.push(bw);
    out.extend_from_slice(&min_i.to_le_bytes());

    if n == ALP_VEC_SIZE {
        let mut u_vals = [0u32; ALP_VEC_SIZE];
        for i in 0..ALP_VEC_SIZE {
            u_vals[i] = ints[i] as u32;
        }
        lane_u32::for_pack_1024(bw, &u_vals, min_i as u32, out);
    } else {
        let deltas: Vec<u64> = ints[..n]
            .iter()
            .map(|&iv| u64::from((iv as u32).wrapping_sub(min_i as u32)))
            .collect();
        pack_tail_bits(&deltas, bw, out);
    }

    out.extend_from_slice(&(exc_positions.len() as u16).to_le_bytes());
    for &pos in &exc_positions {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for &bits in &exc_bits {
        out.extend_from_slice(&bits.to_le_bytes());
    }
    true
}

fn encode_f32_rd_chunk(chunk: &[f32], out: &mut Vec<u8>) -> bool {
    let n = chunk.len();
    let bits_u64: Vec<u64> = chunk.iter().map(|v| u64::from(v.to_bits())).collect();
    let Some((right_bw, dict_bw, dict)) = find_best_rd_split(&bits_u64, 32) else {
        return false;
    };
    let left_bw = 32u8 - right_bw;
    let right_mask = (1u32 << right_bw) - 1;

    let mut left_codes = [0u16; ALP_VEC_SIZE];
    let mut right_vals = [0u32; ALP_VEC_SIZE];
    let mut exc_positions: Vec<u16> = Vec::new();
    let mut exc_values: Vec<u16> = Vec::new();

    for (i, &val) in chunk.iter().enumerate() {
        let b = val.to_bits();
        let left = (b >> right_bw) as u16;
        let right = b & right_mask;
        right_vals[i] = right;
        if let Some(code) = dict.iter().position(|&d| d == left) {
            left_codes[i] = code as u16;
        } else {
            left_codes[i] = 0;
            exc_positions.push(i as u16);
            exc_values.push(left);
        }
    }

    out.push(CHUNK_ALP_RD);
    out.push(right_bw);
    out.push(left_bw);
    out.push(dict.len() as u8);
    out.push(dict_bw);
    for &entry in &dict {
        out.extend_from_slice(&entry.to_le_bytes());
    }
    if n == ALP_VEC_SIZE {
        lane_u16::pack_1024(dict_bw, &left_codes, out);
        lane_u32::pack_1024(right_bw, &right_vals, out);
    } else {
        let codes_u64: Vec<u64> = left_codes[..n].iter().map(|&c| u64::from(c)).collect();
        pack_tail_bits(&codes_u64, dict_bw, out);
        let right_u64: Vec<u64> = right_vals[..n].iter().map(|&r| u64::from(r)).collect();
        pack_tail_bits(&right_u64, right_bw, out);
    }
    out.extend_from_slice(&(exc_positions.len() as u16).to_le_bytes());
    for &pos in &exc_positions {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for &val in &exc_values {
        out.extend_from_slice(&val.to_le_bytes());
    }
    true
}

fn encode_f32_body(data: &[u8], body: &mut Vec<u8>) {
    let mut vals = Vec::with_capacity(ALP_VEC_SIZE);
    let mut dec_buf = Vec::new();
    let mut rd_buf = Vec::new();

    for raw_chunk in data.chunks(ALP_VEC_SIZE * 4) {
        vals.clear();
        for &w in raw_chunk.as_chunks::<4>().0 {
            vals.push(f32::from_le_bytes(w));
        }
        let raw_cost = 1 + raw_chunk.len();

        dec_buf.clear();
        let has_dec = encode_f32_decimal_chunk(&vals, &mut dec_buf);
        let dec_cost = if has_dec { dec_buf.len() } else { usize::MAX };

        rd_buf.clear();
        let rd_cost = if dec_cost > raw_cost / 2 && encode_f32_rd_chunk(&vals, &mut rd_buf) {
            rd_buf.len()
        } else {
            usize::MAX
        };

        if dec_cost <= rd_cost && dec_cost < raw_cost {
            body.extend_from_slice(&dec_buf);
        } else if rd_cost < raw_cost {
            body.extend_from_slice(&rd_buf);
        } else {
            body.push(CHUNK_RAW);
            body.extend_from_slice(raw_chunk);
        }
    }
}

fn decode_f32_body(row_count: usize, body: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut at = 0usize;
    let mut remaining = row_count;
    out.reserve(row_count * 4);

    while remaining > 0 {
        let chunk_len = remaining.min(ALP_VEC_SIZE);
        let mode = read_u8(body, &mut at)?;
        match mode {
            CHUNK_RAW => {
                let raw = read_slice(body, &mut at, chunk_len * 4)?;
                out.extend_from_slice(raw);
            }
            CHUNK_ALP_DECIMAL => {
                let exp_e = read_u8(body, &mut at)? as usize;
                let fac_f = read_u8(body, &mut at)? as usize;
                let bw = read_u8(body, &mut at)?;
                if exp_e > F32_MAX_EXP || fac_f > exp_e || bw > 32 {
                    return Err(cannot_decompress(
                        "invalid ALP f32 decimal chunk parameters",
                    ));
                }
                let for_base = read_u32_le(body, &mut at)?;
                let mut ints = [0u32; ALP_VEC_SIZE];
                if chunk_len == ALP_VEC_SIZE {
                    let packed = read_slice(body, &mut at, 128 * bw as usize)?;
                    lane_u32::for_unpack_1024(bw, packed, for_base, &mut ints)?;
                } else {
                    let packed_len = (chunk_len * bw as usize).div_ceil(8);
                    let packed = read_slice(body, &mut at, packed_len)?;
                    let deltas = unpack_tail_bits(packed, chunk_len, bw)?;
                    for (i, d) in deltas.into_iter().enumerate() {
                        ints[i] = for_base.wrapping_add(d as u32);
                    }
                }
                let exc_count = read_u16_le(body, &mut at)? as usize;
                if exc_count > chunk_len {
                    return Err(cannot_decompress(
                        "ALP exception count exceeds chunk length",
                    ));
                }
                let exc_pos_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let exc_val_bytes = read_slice(body, &mut at, exc_count * 4)?;

                let mut decoded = [0u32; ALP_VEC_SIZE];
                for i in 0..chunk_len {
                    decoded[i] = decode_f32_decimal(ints[i] as i32, exp_e, fac_f).to_bits();
                }

                let mut prev_pos: Option<usize> = None;
                for k in 0..exc_count {
                    let pos = u16::from_le_bytes([exc_pos_bytes[k * 2], exc_pos_bytes[k * 2 + 1]])
                        as usize;
                    if pos >= chunk_len || prev_pos.is_some_and(|p| pos <= p) {
                        return Err(cannot_decompress(
                            "ALP exception position out of bounds or not strictly ascending",
                        ));
                    }
                    prev_pos = Some(pos);
                    let b = &exc_val_bytes[k * 4..(k + 1) * 4];
                    decoded[pos] = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
                }
                for &bits in &decoded[..chunk_len] {
                    out.extend_from_slice(&bits.to_le_bytes());
                }
            }
            CHUNK_ALP_RD => {
                let right_bw = read_u8(body, &mut at)?;
                let left_bw = read_u8(body, &mut at)?;
                let dict_len = read_u8(body, &mut at)? as usize;
                let dict_bw = read_u8(body, &mut at)?;
                if right_bw == 0
                    || right_bw >= 32
                    || left_bw == 0
                    || left_bw > 16
                    || usize::from(right_bw) + usize::from(left_bw) != 32
                    || dict_len == 0
                    || dict_len > MAX_RD_DICT_LEN
                    || dict_bw > 4
                    || (1usize << dict_bw) < dict_len
                {
                    return Err(cannot_decompress("invalid ALP-RD f32 chunk parameters"));
                }
                let left_limit = 1u32 << left_bw;
                let mut dict = [0u16; MAX_RD_DICT_LEN];
                for entry in &mut dict[..dict_len] {
                    let v = read_u16_le(body, &mut at)?;
                    if u32::from(v) >= left_limit {
                        return Err(cannot_decompress(
                            "ALP-RD dictionary value exceeds left width",
                        ));
                    }
                    *entry = v;
                }
                let mut left_codes = [0u16; ALP_VEC_SIZE];
                let mut right_vals = [0u32; ALP_VEC_SIZE];
                if chunk_len == ALP_VEC_SIZE {
                    let codes_bytes = read_slice(body, &mut at, 128 * dict_bw as usize)?;
                    lane_u16::unpack_1024(dict_bw, codes_bytes, &mut left_codes)?;
                    let right_bytes = read_slice(body, &mut at, 128 * right_bw as usize)?;
                    lane_u32::unpack_1024(right_bw, right_bytes, &mut right_vals)?;
                } else {
                    let codes_bytes =
                        read_slice(body, &mut at, (chunk_len * dict_bw as usize).div_ceil(8))?;
                    let codes_u64 = unpack_tail_bits(codes_bytes, chunk_len, dict_bw)?;
                    for (i, c) in codes_u64.into_iter().enumerate() {
                        left_codes[i] = c as u16;
                    }
                    let right_bytes =
                        read_slice(body, &mut at, (chunk_len * right_bw as usize).div_ceil(8))?;
                    let r_u64 = unpack_tail_bits(right_bytes, chunk_len, right_bw)?;
                    for (i, r) in r_u64.into_iter().enumerate() {
                        right_vals[i] = r as u32;
                    }
                }

                let mut left_vals = [0u16; ALP_VEC_SIZE];
                for i in 0..chunk_len {
                    let code = left_codes[i] as usize;
                    if code >= dict_len {
                        return Err(cannot_decompress(
                            "ALP-RD left code out of dictionary bounds",
                        ));
                    }
                    left_vals[i] = dict[code];
                }

                let exc_count = read_u16_le(body, &mut at)? as usize;
                if exc_count > chunk_len {
                    return Err(cannot_decompress(
                        "ALP-RD exception count exceeds chunk length",
                    ));
                }
                let exc_pos_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let exc_val_bytes = read_slice(body, &mut at, exc_count * 2)?;
                let mut prev_pos: Option<usize> = None;
                for k in 0..exc_count {
                    let pos = u16::from_le_bytes([exc_pos_bytes[k * 2], exc_pos_bytes[k * 2 + 1]])
                        as usize;
                    if pos >= chunk_len || prev_pos.is_some_and(|p| pos <= p) {
                        return Err(cannot_decompress(
                            "ALP-RD exception position out of bounds or not strictly ascending",
                        ));
                    }
                    prev_pos = Some(pos);
                    let val = u16::from_le_bytes([exc_val_bytes[k * 2], exc_val_bytes[k * 2 + 1]]);
                    if u32::from(val) >= left_limit {
                        return Err(cannot_decompress(
                            "ALP-RD exception value exceeds left width",
                        ));
                    }
                    left_vals[pos] = val;
                }

                let right_mask = (1u32 << right_bw) - 1;
                for i in 0..chunk_len {
                    let bits = (u32::from(left_vals[i]) << right_bw) | (right_vals[i] & right_mask);
                    out.extend_from_slice(&bits.to_le_bytes());
                }
            }
            other => {
                return Err(cannot_decompress(format!(
                    "unknown ALP f32 chunk mode {other}"
                )));
            }
        }
        remaining -= chunk_len;
    }

    if at != body.len() {
        return Err(cannot_decompress("trailing bytes in ALP f32 body"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/**
 * Append a checksummed `Method::Alp` block for a `Float32` (`elem_width = 4`) or `Float64`
 * (`elem_width = 8`) little-endian byte stream to `out`.
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` if `elem_width` is not `4` or `8`, `data.len()` is not a multiple
 *   of `elem_width`, or `outer` is not a valid outer entropy codec.
 * * `INTERNAL_ERROR` if compression fails or lengths exceed `u32::MAX`.
 */
pub fn write_alp_block(
    elem_width: usize,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    if !matches!(elem_width, 4 | 8) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("ALP requires Float32 (4) or Float64 (8) elements, not {elem_width}"),
        ));
    }
    validate_outer_codec(outer)?;
    if !data.len().is_multiple_of(elem_width) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ALP input length is not a multiple of element width",
        ));
    }
    let row_count = u32::try_from(data.len() / elem_width)
        .map_err(|_| Error::internal("ALP row count exceeds u32::MAX"))?;

    let mut body = Vec::new();
    if elem_width == 8 {
        encode_f64_body(data, &mut body);
    } else {
        encode_f32_body(data, &mut body);
    }

    let mut payload = Vec::with_capacity(7 + body.len() + 8);
    payload.push(elem_width as u8);
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    payload.push(0u8); // reserved flags
    write_substream(outer, level, dict, &body, &mut payload)?;
    write_frame(Method::Alp, data.len(), &payload, out)
}

/**
 * Replace `block` with a `Method::Alp` block only if ALP/ALP-RD is strictly smaller.
 *
 * # Returns
 *
 * `true` if `block` was replaced, `false` otherwise.
 */
pub fn try_pack_alp(elem_width: usize, data: &[u8], block: &mut Vec<u8>) -> bool {
    if !matches!(elem_width, 4 | 8) || data.is_empty() || !data.len().is_multiple_of(elem_width) {
        return false;
    }
    let mut candidate = Vec::new();
    if write_alp_block(elem_width, Method::None, 0, None, data, &mut candidate).is_ok()
        && candidate.len() < block.len()
    {
        *block = candidate;
        return true;
    }
    false
}

/**
 * Decode a raw `Method::Alp` payload into canonical little-endian float bytes appended to `out`.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` on malformed headers, out-of-range parameters, or trailing bytes.
 */
pub(crate) fn decode_alp_payload(
    payload: &[u8],
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    if payload.len() < 7 {
        return Err(cannot_decompress("ALP payload is shorter than its header"));
    }
    let elem_width = payload[0] as usize;
    if !matches!(elem_width, 4 | 8) {
        return Err(cannot_decompress(format!(
            "invalid ALP element width {elem_width}"
        )));
    }
    let outer = parse_outer_codec(payload[1])?;
    let row_count = u32::from_le_bytes([payload[2], payload[3], payload[4], payload[5]]) as usize;
    let flags = payload[6];
    if flags != 0 {
        return Err(cannot_decompress("reserved ALP flags byte must be zero"));
    }
    let expected_decompressed = row_count
        .checked_mul(elem_width)
        .ok_or_else(|| cannot_decompress("ALP row_count * elem_width overflow"))?;
    if expected_decompressed != decompressed {
        return Err(cannot_decompress(format!(
            "ALP logical size {expected_decompressed} != recorded {decompressed}"
        )));
    }

    let chunks = row_count.div_ceil(ALP_VEC_SIZE);
    let max_body_len = row_count
        .checked_mul(2 * elem_width + 6)
        .and_then(|v| v.checked_add(chunks.saturating_mul(1024)))
        .ok_or_else(|| cannot_decompress("ALP body bound overflow"))?;

    let mut at = 7usize;
    let body = read_substream(payload, &mut at, outer, max_body_len, dict)?;
    if at != payload.len() {
        return Err(cannot_decompress("trailing bytes in ALP payload"));
    }

    let start = out.len();
    let res = if elem_width == 8 {
        decode_f64_body(row_count, &body, out)
    } else {
        decode_f32_body(row_count, &body, out)
    };
    if let Err(err) = res {
        out.truncate(start);
        return Err(err);
    }
    debug_assert_eq!(out.len() - start, decompressed);
    Ok(())
}

/**
 * Decode a complete checksummed `Method::Alp` block into canonical little-endian float bytes.
 *
 * # Returns
 *
 * Total byte length of the consumed block.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn decode_alp(
    block_bytes: &[u8],
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let header = BlockHeader::read(block_bytes)?;
    if header.method != Method::Alp as u8 {
        return Err(cannot_decompress(format!(
            "expected ALP block (0x96), got {:#04x}",
            header.method
        )));
    }
    let payload = checked_payload(block_bytes, &header)?;
    let start = out.len();
    if let Err(err) = decode_alp_payload(payload, header.decompressed as usize, dict, out) {
        out.truncate(start);
        return Err(err);
    }
    Ok(header.block_len())
}
