/*!
 * FastLanes 1024-element SIMD bit-packing (`Method::BitPacked = 0x95`) with adaptive
 * per-chunk Frame-of-Reference (`FoR`), `Delta`, or raw bit-packing for 1-, 2-, 4-, and
 * 8-byte integer-backed streams.
 *
 * Uses 100% safe `fastlanes` const-generic kernels (`BitPacking`, `FoR`, `Delta`,
 * `Transpose`) with strict bounds validation on every chunk and tail.
 *
 * Wire format inside the block payload:
 * ```text
 * offset  size  field
 *      0     1  elem_width   1, 2, 4, or 8
 *      1     1  flags        bit 0: signed (0 = unsigned, 1 = signed)
 *                            bits 1..3: mode (0 = FoR, 1 = Delta, 2 = RawBitPack)
 *                            bits 3..8: reserved (must be 0)
 *      2     1  outer_codec  0x02 (None), 0x82 (Lz4), 0x90 (Zstd), 0x97 (ZstdDict)
 *      3     4  row_count    u32 LE total logical elements
 *      7     -  framed body (via outer_codec):
 *                 full_chunks (row_count / 1024) of 1024-element FastLanes chunks:
 *                   bit_width: u8 (0..=elem_width * 8)
 *                   if FoR:   base: [u8; elem_width]
 *                   if Delta: lane_bases: [u8; 128], delta_min: [u8; elem_width]
 *                   packed:   [u8; 128 * bit_width]
 *                 if tail_len = row_count % 1024 > 0:
 *                   tail_bit_width: u8 (0..=elem_width * 8)
 *                   if FoR:   tail_base: [u8; elem_width]
 *                   if Delta: tail_anchor: [u8; elem_width], tail_delta_min: [u8; elem_width]
 *                   tail_packed: [u8; (tail_len * tail_bit_width).div_ceil(8)]
 * ```
 */

use coordinator_types::{Error, ErrorCode, Result};
use fastlanes::{BitPacking, Delta, FoR, Transpose, delta_index};

use crate::{
    BlockHeader, Method, cannot_decompress, checked_payload,
    framing::{
        parse_outer_codec, read_slice, read_substream, read_u8, validate_outer_codec, write_frame,
        write_substream,
    },
    zstd_dict::CompiledZstdDict,
};

const MODE_FOR: u8 = 0;
const MODE_DELTA: u8 = 1;
const MODE_RAW: u8 = 2;

const CHUNK_LEN: usize = 1024;
/** FastLanes always uses `1024 / (elem_width * 8)` lanes, so `LANES * elem_width == 128`. */
const DELTA_LANE_BASES_BYTES: usize = 128;

/** Bit-packing mode selector for [`write_bitpack_block`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitPackMode {
    /** Try both Frame-of-Reference and Delta, choosing whichever produces fewer bytes. */
    Auto,
    /** Per-chunk Frame-of-Reference (`base + bitpack(val - base)`). */
    FoR,
    /** Per-chunk FastLanes transposed Delta + FoR on deltas. */
    Delta,
    /** Raw bit-packing without a base offset (`base = 0`). */
    Raw,
}

// ---------------------------------------------------------------------------
// 100% safe const-generic FastLanes dispatch wrappers (zero `unsafe`).
// ---------------------------------------------------------------------------

macro_rules! dispatch_width_u8 {
    ($w:expr, $call:ident, $($arg:expr),+) => {
        match $w {
            0 => $call::<0, 0>($($arg),+),
            1 => $call::<1, 128>($($arg),+),
            2 => $call::<2, 256>($($arg),+),
            3 => $call::<3, 384>($($arg),+),
            4 => $call::<4, 512>($($arg),+),
            5 => $call::<5, 640>($($arg),+),
            6 => $call::<6, 768>($($arg),+),
            7 => $call::<7, 896>($($arg),+),
            8 => $call::<8, 1024>($($arg),+),
            _ => unreachable!("bit width checked <= 8"),
        }
    };
}

macro_rules! dispatch_width_u16 {
    ($w:expr, $call:ident, $($arg:expr),+) => {
        match $w {
            0 => $call::<0, 0>($($arg),+),
            1 => $call::<1, 64>($($arg),+),
            2 => $call::<2, 128>($($arg),+),
            3 => $call::<3, 192>($($arg),+),
            4 => $call::<4, 256>($($arg),+),
            5 => $call::<5, 320>($($arg),+),
            6 => $call::<6, 384>($($arg),+),
            7 => $call::<7, 448>($($arg),+),
            8 => $call::<8, 512>($($arg),+),
            9 => $call::<9, 576>($($arg),+),
            10 => $call::<10, 640>($($arg),+),
            11 => $call::<11, 704>($($arg),+),
            12 => $call::<12, 768>($($arg),+),
            13 => $call::<13, 832>($($arg),+),
            14 => $call::<14, 896>($($arg),+),
            15 => $call::<15, 960>($($arg),+),
            16 => $call::<16, 1024>($($arg),+),
            _ => unreachable!("bit width checked <= 16"),
        }
    };
}

macro_rules! dispatch_width_u32 {
    ($w:expr, $call:ident, $($arg:expr),+) => {
        match $w {
            0 => $call::<0, 0>($($arg),+),
            1 => $call::<1, 32>($($arg),+),
            2 => $call::<2, 64>($($arg),+),
            3 => $call::<3, 96>($($arg),+),
            4 => $call::<4, 128>($($arg),+),
            5 => $call::<5, 160>($($arg),+),
            6 => $call::<6, 192>($($arg),+),
            7 => $call::<7, 224>($($arg),+),
            8 => $call::<8, 256>($($arg),+),
            9 => $call::<9, 288>($($arg),+),
            10 => $call::<10, 320>($($arg),+),
            11 => $call::<11, 352>($($arg),+),
            12 => $call::<12, 384>($($arg),+),
            13 => $call::<13, 416>($($arg),+),
            14 => $call::<14, 448>($($arg),+),
            15 => $call::<15, 480>($($arg),+),
            16 => $call::<16, 512>($($arg),+),
            17 => $call::<17, 544>($($arg),+),
            18 => $call::<18, 576>($($arg),+),
            19 => $call::<19, 608>($($arg),+),
            20 => $call::<20, 640>($($arg),+),
            21 => $call::<21, 672>($($arg),+),
            22 => $call::<22, 704>($($arg),+),
            23 => $call::<23, 736>($($arg),+),
            24 => $call::<24, 768>($($arg),+),
            25 => $call::<25, 800>($($arg),+),
            26 => $call::<26, 832>($($arg),+),
            27 => $call::<27, 864>($($arg),+),
            28 => $call::<28, 896>($($arg),+),
            29 => $call::<29, 928>($($arg),+),
            30 => $call::<30, 960>($($arg),+),
            31 => $call::<31, 992>($($arg),+),
            32 => $call::<32, 1024>($($arg),+),
            _ => unreachable!("bit width checked <= 32"),
        }
    };
}

macro_rules! dispatch_width_u64 {
    ($w:expr, $call:ident, $($arg:expr),+) => {
        match $w {
            0 => $call::<0, 0>($($arg),+),
            1 => $call::<1, 16>($($arg),+),
            2 => $call::<2, 32>($($arg),+),
            3 => $call::<3, 48>($($arg),+),
            4 => $call::<4, 64>($($arg),+),
            5 => $call::<5, 80>($($arg),+),
            6 => $call::<6, 96>($($arg),+),
            7 => $call::<7, 112>($($arg),+),
            8 => $call::<8, 128>($($arg),+),
            9 => $call::<9, 144>($($arg),+),
            10 => $call::<10, 160>($($arg),+),
            11 => $call::<11, 176>($($arg),+),
            12 => $call::<12, 192>($($arg),+),
            13 => $call::<13, 208>($($arg),+),
            14 => $call::<14, 224>($($arg),+),
            15 => $call::<15, 240>($($arg),+),
            16 => $call::<16, 256>($($arg),+),
            17 => $call::<17, 272>($($arg),+),
            18 => $call::<18, 288>($($arg),+),
            19 => $call::<19, 304>($($arg),+),
            20 => $call::<20, 320>($($arg),+),
            21 => $call::<21, 336>($($arg),+),
            22 => $call::<22, 352>($($arg),+),
            23 => $call::<23, 368>($($arg),+),
            24 => $call::<24, 384>($($arg),+),
            25 => $call::<25, 400>($($arg),+),
            26 => $call::<26, 416>($($arg),+),
            27 => $call::<27, 432>($($arg),+),
            28 => $call::<28, 448>($($arg),+),
            29 => $call::<29, 464>($($arg),+),
            30 => $call::<30, 480>($($arg),+),
            31 => $call::<31, 496>($($arg),+),
            32 => $call::<32, 512>($($arg),+),
            33 => $call::<33, 528>($($arg),+),
            34 => $call::<34, 544>($($arg),+),
            35 => $call::<35, 560>($($arg),+),
            36 => $call::<36, 576>($($arg),+),
            37 => $call::<37, 592>($($arg),+),
            38 => $call::<38, 608>($($arg),+),
            39 => $call::<39, 624>($($arg),+),
            40 => $call::<40, 640>($($arg),+),
            41 => $call::<41, 656>($($arg),+),
            42 => $call::<42, 672>($($arg),+),
            43 => $call::<43, 688>($($arg),+),
            44 => $call::<44, 704>($($arg),+),
            45 => $call::<45, 720>($($arg),+),
            46 => $call::<46, 736>($($arg),+),
            47 => $call::<47, 752>($($arg),+),
            48 => $call::<48, 768>($($arg),+),
            49 => $call::<49, 784>($($arg),+),
            50 => $call::<50, 800>($($arg),+),
            51 => $call::<51, 816>($($arg),+),
            52 => $call::<52, 832>($($arg),+),
            53 => $call::<53, 848>($($arg),+),
            54 => $call::<54, 864>($($arg),+),
            55 => $call::<55, 880>($($arg),+),
            56 => $call::<56, 896>($($arg),+),
            57 => $call::<57, 912>($($arg),+),
            58 => $call::<58, 928>($($arg),+),
            59 => $call::<59, 944>($($arg),+),
            60 => $call::<60, 960>($($arg),+),
            61 => $call::<61, 976>($($arg),+),
            62 => $call::<62, 992>($($arg),+),
            63 => $call::<63, 1008>($($arg),+),
            64 => $call::<64, 1024>($($arg),+),
            _ => unreachable!("bit width checked <= 64"),
        }
    };
}

macro_rules! define_lane_ops {
    ($mod_name:ident, $T:ty, $S:ty, $dispatch:ident, $lanes:literal) => {
        pub(crate) mod $mod_name {
            use super::*;

            const WIDTH_BYTES: usize = size_of::<$T>();
            const MAX_BITS: usize = WIDTH_BYTES * 8;

            fn read_elem(bytes: &[u8]) -> $T {
                let mut arr = [0u8; WIDTH_BYTES];
                arr.copy_from_slice(&bytes[..WIDTH_BYTES]);
                <$T>::from_le_bytes(arr)
            }

            fn write_elem(val: $T, out: &mut Vec<u8>) {
                out.extend_from_slice(&val.to_le_bytes());
            }

            fn bits_needed(max_val: $T) -> u8 {
                if max_val == 0 {
                    0
                } else {
                    (MAX_BITS as u32 - max_val.leading_zeros()) as u8
                }
            }

            /** Find the best FoR base (checking both unsigned and signed intervals). */
            fn best_for_base(values: &[$T]) -> ($T, u8) {
                let mut u_min = <$T>::MAX;
                let mut u_max = <$T>::MIN;
                let mut s_min = <$S>::MAX;
                let mut s_max = <$S>::MIN;
                for &v in values {
                    u_min = u_min.min(v);
                    u_max = u_max.max(v);
                    let sv = v as $S;
                    s_min = s_min.min(sv);
                    s_max = s_max.max(sv);
                }
                let u_span = u_max.wrapping_sub(u_min);
                let s_span = (s_max as $T).wrapping_sub(s_min as $T);
                if s_span < u_span {
                    (s_min as $T, bits_needed(s_span))
                } else {
                    (u_min, bits_needed(u_span))
                }
            }

            fn pack_raw_inner<const W: usize, const B: usize>(
                input: &[$T; CHUNK_LEN],
                out: &mut Vec<u8>,
            ) {
                let mut packed = [0 as $T; B];
                <$T as BitPacking>::pack::<W, B>(input, &mut packed);
                for &w in &packed {
                    out.extend_from_slice(&w.to_le_bytes());
                }
            }

            fn unpack_raw_inner<const W: usize, const B: usize>(
                packed_bytes: &[u8],
                out: &mut [$T; CHUNK_LEN],
            ) {
                let mut packed = [0 as $T; B];
                for (slot, chunk) in packed
                    .iter_mut()
                    .zip(packed_bytes.chunks_exact(WIDTH_BYTES))
                {
                    *slot = read_elem(chunk);
                }
                <$T as BitPacking>::unpack::<W, B>(&packed, out);
            }

            fn pack_for_inner<const W: usize, const B: usize>(
                input: &[$T; CHUNK_LEN],
                base: $T,
                out: &mut Vec<u8>,
            ) {
                let mut packed = [0 as $T; B];
                <$T as FoR>::for_pack::<W, B>(input, base, &mut packed);
                for &w in &packed {
                    out.extend_from_slice(&w.to_le_bytes());
                }
            }

            fn unpack_for_inner<const W: usize, const B: usize>(
                packed_bytes: &[u8],
                base: $T,
                out: &mut [$T; CHUNK_LEN],
            ) {
                let mut packed = [0 as $T; B];
                for (slot, chunk) in packed
                    .iter_mut()
                    .zip(packed_bytes.chunks_exact(WIDTH_BYTES))
                {
                    *slot = read_elem(chunk);
                }
                <$T as FoR>::unfor_pack::<W, B>(&packed, base, out);
            }

            fn unpack_undelta_inner<const W: usize, const B: usize>(
                packed_bytes: &[u8],
                bases: &[$T; $lanes],
                out: &mut [$T; CHUNK_LEN],
            ) {
                let mut packed = [0 as $T; B];
                for (slot, chunk) in packed
                    .iter_mut()
                    .zip(packed_bytes.chunks_exact(WIDTH_BYTES))
                {
                    *slot = read_elem(chunk);
                }
                <$T as Delta>::undelta_pack::<$lanes, W, B>(&packed, bases, out);
            }

            pub(crate) fn pack_1024(bit_width: u8, input: &[$T; CHUNK_LEN], out: &mut Vec<u8>) {
                debug_assert!((bit_width as usize) <= MAX_BITS);
                $dispatch!(bit_width as usize, pack_raw_inner, input, out);
            }

            pub(crate) fn unpack_1024(
                bit_width: u8,
                packed_bytes: &[u8],
                out: &mut [$T; CHUNK_LEN],
            ) -> Result<()> {
                let bw = bit_width as usize;
                if bw > MAX_BITS || packed_bytes.len() != 128 * bw {
                    return Err(cannot_decompress(
                        "invalid FastLanes bit-width or byte length",
                    ));
                }
                $dispatch!(bw, unpack_raw_inner, packed_bytes, out);
                Ok(())
            }

            pub(crate) fn for_pack_1024(
                bit_width: u8,
                input: &[$T; CHUNK_LEN],
                base: $T,
                out: &mut Vec<u8>,
            ) {
                debug_assert!((bit_width as usize) <= MAX_BITS);
                $dispatch!(bit_width as usize, pack_for_inner, input, base, out);
            }

            pub(crate) fn for_unpack_1024(
                bit_width: u8,
                packed_bytes: &[u8],
                base: $T,
                out: &mut [$T; CHUNK_LEN],
            ) -> Result<()> {
                let bw = bit_width as usize;
                if bw > MAX_BITS || packed_bytes.len() != 128 * bw {
                    return Err(cannot_decompress(
                        "invalid FastLanes FoR bit-width or byte length",
                    ));
                }
                $dispatch!(bw, unpack_for_inner, packed_bytes, base, out);
                Ok(())
            }

            pub(crate) fn encode_body(mode: u8, data: &[u8], body: &mut Vec<u8>) {
                let total_rows = data.len() / WIDTH_BYTES;
                let full_chunks = total_rows / CHUNK_LEN;
                let tail_len = total_rows % CHUNK_LEN;

                let mut chunk_vals = [0 as $T; CHUNK_LEN];
                for c in 0..full_chunks {
                    let base_off = c * CHUNK_LEN * WIDTH_BYTES;
                    for (dst, src) in chunk_vals.iter_mut().zip(
                        data[base_off..base_off + CHUNK_LEN * WIDTH_BYTES]
                            .chunks_exact(WIDTH_BYTES),
                    ) {
                        *dst = read_elem(src);
                    }
                    match mode {
                        MODE_RAW => {
                            let max_v = chunk_vals.iter().copied().max().unwrap_or(0);
                            let bw = bits_needed(max_v);
                            body.push(bw);
                            pack_1024(bw, &chunk_vals, body);
                        }
                        MODE_FOR => {
                            let (base, bw) = best_for_base(&chunk_vals);
                            body.push(bw);
                            write_elem(base, body);
                            for_pack_1024(bw, &chunk_vals, base, body);
                        }
                        MODE_DELTA => {
                            let mut transposed = [0 as $T; CHUNK_LEN];
                            <$T as Transpose>::transpose(&chunk_vals, &mut transposed);
                            // Choose each lane's initial base so row 0's delta matches row 1's
                            // delta, keeping constant-stride sequences at bit_width == 0.
                            let mut lane_bases = [0 as $T; $lanes];
                            for (lane, base_slot) in lane_bases.iter_mut().enumerate() {
                                let r0 = transposed[delta_index::<$T>(lane, 0)];
                                let r1 = transposed[delta_index::<$T>(lane, 1)];
                                let step = r1.wrapping_sub(r0);
                                *base_slot = r0.wrapping_sub(step);
                            }
                            let mut deltas = [0 as $T; CHUNK_LEN];
                            <$T as Delta>::delta::<$lanes>(&transposed, &lane_bases, &mut deltas);
                            let (delta_min, bw) = best_for_base(&deltas);
                            body.push(bw);
                            for &b in &lane_bases {
                                write_elem(b, body);
                            }
                            write_elem(delta_min, body);
                            for_pack_1024(bw, &deltas, delta_min, body);
                        }
                        _ => unreachable!(),
                    }
                }

                if tail_len > 0 {
                    let tail_off = full_chunks * CHUNK_LEN * WIDTH_BYTES;
                    let mut tail_vals = Vec::with_capacity(tail_len);
                    for src in data[tail_off..].chunks_exact(WIDTH_BYTES) {
                        tail_vals.push(read_elem(src));
                    }
                    match mode {
                        MODE_RAW => {
                            let max_v = tail_vals.iter().copied().max().unwrap_or(0);
                            let bw = bits_needed(max_v);
                            body.push(bw);
                            let u64_vals: Vec<u64> =
                                tail_vals.iter().map(|&v| u64::from(v)).collect();
                            pack_tail_bits(&u64_vals, bw, body);
                        }
                        MODE_FOR => {
                            let (base, bw) = best_for_base(&tail_vals);
                            body.push(bw);
                            write_elem(base, body);
                            let u64_vals: Vec<u64> = tail_vals
                                .iter()
                                .map(|&v| u64::from(v.wrapping_sub(base)))
                                .collect();
                            pack_tail_bits(&u64_vals, bw, body);
                        }
                        MODE_DELTA => {
                            let step = if tail_len >= 2 {
                                tail_vals[1].wrapping_sub(tail_vals[0])
                            } else {
                                0 as $T
                            };
                            let anchor = tail_vals[0].wrapping_sub(step);
                            let mut deltas = Vec::with_capacity(tail_len);
                            let mut prev = anchor;
                            for &v in &tail_vals {
                                deltas.push(v.wrapping_sub(prev));
                                prev = v;
                            }
                            let (delta_min, bw) = best_for_base(&deltas);
                            body.push(bw);
                            write_elem(anchor, body);
                            write_elem(delta_min, body);
                            let u64_vals: Vec<u64> = deltas
                                .iter()
                                .map(|&d| u64::from(d.wrapping_sub(delta_min)))
                                .collect();
                            pack_tail_bits(&u64_vals, bw, body);
                        }
                        _ => unreachable!(),
                    }
                }
            }

            pub(crate) fn decode_body(
                mode: u8,
                row_count: usize,
                body: &[u8],
                out: &mut Vec<u8>,
            ) -> Result<()> {
                let full_chunks = row_count / CHUNK_LEN;
                let tail_len = row_count % CHUNK_LEN;
                let mut at = 0usize;
                out.reserve(row_count * WIDTH_BYTES);

                let mut decoded = [0 as $T; CHUNK_LEN];
                for _ in 0..full_chunks {
                    let bw = read_u8(body, &mut at)?;
                    if (bw as usize) > MAX_BITS {
                        return Err(cannot_decompress(format!(
                            "BitPacked bit_width {bw} exceeds element width {MAX_BITS}"
                        )));
                    }
                    match mode {
                        MODE_RAW => {
                            let packed = read_slice(body, &mut at, 128 * bw as usize)?;
                            unpack_1024(bw, packed, &mut decoded)?;
                        }
                        MODE_FOR => {
                            let base = read_elem(read_slice(body, &mut at, WIDTH_BYTES)?);
                            let packed = read_slice(body, &mut at, 128 * bw as usize)?;
                            for_unpack_1024(bw, packed, base, &mut decoded)?;
                        }
                        MODE_DELTA => {
                            let bases_bytes = read_slice(body, &mut at, DELTA_LANE_BASES_BYTES)?;
                            let mut lane_bases = [0 as $T; $lanes];
                            for (slot, chunk) in lane_bases
                                .iter_mut()
                                .zip(bases_bytes.chunks_exact(WIDTH_BYTES))
                            {
                                *slot = read_elem(chunk);
                            }
                            let delta_min = read_elem(read_slice(body, &mut at, WIDTH_BYTES)?);
                            let packed = read_slice(body, &mut at, 128 * bw as usize)?;
                            let mut transposed = [0 as $T; CHUNK_LEN];
                            if delta_min == 0 {
                                $dispatch!(
                                    bw as usize,
                                    unpack_undelta_inner,
                                    packed,
                                    &lane_bases,
                                    &mut transposed
                                );
                            } else {
                                let mut deltas = [0 as $T; CHUNK_LEN];
                                for_unpack_1024(bw, packed, delta_min, &mut deltas)?;
                                <$T as Delta>::undelta::<$lanes>(
                                    &deltas,
                                    &lane_bases,
                                    &mut transposed,
                                );
                            }
                            <$T as Transpose>::untranspose(&transposed, &mut decoded);
                        }
                        _ => {
                            return Err(cannot_decompress(format!(
                                "unknown BitPacked mode {mode}"
                            )));
                        }
                    }
                    for &v in &decoded {
                        write_elem(v, out);
                    }
                }

                if tail_len > 0 {
                    let bw = read_u8(body, &mut at)?;
                    if (bw as usize) > MAX_BITS {
                        return Err(cannot_decompress(format!(
                            "BitPacked tail bit_width {bw} exceeds element width {MAX_BITS}"
                        )));
                    }
                    let tail_bytes = (tail_len * bw as usize).div_ceil(8);
                    match mode {
                        MODE_RAW => {
                            let packed = read_slice(body, &mut at, tail_bytes)?;
                            let unpacked = unpack_tail_bits(packed, tail_len, bw)?;
                            for v in unpacked {
                                write_elem(v as $T, out);
                            }
                        }
                        MODE_FOR => {
                            let base = read_elem(read_slice(body, &mut at, WIDTH_BYTES)?);
                            let packed = read_slice(body, &mut at, tail_bytes)?;
                            let unpacked = unpack_tail_bits(packed, tail_len, bw)?;
                            for v in unpacked {
                                write_elem(base.wrapping_add(v as $T), out);
                            }
                        }
                        MODE_DELTA => {
                            let anchor = read_elem(read_slice(body, &mut at, WIDTH_BYTES)?);
                            let delta_min = read_elem(read_slice(body, &mut at, WIDTH_BYTES)?);
                            let packed = read_slice(body, &mut at, tail_bytes)?;
                            let unpacked = unpack_tail_bits(packed, tail_len, bw)?;
                            let mut prev = anchor;
                            for v in unpacked {
                                let next = prev.wrapping_add(delta_min.wrapping_add(v as $T));
                                write_elem(next, out);
                                prev = next;
                            }
                        }
                        _ => {
                            return Err(cannot_decompress(format!(
                                "unknown BitPacked mode {mode}"
                            )));
                        }
                    }
                }

                if at != body.len() {
                    return Err(cannot_decompress("trailing bytes in BitPacked body"));
                }
                Ok(())
            }
        }
    };
}

define_lane_ops!(lane_u8, u8, i8, dispatch_width_u8, 128);
define_lane_ops!(lane_u16, u16, i16, dispatch_width_u16, 64);
define_lane_ops!(lane_u32, u32, i32, dispatch_width_u32, 32);
define_lane_ops!(lane_u64, u64, i64, dispatch_width_u64, 16);

// ---------------------------------------------------------------------------
// Tight little-endian bitstream packing for partial (< 1024) tails.
// ---------------------------------------------------------------------------

/** Pack `values` into `(values.len() * bit_width).div_ceil(8)` little-endian bytes. */
pub(crate) fn pack_tail_bits(values: &[u64], bit_width: u8, out: &mut Vec<u8>) {
    let bw = bit_width as usize;
    if bw == 0 || values.is_empty() {
        return;
    }
    if bw == 64 {
        out.reserve(values.len() * 8);
        for &v in values {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let out_bytes = (values.len() * bw).div_ceil(8);
    out.reserve(out_bytes);
    let mask = (1u64 << bw) - 1;
    let mut acc = 0u128;
    let mut bits_in_acc = 0usize;
    for &v in values {
        acc |= u128::from(v & mask) << bits_in_acc;
        bits_in_acc += bw;
        while bits_in_acc >= 8 {
            out.push((acc & 0xff) as u8);
            acc >>= 8;
            bits_in_acc -= 8;
        }
    }
    if bits_in_acc > 0 {
        out.push((acc & 0xff) as u8);
    }
}

/** Unpack `count` values of `bit_width` bits each from `packed`. */
pub(crate) fn unpack_tail_bits(packed: &[u8], count: usize, bit_width: u8) -> Result<Vec<u64>> {
    let bw = bit_width as usize;
    if bw > 64 {
        return Err(cannot_decompress(format!("tail bit_width {bw} exceeds 64")));
    }
    let expected_bytes = (count * bw).div_ceil(8);
    if packed.len() != expected_bytes {
        return Err(cannot_decompress(format!(
            "tail packed bytes {} != expected {expected_bytes}",
            packed.len()
        )));
    }
    if bw == 0 {
        return Ok(vec![0u64; count]);
    }
    if bw == 64 {
        let mut out = Vec::with_capacity(count);
        for &chunk in packed.as_chunks::<8>().0 {
            out.push(u64::from_le_bytes(chunk));
        }
        return Ok(out);
    }
    let mask = (1u64 << bw) - 1;
    let mut out = Vec::with_capacity(count);
    let mut acc = 0u128;
    let mut bits_in_acc = 0usize;
    let mut byte_idx = 0usize;
    for _ in 0..count {
        while bits_in_acc < bw {
            let Some(&b) = packed.get(byte_idx) else {
                return Err(cannot_decompress("truncated tail bit-packed stream"));
            };
            acc |= u128::from(b) << bits_in_acc;
            bits_in_acc += 8;
            byte_idx += 1;
        }
        out.push((acc as u64) & mask);
        acc >>= bw;
        bits_in_acc -= bw;
    }
    Ok(out)
}

fn validate_elem_width(elem_width: usize) -> Result<()> {
    if matches!(elem_width, 1 | 2 | 4 | 8) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("BitPacked element width must be 1, 2, 4, or 8, not {elem_width}"),
        ))
    }
}

fn encode_body_for_width(elem_width: usize, mode: u8, data: &[u8], body: &mut Vec<u8>) {
    match elem_width {
        1 => lane_u8::encode_body(mode, data, body),
        2 => lane_u16::encode_body(mode, data, body),
        4 => lane_u32::encode_body(mode, data, body),
        8 => lane_u64::encode_body(mode, data, body),
        _ => unreachable!(),
    }
}

/**
 * Encode `data` into a raw `Method::BitPacked` payload (without the 13-byte block header).
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_bitpack_payload(
    elem_width: usize,
    signed: bool,
    mode: BitPackMode,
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
            "BitPacked input length is not a multiple of element width",
        ));
    }
    let row_count = u32::try_from(data.len() / elem_width)
        .map_err(|_| Error::internal("BitPacked row count exceeds u32::MAX"))?;

    let (chosen_mode, body) = match mode {
        BitPackMode::FoR => {
            let mut b = Vec::new();
            encode_body_for_width(elem_width, MODE_FOR, data, &mut b);
            (MODE_FOR, b)
        }
        BitPackMode::Delta => {
            let mut b = Vec::new();
            encode_body_for_width(elem_width, MODE_DELTA, data, &mut b);
            (MODE_DELTA, b)
        }
        BitPackMode::Raw => {
            let mut b = Vec::new();
            encode_body_for_width(elem_width, MODE_RAW, data, &mut b);
            (MODE_RAW, b)
        }
        BitPackMode::Auto => {
            let mut for_body = Vec::new();
            encode_body_for_width(elem_width, MODE_FOR, data, &mut for_body);
            let mut delta_body = Vec::new();
            encode_body_for_width(elem_width, MODE_DELTA, data, &mut delta_body);
            if delta_body.len() < for_body.len() {
                (MODE_DELTA, delta_body)
            } else {
                (MODE_FOR, for_body)
            }
        }
    };

    let flags = u8::from(signed) | (chosen_mode << 1);
    payload.push(elem_width as u8);
    payload.push(flags);
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    write_substream(outer, level, dict, &body, payload)?;
    Ok(())
}

/**
 * Append a checksummed `Method::BitPacked` block for `data` to `out`.
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` if `elem_width` is not in `{1, 2, 4, 8}`, `data.len()` is not a
 *   multiple of `elem_width`, or `outer` is not a supported outer codec.
 * * `INTERNAL_ERROR` if compression fails or lengths exceed `u32::MAX`.
 */
#[allow(clippy::too_many_arguments)]
pub fn write_bitpack_block(
    elem_width: usize,
    signed: bool,
    mode: BitPackMode,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut payload = Vec::new();
    encode_bitpack_payload(
        elem_width,
        signed,
        mode,
        outer,
        level,
        dict,
        data,
        &mut payload,
    )?;
    write_frame(Method::BitPacked, data.len(), &payload, out)
}

/**
 * Replace `block` with a `Method::BitPacked` block only if bit-packing is strictly smaller.
 *
 * Evaluates adaptive `FoR` vs `Delta` and keeps the smaller block when it beats `block.len()`.
 *
 * # Returns
 *
 * `true` if `block` was replaced, `false` otherwise.
 */
pub fn try_pack_bitpack(elem_width: usize, data: &[u8], block: &mut Vec<u8>) -> bool {
    if !matches!(elem_width, 1 | 2 | 4 | 8)
        || data.is_empty()
        || !data.len().is_multiple_of(elem_width)
    {
        return false;
    }
    let mut candidate = Vec::new();
    if write_bitpack_block(
        elem_width,
        false,
        BitPackMode::Auto,
        Method::None,
        0,
        None,
        data,
        &mut candidate,
    )
    .is_ok()
        && candidate.len() < block.len()
    {
        *block = candidate;
        return true;
    }
    false
}

/**
 * Decode a raw `Method::BitPacked` payload into `out`, appending exactly `decompressed`
 * canonical little-endian bytes.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` on invalid headers, bit widths, lengths, or trailing bytes.
 */
pub(crate) fn decode_bitpack_payload(
    payload: &[u8],
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    if payload.len() < 7 {
        return Err(cannot_decompress(
            "BitPacked payload is shorter than its header",
        ));
    }
    let elem_width = payload[0] as usize;
    if !matches!(elem_width, 1 | 2 | 4 | 8) {
        return Err(cannot_decompress(format!(
            "invalid BitPacked element width {elem_width}"
        )));
    }
    let flags = payload[1];
    if flags & 0xf8 != 0 {
        return Err(cannot_decompress(
            "reserved BitPacked header flags must be zero",
        ));
    }
    let mode = (flags >> 1) & 0x03;
    if mode > MODE_RAW {
        return Err(cannot_decompress(format!("unknown BitPacked mode {mode}")));
    }
    let outer = parse_outer_codec(payload[2])?;
    let row_count = u32::from_le_bytes([payload[3], payload[4], payload[5], payload[6]]) as usize;
    let expected_decompressed = row_count
        .checked_mul(elem_width)
        .ok_or_else(|| cannot_decompress("BitPacked row_count * elem_width overflow"))?;
    if expected_decompressed != decompressed {
        return Err(cannot_decompress(format!(
            "BitPacked logical size {expected_decompressed} != recorded {decompressed}"
        )));
    }

    // Tight upper bound on body length before allocating/decompressing outer sub-stream.
    let full_chunks = row_count / CHUNK_LEN;
    let tail_len = row_count % CHUNK_LEN;
    let max_chunk_overhead = match mode {
        MODE_RAW => 1,
        MODE_FOR => 1 + elem_width,
        MODE_DELTA => 1 + DELTA_LANE_BASES_BYTES + elem_width,
        _ => unreachable!(),
    };
    let max_full_bytes = full_chunks
        .checked_mul(max_chunk_overhead + CHUNK_LEN * elem_width)
        .ok_or_else(|| cannot_decompress("BitPacked body bound overflow"))?;
    let max_tail_bytes = if tail_len > 0 {
        1 + 2 * elem_width + tail_len * elem_width
    } else {
        0
    };
    let max_body_len = max_full_bytes
        .checked_add(max_tail_bytes)
        .ok_or_else(|| cannot_decompress("BitPacked body bound overflow"))?;

    let mut at = 7usize;
    let body = read_substream(payload, &mut at, outer, max_body_len, dict)?;
    if at != payload.len() {
        return Err(cannot_decompress("trailing bytes in BitPacked payload"));
    }

    let start = out.len();
    let res = match elem_width {
        1 => lane_u8::decode_body(mode, row_count, &body, out),
        2 => lane_u16::decode_body(mode, row_count, &body, out),
        4 => lane_u32::decode_body(mode, row_count, &body, out),
        8 => lane_u64::decode_body(mode, row_count, &body, out),
        _ => unreachable!(),
    };
    if let Err(err) = res {
        out.truncate(start);
        return Err(err);
    }
    debug_assert_eq!(out.len() - start, decompressed);
    Ok(())
}

/**
 * Decode a complete checksummed `Method::BitPacked` block into canonical raw bytes.
 *
 * # Returns
 *
 * Total byte length of the consumed block.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn decode_bitpack(
    block_bytes: &[u8],
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let header = BlockHeader::read(block_bytes)?;
    if header.method != Method::BitPacked as u8 {
        return Err(cannot_decompress(format!(
            "expected BitPacked block (0x95), got {:#04x}",
            header.method
        )));
    }
    let payload = checked_payload(block_bytes, &header)?;
    let start = out.len();
    if let Err(err) = decode_bitpack_payload(payload, header.decompressed as usize, dict, out) {
        out.truncate(start);
        return Err(err);
    }
    Ok(header.block_len())
}
