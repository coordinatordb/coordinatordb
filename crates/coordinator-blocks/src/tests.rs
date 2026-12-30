use super::*;
use crate::framing::write_var_uint;

/** Rewrite the checksum of the block at the start of `block` to match its bytes. */
fn reseal(block: &mut [u8]) {
    let crc = crc32c::crc32c(&block[4..]);
    block[..4].copy_from_slice(&crc.to_le_bytes());
}

/** Construct a valid-CRC block frame with arbitrary method, decompressed length, and payload. */
fn seal_custom(method: Method, decompressed: u32, payload: &[u8]) -> Vec<u8> {
    let mut block = vec![0u8; HEADER_SIZE];
    block.extend_from_slice(payload);
    block[4] = method as u8;
    block[5..9].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    block[9..13].copy_from_slice(&decompressed.to_le_bytes());
    reseal(&mut block);
    block
}

fn sample(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 7) as u8).collect()
}

fn to_rowbinary(strings: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for s in strings {
        write_var_uint(s.len() as u64, &mut out);
        out.extend_from_slice(s);
    }
    out
}

fn to_bytes_u16(vals: &[u16]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn to_bytes_u32(vals: &[u32]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn to_bytes_u64(vals: &[u64]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn to_bytes_u128(vals: &[u128]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn to_bytes_f32(vals: &[f32]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn to_bytes_f64(vals: &[f64]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

/** Deterministic PRNG (xorshift64*) for reproducible tests and fuzzing. */
struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

// ===========================================================================
// Baseline tests (existing methods + framing + chain)
// ===========================================================================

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
    file[4] = 0xff;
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

    let mut zero_payload = vec![0u8];
    zero_payload.extend_from_slice(&inner);
    let err = read_block(
        &seal_custom(Method::Chain, 4, &zero_payload),
        &mut Vec::new(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

    let mut too_many = vec![9u8];
    for _ in 0..9 {
        too_many.push(TransformKind::Delta as u8);
        too_many.push(4);
    }
    too_many.extend_from_slice(&inner);
    let err = read_block(&seal_custom(Method::Chain, 4, &too_many), &mut Vec::new()).unwrap_err();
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
    let err = read_block(
        &seal_custom(Method::Chain, 4, &nested_payload),
        &mut Vec::new(),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
}

// ===========================================================================
// RLE tests (widths 1, 2, 4, 8, 16; constant; runs; fast paths; ratio)
// ===========================================================================

#[test]
fn rle_roundtrip_all_widths_and_sizes() {
    for width in [1usize, 2, 4, 8, 16] {
        for n in [0usize, 1, 127, 1024, 1025, 8192, 65_536] {
            // Constant data
            let mut constant = Vec::with_capacity(n * width);
            for _ in 0..n {
                for b in 0..width {
                    constant.push((b as u8).wrapping_add(7));
                }
            }
            let mut block = Vec::new();
            write_rle_block(width, Method::None, 0, None, &constant, &mut block).unwrap();
            assert_eq!(block[4], Method::Rle as u8);
            if n > 0 {
                assert_eq!(block.len(), HEADER_SIZE + 7 + width);
            }
            let mut out = Vec::new();
            let used = read_block(&block, &mut out).unwrap();
            assert_eq!(used, block.len());
            assert_eq!(out, constant, "constant w={width} n={n}");

            // Multi-run data (mixing short, medium, and long runs)
            let mut runs = Vec::with_capacity(n * width);
            for i in 0..n {
                let val =
                    ((i / 17) as u128).wrapping_mul(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10u128);
                runs.extend_from_slice(&val.to_le_bytes()[..width]);
            }
            for outer in [Method::None, Method::Lz4, Method::Zstd] {
                let mut block = Vec::new();
                write_rle_block(width, outer, 3, None, &runs, &mut block).unwrap();
                let mut out = Vec::new();
                let used = read_block(&block, &mut out).unwrap();
                assert_eq!(used, block.len());
                assert_eq!(out, runs, "runs w={width} n={n} outer={outer:?}");
            }
        }
    }
}

#[test]
fn rle_alternating_and_long_runs_and_fast_paths() {
    // 1. All-zero null map (65,536 rows -> exactly 21 bytes!)
    let zeros = vec![0u8; 65_536];
    let mut block = Vec::new();
    write_block(Method::Lz4, &zeros, &mut block).unwrap();
    assert!(try_pack_rle(1, &zeros, &mut block));
    assert_eq!(block.len(), HEADER_SIZE + 8);
    let header = BlockHeader::read(&block).unwrap();
    assert!(rle_is_all_zero(&block, &header).unwrap());
    assert!(!rle_is_all_one(&block, &header).unwrap());
    assert_eq!(
        rle_constant_value(&block, &header).unwrap(),
        Some((65_536, &[0u8][..]))
    );

    // 2. All-one null map
    let ones = vec![1u8; 4096];
    let mut block_ones = Vec::new();
    write_rle_block(1, Method::None, 0, None, &ones, &mut block_ones).unwrap();
    let h_ones = BlockHeader::read(&block_ones).unwrap();
    assert!(rle_is_all_one(&block_ones, &h_ones).unwrap());
    assert!(!rle_is_all_zero(&block_ones, &h_ones).unwrap());

    // 3. Alternating runs (worst case for RLE) still roundtrip cleanly
    let alt: Vec<u8> = (0..1025).map(|i| (i & 1) as u8).collect();
    let mut block_alt = Vec::new();
    write_rle_block(1, Method::None, 0, None, &alt, &mut block_alt).unwrap();
    let mut out = Vec::new();
    decode_rle(&block_alt, None, &mut out).unwrap();
    assert_eq!(out, alt);

    // 4. Long runs (> 65536 and > 255) testing VarUInt / u16 run lengths + range + filter
    let mut data_u64 = Vec::new();
    let expected_runs: Vec<(u64, u32, u32)> = vec![
        (10, 0, 70_000),
        (20, 70_000, 300),
        (30, 70_300, 1),
        (40, 70_301, 500),
    ];
    for &(val, _, len) in &expected_runs {
        for _ in 0..len {
            data_u64.push(val);
        }
    }
    let raw = to_bytes_u64(&data_u64);
    let mut block_long = Vec::new();
    write_rle_block(8, Method::None, 0, None, &raw, &mut block_long).unwrap();
    let h_long = BlockHeader::read(&block_long).unwrap();

    // filter_rle_runs
    let mut seen = Vec::new();
    assert!(
        filter_rle_runs(&block_long, &h_long, None, |val, start, len| {
            let v = u64::from_le_bytes(val.try_into().unwrap());
            seen.push((v, start, len));
            Ok(true)
        })
        .unwrap()
    );
    assert_eq!(seen, expected_runs);

    // Early stop in filter_rle_runs
    let mut early = 0;
    filter_rle_runs(&block_long, &h_long, None, |_, _, _| {
        early += 1;
        Ok(early < 2)
    })
    .unwrap();
    assert_eq!(early, 2);

    // read_rle_range across run boundaries
    let mut sliced = Vec::new();
    assert!(read_rle_range(&block_long, &h_long, 69_998..70_305, None, &mut sliced).unwrap());
    let expected_slice = to_bytes_u64(&data_u64[69_998..70_305]);
    assert_eq!(sliced, expected_slice);
}

// ===========================================================================
// BitPacked tests (widths 1, 2, 4, 8; FoR / Delta / Raw / Auto; edge values)
// ===========================================================================

#[test]
fn bitpack_roundtrip_all_widths_modes_and_sizes() {
    let mut rng = Rng(0x1234_5678_9abc_def0);
    for width in [1usize, 2, 4, 8] {
        for n in [0usize, 1, 127, 1024, 1025, 8192] {
            let mut raw = Vec::with_capacity(n * width);
            let mut base = 1_000_000u64;
            for _ in 0..n {
                base = base.wrapping_add(rng.next_u64() % 13);
                raw.extend_from_slice(&base.to_le_bytes()[..width]);
            }
            for mode in [
                BitPackMode::Auto,
                BitPackMode::FoR,
                BitPackMode::Delta,
                BitPackMode::Raw,
            ] {
                for outer in [Method::None, Method::Lz4] {
                    let mut block = Vec::new();
                    write_bitpack_block(width, false, mode, outer, 0, None, &raw, &mut block)
                        .unwrap();
                    assert_eq!(block[4], Method::BitPacked as u8);
                    let mut out = Vec::new();
                    let used = read_block(&block, &mut out).unwrap();
                    assert_eq!(used, block.len());
                    assert_eq!(out, raw, "w={width} n={n} mode={mode:?} outer={outer:?}");
                }
            }
        }
    }
}

#[test]
fn bitpack_extreme_values_and_65536() {
    // Signed & unsigned extremes (wrapping deltas, i64::MIN/MAX, u64::MAX, 0)
    let extremes: Vec<u64> = (0..2050)
        .map(|i| match i % 7 {
            0 => 0,
            1 => u64::MAX,
            2 => i64::MIN as u64,
            3 => i64::MAX as u64,
            4 => 1,
            5 => u64::MAX - 1,
            _ => (-42i64) as u64,
        })
        .collect();
    let raw_ext = to_bytes_u64(&extremes);
    for mode in [BitPackMode::FoR, BitPackMode::Delta, BitPackMode::Raw] {
        let mut block = Vec::new();
        write_bitpack_block(8, true, mode, Method::None, 0, None, &raw_ext, &mut block).unwrap();
        let mut out = Vec::new();
        decode_bitpack(&block, None, &mut out).unwrap();
        assert_eq!(out, raw_ext, "extremes mode={mode:?}");
    }

    // 65,536 noisy monotonic timestamps (~1000ms + jitter 0..15ms) -> dramatic Delta savings
    let mut rng = Rng(0xfeed_face_cafe_babe);
    let mut ts = Vec::with_capacity(65_536);
    let mut cur = 1_700_000_000_000u64;
    for _ in 0..65_536 {
        cur += 1000 + (rng.next_u64() % 16);
        ts.push(cur);
    }
    let raw_ts = to_bytes_u64(&ts);
    let mut block_ts = Vec::new();
    write_bitpack_block(
        8,
        false,
        BitPackMode::Auto,
        Method::None,
        0,
        None,
        &raw_ts,
        &mut block_ts,
    )
    .unwrap();
    let mut out = Vec::new();
    read_block(&block_ts, &mut out).unwrap();
    assert_eq!(out, raw_ts);
    // 65,536 * 8 = 524,288 bytes -> ~4 bits/value + 128B/1024-chunk = ~42 KiB (> 10x compression!)
    assert!(
        block_ts.len() * 10 < raw_ts.len(),
        "expected >10x timestamp compression, got {} / {}",
        block_ts.len(),
        raw_ts.len()
    );
}

// ===========================================================================
// ALP & ALP-RD tests (f64 & f32; NaNs, -0.0, Inf, subnormals; ratio)
// ===========================================================================

#[test]
fn alp_f64_bit_exact_edge_cases_and_sizes() {
    let special_bits: [u64; 14] = [
        0.0f64.to_bits(),
        (-0.0f64).to_bits(),
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        0x7ff8_0000_0000_0001, // quiet NaN payload 1
        0x7ff8_dead_beef_cafe, // quiet NaN custom payload
        0xfff8_1234_5678_9abc, // negative quiet NaN payload
        0x7ff0_0000_0000_0001, // signaling NaN payload
        1u64,                  // smallest positive subnormal
        0x8000_0000_0000_0001, // smallest negative subnormal
        f64::MIN_POSITIVE.to_bits(),
        f64::MAX.to_bits(),
        f64::MIN.to_bits(),
        std::f64::consts::PI.to_bits(),
    ];

    for n in [0usize, 1, 127, 1024, 1025, 8192, 65_536] {
        let mut vals = Vec::with_capacity(n);
        for i in 0..n {
            if i % 97 == 0 {
                vals.push(f64::from_bits(special_bits[i % special_bits.len()]));
            } else {
                // 2-decimal-place financial prices with occasional negatives
                let cents = ((i as i64 % 5000) - 2500) as f64;
                vals.push(cents / 100.0);
            }
        }
        let raw = to_bytes_f64(&vals);
        for outer in [Method::None, Method::Lz4] {
            let mut block = Vec::new();
            write_alp_block(8, outer, 0, None, &raw, &mut block).unwrap();
            assert_eq!(block[4], Method::Alp as u8);
            let mut out = Vec::new();
            let used = read_block(&block, &mut out).unwrap();
            assert_eq!(used, block.len());
            assert_eq!(
                out, raw,
                "ALP f64 bit-exact failed at n={n} outer={outer:?}"
            );
        }
    }
}

#[test]
fn alp_f32_bit_exact_edge_cases_and_sizes() {
    let special_bits: [u32; 12] = [
        0.0f32.to_bits(),
        (-0.0f32).to_bits(),
        f32::INFINITY.to_bits(),
        f32::NEG_INFINITY.to_bits(),
        0x7fc0_0001, // quiet NaN payload
        0xffc0_1234, // negative quiet NaN payload
        0x7f80_0001, // signaling NaN payload
        1u32,        // smallest positive subnormal
        0x8000_0001, // smallest negative subnormal
        f32::MIN_POSITIVE.to_bits(),
        f32::MAX.to_bits(),
        f32::MIN.to_bits(),
    ];

    for n in [0usize, 1, 127, 1024, 1025, 8192] {
        let mut vals = Vec::with_capacity(n);
        for i in 0..n {
            if i % 53 == 0 {
                vals.push(f32::from_bits(special_bits[i % special_bits.len()]));
            } else {
                vals.push(((i as i32 % 1000) - 500) as f32 / 10.0);
            }
        }
        let raw = to_bytes_f32(&vals);
        let mut block = Vec::new();
        write_alp_block(4, Method::None, 0, None, &raw, &mut block).unwrap();
        let mut out = Vec::new();
        decode_alp(&block, None, &mut out).unwrap();
        assert_eq!(out, raw, "ALP f32 bit-exact failed at n={n}");
    }
}

#[test]
fn alp_compression_ratios_prices_and_high_precision_rd() {
    // 1. Prices with NaNs (ALP decimal should achieve > 3x compression vs raw)
    let mut prices = Vec::with_capacity(8192);
    let mut rng = Rng(0xabcd_ef01_2345_6789);
    for i in 0..8192 {
        if i % 256 == 0 {
            prices.push(f64::from_bits(0x7ff8_0000_0000_0042));
        } else {
            let v = 100.0 + ((rng.next_u64() % 2000) as f64) / 100.0;
            prices.push(v);
        }
    }
    let raw_prices = to_bytes_f64(&prices);
    let mut block_prices = Vec::new();
    write_alp_block(8, Method::None, 0, None, &raw_prices, &mut block_prices).unwrap();
    let mut out = Vec::new();
    read_block(&block_prices, &mut out).unwrap();
    assert_eq!(out, raw_prices);
    assert!(
        block_prices.len() * 3 < raw_prices.len(),
        "expected >3x ALP decimal ratio on prices with NaNs, got {} / {}",
        block_prices.len(),
        raw_prices.len()
    );

    // 2. High-entropy normalized vector floats in [0.5, 1.0) -> same top 12 sign+exponent bits!
    // ALP-RD should shrink f64 and f32 cleanly while remaining 100% bit-exact.
    let mut vec_f64 = Vec::with_capacity(4096);
    for _ in 0..4096 {
        let frac = rng.next_u64() & ((1u64 << 52) - 1);
        let exp = (1022u64 + (rng.next_u64() % 2)) << 52; // 0.5..2.0
        vec_f64.push(f64::from_bits(exp | frac));
    }
    let raw_vec = to_bytes_f64(&vec_f64);
    let mut block_vec = Vec::new();
    write_alp_block(8, Method::None, 0, None, &raw_vec, &mut block_vec).unwrap();
    let mut out_vec = Vec::new();
    read_block(&block_vec, &mut out_vec).unwrap();
    assert_eq!(out_vec, raw_vec);
    // 11-bit exponent + sign compressed from 12 bits to 1 bit -> saves ~11 bits/f64 (~17% saving).
    assert!(
        block_vec.len() < (raw_vec.len() * 90) / 100,
        "expected ALP-RD savings on high-entropy floats, got {} / {}",
        block_vec.len(),
        raw_vec.len()
    );
}

// ===========================================================================
// StringPacked tests (Split, Dict u8/u16, DictFsst, Fsst, Auto, fast paths)
// ===========================================================================

#[test]
fn strings_roundtrip_all_modes_and_edge_cases() {
    let huge = vec![b'X'; 120 * 1024];
    let binary_with_nulls: &[u8] = &[0x00, 0x01, b'a', 0x00, 0x00, 0xff, 0xfe, b'z', 0x00];
    let binary_all_bytes: Vec<u8> = (0..=255u8).collect();
    let mixed: Vec<&[u8]> = vec![
        b"",
        b"a",
        b"hello world",
        binary_with_nulls,
        &binary_all_bytes,
        b"",
        &huge,
        b"hello world",
        b"\x00",
        b"\x00\x00\x00",
        b"\xff\xff\xff",
    ];
    let raw = to_rowbinary(&mixed);

    for mode in [
        StringPackMode::Auto,
        StringPackMode::ForceSplit,
        StringPackMode::ForceDict,
        StringPackMode::ForceDictFsst,
        StringPackMode::ForceFsst,
    ] {
        for outer in [Method::None, Method::Lz4, Method::Zstd] {
            let mut block = Vec::new();
            write_string_block(&mixed, mode, outer, 3, None, &mut block).unwrap();
            assert_eq!(block[4], Method::StringPacked as u8);
            let mut out = Vec::new();
            let used = read_block(&block, &mut out).unwrap();
            assert_eq!(used, block.len());
            assert_eq!(out, raw, "mode={mode:?} outer={outer:?}");
        }
    }

    // Empty string stream (0 rows)
    for mode in [
        StringPackMode::Auto,
        StringPackMode::ForceSplit,
        StringPackMode::ForceDict,
        StringPackMode::ForceFsst,
    ] {
        let mut block = Vec::new();
        write_string_block(&[], mode, Method::None, 0, None, &mut block).unwrap();
        let mut out = Vec::new();
        read_block(&block, &mut out).unwrap();
        assert!(out.is_empty());
    }

    // 100% identical strings
    let identical = vec![&b"https://api.coordinatordb.com/v1/query"[..]; 4096];
    let mut block_id = Vec::new();
    write_string_block(
        &identical,
        StringPackMode::Auto,
        Method::None,
        0,
        None,
        &mut block_id,
    )
    .unwrap();
    assert!(
        block_id.len() < 120,
        "identical strings should compress to < 120B, got {}",
        block_id.len()
    );
    let mut out = Vec::new();
    read_block(&block_id, &mut out).unwrap();
    assert_eq!(out, to_rowbinary(&identical));
}

#[test]
fn strings_dict_u8_u16_and_fast_paths() {
    // 1. Categorical strings (u8 dict codes, 10 categories, 5000 rows)
    let cats: Vec<String> = (0..10).map(|i| format!("region-us-east-{i}")).collect();
    let rows_u8: Vec<&[u8]> = (0..5000).map(|i| cats[i % 10].as_bytes()).collect();
    let mut block_u8 = Vec::new();
    write_string_block(
        &rows_u8,
        StringPackMode::Auto,
        Method::None,
        0,
        None,
        &mut block_u8,
    )
    .unwrap();
    let h_u8 = BlockHeader::read(&block_u8).unwrap();
    let info = inspect_string_block(&block_u8, &h_u8).unwrap().unwrap();
    assert_eq!(info.sub_mode, StringSubMode::Dict);
    assert_eq!(info.row_count, 5000);

    // Zero-expansion dict decode
    let decoded_dict = decode_string_block_dict(&block_u8, &h_u8, None)
        .unwrap()
        .unwrap();
    assert_eq!(decoded_dict.offsets.len(), 11);
    assert!(matches!(decoded_dict.codes, DictCodes::U8(ref c) if c.len() == 5000));

    // Dict filter pushdown (=, IN, !=, with subset)
    let m_eq =
        filter_string_block_eq_or_in(&block_u8, &h_u8, &[b"region-us-east-3"], false, None, None)
            .unwrap()
            .unwrap();
    assert_eq!(m_eq.len(), 500);
    assert!(m_eq.iter().all(|&r| r % 10 == 3));

    let m_neq = filter_string_block_eq_or_in(
        &block_u8,
        &h_u8,
        &[b"region-us-east-3", b"region-us-east-7"],
        true,
        Some(&[0, 3, 7, 10, 13, 19]),
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(m_neq, vec![0, 10, 19]);

    // 2. Medium cardinality (500 unique strings -> u16 dict codes, 4000 rows)
    let keys500: Vec<String> = (0..500)
        .map(|i| format!("https://cdn.example.org/assets/images/banner_{i:04}.webp"))
        .collect();
    let rows_u16: Vec<&[u8]> = (0..4000).map(|i| keys500[i % 500].as_bytes()).collect();
    let mut block_u16 = Vec::new();
    write_string_block(
        &rows_u16,
        StringPackMode::ForceDictFsst,
        Method::None,
        0,
        None,
        &mut block_u16,
    )
    .unwrap();
    let h_u16 = BlockHeader::read(&block_u16).unwrap();
    let dict_u16 = decode_string_block_dict(&block_u16, &h_u16, None)
        .unwrap()
        .unwrap();
    assert_eq!(dict_u16.offsets.len(), 501);
    assert!(matches!(dict_u16.codes, DictCodes::U16(ref c) if c.len() == 4000));

    // Selective row decode on Dict
    let sel = [0u32, 501, 1234, 3999];
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    assert!(
        decode_string_block_selected(&block_u16, &h_u16, &sel, None, &mut ends, &mut bytes)
            .unwrap()
    );
    let mut prev = 0usize;
    for (idx, &row) in sel.iter().enumerate() {
        let end = ends[idx] as usize;
        assert_eq!(&bytes[prev..end], rows_u16[row as usize]);
        prev = end;
    }

    // Ratio check on categorical strings: 5000 * ~16B = ~80 KiB -> < 6 KiB (> 13x!)
    let raw_u8 = to_rowbinary(&rows_u8);
    assert!(
        block_u8.len() * 10 < raw_u8.len(),
        "expected >10x Dict compression on categorical strings, got {} / {}",
        block_u8.len(),
        raw_u8.len()
    );
}

#[test]
fn strings_fsst_urls_json_selective_decode_and_filter() {
    // All-unique realistic URLs (4096 rows)
    let urls: Vec<String> = (0..4096)
        .map(|i| {
            format!(
                "https://analytics.coordinatordb.com/v2/workspaces/tenant-{:03}/events?id={:08x}&source=web&region=eu-central-1",
                i % 64,
                i * 2654435761u32 as usize
            )
        })
        .collect();
    let url_slices: Vec<&[u8]> = urls.iter().map(|s| s.as_bytes()).collect();
    let raw_urls = to_rowbinary(&url_slices);

    let mut block = Vec::new();
    write_string_block(
        &url_slices,
        StringPackMode::Auto,
        Method::None,
        0,
        None,
        &mut block,
    )
    .unwrap();
    let header = BlockHeader::read(&block).unwrap();
    let info = inspect_string_block(&block, &header).unwrap().unwrap();
    assert_eq!(info.sub_mode, StringSubMode::Fsst);
    // FSST should achieve > 2x compression on structured URLs without outer LZ4/ZSTD!
    assert!(
        block.len() * 2 < raw_urls.len(),
        "expected >2x FSST compression on URLs, got {} / {}",
        block.len(),
        raw_urls.len()
    );

    // Full roundtrip
    let mut out = Vec::new();
    decode_string_block_to_rowbinary(&block, None, &mut out).unwrap();
    assert_eq!(out, raw_urls);

    // Uncompressed lengths check
    let u_lens = decode_string_block_uncompressed_lengths(&block, &header, None)
        .unwrap()
        .unwrap();
    assert_eq!(u_lens.len(), 4096);
    for (i, &len) in u_lens.iter().enumerate() {
        assert_eq!(len as usize, url_slices[i].len());
    }

    // Selective row decode (only 5 rows out of 4096)
    let selected = [0u32, 7, 1024, 2048, 4095];
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    assert!(
        decode_string_block_selected(&block, &header, &selected, None, &mut ends, &mut bytes)
            .unwrap()
    );
    let mut prev = 0usize;
    for (idx, &r) in selected.iter().enumerate() {
        let end = ends[idx] as usize;
        assert_eq!(&bytes[prev..end], url_slices[r as usize]);
        prev = end;
    }

    // Filter pushdown on FSST: exact match, non-existent different-length needle, !=
    let target = url_slices[1337];
    let hit = filter_string_block_eq_or_in(&block, &header, &[target, b"short"], false, None, None)
        .unwrap()
        .unwrap();
    assert_eq!(hit, vec![1337]);

    let miss = filter_string_block_eq_or_in(&block, &header, &[b"nope"], false, None, None)
        .unwrap()
        .unwrap();
    assert!(miss.is_empty());

    let neq = filter_string_block_eq_or_in(
        &block,
        &header,
        &[target],
        true,
        Some(&[1336, 1337, 1338]),
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(neq, vec![1336, 1338]);
}

#[test]
fn strings_try_pack_strings_on_json_logs() {
    let logs: Vec<String> = (0..2048)
        .map(|i| {
            format!(
                r#"{{"ts":"2026-12-24T10:15:{:02}Z","level":"INFO","service":"ingest-worker","partition":{},"rows":{},"latency_ms":{}.{:02}}}"#,
                i % 60,
                i % 16,
                1000 + (i * 7) % 500,
                1 + i % 20,
                i % 100
            )
        })
        .collect();
    let slices: Vec<&[u8]> = logs.iter().map(|s| s.as_bytes()).collect();
    let raw = to_rowbinary(&slices);

    let mut block = Vec::new();
    write_block(Method::Lz4, &raw, &mut block).unwrap();
    let lz4_len = block.len();
    let replaced = try_pack_strings(&raw, &mut block);
    assert!(replaced, "StringPacked should beat plain LZ4 on JSON logs");
    assert!(block.len() < lz4_len);
    let mut decoded = Vec::new();
    read_block(&block, &mut decoded).unwrap();
    assert_eq!(decoded, raw);
}

// ===========================================================================
// ZstdDict tests (training, compiled dict, roundtrip, errors, chain)
// ===========================================================================

#[test]
fn zstd_dict_train_roundtrip_ratio_and_errors() {
    let docs: Vec<String> = (0..512)
        .map(|i| {
            format!(
                r#"{{"event_type":"page_view","organization_id":"org_998877","user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)","path":"/dashboard/projects/{}/metrics","status":200,"bytes_sent":{}}}"#,
                i % 32,
                1024 + i * 13
            )
        })
        .collect();
    let samples: Vec<&[u8]> = docs.iter().map(|s| s.as_bytes()).collect();
    let raw_dict = train_zstd_dict(&samples, 16 * 1024).unwrap();
    assert!(!raw_dict.is_empty() && raw_dict.len() <= 16 * 1024);

    let enc_dict = CompiledZstdDict::new(&raw_dict, 3).unwrap();
    let dec_dict = CompiledZstdDict::for_decode(&raw_dict).unwrap();
    assert_eq!(enc_dict.raw_bytes_len(), raw_dict.len());
    assert!(enc_dict.estimated_bytes() > raw_dict.len());
    assert!(dec_dict.encoder().is_none());

    // Compress small JSON payloads (where dictionary shines over plain ZSTD!)
    let mut total_plain_zstd = 0usize;
    let mut total_dict_zstd = 0usize;
    for sample in samples.iter().take(64) {
        let mut plain = Vec::new();
        write_block_with_level(Method::Zstd, 3, sample, &mut plain).unwrap();
        total_plain_zstd += plain.len();

        let mut dict_blk = Vec::new();
        write_zstd_dict_block(&enc_dict, 3, sample, &mut dict_blk).unwrap();
        assert_eq!(dict_blk[4], Method::ZstdDict as u8);
        total_dict_zstd += dict_blk.len();

        // Reading without dict must return CannotDecompress
        let err = read_block(&dict_blk, &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

        // Reading with decode-only dict succeeds identically
        let mut out = Vec::new();
        let used = read_zstd_dict_block(&dict_blk, &dec_dict, &mut out).unwrap();
        assert_eq!(used, dict_blk.len());
        assert_eq!(&out[..], *sample);
    }
    assert!(
        total_dict_zstd * 2 < total_plain_zstd,
        "expected ZstdDict to beat plain ZSTD by >2x on small JSON blocks, got {total_dict_zstd} vs {total_plain_zstd}"
    );

    // Transform Chain + ZstdDict roundtrip
    let ints: Vec<u64> = (0..512).map(|i| 10_000 + i * 3 + (i % 5)).collect();
    let raw_ints = to_bytes_u64(&ints);
    let delta = Transform::new(TransformKind::Delta, 8).unwrap();
    let mut chain_blk = Vec::new();
    write_block_chain_with_dict(
        &[delta],
        Method::ZstdDict,
        3,
        Some(&enc_dict),
        &raw_ints,
        &mut chain_blk,
    )
    .unwrap();
    let mut out_chain = Vec::new();
    read_block_with_dict(&chain_blk, Some(&dec_dict), &mut out_chain).unwrap();
    assert_eq!(out_chain, raw_ints);

    // Too few samples fails cleanly
    assert!(train_zstd_dict(&[b"tiny"], 4096).is_err());
    assert!(train_zstd_dict(&samples, 0).is_err());
    assert!(CompiledZstdDict::for_decode(&[]).is_err());

    // Few large samples whose total exceeds MAX_TRAINING_BUDGET (4 MiB) must still train.
    let large_docs: Vec<Vec<u8>> = (0..8)
        .map(|i| {
            let chunk = format!(
                r#"{{"service":"billing-{i}","region":"eu-west-1","status":200,"seq":{i}}}"#
            );
            chunk.as_bytes().repeat(16 * 1024)
        })
        .collect();
    let large_samples: Vec<&[u8]> = large_docs.iter().map(|v| v.as_slice()).collect();
    assert!(large_samples.iter().map(|s| s.len()).sum::<usize>() > 4 * 1024 * 1024);
    let large_dict = train_zstd_dict(&large_samples, 16 * 1024).unwrap();
    assert!(!large_dict.is_empty() && large_dict.len() <= 16 * 1024);
}

// ===========================================================================
// pack_numeric integration tests (all NumericStream variants + progressions)
// ===========================================================================

#[test]
fn pack_numeric_covers_all_streams_and_preserves_progressions() {
    // 1. Seekable progression must remain Method::Packed for is_progression_stream / read_progression
    let prog: Vec<u64> = (0..2048).map(|i| 1000 + i * 7).collect();
    let raw_prog = to_bytes_u64(&prog);
    let mut prog_blk = Vec::new();
    write_block(Method::Lz4, &raw_prog, &mut prog_blk).unwrap();
    pack_numeric(NumericStream::Integer64, &raw_prog, &mut prog_blk);
    assert!(is_progression_stream(&prog_blk));
    let h = BlockHeader::read(&prog_blk).unwrap();
    let mut slice_out: Vec<u64> = Vec::new();
    assert!(read_progression(&prog_blk, &h, 800..1600, &mut slice_out).unwrap());
    assert_eq!(slice_out, &prog[100..200]);

    // 2. NullMap -> constant RLE (21 bytes!)
    let nulls = vec![0u8; 8192];
    let mut null_blk = Vec::new();
    write_block(Method::Lz4, &nulls, &mut null_blk).unwrap();
    pack_numeric(NumericStream::NullMap, &nulls, &mut null_blk);
    assert_eq!(null_blk[4], Method::Rle as u8);
    assert_eq!(null_blk.len(), HEADER_SIZE + 8);

    // 3. Sorted tenant IDs (Integer16) -> RLE or BitPacked
    let tenants: Vec<u16> = (0..8192).map(|i| (i / 256) as u16).collect();
    let raw_t = to_bytes_u16(&tenants);
    let mut t_blk = Vec::new();
    write_block(Method::Lz4, &raw_t, &mut t_blk).unwrap();
    pack_numeric(NumericStream::Integer16, &raw_t, &mut t_blk);
    assert_eq!(t_blk[4], Method::Rle as u8);
    let mut dec = Vec::new();
    read_block(&t_blk, &mut dec).unwrap();
    assert_eq!(dec, raw_t);

    // 4. Integer8 narrow values -> BitPacked
    let i8_vals: Vec<u8> = (0..4096).map(|i| ((i * 7) % 12) as u8).collect();
    let mut i8_blk = Vec::new();
    write_block(Method::Lz4, &i8_vals, &mut i8_blk).unwrap();
    pack_numeric(NumericStream::Integer8, &i8_vals, &mut i8_blk);
    let mut dec = Vec::new();
    read_block(&i8_blk, &mut dec).unwrap();
    assert_eq!(dec, i8_vals);

    // 5. Float32 decimals -> ALP
    let f32_vals: Vec<f32> = (0..4096).map(|i| (i % 500) as f32 * 0.25).collect();
    let raw_f32 = to_bytes_f32(&f32_vals);
    let mut f32_blk = Vec::new();
    write_block(Method::Lz4, &raw_f32, &mut f32_blk).unwrap();
    pack_numeric(NumericStream::Float32, &raw_f32, &mut f32_blk);
    let mut dec = Vec::new();
    read_block(&f32_blk, &mut dec).unwrap();
    assert_eq!(dec, raw_f32);

    // 6. Float64 non-periodic prices with NaN (legacy pack_words skips NaN, ALP beats LZ4!)
    let mut rng_f64 = Rng(0x5555_aaaa_1111_9999);
    let mut f64_vals: Vec<f64> = (0..4096)
        .map(|_| (rng_f64.next_u64() % 10_000) as f64 / 100.0)
        .collect();
    f64_vals[100] = f64::from_bits(0x7ff8_0000_0000_0099);
    let raw_f64 = to_bytes_f64(&f64_vals);
    let mut f64_blk = Vec::new();
    write_block(Method::Lz4, &raw_f64, &mut f64_blk).unwrap();
    pack_numeric(NumericStream::Float64, &raw_f64, &mut f64_blk);
    assert_eq!(f64_blk[4], Method::Alp as u8);
    let mut dec = Vec::new();
    read_block(&f64_blk, &mut dec).unwrap();
    assert_eq!(dec, raw_f64);

    // 7. Integer32 random bounded ints -> BitPacked
    let mut rng = Rng(42);
    let u32_vals: Vec<u32> = (0..4096)
        .map(|_| 50_000 + (rng.next_u64() % 500) as u32)
        .collect();
    let raw_u32 = to_bytes_u32(&u32_vals);
    let mut u32_blk = Vec::new();
    write_block(Method::Lz4, &raw_u32, &mut u32_blk).unwrap();
    pack_numeric(NumericStream::Integer32, &raw_u32, &mut u32_blk);
    assert_eq!(u32_blk[4], Method::BitPacked as u8);
    let mut dec = Vec::new();
    read_block(&u32_blk, &mut dec).unwrap();
    assert_eq!(dec, raw_u32);

    // 8. 16-byte values via RLE
    let u128_vals: Vec<u128> = (0..512).map(|i| (i / 64) as u128 + 1).collect();
    let raw_u128 = to_bytes_u128(&u128_vals);
    let mut u128_blk = Vec::new();
    write_rle_block(16, Method::None, 0, None, &raw_u128, &mut u128_blk).unwrap();
    let mut dec = Vec::new();
    read_block(&u128_blk, &mut dec).unwrap();
    assert_eq!(dec, raw_u128);
}

// ===========================================================================
// Adversarial / corrupt / fuzzed input defense tests (NEVER panic, NEVER OOM)
// ===========================================================================

#[test]
fn corrupt_and_fuzzed_inputs_never_panic_or_corrupt_out() {
    let mut rng = Rng(0xdead_beef_1337_cafe);

    // Targeted malformed payloads with valid CRC32C:
    let bad_blocks: Vec<Vec<u8>> = vec![
        // Empty payloads for all new methods
        seal_custom(Method::StringPacked, 10, &[]),
        seal_custom(Method::Rle, 10, &[]),
        seal_custom(Method::BitPacked, 10, &[]),
        seal_custom(Method::Alp, 16, &[]),
        seal_custom(Method::ZstdDict, 10, &[]),
        // RLE: invalid elem_width, reserved flags set, zero run_len, trailing bytes, huge row_count
        seal_custom(Method::Rle, 12, &[3, 0, 0x02, 4, 0, 0, 0, 0, 0, 0]),
        seal_custom(Method::Rle, 4, &[1, 0x10, 0x02, 4, 0, 0, 0, 0]),
        seal_custom(Method::Rle, 4, &[1, 0x00, 0x82, 4, 0, 0, 0, 0]),
        seal_custom(Method::Rle, 4, &[1, 0x00, 0x02, 4, 0, 0, 0, 0, 99]),
        // RLE Runs with 0-length run
        seal_custom(
            Method::Rle,
            4,
            &[1, 0x05, 0x02, 4, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 42],
        ),
        // BitPacked: invalid width, reserved flags, bit_width > elem_bits, huge decompressed
        seal_custom(Method::BitPacked, 12, &[3, 0, 0x02, 4, 0, 0, 0]),
        seal_custom(Method::BitPacked, 4, &[1, 0x80, 0x02, 4, 0, 0, 0]),
        seal_custom(
            Method::BitPacked,
            4,
            &[1, 0x04, 0x02, 4, 0, 0, 0, 1, 0, 0, 0, 9],
        ),
        // ALP: invalid width, reserved flags, exp_e > 18, fac_f > exp_e, bad exception pos
        seal_custom(Method::Alp, 12, &[3, 0x02, 4, 0, 0, 0, 0]),
        seal_custom(Method::Alp, 8, &[8, 0x02, 1, 0, 0, 0, 1]),
        seal_custom(
            Method::Alp,
            8,
            &[
                8, 0x02, 1, 0, 0, 0, 0, 14, 0, 0, 0, 1, 19, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
        ),
        // StringPacked: row_count > decompressed, invalid sub_mode, FSST trailing escape 0xFF,
        // FSST sym_len = 0, Dict code >= dict_count
        seal_custom(Method::StringPacked, 2, &[0, 0x02, 10, 0, 0, 0]),
        seal_custom(Method::StringPacked, 10, &[9, 0x02, 1, 0, 0, 0]),
        // FSST with sym_count=1, sym_len=0 (invalid!)
        seal_custom(Method::StringPacked, 5, &[2, 0x02, 1, 0, 0, 0, 1, 0]),
        // FSST with trailing escape byte 0xFF
        seal_custom(
            Method::StringPacked,
            2,
            &[
                2, 0x02, 1, 0, 0, 0, // sub=Fsst, outer=None, rows=1
                0, // sym_count=0
                0, 4, 0, 0, 0, 1, 0, 0, 0, // u_lens = [1]
                0, 4, 0, 0, 0, 1, 0, 0, 0, // c_lens = [1]
                1, 0, 0, 0, 0xff, // fsst_data = [0xFF] (truncated escape!)
            ],
        ),
        // Dict with out-of-range code (code=5, dict_count=1)
        seal_custom(
            Method::StringPacked,
            2,
            &[
                1, 0x02, 1, 0, 0, 0, // sub=Dict, outer=None, rows=1
                1, 0, 0, // code_width=1, key_enc=SplitRaw, code_enc=Raw
                1, 0, 0, 0, // dict_count=1
                1, 0, 0, 0, // dict_key_bytes_len=1
                14, 0, 0, 0, // dict_payload_len=14
                0, 4, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, b'a', // dict keys = ["a"]
                5,    // code=5 (>= dict_count 1!)
            ],
        ),
    ];

    for (idx, bad) in bad_blocks.iter().enumerate() {
        let mut out = vec![0xaa, 0xbb];
        let err = read_block(bad, &mut out).unwrap_err();
        assert!(
            matches!(
                err.error_code(),
                ErrorCode::CannotDecompress | ErrorCode::FormatError
            ),
            "bad block {idx} returned unexpected code {:?}",
            err.error_code()
        );
        assert_eq!(out, [0xaa, 0xbb], "bad block {idx} mutated out on error");
    }

    // Mutation fuzzing of valid blocks across all 4 self-contained dense codecs
    let mut seeds: Vec<Vec<u8>> = Vec::new();
    let mut b = Vec::new();
    write_rle_block(
        4,
        Method::None,
        0,
        None,
        &to_bytes_u32(&[1, 1, 2, 2, 3]),
        &mut b,
    )
    .unwrap();
    seeds.push(b);

    let mut b = Vec::new();
    write_bitpack_block(
        4,
        false,
        BitPackMode::Delta,
        Method::None,
        0,
        None,
        &to_bytes_u32(&(0..1100).collect::<Vec<_>>()),
        &mut b,
    )
    .unwrap();
    seeds.push(b);

    let mut b = Vec::new();
    write_alp_block(
        8,
        Method::None,
        0,
        None,
        &to_bytes_f64(&[1.25, 2.5, f64::NAN, -0.0, 3.75]),
        &mut b,
    )
    .unwrap();
    seeds.push(b);

    let mut b = Vec::new();
    write_string_block(
        &[b"alpha", b"beta", b"alpha", b"gamma"],
        StringPackMode::ForceDict,
        Method::None,
        0,
        None,
        &mut b,
    )
    .unwrap();
    seeds.push(b);

    let mut b = Vec::new();
    write_string_block(
        &[
            b"https://example.com/a",
            b"https://example.com/b",
            b"https://example.com/c",
        ],
        StringPackMode::ForceFsst,
        Method::None,
        0,
        None,
        &mut b,
    )
    .unwrap();
    seeds.push(b);

    for seed in &seeds {
        for _ in 0..80 {
            let mut mutated = seed.clone();
            let op = rng.next_usize(3);
            match op {
                0 => {
                    // Flip 1..=3 random payload bytes and reseal CRC
                    if mutated.len() > HEADER_SIZE {
                        for _ in 0..=rng.next_usize(3) {
                            let pos = HEADER_SIZE + rng.next_usize(mutated.len() - HEADER_SIZE);
                            mutated[pos] ^= (rng.next_u64() as u8).max(1);
                        }
                        reseal(&mut mutated);
                    }
                }
                1 => {
                    // Truncate payload and update compressed len + CRC
                    if mutated.len() > HEADER_SIZE {
                        let new_len = HEADER_SIZE + rng.next_usize(mutated.len() - HEADER_SIZE);
                        mutated.truncate(new_len);
                        let comp = (new_len - HEADER_SIZE) as u32;
                        mutated[5..9].copy_from_slice(&comp.to_le_bytes());
                        reseal(&mut mutated);
                    }
                }
                _ => {
                    // Append trailing garbage and update compressed len + CRC
                    mutated.push(rng.next_u64() as u8);
                    let comp = (mutated.len() - HEADER_SIZE) as u32;
                    mutated[5..9].copy_from_slice(&comp.to_le_bytes());
                    reseal(&mut mutated);
                }
            }
            let mut out = vec![0x55];
            if let Err(err) = read_block(&mutated, &mut out) {
                assert!(matches!(
                    err.error_code(),
                    ErrorCode::CannotDecompress
                        | ErrorCode::FormatError
                        | ErrorCode::ChecksumDoesntMatch
                ));
                assert_eq!(out, [0x55]);
            }
        }
    }

    // Random garbage payloads with valid CRC and bounded decompressed size for every new method
    for method in [
        Method::StringPacked,
        Method::Rle,
        Method::BitPacked,
        Method::Alp,
    ] {
        for _ in 0..100 {
            let plen = rng.next_usize(64);
            let mut payload = vec![0u8; plen];
            for b in &mut payload {
                *b = rng.next_u64() as u8;
            }
            let decomp = (rng.next_u64() % 4096) as u32;
            let blk = seal_custom(method, decomp, &payload);
            let mut out = Vec::new();
            let _ = read_block(&blk, &mut out);
        }
    }
}

#[test]
fn chain_rejects_oversized_inner_block_before_allocating() {
    // Craft a tiny valid RLE constant block claiming 1 GiB of decompressed output.
    let huge_rows: u32 = 1_000_000_000;
    let mut rle_payload = vec![
        1,    // elem_width = 1
        0x00, // flags = Constant
        Method::None as u8,
    ];
    rle_payload.extend_from_slice(&huge_rows.to_le_bytes());
    rle_payload.push(0x00); // constant value
    let inner_rle = seal_custom(Method::Rle, huge_rows, &rle_payload);

    // Wrap the 1 GiB inner block inside a Method::Chain claiming 8 final bytes.
    let mut chain_payload = vec![1, TransformKind::Delta as u8, 1];
    chain_payload.extend_from_slice(&inner_rle);
    let chain_block = seal_custom(Method::Chain, 8, &chain_payload);

    let mut out = vec![0xaa, 0xbb];
    let err = read_block(&chain_block, &mut out).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
    assert_eq!(out, [0xaa, 0xbb]);

    // Trailing garbage after a valid inner block is rejected with CannotDecompress.
    let small_inner = seal_custom(Method::None, 8, &[0u8; 8]);
    let mut trailing_payload = vec![1, TransformKind::Delta as u8, 1];
    trailing_payload.extend_from_slice(&small_inner);
    trailing_payload.push(0xff);
    let trailing_block = seal_custom(Method::Chain, 8, &trailing_payload);
    let err = read_block(&trailing_block, &mut out).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
    assert_eq!(out, [0xaa, 0xbb]);

    // Truncated inner block still reports FormatError.
    let mut trunc_payload = vec![1, TransformKind::Delta as u8, 1];
    trunc_payload.extend_from_slice(&small_inner[..small_inner.len() - 1]);
    let trunc_block = seal_custom(Method::Chain, 8, &trunc_payload);
    let err = read_block(&trunc_block, &mut out).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
    assert_eq!(out, [0xaa, 0xbb]);
}
