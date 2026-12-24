/*!
 * Dense string block codec (`Method::StringPacked = 0x93`) supporting whole-string-aligned
 * `Split` (`[lengths][bytes]`), block-local `Dict` (`u8`/`u16` codes with raw/outer/FSST
 * dictionary keys), and `Fsst` (Fast Static Symbol Table with separate uncompressed and
 * compressed length arrays for O(1) selective row decoding and length pre-filtering).
 *
 * All decoding is 100% safe Rust with strict bounds validation: corrupted or fuzzed inputs
 * always return `ErrorCode::CannotDecompress` or `ErrorCode::FormatError`, never panic.
 */

use std::collections::{HashMap, HashSet};

use coordinator_types::{Error, Result};

use crate::{
    BlockHeader, Method,
    bitpack::{BitPackMode, decode_bitpack_payload, encode_bitpack_payload},
    cannot_decompress, checked_payload,
    framing::{
        parse_outer_codec, read_slice, read_substream, read_u8, read_u32_le, read_u64_le,
        read_var_uint, validate_outer_codec, var_uint_len, write_frame, write_substream,
        write_var_uint,
    },
    rle::{decode_rle_payload, encode_rle_payload},
    zstd_dict::CompiledZstdDict,
};

const SUB_MODE_SPLIT: u8 = 0;
const SUB_MODE_DICT: u8 = 1;
const SUB_MODE_FSST: u8 = 2;

const ARR_RAW: u8 = 0;
const ARR_RLE: u8 = 1;
const ARR_BITPACKED: u8 = 2;
const ARR_OUTER: u8 = 3;

const KEY_SPLIT_RAW: u8 = 0;
const KEY_SPLIT_OUTER: u8 = 1;
const KEY_FSST: u8 = 2;

const MAX_AUTO_DICT_CARDINALITY: usize = 4096;
const MAX_DICT_CARDINALITY: usize = 65_536;
const MAX_DICT_KEY_BYTES: usize = 64 * 1024 * 1024;
const MIN_FSST_AUTO_BYTES: usize = 256;

/** Encoding mode selector for [`write_string_block`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StringPackMode {
    /** Automatically choose the smallest of `Dict`, `Fsst`, and `Split`. */
    Auto,
    /** Force `Split` (`[lengths][bytes]`) layout. */
    ForceSplit,
    /** Force `Dict` layout (falls back to `Split` if cardinality exceeds 65,536). */
    ForceDict,
    /** Force `Dict` with FSST-compressed dictionary keys (falls back to `Fsst` if > 65,536). */
    ForceDictFsst,
    /** Force `Fsst` layout. */
    ForceFsst,
}

/** Sub-mode recorded in a `Method::StringPacked` block header. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StringSubMode {
    /** Split `[lengths][bytes]` layout. */
    Split,
    /** Block-local dictionary + codes layout. */
    Dict,
    /** FSST symbol table + uncompressed/compressed lengths + FSST payload. */
    Fsst,
}

/** Parsed header metadata of a `Method::StringPacked` block. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StringBlockInfo {
    /** Sub-mode stored in this block. */
    pub sub_mode: StringSubMode,
    /** Outer entropy codec applied to payload data streams. */
    pub outer_codec: Method,
    /** Number of logical strings in this block. */
    pub row_count: u32,
}

/** Dictionary code array decoded directly from a `StringPacked::Dict` block. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictCodes {
    /** 1-byte dictionary codes (`dict_count <= 256`). */
    U8(Vec<u8>),
    /** 2-byte dictionary codes (`dict_count <= 65_536`). */
    U16(Vec<u16>),
}

/**
 * Decoded block-local string dictionary returned by [`decode_string_block_dict`] for
 * zero-expansion dictionary column construction.
 *
 * Entry `k` occupies `&bytes[offsets[k] as usize .. offsets[k + 1] as usize]`, so
 * `offsets.len() == dict_count + 1`.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedStringDict {
    /** Prefix byte offsets into `bytes` (`len == dict_count + 1`, starting at 0). */
    pub offsets: Vec<u32>,
    /** Contiguous UTF-8 / binary key bytes for all dictionary entries. */
    pub bytes: Vec<u8>,
    /** Per-row dictionary code array (`len == row_count`). */
    pub codes: DictCodes,
}

// ---------------------------------------------------------------------------
// Canonical RowBinary parsing
// ---------------------------------------------------------------------------

/**
 * Parse a canonical `RowBinary` string stream (`[VarUInt len][bytes]...`) into slices.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` if any length prefix is truncated, overflows, or extends past `data`.
 */
pub fn parse_rowbinary_strings(data: &[u8]) -> Result<Vec<&[u8]>> {
    let mut strings = Vec::new();
    let mut at = 0usize;
    while at < data.len() {
        let len_u64 = read_var_uint(data, &mut at)?;
        let len = usize::try_from(len_u64)
            .map_err(|_| cannot_decompress("RowBinary string length exceeds platform usize"))?;
        let slice = read_slice(data, &mut at, len)?;
        strings.push(slice);
    }
    Ok(strings)
}

fn canonical_rowbinary_len(strings: &[&[u8]]) -> Result<usize> {
    let mut total = 0usize;
    for s in strings {
        let entry = var_uint_len(s.len() as u64)
            .checked_add(s.len())
            .ok_or_else(|| Error::internal("canonical string stream length overflow"))?;
        total = total
            .checked_add(entry)
            .ok_or_else(|| Error::internal("canonical string stream length overflow"))?;
    }
    Ok(total)
}

// ---------------------------------------------------------------------------
// Internal u32 / u16 / u8 array sub-codecs (Raw, Rle, BitPacked, Outer)
// ---------------------------------------------------------------------------

fn encode_u32_array(
    values: &[u32],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<(u8, Vec<u8>)> {
    if values.is_empty() {
        return Ok((ARR_RAW, Vec::new()));
    }
    let mut raw = Vec::with_capacity(values.len() * 4);
    for &v in values {
        raw.extend_from_slice(&v.to_le_bytes());
    }
    let mut best_enc = ARR_RAW;
    let mut best = raw.clone();

    let mut rle_buf = Vec::new();
    if encode_rle_payload(4, Method::None, 0, None, &raw, &mut rle_buf).is_ok()
        && rle_buf.len() < best.len()
    {
        best_enc = ARR_RLE;
        best = rle_buf;
    }

    let mut bp_buf = Vec::new();
    if encode_bitpack_payload(
        4,
        false,
        BitPackMode::FoR,
        Method::None,
        0,
        None,
        &raw,
        &mut bp_buf,
    )
    .is_ok()
        && bp_buf.len() < best.len()
    {
        best_enc = ARR_BITPACKED;
        best = bp_buf;
    }

    if outer != Method::None {
        let mut outer_buf = Vec::new();
        if write_substream(outer, level, dict, &raw, &mut outer_buf).is_ok()
            && outer_buf.len() < best.len()
        {
            best_enc = ARR_OUTER;
            best = outer_buf;
        }
    }

    Ok((best_enc, best))
}

fn decode_u32_array(
    encoding: u8,
    payload: &[u8],
    count: usize,
    outer: Method,
    dict: Option<&CompiledZstdDict>,
) -> Result<Vec<u32>> {
    let raw_bytes_len = count
        .checked_mul(4)
        .ok_or_else(|| cannot_decompress("u32 array byte length overflow"))?;
    let mut raw = Vec::new();
    match encoding {
        ARR_RAW => {
            if payload.len() != raw_bytes_len {
                return Err(cannot_decompress("raw u32 array length mismatch"));
            }
            let mut out = Vec::with_capacity(count);
            for &chunk in payload.as_chunks::<4>().0 {
                out.push(u32::from_le_bytes(chunk));
            }
            return Ok(out);
        }
        ARR_RLE => decode_rle_payload(payload, raw_bytes_len, dict, &mut raw)?,
        ARR_BITPACKED => decode_bitpack_payload(payload, raw_bytes_len, dict, &mut raw)?,
        ARR_OUTER => {
            let mut at = 0usize;
            let decoded = read_substream(payload, &mut at, outer, raw_bytes_len, dict)?;
            if at != payload.len() || decoded.len() != raw_bytes_len {
                return Err(cannot_decompress(
                    "outer-compressed u32 array length mismatch",
                ));
            }
            let mut out = Vec::with_capacity(count);
            for &chunk in decoded.as_chunks::<4>().0 {
                out.push(u32::from_le_bytes(chunk));
            }
            return Ok(out);
        }
        other => {
            return Err(cannot_decompress(format!(
                "unknown string length encoding {other}"
            )));
        }
    }
    let mut out = Vec::with_capacity(count);
    for &chunk in raw.as_chunks::<4>().0 {
        out.push(u32::from_le_bytes(chunk));
    }
    Ok(out)
}

fn encode_codes_array(
    code_width: u8,
    raw_codes: &[u8],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<(u8, Vec<u8>)> {
    if raw_codes.is_empty() {
        return Ok((ARR_RAW, Vec::new()));
    }
    let width = code_width as usize;
    let mut best_enc = ARR_RAW;
    let mut best = raw_codes.to_vec();

    let mut rle_buf = Vec::new();
    if encode_rle_payload(width, Method::None, 0, None, raw_codes, &mut rle_buf).is_ok()
        && rle_buf.len() < best.len()
    {
        best_enc = ARR_RLE;
        best = rle_buf;
    }

    let mut bp_buf = Vec::new();
    if encode_bitpack_payload(
        width,
        false,
        BitPackMode::FoR,
        Method::None,
        0,
        None,
        raw_codes,
        &mut bp_buf,
    )
    .is_ok()
        && bp_buf.len() < best.len()
    {
        best_enc = ARR_BITPACKED;
        best = bp_buf;
    }

    if outer != Method::None {
        let mut outer_buf = Vec::new();
        if write_substream(outer, level, dict, raw_codes, &mut outer_buf).is_ok()
            && outer_buf.len() < best.len()
        {
            best_enc = ARR_OUTER;
            best = outer_buf;
        }
    }

    Ok((best_enc, best))
}

fn decode_codes_array(
    code_width: u8,
    encoding: u8,
    payload: &[u8],
    row_count: usize,
    outer: Method,
    dict: Option<&CompiledZstdDict>,
) -> Result<DictCodes> {
    let width = code_width as usize;
    let raw_bytes_len = row_count
        .checked_mul(width)
        .ok_or_else(|| cannot_decompress("dict codes byte length overflow"))?;
    let raw = match encoding {
        ARR_RAW => {
            if payload.len() != raw_bytes_len {
                return Err(cannot_decompress("raw dict codes length mismatch"));
            }
            payload.to_vec()
        }
        ARR_RLE => {
            let mut out = Vec::new();
            decode_rle_payload(payload, raw_bytes_len, dict, &mut out)?;
            out
        }
        ARR_BITPACKED => {
            let mut out = Vec::new();
            decode_bitpack_payload(payload, raw_bytes_len, dict, &mut out)?;
            out
        }
        ARR_OUTER => {
            let mut at = 0usize;
            let decoded = read_substream(payload, &mut at, outer, raw_bytes_len, dict)?;
            if at != payload.len() || decoded.len() != raw_bytes_len {
                return Err(cannot_decompress(
                    "outer-compressed dict codes length mismatch",
                ));
            }
            decoded.into_owned()
        }
        other => {
            return Err(cannot_decompress(format!(
                "unknown dict code encoding {other}"
            )));
        }
    };
    if code_width == 1 {
        Ok(DictCodes::U8(raw))
    } else {
        let mut out = Vec::with_capacity(row_count);
        for &chunk in raw.as_chunks::<2>().0 {
            out.push(u16::from_le_bytes(chunk));
        }
        Ok(DictCodes::U16(out))
    }
}

// ---------------------------------------------------------------------------
// Safe bounded FSST encoder & panic-free decoder
// ---------------------------------------------------------------------------

struct FsstTable {
    sym_count: u8,
    sym_lens: [u8; 255],
    sym_bytes: [[u8; 8]; 255],
}

impl FsstTable {
    fn read(payload: &[u8], at: &mut usize) -> Result<Self> {
        let sym_count = read_u8(payload, at)?;
        let n = sym_count as usize;
        let lens_slice = read_slice(payload, at, n)?;
        let mut sym_lens = [0u8; 255];
        for (i, &len) in lens_slice.iter().enumerate() {
            if !(1..=8).contains(&len) {
                return Err(cannot_decompress(format!(
                    "invalid FSST symbol length {len} (expected 1..=8)"
                )));
            }
            sym_lens[i] = len;
        }
        let mut sym_bytes = [[0u8; 8]; 255];
        for bytes in &mut sym_bytes[..n] {
            *bytes = read_u64_le(payload, at)?.to_le_bytes();
        }
        Ok(Self {
            sym_count,
            sym_lens,
            sym_bytes,
        })
    }

    /**
     * Decompress one FSST-encoded string into `out`, strictly verifying bounds and exact
     * decoded length. 100% safe Rust — never panics on truncated escapes or corrupt codes.
     */
    fn decompress_one(
        &self,
        compressed: &[u8],
        expected_len: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        if expected_len == 0 {
            return if compressed.is_empty() {
                Ok(())
            } else {
                Err(cannot_decompress("non-empty FSST data for empty string"))
            };
        }
        let start = out.len();
        let end = start
            .checked_add(expected_len)
            .and_then(|v| v.checked_add(8))
            .ok_or_else(|| cannot_decompress("FSST output buffer length overflow"))?;
        out.resize(end, 0);
        let dst = &mut out[start..end];
        let mut i = 0usize;
        let mut written = 0usize;
        while i < compressed.len() {
            let code = compressed[i];
            i += 1;
            if code == fsst::ESCAPE_CODE {
                let Some(&lit) = compressed.get(i) else {
                    out.truncate(start);
                    return Err(cannot_decompress("truncated FSST escape sequence"));
                };
                i += 1;
                if written >= expected_len {
                    out.truncate(start);
                    return Err(cannot_decompress(
                        "FSST decoded length exceeds uncompressed length",
                    ));
                }
                dst[written] = lit;
                written += 1;
            } else {
                if code >= self.sym_count {
                    out.truncate(start);
                    return Err(cannot_decompress(format!(
                        "FSST symbol code {code} >= symbol count {}",
                        self.sym_count
                    )));
                }
                let idx = code as usize;
                let len = self.sym_lens[idx] as usize;
                if written + len > expected_len {
                    out.truncate(start);
                    return Err(cannot_decompress(
                        "FSST decoded length exceeds uncompressed length",
                    ));
                }
                // `written + len <= expected_len` and `dst.len() == expected_len + 8`, so a
                // fixed 8-byte store is strictly in bounds and emits a single 64-bit write.
                dst[written..written + 8].copy_from_slice(&self.sym_bytes[idx]);
                written += len;
            }
        }
        if written != expected_len {
            out.truncate(start);
            return Err(cannot_decompress(format!(
                "FSST decoded {written} bytes, expected {expected_len}"
            )));
        }
        out.truncate(start + expected_len);
        Ok(())
    }
}

fn encode_fsst_body(
    strings: &[&[u8]],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let train_input: Vec<&[u8]> = strings.to_vec();
    let compressor = fsst::Compressor::train(&train_input);
    let symbols = compressor.symbol_table();
    let sym_lens = compressor.symbol_lengths();
    let sym_count = symbols.len();
    debug_assert!(sym_count <= 255);
    debug_assert_eq!(sym_count, sym_lens.len());

    let mut u_lens = Vec::with_capacity(strings.len());
    let mut c_lens = Vec::with_capacity(strings.len());
    let mut fsst_bytes = Vec::new();

    for &s in strings {
        let u_len = u32::try_from(s.len())
            .map_err(|_| Error::internal("string length exceeds u32::MAX"))?;
        u_lens.push(u_len);
        if s.is_empty() {
            c_lens.push(0u32);
        } else {
            let compressed = compressor.compress(s);
            let c_len = u32::try_from(compressed.len())
                .map_err(|_| Error::internal("FSST compressed string exceeds u32::MAX"))?;
            c_lens.push(c_len);
            fsst_bytes.extend_from_slice(&compressed);
        }
    }

    let (u_enc, u_payload) = encode_u32_array(&u_lens, outer, level, dict)?;
    let (c_enc, c_payload) = encode_u32_array(&c_lens, outer, level, dict)?;
    let u_payload_len = u32::try_from(u_payload.len())
        .map_err(|_| Error::internal("FSST uncompressed lengths payload exceeds u32::MAX"))?;
    let c_payload_len = u32::try_from(c_payload.len())
        .map_err(|_| Error::internal("FSST compressed lengths payload exceeds u32::MAX"))?;

    out.push(sym_count as u8);
    out.extend_from_slice(sym_lens);
    for sym in symbols {
        out.extend_from_slice(&sym.to_u64().to_le_bytes());
    }
    out.push(u_enc);
    out.extend_from_slice(&u_payload_len.to_le_bytes());
    out.extend_from_slice(&u_payload);
    out.push(c_enc);
    out.extend_from_slice(&c_payload_len.to_le_bytes());
    out.extend_from_slice(&c_payload);
    write_substream(outer, level, dict, &fsst_bytes, out)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Sub-mode payload builders
// ---------------------------------------------------------------------------

fn build_split_payload(
    strings: &[&[u8]],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<Vec<u8>> {
    let row_count = u32::try_from(strings.len())
        .map_err(|_| Error::internal("string block row count exceeds u32::MAX"))?;
    let mut lengths = Vec::with_capacity(strings.len());
    let mut total_bytes = 0usize;
    for &s in strings {
        let len = u32::try_from(s.len())
            .map_err(|_| Error::internal("string length exceeds u32::MAX"))?;
        lengths.push(len);
        total_bytes = total_bytes
            .checked_add(s.len())
            .ok_or_else(|| Error::internal("string block byte size overflow"))?;
    }
    let mut raw_bytes = Vec::with_capacity(total_bytes);
    for &s in strings {
        raw_bytes.extend_from_slice(s);
    }

    let (len_enc, len_payload) = encode_u32_array(&lengths, outer, level, dict)?;
    let len_payload_len = u32::try_from(len_payload.len())
        .map_err(|_| Error::internal("string lengths payload exceeds u32::MAX"))?;

    let mut payload = Vec::with_capacity(11 + len_payload.len() + raw_bytes.len() + 8);
    payload.push(SUB_MODE_SPLIT);
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    payload.push(len_enc);
    payload.extend_from_slice(&len_payload_len.to_le_bytes());
    payload.extend_from_slice(&len_payload);
    write_substream(outer, level, dict, &raw_bytes, &mut payload)?;
    Ok(payload)
}

fn build_fsst_payload(
    strings: &[&[u8]],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<Vec<u8>> {
    let row_count = u32::try_from(strings.len())
        .map_err(|_| Error::internal("string block row count exceeds u32::MAX"))?;
    let mut payload = Vec::new();
    payload.push(SUB_MODE_FSST);
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    encode_fsst_body(strings, outer, level, dict, &mut payload)?;
    Ok(payload)
}

fn encode_dict_keys_split(
    keys: &[&[u8]],
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<Vec<u8>> {
    let mut lengths = Vec::with_capacity(keys.len());
    let mut total_bytes = 0usize;
    for &k in keys {
        let len = u32::try_from(k.len())
            .map_err(|_| Error::internal("dictionary key length exceeds u32::MAX"))?;
        lengths.push(len);
        total_bytes = total_bytes
            .checked_add(k.len())
            .ok_or_else(|| Error::internal("dictionary key byte size overflow"))?;
    }
    let mut raw_bytes = Vec::with_capacity(total_bytes);
    for &k in keys {
        raw_bytes.extend_from_slice(k);
    }
    let (len_enc, len_payload) = encode_u32_array(&lengths, outer, level, dict)?;
    let len_payload_len = u32::try_from(len_payload.len())
        .map_err(|_| Error::internal("dictionary key lengths payload exceeds u32::MAX"))?;
    let mut buf = Vec::with_capacity(5 + len_payload.len() + raw_bytes.len() + 8);
    buf.push(len_enc);
    buf.extend_from_slice(&len_payload_len.to_le_bytes());
    buf.extend_from_slice(&len_payload);
    write_substream(outer, level, dict, &raw_bytes, &mut buf)?;
    Ok(buf)
}

fn build_dict_payload(
    strings: &[&[u8]],
    max_cardinality: usize,
    force_fsst_keys: bool,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
) -> Result<Option<Vec<u8>>> {
    let row_count = u32::try_from(strings.len())
        .map_err(|_| Error::internal("string block row count exceeds u32::MAX"))?;
    let mut map: HashMap<&[u8], u32> = HashMap::new();
    let mut keys: Vec<&[u8]> = Vec::new();
    let mut codes: Vec<u32> = Vec::with_capacity(strings.len());
    let mut key_bytes_total = 0usize;

    for &s in strings {
        if let Some(&id) = map.get(s) {
            codes.push(id);
        } else {
            if keys.len() >= max_cardinality {
                return Ok(None);
            }
            let next_bytes = key_bytes_total
                .checked_add(s.len())
                .ok_or_else(|| Error::internal("dictionary key byte length overflow"))?;
            if next_bytes > MAX_DICT_KEY_BYTES {
                return Ok(None);
            }
            let id = keys.len() as u32;
            map.insert(s, id);
            keys.push(s);
            codes.push(id);
            key_bytes_total = next_bytes;
        }
    }

    let dict_count = keys.len() as u32;
    let code_width: u8 = if dict_count <= 256 { 1 } else { 2 };

    let (key_enc, dict_payload) = if force_fsst_keys {
        let mut fsst_keys = Vec::new();
        encode_fsst_body(&keys, Method::None, 0, None, &mut fsst_keys)?;
        (KEY_FSST, fsst_keys)
    } else {
        let mut best_key_enc = KEY_SPLIT_RAW;
        let mut best_key_payload = encode_dict_keys_split(&keys, Method::None, 0, None)?;

        if outer != Method::None
            && let Ok(outer_keys) = encode_dict_keys_split(&keys, outer, level, dict)
            && outer_keys.len() < best_key_payload.len()
        {
            best_key_enc = KEY_SPLIT_OUTER;
            best_key_payload = outer_keys;
        }
        if key_bytes_total >= 1024 {
            let mut fsst_keys = Vec::new();
            if encode_fsst_body(&keys, Method::None, 0, None, &mut fsst_keys).is_ok()
                && fsst_keys.len() < best_key_payload.len()
            {
                best_key_enc = KEY_FSST;
                best_key_payload = fsst_keys;
            }
        }
        (best_key_enc, best_key_payload)
    };

    let raw_codes = if code_width == 1 {
        codes.iter().map(|&c| c as u8).collect::<Vec<u8>>()
    } else {
        let mut buf = Vec::with_capacity(codes.len() * 2);
        for &c in &codes {
            buf.extend_from_slice(&(c as u16).to_le_bytes());
        }
        buf
    };
    let (code_enc, codes_payload) = encode_codes_array(code_width, &raw_codes, outer, level, dict)?;

    let dict_key_bytes_u32 = u32::try_from(key_bytes_total)
        .map_err(|_| Error::internal("dict_key_bytes_len exceeds u32::MAX"))?;
    let dict_payload_len_u32 = u32::try_from(dict_payload.len())
        .map_err(|_| Error::internal("dict_payload_len exceeds u32::MAX"))?;

    let mut payload = Vec::with_capacity(21 + dict_payload.len() + codes_payload.len());
    payload.push(SUB_MODE_DICT);
    payload.push(outer as u8);
    payload.extend_from_slice(&row_count.to_le_bytes());
    payload.push(code_width);
    payload.push(key_enc);
    payload.push(code_enc);
    payload.extend_from_slice(&dict_count.to_le_bytes());
    payload.extend_from_slice(&dict_key_bytes_u32.to_le_bytes());
    payload.extend_from_slice(&dict_payload_len_u32.to_le_bytes());
    payload.extend_from_slice(&dict_payload);
    payload.extend_from_slice(&codes_payload);
    Ok(Some(payload))
}

// ---------------------------------------------------------------------------
// Public encoding APIs
// ---------------------------------------------------------------------------

/**
 * Encode a slice of strings into a checksummed `Method::StringPacked` block appended to `out`.
 *
 * `header.decompressed` records the exact canonical `RowBinary` byte length
 * (`sum(var_uint_len(s.len()) + s.len())`), so `read_block` transparently restores the
 * canonical stream.
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` if `outer` is not a valid outer entropy codec.
 * * `INTERNAL_ERROR` if compression fails or lengths exceed `u32::MAX`.
 */
pub fn write_string_block(
    strings: &[&[u8]],
    mode: StringPackMode,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    validate_outer_codec(outer)?;
    let decompressed = canonical_rowbinary_len(strings)?;
    let payload = if strings.is_empty() {
        build_split_payload(strings, Method::None, 0, None)?
    } else {
        match mode {
            StringPackMode::ForceSplit => build_split_payload(strings, outer, level, dict)?,
            StringPackMode::ForceFsst => build_fsst_payload(strings, outer, level, dict)?,
            StringPackMode::ForceDict => {
                if let Some(p) =
                    build_dict_payload(strings, MAX_DICT_CARDINALITY, false, outer, level, dict)?
                {
                    p
                } else {
                    build_split_payload(strings, outer, level, dict)?
                }
            }
            StringPackMode::ForceDictFsst => {
                if let Some(p) =
                    build_dict_payload(strings, MAX_DICT_CARDINALITY, true, outer, level, dict)?
                {
                    p
                } else {
                    build_fsst_payload(strings, outer, level, dict)?
                }
            }
            StringPackMode::Auto => {
                let total_bytes: usize = strings.iter().map(|s| s.len()).sum();
                let mut best = build_split_payload(strings, outer, level, dict)?;

                let auto_dict_limit = MAX_AUTO_DICT_CARDINALITY.min((strings.len() / 2).max(16));
                if let Some(dict_payload) =
                    build_dict_payload(strings, auto_dict_limit, false, outer, level, dict)?
                    && dict_payload.len() < best.len()
                {
                    best = dict_payload;
                }

                if total_bytes >= MIN_FSST_AUTO_BYTES {
                    let fsst_payload = build_fsst_payload(strings, outer, level, dict)?;
                    if fsst_payload.len() < best.len() {
                        best = fsst_payload;
                    }
                }
                best
            }
        }
    };
    write_frame(Method::StringPacked, decompressed, &payload, out)
}

/**
 * Parse a canonical `RowBinary` string stream and write a `Method::StringPacked` block.
 *
 * # Errors
 *
 * `CANNOT_DECOMPRESS` if `data` is not a valid `RowBinary` string stream, or encoding errors.
 */
pub fn write_string_block_from_rowbinary(
    data: &[u8],
    mode: StringPackMode,
    outer: Method,
    level: i32,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let strings = parse_rowbinary_strings(data)?;
    write_string_block(&strings, mode, outer, level, dict, out)
}

/**
 * Replace `block` with an automatically packed `Method::StringPacked` block only if it is
 * strictly smaller than `block`.
 *
 * Tries both raw-outer (`Method::None`, enabling zero-copy selective decode) and LZ4-outer
 * `StringPacked` candidates, keeping whichever is smallest and strictly beats `block.len()`.
 *
 * # Returns
 *
 * `true` if `block` was replaced, `false` otherwise.
 */
pub fn try_pack_strings(data: &[u8], block: &mut Vec<u8>) -> bool {
    if data.is_empty() {
        return false;
    }
    let Ok(strings) = parse_rowbinary_strings(data) else {
        return false;
    };
    let mut best: Option<Vec<u8>> = None;
    for outer in [Method::None, Method::Lz4] {
        let mut candidate = Vec::new();
        if write_string_block(
            &strings,
            StringPackMode::Auto,
            outer,
            0,
            None,
            &mut candidate,
        )
        .is_ok()
            && best.as_ref().is_none_or(|b| candidate.len() < b.len())
        {
            best = Some(candidate);
        }
    }
    if let Some(candidate) = best
        && candidate.len() < block.len()
    {
        *block = candidate;
        return true;
    }
    false
}

// ---------------------------------------------------------------------------
// Decoding helpers & validation
// ---------------------------------------------------------------------------

fn parse_common_header(payload: &[u8], decompressed: usize) -> Result<StringBlockInfo> {
    if payload.len() < 6 {
        return Err(cannot_decompress(
            "StringPacked payload is shorter than its 6-byte header",
        ));
    }
    let sub_mode = match payload[0] {
        SUB_MODE_SPLIT => StringSubMode::Split,
        SUB_MODE_DICT => StringSubMode::Dict,
        SUB_MODE_FSST => StringSubMode::Fsst,
        other => {
            return Err(cannot_decompress(format!(
                "unknown StringPacked sub_mode {other}"
            )));
        }
    };
    let outer_codec = parse_outer_codec(payload[1])?;
    let row_count = u32::from_le_bytes([payload[2], payload[3], payload[4], payload[5]]);
    // Every RowBinary string consumes at least 1 byte (its VarUInt length prefix).
    if (row_count as usize) > decompressed {
        return Err(cannot_decompress(format!(
            "StringPacked row_count {row_count} exceeds decompressed size {decompressed}"
        )));
    }
    Ok(StringBlockInfo {
        sub_mode,
        outer_codec,
        row_count,
    })
}

fn check_canonical_sum(lengths: &[u32], expected_decompressed: usize) -> Result<usize> {
    let mut raw_sum = 0usize;
    let mut canonical_sum = 0usize;
    for &len in lengths {
        let len_usize = len as usize;
        raw_sum = raw_sum
            .checked_add(len_usize)
            .ok_or_else(|| cannot_decompress("string lengths byte sum overflow"))?;
        let entry = var_uint_len(u64::from(len))
            .checked_add(len_usize)
            .ok_or_else(|| cannot_decompress("canonical string stream length overflow"))?;
        canonical_sum = canonical_sum
            .checked_add(entry)
            .ok_or_else(|| cannot_decompress("canonical string stream length overflow"))?;
    }
    if canonical_sum != expected_decompressed {
        return Err(cannot_decompress(format!(
            "StringPacked canonical length {canonical_sum} != recorded {expected_decompressed}"
        )));
    }
    Ok(raw_sum)
}

fn decode_split_keys(
    payload: &[u8],
    dict_count: usize,
    expected_bytes: usize,
    outer: Method,
    dict: Option<&CompiledZstdDict>,
) -> Result<(Vec<u32>, Vec<u8>)> {
    let mut at = 0usize;
    let len_enc = read_u8(payload, &mut at)?;
    let len_payload_len = read_u32_le(payload, &mut at)? as usize;
    let len_payload = read_slice(payload, &mut at, len_payload_len)?;
    let lengths = decode_u32_array(len_enc, len_payload, dict_count, outer, dict)?;

    let mut offsets = Vec::with_capacity(dict_count + 1);
    offsets.push(0u32);
    let mut sum = 0usize;
    for &l in &lengths {
        sum = sum
            .checked_add(l as usize)
            .ok_or_else(|| cannot_decompress("dictionary key length sum overflow"))?;
        offsets.push(
            u32::try_from(sum)
                .map_err(|_| cannot_decompress("dictionary key offset exceeds u32"))?,
        );
    }
    if sum != expected_bytes {
        return Err(cannot_decompress(format!(
            "dictionary key lengths sum {sum} != expected {expected_bytes}"
        )));
    }
    let bytes = read_substream(payload, &mut at, outer, expected_bytes, dict)?;
    if at != payload.len() || bytes.len() != expected_bytes {
        return Err(cannot_decompress(
            "dictionary keys sub-stream length mismatch or trailing bytes",
        ));
    }
    Ok((offsets, bytes.into_owned()))
}

fn decode_fsst_keys(
    payload: &[u8],
    dict_count: usize,
    expected_bytes: usize,
    dict: Option<&CompiledZstdDict>,
) -> Result<(Vec<u32>, Vec<u8>)> {
    let mut at = 0usize;
    let table = FsstTable::read(payload, &mut at)?;
    let u_enc = read_u8(payload, &mut at)?;
    let u_len = read_u32_le(payload, &mut at)? as usize;
    let u_payload = read_slice(payload, &mut at, u_len)?;
    let u_lens = decode_u32_array(u_enc, u_payload, dict_count, Method::None, dict)?;

    let c_enc = read_u8(payload, &mut at)?;
    let c_len = read_u32_le(payload, &mut at)? as usize;
    let c_payload = read_slice(payload, &mut at, c_len)?;
    let c_lens = decode_u32_array(c_enc, c_payload, dict_count, Method::None, dict)?;

    let mut u_sum = 0usize;
    let mut c_sum = 0usize;
    let mut offsets = Vec::with_capacity(dict_count + 1);
    offsets.push(0u32);
    for (&u, &c) in u_lens.iter().zip(&c_lens) {
        if u == 0 && c != 0 {
            return Err(cannot_decompress(
                "empty FSST dict key has non-zero compressed length",
            ));
        }
        u_sum = u_sum
            .checked_add(u as usize)
            .ok_or_else(|| cannot_decompress("FSST dict key uncompressed sum overflow"))?;
        c_sum = c_sum
            .checked_add(c as usize)
            .ok_or_else(|| cannot_decompress("FSST dict key compressed sum overflow"))?;
        offsets.push(
            u32::try_from(u_sum)
                .map_err(|_| cannot_decompress("FSST dict key offset exceeds u32"))?,
        );
    }
    if u_sum != expected_bytes {
        return Err(cannot_decompress(format!(
            "FSST dict key bytes sum {u_sum} != expected {expected_bytes}"
        )));
    }
    // Each byte can expand to at most 2 bytes in FSST (escape + literal).
    let max_fsst_bytes = expected_bytes
        .checked_mul(2)
        .ok_or_else(|| cannot_decompress("FSST dict key compressed bound overflow"))?;
    let fsst_data = read_substream(payload, &mut at, Method::None, max_fsst_bytes, dict)?;
    if at != payload.len() || fsst_data.len() != c_sum {
        return Err(cannot_decompress(
            "FSST dict key compressed payload length mismatch",
        ));
    }

    let mut bytes = Vec::with_capacity(expected_bytes);
    let mut off = 0usize;
    for (&u, &c) in u_lens.iter().zip(&c_lens) {
        let end = off + c as usize;
        table.decompress_one(&fsst_data[off..end], u as usize, &mut bytes)?;
        off = end;
    }
    Ok((offsets, bytes))
}

fn decode_dict_structure(
    payload: &[u8],
    info: StringBlockInfo,
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
) -> Result<DecodedStringDict> {
    let mut at = 6usize;
    let code_width = read_u8(payload, &mut at)?;
    let key_encoding = read_u8(payload, &mut at)?;
    let code_encoding = read_u8(payload, &mut at)?;
    let dict_count = read_u32_le(payload, &mut at)? as usize;
    let dict_key_bytes_len = read_u32_le(payload, &mut at)? as usize;
    let dict_payload_len = read_u32_le(payload, &mut at)? as usize;
    let row_count = info.row_count as usize;

    if !matches!(code_width, 1 | 2) {
        return Err(cannot_decompress(format!(
            "invalid Dict code_width {code_width}"
        )));
    }
    if row_count == 0 {
        if dict_count != 0 || dict_key_bytes_len != 0 {
            return Err(cannot_decompress(
                "non-empty dictionary in empty Dict block",
            ));
        }
    } else if dict_count == 0
        || (code_width == 1 && dict_count > 256)
        || (code_width == 2 && dict_count > MAX_DICT_CARDINALITY)
    {
        return Err(cannot_decompress(format!(
            "invalid Dict count {dict_count} for code_width {code_width}"
        )));
    }
    if dict_key_bytes_len > MAX_DICT_KEY_BYTES {
        return Err(cannot_decompress(format!(
            "dictionary key bytes {dict_key_bytes_len} exceeds 64 MiB limit"
        )));
    }

    let dict_payload = read_slice(payload, &mut at, dict_payload_len)?;
    let (offsets, bytes) = match key_encoding {
        KEY_SPLIT_RAW => decode_split_keys(
            dict_payload,
            dict_count,
            dict_key_bytes_len,
            Method::None,
            dict,
        )?,
        KEY_SPLIT_OUTER => decode_split_keys(
            dict_payload,
            dict_count,
            dict_key_bytes_len,
            info.outer_codec,
            dict,
        )?,
        KEY_FSST => decode_fsst_keys(dict_payload, dict_count, dict_key_bytes_len, dict)?,
        other => {
            return Err(cannot_decompress(format!(
                "unknown Dict key_encoding {other}"
            )));
        }
    };

    let codes_payload = &payload[at..];
    let codes = decode_codes_array(
        code_width,
        code_encoding,
        codes_payload,
        row_count,
        info.outer_codec,
        dict,
    )?;

    // Validate every code is within 0..dict_count AND canonical RowBinary length matches.
    let mut canonical_sum = 0usize;
    match &codes {
        DictCodes::U8(cs) => {
            for &c in cs {
                let idx = c as usize;
                if idx >= dict_count {
                    return Err(cannot_decompress(format!(
                        "Dict u8 code {idx} >= dict_count {dict_count}"
                    )));
                }
                let klen = (offsets[idx + 1] - offsets[idx]) as usize;
                canonical_sum = canonical_sum
                    .checked_add(var_uint_len(klen as u64) + klen)
                    .ok_or_else(|| cannot_decompress("Dict canonical length overflow"))?;
            }
        }
        DictCodes::U16(cs) => {
            for &c in cs {
                let idx = c as usize;
                if idx >= dict_count {
                    return Err(cannot_decompress(format!(
                        "Dict u16 code {idx} >= dict_count {dict_count}"
                    )));
                }
                let klen = (offsets[idx + 1] - offsets[idx]) as usize;
                canonical_sum = canonical_sum
                    .checked_add(var_uint_len(klen as u64) + klen)
                    .ok_or_else(|| cannot_decompress("Dict canonical length overflow"))?;
            }
        }
    }
    if canonical_sum != decompressed {
        return Err(cannot_decompress(format!(
            "Dict canonical length {canonical_sum} != recorded {decompressed}"
        )));
    }

    Ok(DecodedStringDict {
        offsets,
        bytes,
        codes,
    })
}

struct ParsedFsstBlock<'a> {
    table: FsstTable,
    u_lens: Vec<u32>,
    c_lens: Vec<u32>,
    fsst_data: std::borrow::Cow<'a, [u8]>,
}

fn parse_fsst_block<'a>(
    payload: &'a [u8],
    info: StringBlockInfo,
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
) -> Result<ParsedFsstBlock<'a>> {
    let mut at = 6usize;
    let row_count = info.row_count as usize;
    let table = FsstTable::read(payload, &mut at)?;

    let u_enc = read_u8(payload, &mut at)?;
    let u_len = read_u32_le(payload, &mut at)? as usize;
    let u_payload = read_slice(payload, &mut at, u_len)?;
    let u_lens = decode_u32_array(u_enc, u_payload, row_count, info.outer_codec, dict)?;

    let c_enc = read_u8(payload, &mut at)?;
    let c_len = read_u32_le(payload, &mut at)? as usize;
    let c_payload = read_slice(payload, &mut at, c_len)?;
    let c_lens = decode_u32_array(c_enc, c_payload, row_count, info.outer_codec, dict)?;

    let total_u_bytes = check_canonical_sum(&u_lens, decompressed)?;
    let mut total_c_bytes = 0usize;
    for (&u, &c) in u_lens.iter().zip(&c_lens) {
        if u == 0 && c != 0 {
            return Err(cannot_decompress(
                "empty FSST string has non-zero compressed length",
            ));
        }
        total_c_bytes = total_c_bytes
            .checked_add(c as usize)
            .ok_or_else(|| cannot_decompress("FSST compressed length sum overflow"))?;
    }
    let max_fsst_bytes = total_u_bytes
        .checked_mul(2)
        .ok_or_else(|| cannot_decompress("FSST compressed byte bound overflow"))?;
    if total_c_bytes > max_fsst_bytes {
        return Err(cannot_decompress(
            "FSST compressed lengths exceed worst-case 2x expansion",
        ));
    }
    let fsst_data = read_substream(payload, &mut at, info.outer_codec, total_c_bytes, dict)?;
    if at != payload.len() || fsst_data.len() != total_c_bytes {
        return Err(cannot_decompress(
            "FSST data sub-stream length mismatch or trailing bytes",
        ));
    }
    Ok(ParsedFsstBlock {
        table,
        u_lens,
        c_lens,
        fsst_data,
    })
}

/**
 * Decode a raw `Method::StringPacked` payload into canonical `RowBinary` bytes appended to `out`.
 */
pub(crate) fn decode_string_payload_to_rowbinary(
    payload: &[u8],
    decompressed: usize,
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let info = parse_common_header(payload, decompressed)?;
    let start = out.len();
    out.reserve(decompressed);

    match info.sub_mode {
        StringSubMode::Split => {
            let mut at = 6usize;
            let len_enc = read_u8(payload, &mut at)?;
            let len_payload_len = read_u32_le(payload, &mut at)? as usize;
            let len_payload = read_slice(payload, &mut at, len_payload_len)?;
            let lengths = decode_u32_array(
                len_enc,
                len_payload,
                info.row_count as usize,
                info.outer_codec,
                dict,
            )?;
            let total_bytes = check_canonical_sum(&lengths, decompressed)?;
            let raw_bytes = read_substream(payload, &mut at, info.outer_codec, total_bytes, dict)?;
            if at != payload.len() || raw_bytes.len() != total_bytes {
                out.truncate(start);
                return Err(cannot_decompress(
                    "Split string bytes length mismatch or trailing bytes",
                ));
            }
            let mut off = 0usize;
            for &len in &lengths {
                let len_usize = len as usize;
                write_var_uint(u64::from(len), out);
                out.extend_from_slice(&raw_bytes[off..off + len_usize]);
                off += len_usize;
            }
        }
        StringSubMode::Dict => {
            let decoded_dict = decode_dict_structure(payload, info, decompressed, dict)?;
            match &decoded_dict.codes {
                DictCodes::U8(cs) => {
                    for &c in cs {
                        let idx = c as usize;
                        let s = &decoded_dict.bytes[decoded_dict.offsets[idx] as usize
                            ..decoded_dict.offsets[idx + 1] as usize];
                        write_var_uint(s.len() as u64, out);
                        out.extend_from_slice(s);
                    }
                }
                DictCodes::U16(cs) => {
                    for &c in cs {
                        let idx = c as usize;
                        let s = &decoded_dict.bytes[decoded_dict.offsets[idx] as usize
                            ..decoded_dict.offsets[idx + 1] as usize];
                        write_var_uint(s.len() as u64, out);
                        out.extend_from_slice(s);
                    }
                }
            }
        }
        StringSubMode::Fsst => {
            let parsed = parse_fsst_block(payload, info, decompressed, dict)?;
            let mut off = 0usize;
            for (&u, &c) in parsed.u_lens.iter().zip(&parsed.c_lens) {
                let end = off + c as usize;
                write_var_uint(u64::from(u), out);
                if let Err(err) =
                    parsed
                        .table
                        .decompress_one(&parsed.fsst_data[off..end], u as usize, out)
                {
                    out.truncate(start);
                    return Err(err);
                }
                off = end;
            }
        }
    }

    if out.len() - start != decompressed {
        out.truncate(start);
        return Err(cannot_decompress(
            "StringPacked decoded byte count does not match recorded size",
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Public decoding & fast-path pushdown APIs
// ---------------------------------------------------------------------------

/**
 * Decode a complete checksummed `Method::StringPacked` block into canonical `RowBinary` bytes.
 *
 * # Returns
 *
 * Total byte length of the consumed block.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn decode_string_block_to_rowbinary(
    block_bytes: &[u8],
    dict: Option<&CompiledZstdDict>,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let header = BlockHeader::read(block_bytes)?;
    if header.method != Method::StringPacked as u8 {
        return Err(cannot_decompress(format!(
            "expected StringPacked block (0x93), got {:#04x}",
            header.method
        )));
    }
    let payload = checked_payload(block_bytes, &header)?;
    let start = out.len();
    if let Err(err) =
        decode_string_payload_to_rowbinary(payload, header.decompressed as usize, dict, out)
    {
        out.truncate(start);
        return Err(err);
    }
    Ok(header.block_len())
}

/**
 * Inspect a `Method::StringPacked` block header after verifying its CRC32C checksum.
 *
 * # Returns
 *
 * `Ok(Some(info))` if the block is `Method::StringPacked`, `Ok(None)` for any other method.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn inspect_string_block(
    block_bytes: &[u8],
    header: &BlockHeader,
) -> Result<Option<StringBlockInfo>> {
    if header.method != Method::StringPacked as u8 {
        return Ok(None);
    }
    let payload = checked_payload(block_bytes, header)?;
    parse_common_header(payload, header.decompressed as usize).map(Some)
}

/**
 * Decode a `StringPacked::Dict` block directly into dictionary offsets, key bytes, and
 * `u8`/`u16` codes without expanding to canonical `RowBinary`.
 *
 * # Returns
 *
 * `Ok(Some(DecodedStringDict))` if the block is `StringPacked::Dict`, `Ok(None)` otherwise.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS`.
 */
pub fn decode_string_block_dict(
    block_bytes: &[u8],
    header: &BlockHeader,
    dict: Option<&CompiledZstdDict>,
) -> Result<Option<DecodedStringDict>> {
    if header.method != Method::StringPacked as u8 {
        return Ok(None);
    }
    let payload = checked_payload(block_bytes, header)?;
    let info = parse_common_header(payload, header.decompressed as usize)?;
    if info.sub_mode != StringSubMode::Dict {
        return Ok(None);
    }
    decode_dict_structure(payload, info, header.decompressed as usize, dict).map(Some)
}

/**
 * Extract per-row uncompressed byte lengths from a `Method::StringPacked` block without
 * decoding string byte payloads (ideal for `length(col)` / `octet_length(col)` pushdown).
 *
 * # Returns
 *
 * `Ok(Some(lengths))` for `Split` and `Fsst` blocks, `Ok(None)` for non-`StringPacked` or
 * `Dict` blocks (for `Dict`, use [`decode_string_block_dict`]).
 */
pub fn decode_string_block_uncompressed_lengths(
    block_bytes: &[u8],
    header: &BlockHeader,
    dict: Option<&CompiledZstdDict>,
) -> Result<Option<Vec<u32>>> {
    if header.method != Method::StringPacked as u8 {
        return Ok(None);
    }
    let payload = checked_payload(block_bytes, header)?;
    let info = parse_common_header(payload, header.decompressed as usize)?;
    match info.sub_mode {
        StringSubMode::Split => {
            let mut at = 6usize;
            let len_enc = read_u8(payload, &mut at)?;
            let len_payload_len = read_u32_le(payload, &mut at)? as usize;
            let len_payload = read_slice(payload, &mut at, len_payload_len)?;
            let lengths = decode_u32_array(
                len_enc,
                len_payload,
                info.row_count as usize,
                info.outer_codec,
                dict,
            )?;
            let _ = check_canonical_sum(&lengths, header.decompressed as usize)?;
            Ok(Some(lengths))
        }
        StringSubMode::Fsst => {
            let mut at = 6usize;
            let _table = FsstTable::read(payload, &mut at)?;
            let u_enc = read_u8(payload, &mut at)?;
            let u_len = read_u32_le(payload, &mut at)? as usize;
            let u_payload = read_slice(payload, &mut at, u_len)?;
            let u_lens = decode_u32_array(
                u_enc,
                u_payload,
                info.row_count as usize,
                info.outer_codec,
                dict,
            )?;
            let _ = check_canonical_sum(&u_lens, header.decompressed as usize)?;
            Ok(Some(u_lens))
        }
        StringSubMode::Dict => Ok(None),
    }
}

/**
 * Selectively decode ONLY the requested `selected_rows` from a `Method::StringPacked` block.
 *
 * For `Fsst` blocks, only the selected rows are FSST-decompressed using prefix sums over
 * `compressed_lengths`. Appends decoded string bytes to `out_bytes` and ending byte offsets
 * (cumulative lengths in `out_bytes`) to `out_ends`.
 *
 * # Returns
 *
 * `Ok(true)` if the block was `Method::StringPacked` and decoded, `Ok(false)` otherwise.
 *
 * # Errors
 *
 * `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` if any row index is out of
 * range or block data is corrupt.
 */
pub fn decode_string_block_selected(
    block_bytes: &[u8],
    header: &BlockHeader,
    selected_rows: &[u32],
    dict: Option<&CompiledZstdDict>,
    out_ends: &mut Vec<u32>,
    out_bytes: &mut Vec<u8>,
) -> Result<bool> {
    if header.method != Method::StringPacked as u8 {
        return Ok(false);
    }
    let payload = checked_payload(block_bytes, header)?;
    let info = parse_common_header(payload, header.decompressed as usize)?;
    let row_count = info.row_count as usize;
    for &row in selected_rows {
        if (row as usize) >= row_count {
            return Err(cannot_decompress(format!(
                "selected row {row} out of bounds for {row_count} strings"
            )));
        }
    }
    if selected_rows.is_empty() {
        return Ok(true);
    }

    let start_ends = out_ends.len();
    let start_bytes = out_bytes.len();

    let res: Result<()> = match info.sub_mode {
        StringSubMode::Split => {
            let mut at = 6usize;
            let len_enc = read_u8(payload, &mut at)?;
            let len_payload_len = read_u32_le(payload, &mut at)? as usize;
            let len_payload = read_slice(payload, &mut at, len_payload_len)?;
            let lengths =
                decode_u32_array(len_enc, len_payload, row_count, info.outer_codec, dict)?;
            let total_bytes = check_canonical_sum(&lengths, header.decompressed as usize)?;
            let raw_bytes = read_substream(payload, &mut at, info.outer_codec, total_bytes, dict)?;
            if at != payload.len() || raw_bytes.len() != total_bytes {
                return Err(cannot_decompress("Split string bytes length mismatch"));
            }
            let mut offsets = Vec::with_capacity(row_count);
            let mut acc = 0usize;
            for &l in &lengths {
                offsets.push(acc);
                acc += l as usize;
            }
            out_ends.reserve(selected_rows.len());
            for &row in selected_rows {
                let r = row as usize;
                let off = offsets[r];
                let len = lengths[r] as usize;
                out_bytes.extend_from_slice(&raw_bytes[off..off + len]);
                let end = u32::try_from(out_bytes.len())
                    .map_err(|_| cannot_decompress("selected string buffer exceeds 4 GiB"))?;
                out_ends.push(end);
            }
            Ok(())
        }
        StringSubMode::Dict => {
            let decoded_dict =
                decode_dict_structure(payload, info, header.decompressed as usize, dict)?;
            out_ends.reserve(selected_rows.len());
            match &decoded_dict.codes {
                DictCodes::U8(cs) => {
                    for &row in selected_rows {
                        let idx = cs[row as usize] as usize;
                        let s = &decoded_dict.bytes[decoded_dict.offsets[idx] as usize
                            ..decoded_dict.offsets[idx + 1] as usize];
                        out_bytes.extend_from_slice(s);
                        let end = u32::try_from(out_bytes.len()).map_err(|_| {
                            cannot_decompress("selected string buffer exceeds 4 GiB")
                        })?;
                        out_ends.push(end);
                    }
                }
                DictCodes::U16(cs) => {
                    for &row in selected_rows {
                        let idx = cs[row as usize] as usize;
                        let s = &decoded_dict.bytes[decoded_dict.offsets[idx] as usize
                            ..decoded_dict.offsets[idx + 1] as usize];
                        out_bytes.extend_from_slice(s);
                        let end = u32::try_from(out_bytes.len()).map_err(|_| {
                            cannot_decompress("selected string buffer exceeds 4 GiB")
                        })?;
                        out_ends.push(end);
                    }
                }
            }
            Ok(())
        }
        StringSubMode::Fsst => {
            let parsed = parse_fsst_block(payload, info, header.decompressed as usize, dict)?;
            let max_row = selected_rows.iter().copied().max().unwrap_or(0) as usize;
            let mut c_offsets = Vec::with_capacity(max_row + 1);
            let mut acc = 0usize;
            for &c in &parsed.c_lens[..=max_row] {
                c_offsets.push(acc);
                acc += c as usize;
            }
            let total_needed = selected_rows
                .iter()
                .try_fold(0usize, |acc, &r| {
                    let next = acc.checked_add(parsed.u_lens[r as usize] as usize)?;
                    (out_bytes.len().checked_add(next)? <= u32::MAX as usize).then_some(next)
                })
                .ok_or_else(|| cannot_decompress("selected string buffer exceeds 4 GiB"))?;
            out_bytes.reserve(total_needed);
            out_ends.reserve(selected_rows.len());
            for &row in selected_rows {
                let r = row as usize;
                let off = c_offsets[r];
                let clen = parsed.c_lens[r] as usize;
                let ulen = parsed.u_lens[r] as usize;
                parsed
                    .table
                    .decompress_one(&parsed.fsst_data[off..off + clen], ulen, out_bytes)?;
                let end = u32::try_from(out_bytes.len())
                    .map_err(|_| cannot_decompress("selected string buffer exceeds 4 GiB"))?;
                out_ends.push(end);
            }
            Ok(())
        }
    };

    if let Err(err) = res {
        out_ends.truncate(start_ends);
        out_bytes.truncate(start_bytes);
        return Err(err);
    }
    Ok(true)
}

/**
 * Evaluate binary equality / `IN` (or `!=` / `NOT IN` when `negate == true`) directly over
 * a `Method::StringPacked` block without full decompression.
 *
 * - **`Dict`**: checks needle membership once per unique dictionary entry, then scans codes.
 * - **`Fsst`**: checks `uncompressed_lengths` first; skips FSST decompression whenever a
 *   row's length cannot match any needle (and for `negate == true`, immediately accepts
 *   rows whose length differs from every needle).
 * - **`Split`**: checks string lengths before comparing raw bytes.
 *
 * If `selected_rows` is `Some(rows)`, only those row indices are evaluated (preserving their
 * order); otherwise all `0..row_count` rows are evaluated in ascending order.
 *
 * # Returns
 *
 * `Ok(Some(matching_rows))` for `Method::StringPacked`, `Ok(None)` for other block methods.
 */
pub fn filter_string_block_eq_or_in(
    block_bytes: &[u8],
    header: &BlockHeader,
    needles: &[&[u8]],
    negate: bool,
    selected_rows: Option<&[u32]>,
    dict: Option<&CompiledZstdDict>,
) -> Result<Option<Vec<u32>>> {
    if header.method != Method::StringPacked as u8 {
        return Ok(None);
    }
    let payload = checked_payload(block_bytes, header)?;
    let info = parse_common_header(payload, header.decompressed as usize)?;
    let row_count = info.row_count as usize;
    if let Some(rows) = selected_rows {
        for &r in rows {
            if (r as usize) >= row_count {
                return Err(cannot_decompress(format!(
                    "filter row {r} out of bounds for {row_count} strings"
                )));
            }
        }
    }

    let needle_set: HashSet<&[u8]> = needles.iter().copied().collect();
    if needle_set.is_empty() {
        return if negate {
            Ok(Some(match selected_rows {
                Some(rows) => rows.to_vec(),
                None => (0..info.row_count).collect(),
            }))
        } else {
            Ok(Some(Vec::new()))
        };
    }

    let mut matching = Vec::new();
    match info.sub_mode {
        StringSubMode::Dict => {
            let decoded = decode_dict_structure(payload, info, header.decompressed as usize, dict)?;
            let dict_count = decoded.offsets.len() - 1;
            let mut dict_match = vec![false; dict_count];
            for (k, slot) in dict_match.iter_mut().enumerate() {
                let entry =
                    &decoded.bytes[decoded.offsets[k] as usize..decoded.offsets[k + 1] as usize];
                let hit = needle_set.contains(entry);
                *slot = if negate { !hit } else { hit };
            }
            match (&decoded.codes, selected_rows) {
                (DictCodes::U8(cs), Some(rows)) => {
                    for &r in rows {
                        if dict_match[cs[r as usize] as usize] {
                            matching.push(r);
                        }
                    }
                }
                (DictCodes::U8(cs), None) => {
                    for (r, &c) in cs.iter().enumerate() {
                        if dict_match[c as usize] {
                            matching.push(r as u32);
                        }
                    }
                }
                (DictCodes::U16(cs), Some(rows)) => {
                    for &r in rows {
                        if dict_match[cs[r as usize] as usize] {
                            matching.push(r);
                        }
                    }
                }
                (DictCodes::U16(cs), None) => {
                    for (r, &c) in cs.iter().enumerate() {
                        if dict_match[c as usize] {
                            matching.push(r as u32);
                        }
                    }
                }
            }
        }
        StringSubMode::Fsst => {
            let parsed = parse_fsst_block(payload, info, header.decompressed as usize, dict)?;
            let needle_lens: HashSet<u32> = needles
                .iter()
                .filter_map(|n| u32::try_from(n.len()).ok())
                .collect();

            // Pre-compute compressed offsets lazily only up to the last needed row.
            let mut c_offsets = Vec::with_capacity(row_count);
            let mut acc = 0usize;
            for &c in &parsed.c_lens {
                c_offsets.push(acc);
                acc += c as usize;
            }
            let mut scratch = Vec::new();

            let mut check_row = |r: usize| -> Result<()> {
                let ulen = parsed.u_lens[r];
                if !needle_lens.contains(&ulen) {
                    if negate {
                        matching.push(r as u32);
                    }
                    return Ok(());
                }
                scratch.clear();
                let off = c_offsets[r];
                let clen = parsed.c_lens[r] as usize;
                parsed.table.decompress_one(
                    &parsed.fsst_data[off..off + clen],
                    ulen as usize,
                    &mut scratch,
                )?;
                let hit = needle_set.contains(scratch.as_slice());
                if if negate { !hit } else { hit } {
                    matching.push(r as u32);
                }
                Ok(())
            };

            if let Some(rows) = selected_rows {
                for &r in rows {
                    check_row(r as usize)?;
                }
            } else {
                for r in 0..row_count {
                    check_row(r)?;
                }
            }
        }
        StringSubMode::Split => {
            let mut at = 6usize;
            let len_enc = read_u8(payload, &mut at)?;
            let len_payload_len = read_u32_le(payload, &mut at)? as usize;
            let len_payload = read_slice(payload, &mut at, len_payload_len)?;
            let lengths =
                decode_u32_array(len_enc, len_payload, row_count, info.outer_codec, dict)?;
            let total_bytes = check_canonical_sum(&lengths, header.decompressed as usize)?;
            let raw_bytes = read_substream(payload, &mut at, info.outer_codec, total_bytes, dict)?;
            if at != payload.len() || raw_bytes.len() != total_bytes {
                return Err(cannot_decompress("Split string bytes length mismatch"));
            }
            let needle_lens: HashSet<u32> = needles
                .iter()
                .filter_map(|n| u32::try_from(n.len()).ok())
                .collect();
            let mut offsets = Vec::with_capacity(row_count);
            let mut acc = 0usize;
            for &l in &lengths {
                offsets.push(acc);
                acc += l as usize;
            }

            let mut check_row = |r: usize| {
                let len = lengths[r];
                if !needle_lens.contains(&len) {
                    if negate {
                        matching.push(r as u32);
                    }
                    return;
                }
                let off = offsets[r];
                let hit = needle_set.contains(&raw_bytes[off..off + len as usize]);
                if if negate { !hit } else { hit } {
                    matching.push(r as u32);
                }
            };

            if let Some(rows) = selected_rows {
                for &r in rows {
                    check_row(r as usize);
                }
            } else {
                for r in 0..row_count {
                    check_row(r);
                }
            }
        }
    }

    Ok(Some(matching))
}
