/*!
 * Per-segment compact binary-searchable RoaringBitmap & sorted-range payload indexes (`VSP\x02`),
 * plus a cost-ordered `EvalExpr -> Option<RoaringBitmap>` compiler for inline filtered vector
 * and BM25 search.
 *
 * **Storage & cold-start architecture (`VSP\x02`):**
 * - Low-cardinality columns (`distinct <= 65_536`) store sorted keys + byte offsets + a single
 *   packed buffer of serialized `RoaringBitmap`s (`InvertedInt` / `InvertedBytes`). Opening
 *   a 10,000-tenant payload index does **zero** `BTreeMap` allocations and **zero** eager
 *   bitmap deserializations; single-key lookup is a binary search + one ~0.1 µs decode, while
 *   range queries merge matching bitmaps in a single `MultiOps::union` pass.
 * - High-cardinality integer and floating-point (`Float32` / `Float64`) columns store
 *   `NumericMeta` / `NumericMetaFloat` with `(min, max, sorted_asc)` for `O(log N)` binary
 *   search or unboxed chunked raw column scans (plus power-of-two bitmask fast paths).
 * - Compound `AND` trees are flattened and reordered by selectivity/cost (`=` before `IN`
 *   before ranges); when an earlier conjunct narrows candidates to `<= 2048` rows, trailing
 *   range predicates filter those rows directly via `col_<i>.bin` without even loading or
 *   unioning wide range bitmaps.
 */

use std::collections::BTreeMap;
use std::sync::Arc;

use coordinator_expr::{EvalExpr, FnContext, LikeKind, ScalarKernel, like_prefix};
use coordinator_files::FileStore;
use coordinator_types::{
    ArithmeticOp, CompareSource, ComparisonOp, DataType, Dispatch, Error, ErrorCode, LogicalOp,
    Result, Row, Value,
};
use roaring::{MultiOps, RoaringBitmap};

use crate::codec::{OpenColumnFile, SegmentColumnMeta, read_all_file, write_all_file};

const PIDX_MAGIC_V1: &[u8; 4] = b"VSP\x01";
const PIDX_MAGIC_V2: &[u8; 4] = b"VSP\x02";
const MAX_INVERTED_DISTINCT: usize = 65_536;
const RESTRICTED_SCAN_LIMIT: u64 = 2_048;
/** Number of equal-width buckets for exact `BinnedFloat` range/geo payload indexes. */
const FLOAT_BINS: usize = 128;

/** Ordered key helper used during index construction and lookup. */
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum IndexKey {
    Int(i128),
    Bytes(Vec<u8>),
}

/** One column's persisted payload index inside a segment. */
#[derive(Debug, Clone)]
pub enum ColumnPayloadIndex {
    /** Compact sorted integer dictionary + packed serialized Roaring bitmaps (lazy decode). */
    InvertedInt {
        keys: Vec<i128>,
        offsets: Vec<u32>,
        blobs: Vec<u8>,
        nulls: RoaringBitmap,
    },
    /** Compact sorted byte-string dictionary + packed serialized Roaring bitmaps. */
    InvertedBytes {
        keys: Vec<Vec<u8>>,
        offsets: Vec<u32>,
        blobs: Vec<u8>,
        nulls: RoaringBitmap,
    },
    /** High-cardinality fixed-width integer metadata for range & raw-chunk evaluation. */
    NumericMeta {
        signed: bool,
        min: i128,
        max: i128,
        sorted_asc: bool,
        nulls: RoaringBitmap,
    },
    /** Floating-point (`Float32` / `Float64`) metadata for range & geo bounding-box filters. */
    NumericMetaFloat {
        min: f64,
        max: f64,
        sorted_asc: bool,
        nulls: RoaringBitmap,
    },
    /**
     * Exact bucketed floating-point range/geo index (`<= 128` bins with exact per-bucket
     * `(min, max)` and packed lazy-decoded `RoaringBitmap`s). Interior bins resolve with
     * zero disk I/O; only straddling boundary bins verify exact values on disk.
     */
    BinnedFloat {
        min: f64,
        max: f64,
        bucket_mins: Vec<f64>,
        bucket_maxs: Vec<f64>,
        offsets: Vec<u32>,
        blobs: Vec<u8>,
        nulls: RoaringBitmap,
    },
    /**
     * Compact high-cardinality unsorted integer index (`> 65_536` distinct keys, 12 B/row):
     * sorted `keys: Vec<i64>` paired with `docs: Vec<u32>` for O(log N) exact `=` / `IN` /
     * `BETWEEN` / range lookups with zero disk I/O.
     */
    SortedInt {
        signed: bool,
        min: i128,
        max: i128,
        keys: Vec<i64>,
        docs: Vec<u32>,
        nulls: RoaringBitmap,
    },
    /**
     * Compact high-cardinality unsorted string equality index (`> 65_536` distinct keys, 12 B/row):
     * sorted 64-bit hashes paired with `docs: Vec<u32>` for O(log N) candidate lookup followed
     * by exact zero-allocation byte verification on disk (`col.dat`).
     */
    SortedHashBytes {
        hashes: Vec<u64>,
        docs: Vec<u32>,
        nulls: RoaringBitmap,
    },
    /**
     * Inverted index for non-nullable `Array(String)` / `Array(Int)` columns (`VSP\x02` tag `8`):
     * element inverted index paired with a compact array-length inverted index for O(1)
     * `is_empty(col)`, `is_not_empty(col)`, and `length(col) <op> N` / `BETWEEN` / `IN`.
     */
    InvertedArray {
        elements: Box<ColumnPayloadIndex>,
        len_keys: Vec<u32>,
        len_offsets: Vec<u32>,
        len_blobs: Vec<u8>,
        nulls: RoaringBitmap,
    },
}

/** Fast deterministic 64-bit string hash (FNV-1a + SplitMix64 finalizer). */
#[inline]
fn hash_bytes64(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

impl ColumnPayloadIndex {
    /** Approximate heap memory in bytes. */
    #[allow(dead_code)]
    pub fn memory_bytes(&self) -> u64 {
        match self {
            Self::InvertedInt {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                (keys.len() * 16 + offsets.len() * 4 + blobs.len() + nulls.serialized_size()) as u64
            }
            Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                let kbytes: usize = keys.iter().map(|k| 24 + k.len()).sum();
                (kbytes + offsets.len() * 4 + blobs.len() + nulls.serialized_size()) as u64
            }
            Self::NumericMeta { nulls, .. } | Self::NumericMetaFloat { nulls, .. } => {
                64 + nulls.serialized_size() as u64
            }
            Self::BinnedFloat {
                bucket_mins,
                bucket_maxs,
                offsets,
                blobs,
                nulls,
                ..
            } => {
                (64 + (bucket_mins.len() + bucket_maxs.len()) * 8
                    + offsets.len() * 4
                    + blobs.len()
                    + nulls.serialized_size()) as u64
            }
            Self::SortedInt {
                keys, docs, nulls, ..
            } => (64 + keys.len() * 8 + docs.len() * 4 + nulls.serialized_size()) as u64,
            Self::SortedHashBytes {
                hashes,
                docs,
                nulls,
            } => (32 + hashes.len() * 8 + docs.len() * 4 + nulls.serialized_size()) as u64,
            Self::InvertedArray {
                elements,
                len_keys,
                len_offsets,
                len_blobs,
                nulls,
            } => {
                elements.memory_bytes()
                    + (32
                        + len_keys.len() * 4
                        + len_offsets.len() * 4
                        + len_blobs.len()
                        + nulls.serialized_size()) as u64
            }
        }
    }

    /** Decode the `idx`-th RoaringBitmap from a packed `blobs` buffer. */
    #[inline]
    fn decode_blob(offsets: &[u32], blobs: &[u8], idx: usize) -> RoaringBitmap {
        let start = offsets[idx] as usize;
        let end = offsets[idx + 1] as usize;
        RoaringBitmap::deserialize_from(&blobs[start..end]).unwrap_or_default()
    }

    /** Build a payload index for column `col_idx` if its type is indexable. */
    pub fn build(ty: &DataType, rows: &[Row], col_idx: usize) -> Option<Self> {
        let inner = ty.remove_nullable().remove_low_cardinality();
        if let DataType::Json(def) = inner {
            if ty.is_nullable() {
                return None;
            }
            let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let Value::Json(obj) = &row[col_idx] else {
                    return None;
                };
                for (path, raw_val) in obj.paths.iter() {
                    if path.len() > 128 {
                        continue;
                    }
                    let (held_ty, inner_val): (&DataType, &Value) = match raw_val {
                        Value::Dynamic(boxed) => (&boxed.0, &boxed.1),
                        Value::Null => continue,
                        other => {
                            let Some((_, declared)) = def
                                .typed_paths
                                .binary_search_by(|(p, _)| p.as_ref().cmp(path.as_ref()))
                                .ok()
                                .map(|i| &def.typed_paths[i])
                            else {
                                continue;
                            };
                            (declared.remove_nullable(), other)
                        }
                    };
                    let key = match (held_ty, inner_val) {
                        (DataType::String, Value::String(s)) if s.len() <= 256 => {
                            encode_json_str_key(path.as_bytes(), s.as_ref())
                        }
                        // Bail out on >256B strings (matching Map and scalar String indexes) so
                        // `IS NULL`, `!=`, and `NOT IN` never silently drop or misclassify rows.
                        (DataType::String, Value::String(_)) => return None,
                        (DataType::Int64, Value::Int64(n)) => {
                            encode_json_int_key(path.as_bytes(), *n)
                        }
                        (DataType::Bool, v) => {
                            let Some(b) = value_to_i128(v) else {
                                continue;
                            };
                            encode_json_bool_key(path.as_bytes(), b != 0)
                        }
                        _ => continue,
                    };
                    if let Some(bm) = str_entries.get_mut(&key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(key, bm);
                    } else {
                        return None;
                    }
                }
            }
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            return Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls: RoaringBitmap::new(),
            });
        }
        if let DataType::Map(def) = inner {
            if ty.is_nullable() || def.key.is_nullable() || def.value.is_nullable() {
                return None;
            }
            if !matches!(def.key.remove_low_cardinality(), DataType::String)
                || !matches!(def.value.remove_low_cardinality(), DataType::String)
            {
                return None;
            }
            let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
            let mut seen_keys: Vec<&[u8]> = Vec::new();
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let Value::Map(entries) = &row[col_idx] else {
                    return None;
                };
                seen_keys.clear();
                for (k_val, v_val) in entries.iter() {
                    let (Value::String(kb), Value::String(vb)) = (k_val, v_val) else {
                        return None;
                    };
                    let k = kb.as_ref();
                    let v = vb.as_ref();
                    if k.len() > 128 || v.len() > 256 {
                        return None;
                    }
                    // CoordinatorDB Map lookup returns the first matching key.
                    if seen_keys.contains(&k) {
                        continue;
                    }
                    seen_keys.push(k);
                    let presence_key = encode_map_presence_key(k);
                    if let Some(bm) = str_entries.get_mut(&presence_key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(presence_key, bm);
                    } else {
                        return None;
                    }
                    let kv_key = encode_map_kv_key(k, v);
                    if let Some(bm) = str_entries.get_mut(&kv_key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(kv_key, bm);
                    } else {
                        return None;
                    }
                }
            }
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            return Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls: RoaringBitmap::new(),
            });
        }
        if let DataType::Array(elem_ty) = inner {
            if ty.is_nullable() || elem_ty.is_nullable() {
                return None;
            }
            let elem_inner = elem_ty.remove_low_cardinality();
            let elem_is_int = is_integer_like(elem_inner);
            let elem_is_str = matches!(elem_inner, DataType::String);
            if !elem_is_int && !elem_is_str {
                return None;
            }
            if elem_is_int {
                let mut int_entries: BTreeMap<i128, RoaringBitmap> = BTreeMap::new();
                let mut len_entries: BTreeMap<u32, RoaringBitmap> = BTreeMap::new();
                for (doc, row) in rows.iter().enumerate() {
                    let doc_id = doc as u32;
                    let Value::Array(items) = &row[col_idx] else {
                        return None;
                    };
                    len_entries
                        .entry(items.len() as u32)
                        .or_default()
                        .insert(doc_id);
                    for item in items.iter() {
                        let n = value_to_i128(item)?;
                        if let Some(bm) = int_entries.get_mut(&n) {
                            bm.insert(doc_id);
                        } else if int_entries.len() < MAX_INVERTED_DISTINCT {
                            let mut bm = RoaringBitmap::new();
                            bm.insert(doc_id);
                            int_entries.insert(n, bm);
                        } else {
                            return None;
                        }
                    }
                }
                let mut keys = Vec::with_capacity(int_entries.len());
                let mut offsets = Vec::with_capacity(int_entries.len() + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for (k, bm) in int_entries {
                    keys.push(k);
                    bm.serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                let (len_keys, len_offsets, len_blobs) = pack_u32_bitmaps(len_entries)?;
                return Some(Self::InvertedArray {
                    elements: Box::new(Self::InvertedInt {
                        keys,
                        offsets,
                        blobs,
                        nulls: RoaringBitmap::new(),
                    }),
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls: RoaringBitmap::new(),
                });
            } else {
                let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
                let mut len_entries: BTreeMap<u32, RoaringBitmap> = BTreeMap::new();
                for (doc, row) in rows.iter().enumerate() {
                    let doc_id = doc as u32;
                    let Value::Array(items) = &row[col_idx] else {
                        return None;
                    };
                    len_entries
                        .entry(items.len() as u32)
                        .or_default()
                        .insert(doc_id);
                    for item in items.iter() {
                        let Value::String(b) = item else {
                            return None;
                        };
                        if b.len() > 256 {
                            return None;
                        }
                        if let Some(bm) = str_entries.get_mut(b.as_ref()) {
                            bm.insert(doc_id);
                        } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                            let mut bm = RoaringBitmap::new();
                            bm.insert(doc_id);
                            str_entries.insert(b.to_vec(), bm);
                        } else {
                            return None;
                        }
                    }
                }
                let mut keys = Vec::with_capacity(str_entries.len());
                let mut offsets = Vec::with_capacity(str_entries.len() + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for (k, bm) in str_entries {
                    keys.push(k);
                    bm.serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                let (len_keys, len_offsets, len_blobs) = pack_u32_bitmaps(len_entries)?;
                return Some(Self::InvertedArray {
                    elements: Box::new(Self::InvertedBytes {
                        keys,
                        offsets,
                        blobs,
                        nulls: RoaringBitmap::new(),
                    }),
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls: RoaringBitmap::new(),
                });
            }
        }
        let is_int = is_integer_like(inner);
        let is_float = is_float_like(inner);
        let is_str = matches!(inner, DataType::String);
        let is_uuid = matches!(inner, DataType::Uuid);
        if !is_int && !is_float && !is_str && !is_uuid {
            return None;
        }

        if is_float {
            let mut nulls = RoaringBitmap::new();
            let mut min_v = f64::INFINITY;
            let mut max_v = f64::NEG_INFINITY;
            let mut prev_v: Option<f64> = None;
            let mut sorted_asc = true;
            let mut vals: Vec<(u32, f64)> = Vec::with_capacity(rows.len());
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let val = &row[col_idx];
                if matches!(val, Value::Null) {
                    nulls.insert(doc_id);
                    sorted_asc = false;
                    continue;
                }
                let f = value_to_f64(val)?;
                if f.is_nan() {
                    return None;
                }
                if f < min_v {
                    min_v = f;
                }
                if f > max_v {
                    max_v = f;
                }
                if let Some(p) = prev_v
                    && f < p
                {
                    sorted_asc = false;
                }
                prev_v = Some(f);
                vals.push((doc_id, f));
            }
            if vals.is_empty() {
                min_v = 0.0;
                max_v = 0.0;
            } else if !min_v.is_finite() || !max_v.is_finite() {
                // Skip float payload indexing when any row holds +/-Infinity so range pruning
                // never collapses `[min, max]` to `[0.0, 0.0]`.
                return None;
            }
            let span = max_v - min_v;
            if !sorted_asc && vals.len() >= 256 && span > 0.0 && span.is_finite() {
                let mut b_mins = vec![f64::INFINITY; FLOAT_BINS];
                let mut b_maxs = vec![f64::NEG_INFINITY; FLOAT_BINS];
                let mut b_maps: Vec<RoaringBitmap> =
                    (0..FLOAT_BINS).map(|_| RoaringBitmap::new()).collect();
                let scale = (FLOAT_BINS as f64) / span;
                for (doc_id, f) in vals {
                    let b = (((f - min_v) * scale) as usize).min(FLOAT_BINS - 1);
                    if f < b_mins[b] {
                        b_mins[b] = f;
                    }
                    if f > b_maxs[b] {
                        b_maxs[b] = f;
                    }
                    b_maps[b].insert(doc_id);
                }
                let mut bucket_mins = Vec::with_capacity(FLOAT_BINS);
                let mut bucket_maxs = Vec::with_capacity(FLOAT_BINS);
                let mut offsets = Vec::with_capacity(FLOAT_BINS + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for b in 0..FLOAT_BINS {
                    if b_maps[b].is_empty() {
                        continue;
                    }
                    bucket_mins.push(b_mins[b]);
                    bucket_maxs.push(b_maxs[b]);
                    b_maps[b].serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                return Some(Self::BinnedFloat {
                    min: min_v,
                    max: max_v,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                });
            }
            return Some(Self::NumericMetaFloat {
                min: min_v,
                max: max_v,
                sorted_asc,
                nulls,
            });
        }

        let signed = is_signed_int(inner);
        let mut int_entries: BTreeMap<i128, RoaringBitmap> = BTreeMap::new();
        let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
        let mut nulls = RoaringBitmap::new();
        let mut overflowed = false;
        let mut str_overflowed = false;
        let mut min_v = i128::MAX;
        let mut max_v = i128::MIN;
        let mut prev_v: Option<i128> = None;
        let mut sorted_asc = true;

        for (doc, row) in rows.iter().enumerate() {
            let doc_id = doc as u32;
            let val = &row[col_idx];
            if matches!(val, Value::Null) {
                nulls.insert(doc_id);
                sorted_asc = false;
                continue;
            }
            if is_int {
                let n = value_to_i128(val)?;
                if n < min_v {
                    min_v = n;
                }
                if n > max_v {
                    max_v = n;
                }
                if let Some(p) = prev_v
                    && n < p
                {
                    sorted_asc = false;
                }
                prev_v = Some(n);
                if !overflowed {
                    if let Some(bm) = int_entries.get_mut(&n) {
                        bm.insert(doc_id);
                    } else if int_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        int_entries.insert(n, bm);
                    } else {
                        overflowed = true;
                        int_entries.clear();
                    }
                }
            } else {
                let uuid_buf;
                let bytes: &[u8] = if is_uuid {
                    uuid_buf = uuid_to_be_bytes(val)?;
                    &uuid_buf
                } else {
                    match val {
                        Value::String(b) => b.as_ref(),
                        _ => return None,
                    }
                };
                if bytes.len() > 256 || (str_overflowed && bytes.len() > 128) {
                    return None;
                }
                if !str_overflowed {
                    if let Some(bm) = str_entries.get_mut(bytes) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(bytes.to_vec(), bm);
                    } else {
                        if bytes.len() > 128 {
                            return None;
                        }
                        str_overflowed = true;
                        str_entries.clear();
                    }
                }
            }
        }

        if is_int {
            let high_card_int = int_entries.len() > 256 && int_entries.len() * 4 >= rows.len();
            if overflowed || high_card_int {
                if min_v > max_v {
                    min_v = 0;
                    max_v = 0;
                }
                if !sorted_asc && min_v >= i128::from(i64::MIN) && max_v <= i128::from(i64::MAX) {
                    let mut pairs: Vec<(i64, u32)> = Vec::with_capacity(rows.len());
                    for (doc, row) in rows.iter().enumerate() {
                        if matches!(row[col_idx], Value::Null) {
                            continue;
                        }
                        if let Some(n) = value_to_i128(&row[col_idx]) {
                            pairs.push((n as i64, doc as u32));
                        }
                    }
                    pairs.sort_unstable();
                    let mut keys = Vec::with_capacity(pairs.len());
                    let mut docs = Vec::with_capacity(pairs.len());
                    for (k, d) in pairs {
                        keys.push(k);
                        docs.push(d);
                    }
                    return Some(Self::SortedInt {
                        signed,
                        min: min_v,
                        max: max_v,
                        keys,
                        docs,
                        nulls,
                    });
                }
                return Some(Self::NumericMeta {
                    signed,
                    min: min_v,
                    max: max_v,
                    sorted_asc,
                    nulls,
                });
            }
            let mut keys = Vec::with_capacity(int_entries.len());
            let mut offsets = Vec::with_capacity(int_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in int_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            Some(Self::InvertedInt {
                keys,
                offsets,
                blobs,
                nulls,
            })
        } else if str_overflowed {
            let mut pairs: Vec<(u64, u32)> = Vec::with_capacity(rows.len());
            for (doc, row) in rows.iter().enumerate() {
                if matches!(row[col_idx], Value::Null) {
                    continue;
                }
                let h = if is_uuid {
                    let b = uuid_to_be_bytes(&row[col_idx])?;
                    hash_bytes64(&b)
                } else {
                    let Value::String(b) = &row[col_idx] else {
                        return None;
                    };
                    if b.len() > 128 {
                        return None;
                    }
                    hash_bytes64(b.as_ref())
                };
                pairs.push((h, doc as u32));
            }
            pairs.sort_unstable();
            let mut hashes = Vec::with_capacity(pairs.len());
            let mut docs = Vec::with_capacity(pairs.len());
            for (h, d) in pairs {
                hashes.push(h);
                docs.push(d);
            }
            Some(Self::SortedHashBytes {
                hashes,
                docs,
                nulls,
            })
        } else {
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            })
        }
    }

    /** Persist to `seg_dir/pidx_<col_idx>.bin` using compact `VSP\x02` layout. */
    pub fn write_file(
        &self,
        files: &dyn FileStore,
        seg_dir: &str,
        col_idx: usize,
        sync: bool,
    ) -> Result<u64> {
        let mut out = Vec::new();
        out.extend_from_slice(PIDX_MAGIC_V2);
        self.write_body(&mut out)?;
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        let path = format!("{seg_dir}/pidx_{col_idx}.bin");
        write_all_file(files, &path, &out, sync)?;
        Ok(out.len() as u64)
    }

    fn write_body(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::InvertedInt {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(1);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for &k in keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(4);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for k in keys {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.extend_from_slice(k);
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::NumericMeta {
                signed,
                min,
                max,
                sorted_asc,
                nulls,
            } => {
                out.push(2);
                out.push(u8::from(*signed));
                out.push(u8::from(*sorted_asc));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
            }
            Self::NumericMetaFloat {
                min,
                max,
                sorted_asc,
                nulls,
            } => {
                out.push(3);
                out.push(u8::from(*sorted_asc));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
            }
            Self::BinnedFloat {
                min,
                max,
                bucket_mins,
                bucket_maxs,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(5);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                out.extend_from_slice(&(bucket_mins.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for &v in bucket_mins {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                for &v in bucket_maxs {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::SortedInt {
                signed,
                min,
                max,
                keys,
                docs,
                nulls,
            } => {
                out.push(6);
                out.push(u8::from(*signed));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.reserve(keys.len() * 8 + docs.len() * 4);
                for &k in keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &d in docs {
                    out.extend_from_slice(&d.to_le_bytes());
                }
            }
            Self::SortedHashBytes {
                hashes,
                docs,
                nulls,
            } => {
                out.push(7);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(hashes.len() as u32).to_le_bytes());
                out.reserve(hashes.len() * 8 + docs.len() * 4);
                for &h in hashes {
                    out.extend_from_slice(&h.to_le_bytes());
                }
                for &d in docs {
                    out.extend_from_slice(&d.to_le_bytes());
                }
            }
            Self::InvertedArray {
                elements,
                len_keys,
                len_offsets,
                len_blobs,
                nulls,
            } => {
                out.push(8);
                write_roaring(nulls, out)?;
                elements.write_body(out)?;
                out.extend_from_slice(&(len_keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(len_blobs.len() as u32).to_le_bytes());
                for &k in len_keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &o in len_offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(len_blobs);
            }
        }
        Ok(())
    }

    /** Load from `seg_dir/pidx_<col_idx>.bin` (supports both `VSP\x02` and legacy `VSP\x01`). */
    pub fn read_file(files: &dyn FileStore, seg_dir: &str, col_idx: usize) -> Result<Self> {
        let bytes = read_all_file(files, &format!("{seg_dir}/pidx_{col_idx}.bin"))?;
        if bytes.len() < 9 {
            return Err(Error::format("truncated VectorStore payload index"));
        }
        let magic = &bytes[..4];
        if magic != PIDX_MAGIC_V2 && magic != PIDX_MAGIC_V1 {
            return Err(Error::format("invalid VectorStore payload index magic"));
        }
        let payload = &bytes[..bytes.len() - 4];
        let want_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        if crc32c::crc32c(payload) != want_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                "VectorStore payload index checksum mismatch",
            ));
        }
        let kind = payload[4];
        let mut pos = 5usize;
        if magic == PIDX_MAGIC_V1 {
            return read_v1(payload, kind, &mut pos);
        }
        Self::read_body(payload, kind, &mut pos)
    }

    fn read_body(payload: &[u8], kind: u8, pos: &mut usize) -> Result<Self> {
        match kind {
            1 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let keys = read_i128_vec(payload, pos, count)?;
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::InvertedInt {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            2 => {
                let signed = read_u8(payload, pos)? != 0;
                let sorted_asc = read_u8(payload, pos)? != 0;
                let min = read_i128(payload, pos)?;
                let max = read_i128(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                Ok(Self::NumericMeta {
                    signed,
                    min,
                    max,
                    sorted_asc,
                    nulls,
                })
            }
            3 => {
                let sorted_asc = read_u8(payload, pos)? != 0;
                let min = read_f64(payload, pos)?;
                let max = read_f64(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                Ok(Self::NumericMetaFloat {
                    min,
                    max,
                    sorted_asc,
                    nulls,
                })
            }
            4 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = read_u32(payload, pos)? as usize;
                    keys.push(read_slice(payload, pos, len)?.to_vec());
                }
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            5 => {
                let nulls = read_roaring(payload, pos)?;
                let min = read_f64(payload, pos)?;
                let max = read_f64(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let mut bucket_mins = Vec::with_capacity(count);
                for _ in 0..count {
                    bucket_mins.push(read_f64(payload, pos)?);
                }
                let mut bucket_maxs = Vec::with_capacity(count);
                for _ in 0..count {
                    bucket_maxs.push(read_f64(payload, pos)?);
                }
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::BinnedFloat {
                    min,
                    max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            6 => {
                let signed = read_u8(payload, pos)? != 0;
                let min = read_i128(payload, pos)?;
                let max = read_i128(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let keys = read_i64_vec(payload, pos, count)?;
                let docs = read_u32_vec(payload, pos, count)?;
                Ok(Self::SortedInt {
                    signed,
                    min,
                    max,
                    keys,
                    docs,
                    nulls,
                })
            }
            7 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let hashes = read_u64_vec(payload, pos, count)?;
                let docs = read_u32_vec(payload, pos, count)?;
                Ok(Self::SortedHashBytes {
                    hashes,
                    docs,
                    nulls,
                })
            }
            8 => {
                let nulls = read_roaring(payload, pos)?;
                let elem_kind = read_u8(payload, pos)?;
                let elements = Box::new(Self::read_body(payload, elem_kind, pos)?);
                let len_count = read_u32(payload, pos)? as usize;
                let len_blob_len = read_u32(payload, pos)? as usize;
                let len_keys = read_u32_vec(payload, pos, len_count)?;
                let len_offsets = read_u32_vec(payload, pos, len_count + 1)?;
                let len_blobs = read_slice(payload, pos, len_blob_len)?.to_vec();
                Ok(Self::InvertedArray {
                    elements,
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls,
                })
            }
            _ => Err(Error::format("invalid payload index kind")),
        }
    }
}

fn read_v1(payload: &[u8], kind: u8, pos: &mut usize) -> Result<ColumnPayloadIndex> {
    match kind {
        1 => {
            let nulls = read_roaring(payload, pos)?;
            let count = read_u32(payload, pos)? as usize;
            let mut int_keys = Vec::new();
            let mut str_keys = Vec::new();
            let mut offsets = Vec::with_capacity(count + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            let mut is_str = false;
            for i in 0..count {
                let ktag = read_u8(payload, pos)?;
                match ktag {
                    1 => int_keys.push(read_i128(payload, pos)?),
                    2 => {
                        if i == 0 {
                            is_str = true;
                        }
                        let len = read_u32(payload, pos)? as usize;
                        str_keys.push(read_slice(payload, pos, len)?.to_vec());
                    }
                    _ => return Err(Error::format("invalid payload index key tag")),
                }
                let bm_len = read_u32(payload, pos)? as usize;
                let bm_slice = read_slice(payload, pos, bm_len)?;
                blobs.extend_from_slice(bm_slice);
                offsets.push(blobs.len() as u32);
            }
            if is_str {
                Ok(ColumnPayloadIndex::InvertedBytes {
                    keys: str_keys,
                    offsets,
                    blobs,
                    nulls,
                })
            } else {
                Ok(ColumnPayloadIndex::InvertedInt {
                    keys: int_keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
        }
        2 => {
            let signed = read_u8(payload, pos)? != 0;
            let sorted_asc = read_u8(payload, pos)? != 0;
            let min = read_i128(payload, pos)?;
            let max = read_i128(payload, pos)?;
            let nulls = read_roaring(payload, pos)?;
            Ok(ColumnPayloadIndex::NumericMeta {
                signed,
                min,
                max,
                sorted_asc,
                nulls,
            })
        }
        _ => Err(Error::format("invalid payload index v1 kind")),
    }
}

/** Context supplied by a segment for fast inline predicate evaluation. */
pub trait SegmentFilterSource {
    fn row_count(&self) -> u32;
    fn column_meta(&self, table_col: usize) -> Option<(usize, &SegmentColumnMeta)>;
    fn payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>>;
    fn open_column(&self, seg_col: usize) -> Result<&OpenColumnFile>;
}

/**
 * Zero-I/O check whether `expr` can be evaluated inline against `segments` (using only
 * already-loaded `SegmentMeta`), allowing `SearchMorsels` to run per-segment bitmap
 * evaluation in parallel on worker threads instead of sequentially on the coordinator.
 */
pub fn can_evaluate_filter_inline(
    table: &coordinator_catalog::TableDef,
    segments: &[std::sync::Arc<crate::segment::Segment>],
    expr: &EvalExpr,
) -> bool {
    if segments.is_empty() {
        return true;
    }
    let col_indexed_in_all = |table_col: usize, need_non_null: bool| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        if need_non_null && col_def.data_type.is_nullable() {
            return false;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| seg.meta.payload_index_cols.contains(&seg_col))
        })
    };
    let col_supports_ordered_str = |table_col: usize| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        if !matches!(
            col_def.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String | DataType::Uuid
        ) {
            return true;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| {
                    matches!(
                        seg.load_payload_index(seg_col),
                        Ok(Some(ColumnPayloadIndex::InvertedBytes { .. }))
                    )
                })
        })
    };
    let col_supports_numeric_scan = |table_col: usize| -> bool {
        let Some(col_def) = table.columns.get(table_col) else {
            return false;
        };
        let inner = col_def.data_type.remove_nullable().remove_low_cardinality();
        if !col_def.data_type.is_nullable() || (!is_integer_like(inner) && !is_float_like(inner)) {
            return true;
        }
        segments.iter().all(|seg| {
            seg.meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name && c.data_type == col_def.data_type)
                .is_some_and(|seg_col| {
                    matches!(
                        seg.meta.columns[seg_col].kind,
                        crate::codec::ColumnStorageKind::Fixed { .. }
                    ) || matches!(
                        seg.load_payload_index(seg_col),
                        Ok(Some(ColumnPayloadIndex::InvertedInt { .. }))
                    )
                })
        })
    };
    let can_compare =
        |op: ComparisonOp, left: &EvalExpr, right: &EvalExpr, rhs_ty: &DataType| -> bool {
            let Some(rhs) = extract_literal(right) else {
                return false;
            };
            if matches!(rhs, Value::Null) {
                return true;
            }
            if let Some(col) = extract_column(left) {
                let ordered_ok = matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    || col_supports_ordered_str(col);
                return col_indexed_in_all(col, false)
                    && col_supports_numeric_scan(col)
                    && ordered_ok
                    && table.columns.get(col).is_some_and(|c| {
                        if !types_share_raw_order(&c.data_type, rhs_ty) {
                            return false;
                        }
                        let inner = c.data_type.remove_nullable().remove_low_cardinality();
                        if is_float_like(inner) {
                            value_to_f64(rhs).is_some()
                        } else {
                            value_to_index_key(rhs, &c.data_type).is_some()
                        }
                    });
            }
            if let Some((col, _)) = extract_case_folded_column(left) {
                return matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    && is_plain_string(rhs_ty)
                    && col_indexed_in_all(col, false)
                    && col_supports_ordered_str(col)
                    && matches!(rhs, Value::String(_))
                    && table.columns.get(col).is_some_and(|c| {
                        matches!(
                            c.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    });
            }
            if let Some((col, _, _)) = extract_position_call(left) {
                return matches!(
                    op,
                    ComparisonOp::Equals
                        | ComparisonOp::NotEquals
                        | ComparisonOp::Greater
                        | ComparisonOp::GreaterOrEquals
                        | ComparisonOp::Less
                        | ComparisonOp::LessOrEquals
                ) && is_plain_integer_type(rhs_ty)
                    && position_cmp_is_presence(op, rhs).is_some()
                    && col_indexed_in_all(col, false)
                    && col_supports_ordered_str(col)
                    && table.columns.get(col).is_some_and(|c| {
                        matches!(
                            c.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    });
            }
            if let Some((col, _)) = extract_map_subscript(left) {
                return matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                    && is_plain_string(rhs_ty)
                    && col_indexed_in_all(col, false)
                    && matches!(rhs, Value::String(_))
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_indexable_string_map(&c.data_type));
            }
            if let Some((col, _, kind)) = extract_json_subcolumn_for_table(table, left) {
                let rhs_ok = json_rhs_type_ok(kind, rhs_ty)
                    && match kind {
                        JsonLeafKind::String => matches!(rhs, Value::String(_)),
                        JsonLeafKind::Int64 => value_to_i128(rhs)
                            .and_then(|n| i64::try_from(n).ok())
                            .is_some(),
                        JsonLeafKind::Bool => {
                            matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
                                && value_to_i128(rhs).is_some()
                        }
                    };
                return col_indexed_in_all(col, false) && rhs_ok;
            }
            if let Some((_, lon_col, lat_col, _, _, _, _, _)) = extract_geo_distance_call(left) {
                let bounds_valid = |col: usize, lo: f64, hi: f64| -> bool {
                    let Some(col_def) = table.columns.get(col) else {
                        return false;
                    };
                    segments.iter().all(|seg| {
                        seg.meta
                            .columns
                            .iter()
                            .position(|c| {
                                c.name == col_def.name && c.data_type == col_def.data_type
                            })
                            .and_then(|seg_col| seg.load_payload_index(seg_col).ok().flatten())
                            .and_then(pidx_float_bounds)
                            .is_some_and(|(min_v, max_v)| min_v >= lo && max_v <= hi)
                    })
                };
                return matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals)
                    && is_plain_float_or_int(rhs_ty)
                    && value_to_f64(rhs).is_some_and(f64::is_finite)
                    && col_indexed_in_all(lon_col, true)
                    && col_indexed_in_all(lat_col, true)
                    && table.columns.get(lon_col).is_some_and(|c| {
                        is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                    })
                    && table.columns.get(lat_col).is_some_and(|c| {
                        is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                    })
                    && bounds_valid(lon_col, -180.0, 180.0)
                    && bounds_valid(lat_col, -90.0, 90.0);
            }
            if let Some(col) = extract_array_length_call(left) {
                return col_indexed_in_all(col, true)
                    && is_plain_integer_type(rhs_ty)
                    && value_to_i128(rhs).is_some()
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_indexable_array(&c.data_type));
            }
            if is_plain_integer_type(rhs_ty)
                && value_to_i128(rhs).is_some()
                && let Some(terms) = extract_bool_sum_terms(left)
                && terms.iter().all(|t| {
                    !table_expr_nullable(table, t) && can_evaluate_filter_inline(table, segments, t)
                })
            {
                return true;
            }
            if let Some((col, op, rhs_arith)) = extract_col_modulo_or_bitand(left) {
                if op == ArithmeticOp::Modulo && rhs_arith == 0 {
                    return false;
                }
                return col_indexed_in_all(col, true)
                    && is_plain_integer_type(rhs_ty)
                    && value_to_i128(rhs).is_some()
                    && table
                        .columns
                        .get(col)
                        .is_some_and(|c| is_plain_integer_type(&c.data_type));
            }
            false
        };
    match expr {
        EvalExpr::Literal(_) => true,
        EvalExpr::Column(c) => {
            col_indexed_in_all(*c, false)
                && col_supports_numeric_scan(*c)
                && table.columns.get(*c).is_some_and(|cd| {
                    is_integer_like(cd.data_type.remove_nullable().remove_low_cardinality())
                })
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            can_evaluate_filter_inline(table, segments, a)
                && can_evaluate_filter_inline(table, segments, b)
        }
        EvalExpr::Logic {
            op: LogicalOp::Not,
            args,
            ..
        } if args.len() == 1 => {
            !table_expr_nullable(table, &args[0])
                && can_evaluate_filter_inline(table, segments, &args[0])
        }
        EvalExpr::IsNull(inner) | EvalExpr::NotNull(inner) => {
            extract_column(inner).is_some_and(|c| {
                table
                    .columns
                    .get(c)
                    .is_some_and(|cd| !cd.data_type.is_nullable())
                    || col_indexed_in_all(c, false)
            }) || extract_json_subcolumn_for_table(table, inner)
                .is_some_and(|(c, _, _)| col_indexed_in_all(c, false))
        }
        EvalExpr::Subcolumn { .. } => extract_json_subcolumn_for_table(table, expr)
            .is_some_and(|(c, _, kind)| kind == JsonLeafKind::Bool && col_indexed_in_all(c, false)),
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            if *null_safe || !is_binary_compare(call) {
                return false;
            }
            let arg_types = call.arg_types();
            if arg_types.len() != 2 {
                return false;
            }
            can_compare(*op, left, right, &arg_types[1])
                || can_compare(flip_op(*op), right, left, &arg_types[0])
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            if !is_binary_compare(ge) || !is_binary_compare(le) {
                return false;
            }
            let (Some(low_ty), Some(high_ty)) = (ge.arg_types().get(1), le.arg_types().get(1))
            else {
                return false;
            };
            let (Some(lo_val), Some(hi_val)) = (extract_literal(low), extract_literal(high)) else {
                return false;
            };
            if *negated && (matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null)) {
                return false;
            }
            if matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null) {
                return true;
            }
            extract_column(subject).is_some_and(|c| {
                col_indexed_in_all(c, *negated)
                    && col_supports_numeric_scan(c)
                    && col_supports_ordered_str(c)
                    && table.columns.get(c).is_some_and(|cd| {
                        let inner = cd.data_type.remove_nullable().remove_low_cardinality();
                        if matches!(
                            inner,
                            DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
                        ) {
                            return false;
                        }
                        if !types_share_raw_order(&cd.data_type, low_ty)
                            || !types_share_raw_order(&cd.data_type, high_ty)
                        {
                            return false;
                        }
                        if is_float_like(inner) {
                            value_to_f64(lo_val).is_some() && value_to_f64(hi_val).is_some()
                        } else {
                            value_to_index_key(lo_val, &cd.data_type).is_some()
                                && value_to_index_key(hi_val, &cd.data_type).is_some()
                        }
                    })
            }) || extract_array_length_call(subject).is_some_and(|c| {
                col_indexed_in_all(c, true)
                    && is_plain_integer_type(low_ty)
                    && is_plain_integer_type(high_ty)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_array(&cd.data_type))
                    && value_to_i128(lo_val).is_some()
                    && value_to_i128(hi_val).is_some()
            }) || (!*negated
                && extract_json_subcolumn_for_table(table, subject).is_some_and(|(c, _, kind)| {
                    col_indexed_in_all(c, false)
                        && json_rhs_type_ok(kind, low_ty)
                        && json_rhs_type_ok(kind, high_ty)
                        && match kind {
                            JsonLeafKind::String => {
                                matches!(lo_val, Value::String(_))
                                    && matches!(hi_val, Value::String(_))
                            }
                            JsonLeafKind::Int64 => {
                                value_to_i128(lo_val)
                                    .and_then(|n| i64::try_from(n).ok())
                                    .is_some()
                                    && value_to_i128(hi_val)
                                        .and_then(|n| i64::try_from(n).ok())
                                        .is_some()
                            }
                            JsonLeafKind::Bool => false,
                        }
                }))
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            items.is_empty()
                && set.collation.is_binary()
                && (extract_column(subject).is_some_and(|c| {
                    col_indexed_in_all(c, *negated)
                        && table.columns.get(c).is_some_and(|cd| {
                            let inner = cd.data_type.remove_nullable().remove_low_cardinality();
                            !matches!(
                                inner,
                                DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
                            ) && types_share_raw_order(&cd.data_type, &set.ty)
                                && (!is_float_like(inner)
                                    || set.values.iter().all(|v| value_to_f64(v).is_some()))
                        })
                }) || extract_map_subscript(subject).is_some_and(|(c, _)| {
                    col_indexed_in_all(c, false)
                        && is_plain_string(&set.ty)
                        && table
                            .columns
                            .get(c)
                            .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
                }) || extract_array_length_call(subject).is_some_and(|c| {
                    col_indexed_in_all(c, true)
                        && is_plain_integer_type(&set.ty)
                        && table
                            .columns
                            .get(c)
                            .is_some_and(|cd| is_indexable_array(&cd.data_type))
                }) || extract_json_subcolumn_for_table(table, subject).is_some_and(
                    |(c, _, kind)| col_indexed_in_all(c, false) && json_rhs_type_ok(kind, &set.ty),
                ) || extract_case_folded_column(subject).is_some_and(|(c, _)| {
                    col_indexed_in_all(c, *negated)
                        && col_supports_ordered_str(c)
                        && is_plain_string(&set.ty)
                        && table.columns.get(c).is_some_and(|cd| {
                            matches!(
                                cd.data_type.remove_nullable().remove_low_cardinality(),
                                DataType::String
                            )
                        })
                }))
        }
        EvalExpr::Like {
            prepared: Some(_),
            kind: LikeKind::Like,
            subject,
            pattern,
            escape: None,
            ..
        } => {
            extract_column(subject)
                .or_else(|| extract_case_folded_column(subject).map(|(c, _)| c))
                .is_some_and(|c| {
                    col_indexed_in_all(c, false)
                        && table.columns.get(c).is_some_and(|cd| {
                            matches!(
                                cd.data_type.remove_nullable().remove_low_cardinality(),
                                DataType::String
                            )
                        })
                        && col_supports_ordered_str(c)
                })
                && matches!(extract_literal(pattern), Some(Value::String(_)))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, false)
                    && table.columns.get(c).is_some_and(|cd| {
                        matches!(
                            cd.data_type.remove_nullable().remove_low_cardinality(),
                            DataType::String
                        )
                    })
                    && col_supports_ordered_str(c)
            }) && matches!(extract_literal(&args[1]), Some(Value::String(_)))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains" | "array_contains_any" | "array_contains_all"
                    )
                }) =>
        {
            let name = kernel.signature().unwrap().0;
            let Some(c) = extract_column(&args[0]) else {
                return false;
            };
            if !col_indexed_in_all(c, false) {
                return false;
            }
            let Some(cd) = table.columns.get(c) else {
                return false;
            };
            if cd.data_type.is_nullable() {
                return false;
            }
            let DataType::Array(elem_ty) = cd.data_type.remove_low_cardinality() else {
                return false;
            };
            if elem_ty.is_nullable() {
                return false;
            }
            let elem_inner = elem_ty.remove_low_cardinality();
            let elem_is_int = is_integer_like(elem_inner);
            let elem_is_str = matches!(elem_inner, DataType::String);
            if !elem_is_int && !elem_is_str {
                return false;
            }
            let val_ok = |v: &Value| -> bool {
                if elem_is_str {
                    matches!(v, Value::String(_))
                } else {
                    value_to_i128(v).is_some()
                }
            };
            if name == "array_contains" {
                extract_literal(&args[1]).is_some_and(|v| matches!(v, Value::Null) || val_ok(v))
            } else {
                extract_literal_array(&args[1]).is_some_and(|vals| vals.iter().all(|v| val_ok(v)))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "map_contains_key") =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, false)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
            }) && matches!(extract_literal(&args[1]), Some(Value::String(_)))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "is_empty" | "is_not_empty")) =>
        {
            extract_column(&args[0]).is_some_and(|c| {
                col_indexed_in_all(c, true)
                    && table
                        .columns
                        .get(c)
                        .is_some_and(|cd| is_indexable_array(&cd.data_type))
            })
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _) = extract_point_in_polygon_call(expr).unwrap();
            col_indexed_in_all(lon_col, true)
                && col_indexed_in_all(lat_col, true)
                && table.columns.get(lon_col).is_some_and(|c| {
                    is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                })
                && table.columns.get(lat_col).is_some_and(|c| {
                    is_float_like(c.data_type.remove_nullable().remove_low_cardinality())
                })
        }
        _ => false,
    }
}

fn table_expr_nullable(table: &coordinator_catalog::TableDef, expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Column(c) => table
            .columns
            .get(*c)
            .is_none_or(|cd| cd.data_type.is_nullable()),
        EvalExpr::Literal(Value::Null) => true,
        EvalExpr::Literal(_) | EvalExpr::IsNull(_) | EvalExpr::NotNull(_) => false,
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains"
                            | "array_contains_any"
                            | "array_contains_all"
                            | "map_contains_key"
                    )
                }) =>
        {
            false
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "is_empty" | "is_not_empty" | "length")
                }) =>
        {
            extract_column(&args[0]).is_none_or(|c| {
                table
                    .columns
                    .get(c)
                    .is_none_or(|cd| cd.data_type.is_nullable())
            })
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _) = extract_point_in_polygon_call(expr).unwrap();
            table
                .columns
                .get(lon_col)
                .is_none_or(|cd| cd.data_type.is_nullable())
                || table
                    .columns
                    .get(lat_col)
                    .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            table_expr_nullable(table, &args[0]) || table_expr_nullable(table, &args[1])
        }
        EvalExpr::Func { .. } if extract_case_folded_column(expr).is_some() => {
            let (c, _) = extract_case_folded_column(expr).unwrap();
            table
                .columns
                .get(c)
                .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_position_call(expr).is_some() => {
            let (c, _, _) = extract_position_call(expr).unwrap();
            table
                .columns
                .get(c)
                .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_geo_distance_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _, _, _, _) = extract_geo_distance_call(expr).unwrap();
            table
                .columns
                .get(lon_col)
                .is_none_or(|cd| cd.data_type.is_nullable())
                || table
                    .columns
                    .get(lat_col)
                    .is_none_or(|cd| cd.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_map_subscript(expr).is_some() => {
            let (c, _) = extract_map_subscript(expr).unwrap();
            !table
                .columns
                .get(c)
                .is_some_and(|cd| is_indexable_string_map(&cd.data_type))
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            table_expr_nullable(table, a) || table_expr_nullable(table, b)
        }
        EvalExpr::Compare { left, right, .. } | EvalExpr::Arith { left, right, .. } => {
            table_expr_nullable(table, left) || table_expr_nullable(table, right)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            table_expr_nullable(table, subject)
                || table_expr_nullable(table, low)
                || table_expr_nullable(table, high)
        }
        EvalExpr::InList { subject, .. } => table_expr_nullable(table, subject),
        _ => true,
    }
}

/**
 * Compile and evaluate `expr` over one segment into an exact [`RoaringBitmap`] of matching
 * local `doc_id`s (still including any tombstones — caller subtracts tombstones once).
 *
 * Returns `Ok(None)` when `expr` uses an operator or column that cannot be verified inline,
 * signalling the caller to fall back cleanly to executor-side filtering.
 */
pub fn eval_filter_bitmap(
    source: &dyn SegmentFilterSource,
    expr: &EvalExpr,
) -> Result<Option<RoaringBitmap>> {
    eval_filter_with_restrict(source, expr, None)
}

fn flatten_and<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
    match expr {
        EvalExpr::And(a, b) => {
            flatten_and(a, out);
            flatten_and(b, out);
        }
        other => out.push(other),
    }
}

/** Lower cost = evaluate earlier in an `AND` conjunction. */
fn conjunct_cost(expr: &EvalExpr) -> u8 {
    match expr {
        EvalExpr::Literal(_) => 0,
        EvalExpr::Column(_) => 2,
        EvalExpr::Compare {
            op: ComparisonOp::Equals,
            left,
            right,
            ..
        } if ((extract_column(left).is_some()
            || extract_map_subscript(left).is_some()
            || matches!(left.as_ref(), EvalExpr::Subcolumn { .. }))
            && extract_literal(right).is_some())
            || ((extract_column(right).is_some()
                || extract_map_subscript(right).is_some()
                || matches!(right.as_ref(), EvalExpr::Subcolumn { .. }))
                && extract_literal(left).is_some()) =>
        {
            1
        }
        EvalExpr::InList {
            negated: false,
            items,
            ..
        } if items.is_empty() => 2,
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "array_contains" | "map_contains_key")
                }) =>
        {
            1
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "array_contains_any" | "array_contains_all")
                }) =>
        {
            2
        }
        EvalExpr::IsNull(_) | EvalExpr::NotNull(_) => 3,
        EvalExpr::Between { negated: false, .. } => 4,
        EvalExpr::Compare {
            op:
                ComparisonOp::Less
                | ComparisonOp::LessOrEquals
                | ComparisonOp::Greater
                | ComparisonOp::GreaterOrEquals,
            ..
        } => 4,
        EvalExpr::Compare {
            op: ComparisonOp::NotEquals,
            ..
        }
        | EvalExpr::InList { negated: true, .. }
        | EvalExpr::Between { negated: true, .. } => 5,
        _ => 6,
    }
}

fn eval_filter_with_restrict(
    source: &dyn SegmentFilterSource,
    expr: &EvalExpr,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    match expr {
        EvalExpr::Literal(v) => match coordinator_types::truth(v) {
            Some(true) => Ok(Some(match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            })),
            Some(false) | None => Ok(Some(RoaringBitmap::new())),
        },
        EvalExpr::Column(c) => {
            let Some((_, meta)) = source.column_meta(*c) else {
                return Ok(None);
            };
            if !is_integer_like(meta.data_type.remove_nullable().remove_low_cardinality()) {
                return Ok(None);
            }
            eval_col_compare(
                source,
                *c,
                ComparisonOp::NotEquals,
                &Value::UInt64(0),
                restrict,
            )
        }
        EvalExpr::And(_, _) => {
            let mut terms = Vec::new();
            flatten_and(expr, &mut terms);
            terms.sort_by_key(|t| conjunct_cost(t));
            let mut acc: Option<RoaringBitmap> = restrict.cloned();
            for term in terms {
                if let Some(ref cur) = acc
                    && cur.is_empty()
                {
                    return Ok(Some(RoaringBitmap::new()));
                }
                let Some(bm) = eval_filter_with_restrict(source, term, acc.as_ref())? else {
                    return Ok(None);
                };
                acc = Some(match acc {
                    Some(prev) => prev & bm,
                    None => bm,
                });
            }
            Ok(Some(acc.unwrap_or_else(|| all_docs(source.row_count()))))
        }
        EvalExpr::Or(a, b) => {
            let Some(left) = eval_filter_with_restrict(source, a, restrict)? else {
                return Ok(None);
            };
            let Some(right) = eval_filter_with_restrict(source, b, restrict)? else {
                return Ok(None);
            };
            Ok(Some(left | right))
        }
        EvalExpr::Logic {
            op: LogicalOp::Not,
            args,
            ..
        } if args.len() == 1 => {
            if expr_may_be_nullable(source, &args[0]) {
                return Ok(None);
            }
            let Some(inner) = eval_filter_with_restrict(source, &args[0], restrict)? else {
                return Ok(None);
            };
            let mut base = match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            };
            base -= inner;
            Ok(Some(base))
        }
        EvalExpr::IsNull(inner) => {
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, inner) {
                let Some((seg_col, _)) = source.column_meta(col) else {
                    return Ok(None);
                };
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
                let mut out = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                out -= present;
                return Ok(Some(out));
            }
            let Some(col) = extract_column(inner) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !meta.data_type.is_nullable() {
                return Ok(Some(RoaringBitmap::new()));
            }
            if let Some(pidx) = source.payload_index(seg_col)? {
                let nulls = pidx_nulls(pidx);
                return Ok(Some(match restrict {
                    Some(r) => r & nulls,
                    None => nulls.clone(),
                }));
            }
            Ok(None)
        }
        EvalExpr::NotNull(inner) => {
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, inner) {
                let Some((seg_col, _)) = source.column_meta(col) else {
                    return Ok(None);
                };
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
                return Ok(Some(match restrict {
                    Some(r) => r & present,
                    None => present,
                }));
            }
            let Some(col) = extract_column(inner) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !meta.data_type.is_nullable() {
                return Ok(Some(match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                }));
            }
            if let Some(pidx) = source.payload_index(seg_col)? {
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= pidx_nulls(pidx);
                return Ok(Some(base));
            }
            Ok(None)
        }
        EvalExpr::Subcolumn { .. } => {
            let Some((col, path, JsonLeafKind::Bool)) =
                extract_json_subcolumn_for_source(source, expr)
            else {
                return Ok(None);
            };
            eval_json_subcolumn_compare(
                source,
                col,
                path,
                JsonLeafKind::Bool,
                ComparisonOp::Equals,
                &Value::UInt64(1),
            )
        }
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            if *null_safe || !is_binary_compare(call) {
                return Ok(None);
            }
            let arg_types = call.arg_types();
            if arg_types.len() != 2 {
                return Ok(None);
            }
            if let Some(bm) = eval_compare(source, *op, left, right, &arg_types[1], restrict)? {
                return Ok(Some(bm));
            }
            if let Some(bm) =
                eval_compare(source, flip_op(*op), right, left, &arg_types[0], restrict)?
            {
                return Ok(Some(bm));
            }
            Ok(None)
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            if !is_binary_compare(ge) || !is_binary_compare(le) {
                return Ok(None);
            }
            let (Some(low_ty), Some(high_ty)) = (ge.arg_types().get(1), le.arg_types().get(1))
            else {
                return Ok(None);
            };
            let (Some(lo_val), Some(hi_val)) = (extract_literal(low), extract_literal(high)) else {
                return Ok(None);
            };
            if matches!(lo_val, Value::Null) || matches!(hi_val, Value::Null) {
                // Under 3-valued SQL logic, `x NOT BETWEEN NULL AND hi` is TRUE when `x > hi`
                // and `x NOT BETWEEN lo AND NULL` is TRUE when `x < lo`; fall back for negated NULL bounds.
                return Ok(if *negated {
                    None
                } else {
                    Some(RoaringBitmap::new())
                });
            }
            if !*negated
                && let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, subject)
            {
                if !json_rhs_type_ok(kind, low_ty) || !json_rhs_type_ok(kind, high_ty) {
                    return Ok(None);
                }
                return eval_json_subcolumn_range(
                    source, col, path, kind, lo_val, true, hi_val, true,
                );
            }
            if let Some(col) = extract_array_length_call(subject) {
                if !is_plain_integer_type(low_ty) || !is_plain_integer_type(high_ty) {
                    return Ok(None);
                }
                return eval_array_len_range(
                    source, col, lo_val, true, hi_val, true, *negated, restrict,
                );
            }
            let Some(col) = extract_column(subject) else {
                return Ok(None);
            };
            let Some((_, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !types_share_raw_order(&meta.data_type, low_ty)
                || !types_share_raw_order(&meta.data_type, high_ty)
            {
                return Ok(None);
            }
            let Some(mut bm) = eval_range(source, col, lo_val, true, hi_val, true, restrict)?
            else {
                return Ok(None);
            };
            if *negated {
                if expr_may_be_nullable(source, subject) {
                    return Ok(None);
                }
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= bm;
                bm = base;
            }
            Ok(Some(bm))
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } => {
            if !items.is_empty() || !set.collation.is_binary() {
                return Ok(None);
            }
            if let Some((col, is_upper)) = extract_case_folded_column(subject) {
                if !is_plain_string(&set.ty) {
                    return Ok(None);
                }
                let Some((seg_col, meta)) = source.column_meta(col) else {
                    return Ok(None);
                };
                if !matches!(
                    meta.data_type.remove_nullable().remove_low_cardinality(),
                    DataType::String
                ) {
                    return Ok(None);
                }
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let targets: Vec<&[u8]> = set
                    .values
                    .iter()
                    .filter_map(|v| match v {
                        Value::String(b) => Some(b.as_ref()),
                        _ => None,
                    })
                    .collect();
                let mut parts = Vec::new();
                for (i, k) in keys.iter().enumerate() {
                    if targets.iter().any(|t| eq_ascii_folded(k, t, is_upper)) {
                        parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                    }
                }
                let mut matched = union_bitmaps(parts);
                if *negated {
                    if meta.data_type.is_nullable() {
                        return Ok(None);
                    }
                    let mut base = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    base -= nulls;
                    base -= matched;
                    matched = base;
                }
                return Ok(Some(matched));
            }
            if let Some((col, map_key)) = extract_map_subscript(subject) {
                if !is_plain_string(&set.ty) {
                    return Ok(None);
                }
                let Some((seg_col, meta)) = source.column_meta(col) else {
                    return Ok(None);
                };
                if !is_indexable_string_map(&meta.data_type) {
                    return Ok(None);
                }
                let Some(ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                }) = source.payload_index(seg_col)?
                else {
                    return Ok(None);
                };
                let mut parts: Vec<RoaringBitmap> = Vec::with_capacity(set.values.len());
                for v in set.values.iter() {
                    if let Value::String(vb) = v {
                        let bm = lookup_map_kv_bitmap(
                            source.row_count(),
                            keys,
                            offsets,
                            blobs,
                            map_key,
                            vb.as_ref(),
                        );
                        if !bm.is_empty() {
                            parts.push(bm);
                        }
                    }
                }
                let mut matched = union_bitmaps(parts);
                if *negated {
                    let mut base = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    base -= matched;
                    matched = base;
                }
                return Ok(Some(matched));
            }
            if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, subject) {
                if !json_rhs_type_ok(kind, &set.ty) {
                    return Ok(None);
                }
                return eval_json_subcolumn_in_list(source, col, path, kind, &set.values, *negated);
            }
            if let Some(col) = extract_array_length_call(subject) {
                if !is_plain_integer_type(&set.ty) {
                    return Ok(None);
                }
                return eval_array_len_in_list(source, col, &set.values, *negated, restrict);
            }
            let Some(col) = extract_column(subject) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if matches!(
                meta.data_type.remove_nullable().remove_low_cardinality(),
                DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
            ) || !types_share_raw_order(&meta.data_type, &set.ty)
            {
                return Ok(None);
            }
            let Some(pidx) = source.payload_index(seg_col)? else {
                return Ok(None);
            };
            let mut parts: Vec<RoaringBitmap> = Vec::with_capacity(set.values.len());
            match pidx {
                ColumnPayloadIndex::InvertedInt {
                    keys,
                    offsets,
                    blobs,
                    ..
                } => {
                    for v in set.values.iter() {
                        if let Some(k) = value_to_i128(v)
                            && let Ok(idx) = keys.binary_search(&k)
                        {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
                        }
                    }
                }
                ColumnPayloadIndex::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    ..
                } => {
                    let mut uuid_buf = [0u8; 16];
                    for v in set.values.iter() {
                        if let Some(b) = value_to_bytes(v, &meta.data_type, &mut uuid_buf)
                            && let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(b))
                        {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
                        }
                    }
                }
                ColumnPayloadIndex::NumericMeta {
                    signed,
                    min,
                    max,
                    sorted_asc,
                    nulls,
                } => {
                    let mut targets: Vec<i128> = Vec::with_capacity(set.values.len());
                    for v in set.values.iter() {
                        if let Some(t) = value_to_i128(v)
                            && t >= *min
                            && t <= *max
                        {
                            targets.push(t);
                        }
                    }
                    if !targets.is_empty() {
                        let open = source.open_column(seg_col)?;
                        let Some((file, width, _)) = open.fixed_file() else {
                            return Ok(None);
                        };
                        let rows = source.row_count();
                        let mut bm = if *sorted_asc {
                            targets.sort_unstable();
                            targets.dedup();
                            binary_search_sorted_int_multi(file, width, *signed, rows, &targets)?
                        } else {
                            let target_set: std::collections::HashSet<i128> =
                                targets.into_iter().collect();
                            scan_fixed_int_in_set(
                                file,
                                width,
                                *signed,
                                rows,
                                &target_set,
                                restrict,
                            )?
                        };
                        if !nulls.is_empty() {
                            bm -= nulls;
                        }
                        if !bm.is_empty() {
                            parts.push(bm);
                        }
                    }
                }
                ColumnPayloadIndex::NumericMetaFloat { .. }
                | ColumnPayloadIndex::BinnedFloat { .. } => {
                    for v in set.values.iter() {
                        if let Some(bm) =
                            eval_col_compare(source, col, ComparisonOp::Equals, v, restrict)?
                        {
                            parts.push(bm);
                        } else {
                            return Ok(None);
                        }
                    }
                }
                ColumnPayloadIndex::SortedInt {
                    min,
                    max,
                    keys,
                    docs,
                    ..
                } => {
                    let mut bm = RoaringBitmap::new();
                    for v in set.values.iter() {
                        if let Some(t) = value_to_i128(v)
                            && t >= *min
                            && t <= *max
                        {
                            let t64 = t as i64;
                            let lo = keys.partition_point(|&k| k < t64);
                            let mut i = lo;
                            while i < keys.len() && keys[i] == t64 {
                                bm.insert(docs[i]);
                                i += 1;
                            }
                        }
                    }
                    if !bm.is_empty() {
                        parts.push(bm);
                    }
                }
                ColumnPayloadIndex::SortedHashBytes { hashes, docs, .. } => {
                    let mut bm = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    let mut uuid_buf = [0u8; 16];
                    for v in set.values.iter() {
                        if let Some(target) = value_to_bytes(v, &meta.data_type, &mut uuid_buf) {
                            lookup_sorted_hash_bytes(
                                source,
                                seg_col,
                                hashes,
                                docs,
                                target,
                                &mut open_col,
                                &mut scratch,
                                &mut bm,
                            )?;
                        }
                    }
                    if !bm.is_empty() {
                        parts.push(bm);
                    }
                }
                ColumnPayloadIndex::InvertedArray { .. } => return Ok(None),
            }
            let mut matched = union_bitmaps(parts);
            if *negated {
                if meta.data_type.is_nullable() {
                    return Ok(None);
                }
                let mut base = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                base -= matched;
                matched = base;
            }
            Ok(Some(matched))
        }
        EvalExpr::Like {
            prepared: Some(pat),
            call,
            kind: LikeKind::Like,
            subject,
            pattern,
            escape: None,
        } => {
            let Some(Value::String(pat_bytes)) = extract_literal(pattern) else {
                return Ok(None);
            };
            let (col, fold) = if let Some(c) = extract_column(subject) {
                (c, None)
            } else if let Some((c, is_upper)) = extract_case_folded_column(subject) {
                (c, Some(is_upper))
            } else {
                return Ok(None);
            };
            let Some((seg_col, _)) = source.column_meta(col) else {
                return Ok(None);
            };
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let pat_str = String::from_utf8_lossy(pat_bytes);
            let prefix = like_prefix(&pat_str, '\\').unwrap_or_default();
            let prefix_bytes = prefix.as_bytes();
            let is_pure_prefix = !prefix_bytes.is_empty()
                && pat_str
                    .strip_prefix(&prefix)
                    .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b == b'%'));
            let matched = if let Some(is_upper) = fold {
                let mut parts = Vec::new();
                if is_pure_prefix {
                    for (i, k) in keys.iter().enumerate() {
                        if starts_with_ascii_folded(k, prefix_bytes, is_upper) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                        }
                    }
                } else {
                    let mut folded = Vec::new();
                    for (i, k) in keys.iter().enumerate() {
                        folded.clear();
                        folded.extend_from_slice(k);
                        if is_upper {
                            folded.make_ascii_uppercase();
                        } else {
                            folded.make_ascii_lowercase();
                        }
                        if pat.matches(&folded) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                        }
                    }
                }
                union_bitmaps(parts)
            } else {
                let (lo, hi) = if !prefix_bytes.is_empty() {
                    let start = keys.partition_point(|k| k.as_slice() < prefix_bytes);
                    let end =
                        start + keys[start..].partition_point(|k| k.starts_with(prefix_bytes));
                    (start, end)
                } else {
                    (0, keys.len())
                };
                if is_pure_prefix {
                    union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        lo,
                        hi,
                    )
                } else {
                    let mut parts = Vec::new();
                    for (i, k) in keys[lo..hi].iter().enumerate() {
                        if pat.matches(k) {
                            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, lo + i));
                        }
                    }
                    union_bitmaps(parts)
                }
            };
            if call.source().negated {
                let mut out = match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(source.row_count()),
                };
                out -= nulls;
                out -= matched;
                Ok(Some(out))
            } else {
                Ok(Some(matched))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            let is_ends_with = kernel.signature().unwrap().0 == "ends_with";
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some(Value::String(affix)) = extract_literal(&args[1]) else {
                return Ok(None);
            };
            let Some((seg_col, _)) = source.column_meta(col) else {
                return Ok(None);
            };
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let p = affix.as_ref();
            if is_ends_with {
                if p.is_empty() {
                    let mut out = all_docs(source.row_count());
                    out -= nulls;
                    return Ok(Some(out));
                }
                let mut parts = Vec::new();
                for (i, k) in keys.iter().enumerate() {
                    if k.ends_with(p) {
                        parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                    }
                }
                Ok(Some(union_bitmaps(parts)))
            } else {
                let (lo, hi) = if p.is_empty() {
                    (0, keys.len())
                } else {
                    let start = keys.partition_point(|k| k.as_slice() < p);
                    let end = start + keys[start..].partition_point(|k| k.starts_with(p));
                    (start, end)
                };
                Ok(Some(union_index_range_smart(
                    source.row_count(),
                    nulls,
                    offsets,
                    blobs,
                    keys.len(),
                    lo,
                    hi,
                )))
            }
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains" | "array_contains_any" | "array_contains_all"
                    )
                }) =>
        {
            let name = kernel.signature().unwrap().0;
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if meta.data_type.is_nullable() {
                return Ok(None);
            }
            let DataType::Array(elem_ty) = meta.data_type.remove_low_cardinality() else {
                return Ok(None);
            };
            if elem_ty.is_nullable() {
                return Ok(None);
            }
            let Some(pidx) = source.payload_index(seg_col)? else {
                return Ok(None);
            };
            eval_array_membership(source.row_count(), pidx, name, &args[1], restrict)
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "map_contains_key") =>
        {
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let Some(Value::String(k)) = extract_literal(&args[1]) else {
                return Ok(None);
            };
            let Some((seg_col, meta)) = source.column_meta(col) else {
                return Ok(None);
            };
            if !is_indexable_string_map(&meta.data_type) {
                return Ok(None);
            }
            let Some(ColumnPayloadIndex::InvertedBytes {
                keys,
                offsets,
                blobs,
                ..
            }) = source.payload_index(seg_col)?
            else {
                return Ok(None);
            };
            let pkey = encode_map_presence_key(k.as_ref());
            let bm = match keys.binary_search_by(|item| item.as_slice().cmp(pkey.as_slice())) {
                Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
                Err(_) => RoaringBitmap::new(),
            };
            Ok(Some(bm))
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "is_empty" | "is_not_empty")) =>
        {
            let want_empty = kernel.signature().unwrap().0 == "is_empty";
            let Some(col) = extract_column(&args[0]) else {
                return Ok(None);
            };
            let op = if want_empty {
                ComparisonOp::Equals
            } else {
                ComparisonOp::NotEquals
            };
            eval_array_len_compare(source, col, op, &Value::UInt64(0), restrict)
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (kernel, lon_col, lat_col, bbox, poly_args) =
                extract_point_in_polygon_call(expr).unwrap();
            eval_point_in_polygon(source, kernel, lon_col, lat_col, bbox, &poly_args, restrict)
        }
        _ => Ok(None),
    }
}

fn pidx_nulls(pidx: &ColumnPayloadIndex) -> &RoaringBitmap {
    match pidx {
        ColumnPayloadIndex::InvertedInt { nulls, .. }
        | ColumnPayloadIndex::InvertedBytes { nulls, .. }
        | ColumnPayloadIndex::NumericMeta { nulls, .. }
        | ColumnPayloadIndex::NumericMetaFloat { nulls, .. }
        | ColumnPayloadIndex::BinnedFloat { nulls, .. }
        | ColumnPayloadIndex::SortedInt { nulls, .. }
        | ColumnPayloadIndex::SortedHashBytes { nulls, .. }
        | ColumnPayloadIndex::InvertedArray { nulls, .. } => nulls,
    }
}

fn union_bitmaps(mut parts: Vec<RoaringBitmap>) -> RoaringBitmap {
    match parts.len() {
        0 => RoaringBitmap::new(),
        1 => parts.pop().unwrap(),
        _ => parts.iter().union(),
    }
}

fn eval_compare(
    source: &dyn SegmentFilterSource,
    op: ComparisonOp,
    left: &EvalExpr,
    right: &EvalExpr,
    rhs_ty: &DataType,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some(rhs) = extract_literal(right) else {
        return Ok(None);
    };
    if matches!(rhs, Value::Null) {
        return Ok(Some(RoaringBitmap::new()));
    }
    if let Some(col) = extract_column(left) {
        let Some((_, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !types_share_raw_order(&meta.data_type, rhs_ty) {
            return Ok(None);
        }
        return eval_col_compare(source, col, op, rhs, restrict);
    }
    if let Some((col, is_upper)) = extract_case_folded_column(left)
        && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
        && is_plain_string(rhs_ty)
        && let Value::String(target) = rhs
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !matches!(
            meta.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String
        ) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let mut parts = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if eq_ascii_folded(k, target.as_ref(), is_upper) {
                parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
            }
        }
        let eq_bm = union_bitmaps(parts);
        if op == ComparisonOp::Equals {
            return Ok(Some(eq_bm));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= nulls;
        out -= eq_bm;
        return Ok(Some(out));
    }
    if let Some((col, needle, ci)) = extract_position_call(left)
        && is_plain_integer_type(rhs_ty)
        && let Some(want_present) = position_cmp_is_presence(op, rhs)
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !matches!(
            meta.data_type.remove_nullable().remove_low_cardinality(),
            DataType::String
        ) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let matched = if needle.is_empty() {
            let mut all = all_docs(source.row_count());
            all -= nulls;
            all
        } else {
            let mut parts = Vec::new();
            for (i, k) in keys.iter().enumerate() {
                if contains_bytes(k, needle, ci) {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                }
            }
            union_bitmaps(parts)
        };
        if want_present {
            return Ok(Some(matched));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= nulls;
        out -= matched;
        return Ok(Some(out));
    }
    if let Some((col, map_key)) = extract_map_subscript(left)
        && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
        && is_plain_string(rhs_ty)
        && let Value::String(target) = rhs
    {
        let Some((seg_col, meta)) = source.column_meta(col) else {
            return Ok(None);
        };
        if !is_indexable_string_map(&meta.data_type) {
            return Ok(None);
        }
        let Some(ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        }) = source.payload_index(seg_col)?
        else {
            return Ok(None);
        };
        let eq_bm = lookup_map_kv_bitmap(
            source.row_count(),
            keys,
            offsets,
            blobs,
            map_key,
            target.as_ref(),
        );
        if op == ComparisonOp::Equals {
            return Ok(Some(eq_bm));
        }
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        out -= eq_bm;
        return Ok(Some(out));
    }
    if let Some((col, path, kind)) = extract_json_subcolumn_for_source(source, left) {
        if !json_rhs_type_ok(kind, rhs_ty) {
            return Ok(None);
        }
        return eval_json_subcolumn_compare(source, col, path, kind, op, rhs);
    }
    if let Some((kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, swapped)) =
        extract_geo_distance_call(left)
        && matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals)
        && is_plain_float_or_int(rhs_ty)
        && let Some(radius) = value_to_f64(rhs)
        && radius.is_finite()
    {
        return eval_geo_radius_compare(
            source, kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, swapped, op,
            radius, restrict,
        );
    }
    if let Some((col, arith_op, divisor)) = extract_col_modulo_or_bitand(left)
        && is_plain_integer_type(rhs_ty)
        && let Some(target) = value_to_i128(rhs)
    {
        return eval_col_arith_compare(source, col, arith_op, divisor, op, target);
    }
    if let Some(col) = extract_array_length_call(left) {
        if !is_plain_integer_type(rhs_ty) {
            return Ok(None);
        }
        return eval_array_len_compare(source, col, op, rhs, restrict);
    }
    if is_plain_integer_type(rhs_ty)
        && let Some(target) = value_to_i128(rhs)
        && let Some(terms) = extract_bool_sum_terms(left)
    {
        return eval_bool_sum_compare(source, &terms, op, target, restrict);
    }
    Ok(None)
}

fn eval_col_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    op: ComparisonOp,
    rhs: &Value,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    let inner = meta.data_type.remove_nullable().remove_low_cardinality();
    if matches!(
        inner,
        DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
    ) {
        return Ok(None);
    }

    // Fast restricted scan for small candidate sets on non-nullable fixed numeric columns
    // without touching/loading the payload index at all!
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
        && !meta.data_type.is_nullable()
        && op != ComparisonOp::Equals
        && (is_integer_like(inner) || is_float_like(inner))
        && let Ok(open) = source.open_column(seg_col)
        && let Some((file, width, _)) = open.fixed_file()
    {
        if is_float_like(inner)
            && let Some(target) = value_to_f64(rhs)
        {
            return Ok(Some(filter_restricted_float_compare(
                file, width, r, op, target,
            )?));
        } else if is_integer_like(inner)
            && let Some(target) = value_to_i128(rhs)
        {
            return Ok(Some(filter_restricted_int_compare(
                file,
                width,
                is_signed_int(inner),
                r,
                op,
                target,
            )?));
        }
    }

    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };

    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => match keys.binary_search(&target) {
                    Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
                    Err(_) => Ok(Some(RoaringBitmap::new())),
                },
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if let Ok(idx) = keys.binary_search(&target) {
                        out -= ColumnPayloadIndex::decode_blob(offsets, blobs, idx);
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    let end = keys.partition_point(|&k| k < target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    let end = keys.partition_point(|&k| k <= target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::Greater => {
                    let start = keys.partition_point(|&k| k <= target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    let start = keys.partition_point(|&k| k < target);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
            }
        }
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let mut uuid_buf = [0u8; 16];
            let Some(t) = value_to_bytes(rhs, &meta.data_type, &mut uuid_buf) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => match keys.binary_search_by(|k| k.as_slice().cmp(t)) {
                    Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
                    Err(_) => Ok(Some(RoaringBitmap::new())),
                },
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(t)) {
                        out -= ColumnPayloadIndex::decode_blob(offsets, blobs, idx);
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    let end = keys.partition_point(|k| k.as_slice() < t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    let end = keys.partition_point(|k| k.as_slice() <= t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        0,
                        end,
                    )))
                }
                ComparisonOp::Greater => {
                    let start = keys.partition_point(|k| k.as_slice() <= t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    let start = keys.partition_point(|k| k.as_slice() < t);
                    Ok(Some(union_index_range_smart(
                        source.row_count(),
                        nulls,
                        offsets,
                        blobs,
                        keys.len(),
                        start,
                        keys.len(),
                    )))
                }
            }
        }
        ColumnPayloadIndex::NumericMeta {
            signed,
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals if target < *min || target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target <= *min => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::LessOrEquals if target < *min => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Greater if target >= *max => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::GreaterOrEquals if target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target > *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::LessOrEquals if target >= *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::Greater if target < *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::GreaterOrEquals if target <= *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                _ => {}
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                binary_search_sorted_int(file, width, *signed, rows, op, target)?
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_int_compare(file, width, *signed, r, op, target)?
            } else {
                scan_fixed_int_compare(file, width, *signed, rows, op, target)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::BinnedFloat {
            min,
            max,
            bucket_mins,
            bucket_maxs,
            offsets,
            blobs,
            nulls,
        } => {
            let Some(target) = value_to_f64(rhs) else {
                return Ok(None);
            };
            if target.is_nan() {
                // IEEE-754 and SQL `CompareKernel` evaluate `x != NaN` as true for every non-NULL row.
                return Ok(Some(if op == ComparisonOp::NotEquals {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out
                } else {
                    RoaringBitmap::new()
                }));
            }
            match op {
                ComparisonOp::Equals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    target,
                    true,
                    target,
                    true,
                    restrict,
                ),
                ComparisonOp::NotEquals => {
                    let Some(eq_bm) = eval_binned_float_range(
                        source,
                        seg_col,
                        *min,
                        *max,
                        bucket_mins,
                        bucket_maxs,
                        offsets,
                        blobs,
                        nulls,
                        target,
                        true,
                        target,
                        true,
                        restrict,
                    )?
                    else {
                        return Ok(None);
                    };
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out -= eq_bm;
                    Ok(Some(out))
                }
                ComparisonOp::Less | ComparisonOp::LessOrEquals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    f64::NEG_INFINITY,
                    true,
                    target,
                    op == ComparisonOp::LessOrEquals,
                    restrict,
                ),
                ComparisonOp::Greater | ComparisonOp::GreaterOrEquals => eval_binned_float_range(
                    source,
                    seg_col,
                    *min,
                    *max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                    target,
                    op == ComparisonOp::GreaterOrEquals,
                    f64::INFINITY,
                    true,
                    restrict,
                ),
            }
        }
        ColumnPayloadIndex::NumericMetaFloat {
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let Some(target) = value_to_f64(rhs) else {
                return Ok(None);
            };
            if target.is_nan() {
                // IEEE-754 and SQL `CompareKernel` evaluate `x != NaN` as true for every non-NULL row.
                return Ok(Some(if op == ComparisonOp::NotEquals {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out
                } else {
                    RoaringBitmap::new()
                }));
            }
            match op {
                ComparisonOp::Equals if target < *min || target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target <= *min => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::LessOrEquals if target < *min => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Greater if target >= *max => return Ok(Some(RoaringBitmap::new())),
                ComparisonOp::GreaterOrEquals if target > *max => {
                    return Ok(Some(RoaringBitmap::new()));
                }
                ComparisonOp::Less if target > *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::LessOrEquals if target >= *max => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::Greater if target < *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                ComparisonOp::GreaterOrEquals if target <= *min => {
                    let mut all = all_docs(source.row_count());
                    all -= nulls;
                    return Ok(Some(all));
                }
                _ => {}
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                binary_search_sorted_float(file, width, rows, op, target)?
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_float_compare(file, width, r, op, target)?
            } else {
                scan_fixed_float_compare(file, width, rows, op, target)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::SortedInt {
            min,
            max,
            keys,
            docs,
            nulls,
            ..
        } => {
            let Some(target) = value_to_i128(rhs) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => {
                    if target < *min || target > *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    let t64 = target as i64;
                    let lo = keys.partition_point(|&k| k < t64);
                    let mut out = RoaringBitmap::new();
                    let mut i = lo;
                    while i < keys.len() && keys[i] == t64 {
                        out.insert(docs[i]);
                        i += 1;
                    }
                    Ok(Some(out))
                }
                ComparisonOp::NotEquals => {
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    if target >= *min && target <= *max {
                        let t64 = target as i64;
                        let lo = keys.partition_point(|&k| k < t64);
                        let mut i = lo;
                        while i < keys.len() && keys[i] == t64 {
                            out.remove(docs[i]);
                            i += 1;
                        }
                    }
                    Ok(Some(out))
                }
                ComparisonOp::Less => {
                    if target <= *min {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target > *max {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let end = keys.partition_point(|&k| k < target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        0,
                        end,
                        restrict,
                    )))
                }
                ComparisonOp::LessOrEquals => {
                    if target < *min {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target >= *max {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let end = keys.partition_point(|&k| k <= target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        0,
                        end,
                        restrict,
                    )))
                }
                ComparisonOp::Greater => {
                    if target >= *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target < *min {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let start = keys.partition_point(|&k| k <= target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        start,
                        docs.len(),
                        restrict,
                    )))
                }
                ComparisonOp::GreaterOrEquals => {
                    if target > *max {
                        return Ok(Some(RoaringBitmap::new()));
                    }
                    if target <= *min {
                        let mut out = all_docs(source.row_count());
                        out -= nulls;
                        return Ok(Some(out));
                    }
                    let start = keys.partition_point(|&k| k < target as i64);
                    Ok(Some(sorted_docs_range_smart(
                        source.row_count(),
                        nulls,
                        docs,
                        start,
                        docs.len(),
                        restrict,
                    )))
                }
            }
        }
        ColumnPayloadIndex::SortedHashBytes {
            hashes,
            docs,
            nulls,
        } => {
            let mut uuid_buf = [0u8; 16];
            let Some(target) = value_to_bytes(rhs, &meta.data_type, &mut uuid_buf) else {
                return Ok(None);
            };
            match op {
                ComparisonOp::Equals => {
                    let mut out = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    lookup_sorted_hash_bytes(
                        source,
                        seg_col,
                        hashes,
                        docs,
                        target,
                        &mut open_col,
                        &mut scratch,
                        &mut out,
                    )?;
                    Ok(Some(out))
                }
                ComparisonOp::NotEquals => {
                    let mut eq_bm = RoaringBitmap::new();
                    let mut scratch = Vec::new();
                    let mut open_col = None;
                    lookup_sorted_hash_bytes(
                        source,
                        seg_col,
                        hashes,
                        docs,
                        target,
                        &mut open_col,
                        &mut scratch,
                        &mut eq_bm,
                    )?;
                    let mut out = match restrict {
                        Some(r) => r.clone(),
                        None => all_docs(source.row_count()),
                    };
                    out -= nulls;
                    out -= eq_bm;
                    Ok(Some(out))
                }
                _ => Ok(None),
            }
        }
        ColumnPayloadIndex::InvertedArray { .. } => Ok(None),
    }
}

fn union_index_range(offsets: &[u32], blobs: &[u8], start: usize, end: usize) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    if end - start == 1 {
        return ColumnPayloadIndex::decode_blob(offsets, blobs, start);
    }
    let parts: Vec<RoaringBitmap> = (start..end)
        .map(|i| ColumnPayloadIndex::decode_blob(offsets, blobs, i))
        .collect();
    parts.iter().union()
}

/**
 * Complement-aware range union over an inverted index: when `[start, end)` covers more than
 * half of `total_keys`, subtracts the smaller excluded key set from `all_docs - nulls`
 * instead of decoding and unioning hundreds of included bitmaps.
 */
fn union_index_range_smart(
    row_count: u32,
    nulls: &RoaringBitmap,
    offsets: &[u32],
    blobs: &[u8],
    total_keys: usize,
    start: usize,
    end: usize,
) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    let included = end - start;
    let excluded = total_keys.saturating_sub(included);
    if included > excluded && total_keys >= 4 {
        let mut out = all_docs(row_count);
        if !nulls.is_empty() {
            out -= nulls;
        }
        if excluded > 0 {
            let excl_parts: Vec<RoaringBitmap> = (0..start)
                .chain(end..total_keys)
                .map(|i| ColumnPayloadIndex::decode_blob(offsets, blobs, i))
                .collect();
            out -= excl_parts.iter().union();
        }
        return out;
    }
    union_index_range(offsets, blobs, start, end)
}

fn eval_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    lo: &Value,
    lo_inc: bool,
    hi: &Value,
    hi_inc: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    let inner = meta.data_type.remove_nullable().remove_low_cardinality();
    if matches!(
        inner,
        DataType::Array(_) | DataType::Map(_) | DataType::Json(_)
    ) {
        return Ok(None);
    }

    // Fast path for compound `AND` filters (e.g. `tenant_id = X AND price BETWEEN 100 AND 800`):
    // when an earlier conjunct already narrowed candidates to <= 2048 rows, filter those rows
    // directly from `col_<i>.bin` WITHOUT even opening `pidx_<i>.bin` or unioning hundreds of bitmaps!
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
        && !meta.data_type.is_nullable()
        && (is_integer_like(inner) || (is_float_like(inner) && r.len() <= 64))
        && let Ok(open) = source.open_column(seg_col)
        && let Some((file, width, _)) = open.fixed_file()
    {
        if is_float_like(inner)
            && let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi))
        {
            if lo_f.is_nan() || hi_f.is_nan() || lo_f > hi_f {
                return Ok(Some(RoaringBitmap::new()));
            }
            return Ok(Some(filter_restricted_float_range(
                file, width, r, lo_f, lo_inc, hi_f, hi_inc,
            )?));
        } else if is_integer_like(inner)
            && let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi))
        {
            if lo_i > hi_i {
                return Ok(Some(RoaringBitmap::new()));
            }
            return Ok(Some(filter_restricted_int_range(
                file,
                width,
                is_signed_int(inner),
                r,
                lo_i,
                lo_inc,
                hi_i,
                hi_inc,
            )?));
        }
    }

    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };

    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if lo_inc {
                keys.partition_point(|&k| k < lo_i)
            } else {
                keys.partition_point(|&k| k <= lo_i)
            };
            let end = if hi_inc {
                keys.partition_point(|&k| k <= hi_i)
            } else {
                keys.partition_point(|&k| k < hi_i)
            };
            Ok(Some(union_index_range_smart(
                source.row_count(),
                nulls,
                offsets,
                blobs,
                keys.len(),
                start,
                end,
            )))
        }
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            nulls,
        } => {
            let mut lo_uuid = [0u8; 16];
            let mut hi_uuid = [0u8; 16];
            let (Some(lo_b), Some(hi_b)) = (
                value_to_bytes(lo, &meta.data_type, &mut lo_uuid),
                value_to_bytes(hi, &meta.data_type, &mut hi_uuid),
            ) else {
                return Ok(None);
            };
            if lo_b > hi_b {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if lo_inc {
                keys.partition_point(|k| k.as_slice() < lo_b)
            } else {
                keys.partition_point(|k| k.as_slice() <= lo_b)
            };
            let end = if hi_inc {
                keys.partition_point(|k| k.as_slice() <= hi_b)
            } else {
                keys.partition_point(|k| k.as_slice() < hi_b)
            };
            Ok(Some(union_index_range_smart(
                source.row_count(),
                nulls,
                offsets,
                blobs,
                keys.len(),
                start,
                end,
            )))
        }
        ColumnPayloadIndex::NumericMeta {
            signed,
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i || hi_i < *min || lo_i > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            if ((lo_inc && lo_i <= *min) || (!lo_inc && lo_i < *min))
                && ((hi_inc && hi_i >= *max) || (!hi_inc && hi_i > *max))
            {
                let mut all = all_docs(source.row_count());
                if !nulls.is_empty() {
                    all -= nulls;
                }
                return Ok(Some(all));
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                let start = lower_bound_int(file, width, *signed, rows, lo_i, !lo_inc)?;
                let end = lower_bound_int(file, width, *signed, rows, hi_i, hi_inc)?;
                let mut bm = RoaringBitmap::new();
                if start < end {
                    bm.insert_range(start..end);
                }
                bm
            } else {
                scan_fixed_int_range(file, width, *signed, rows, lo_i, lo_inc, hi_i, hi_inc)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::BinnedFloat {
            min,
            max,
            bucket_mins,
            bucket_maxs,
            offsets,
            blobs,
            nulls,
        } => {
            let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi)) else {
                return Ok(None);
            };
            eval_binned_float_range(
                source,
                seg_col,
                *min,
                *max,
                bucket_mins,
                bucket_maxs,
                offsets,
                blobs,
                nulls,
                lo_f,
                lo_inc,
                hi_f,
                hi_inc,
                restrict,
            )
        }
        ColumnPayloadIndex::NumericMetaFloat {
            min,
            max,
            sorted_asc,
            nulls,
        } => {
            let (Some(lo_f), Some(hi_f)) = (value_to_f64(lo), value_to_f64(hi)) else {
                return Ok(None);
            };
            if lo_f.is_nan() || hi_f.is_nan() || lo_f > hi_f || hi_f < *min || lo_f > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let mut bm = if *sorted_asc {
                let start = lower_bound_float(file, width, rows, lo_f, !lo_inc)?;
                let end = lower_bound_float(file, width, rows, hi_f, hi_inc)?;
                let mut bm = RoaringBitmap::new();
                if start < end {
                    bm.insert_range(start..end);
                }
                bm
            } else if let Some(r) = restrict
                && r.len() <= RESTRICTED_SCAN_LIMIT
                && nulls.is_empty()
            {
                filter_restricted_float_range(file, width, r, lo_f, lo_inc, hi_f, hi_inc)?
            } else {
                scan_fixed_float_range(file, width, rows, lo_f, lo_inc, hi_f, hi_inc)?
            };
            if !nulls.is_empty() {
                bm -= nulls;
            }
            Ok(Some(bm))
        }
        ColumnPayloadIndex::SortedInt {
            min,
            max,
            keys,
            docs,
            nulls,
            ..
        } => {
            let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo), value_to_i128(hi)) else {
                return Ok(None);
            };
            if lo_i > hi_i || hi_i < *min || lo_i > *max {
                return Ok(Some(RoaringBitmap::new()));
            }
            if ((lo_inc && lo_i <= *min) || (!lo_inc && lo_i < *min))
                && ((hi_inc && hi_i >= *max) || (!hi_inc && hi_i > *max))
            {
                let mut all = all_docs(source.row_count());
                if !nulls.is_empty() {
                    all -= nulls;
                }
                return Ok(Some(all));
            }
            let start = if lo_i < *min {
                0
            } else if lo_inc {
                keys.partition_point(|&k| k < lo_i as i64)
            } else {
                keys.partition_point(|&k| k <= lo_i as i64)
            };
            let end = if hi_i > *max {
                keys.len()
            } else if hi_inc {
                keys.partition_point(|&k| k <= hi_i as i64)
            } else {
                keys.partition_point(|&k| k < hi_i as i64)
            };
            Ok(Some(sorted_docs_range_smart(
                source.row_count(),
                nulls,
                docs,
                start,
                end,
                restrict,
            )))
        }
        ColumnPayloadIndex::SortedHashBytes { .. } | ColumnPayloadIndex::InvertedArray { .. } => {
            Ok(None)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_binned_float_range(
    source: &dyn SegmentFilterSource,
    seg_col: usize,
    min: f64,
    max: f64,
    bucket_mins: &[f64],
    bucket_maxs: &[f64],
    offsets: &[u32],
    blobs: &[u8],
    nulls: &RoaringBitmap,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    if lo.is_nan()
        || hi.is_nan()
        || lo > hi
        || (lo == hi && (!lo_inc || !hi_inc))
        || hi < min
        || (hi == min && !hi_inc)
        || lo > max
        || (lo == max && !lo_inc)
    {
        return Ok(Some(RoaringBitmap::new()));
    }
    let lo_covers_all = lo < min || (lo == min && lo_inc);
    let hi_covers_all = hi > max || (hi == max && hi_inc);
    if lo_covers_all && hi_covers_all {
        let mut out = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        if !nulls.is_empty() {
            out -= nulls;
        }
        return Ok(Some(out));
    }

    let mut interior_parts: Vec<RoaringBitmap> = Vec::new();
    let mut boundary_parts: Vec<RoaringBitmap> = Vec::new();
    for b in 0..bucket_mins.len() {
        let bmin = bucket_mins[b];
        let bmax = bucket_maxs[b];
        if bmax < lo || (bmax == lo && !lo_inc) || bmin > hi || (bmin == hi && !hi_inc) {
            continue;
        }
        let ok_lo = bmin > lo || (bmin == lo && lo_inc);
        let ok_hi = bmax < hi || (bmax == hi && hi_inc);
        if ok_lo && ok_hi {
            interior_parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        } else {
            boundary_parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        }
    }

    let mut out = union_bitmaps(interior_parts);
    if let Some(r) = restrict {
        out &= r;
    }
    if !boundary_parts.is_empty() {
        let mut boundary = union_bitmaps(boundary_parts);
        if let Some(r) = restrict {
            boundary &= r;
        }
        if !boundary.is_empty() {
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let verified =
                filter_restricted_float_range(file, width, &boundary, lo, lo_inc, hi, hi_inc)?;
            out |= verified;
        }
    }
    if !nulls.is_empty() {
        out -= nulls;
    }
    Ok(Some(out))
}

fn eval_col_arith_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    arith_op: ArithmeticOp,
    rhs_arith: i128,
    cmp_op: ComparisonOp,
    target: i128,
) -> Result<Option<RoaringBitmap>> {
    if arith_op == ArithmeticOp::Modulo && rhs_arith == 0 {
        return Ok(None);
    }
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_plain_integer_type(&meta.data_type) {
        return Ok(None);
    }
    let Some(pidx) = source.payload_index(seg_col)? else {
        return Ok(None);
    };
    match pidx {
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let mut parts = Vec::new();
            for (i, &v) in keys.iter().enumerate() {
                let computed = match arith_op {
                    ArithmeticOp::Modulo => v % rhs_arith,
                    ArithmeticOp::BitAnd => v & rhs_arith,
                    _ => return Ok(None),
                };
                if cmp_i128(computed, cmp_op, target) {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, i));
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        ColumnPayloadIndex::NumericMeta { signed, nulls, .. }
        | ColumnPayloadIndex::SortedInt { signed, nulls, .. } => {
            if !nulls.is_empty() {
                return Ok(None);
            }
            let open = source.open_column(seg_col)?;
            let Some((file, width, _)) = open.fixed_file() else {
                return Ok(None);
            };
            let rows = source.row_count();
            let bm = scan_fixed_int_arith_compare(
                file, width, *signed, rows, arith_op, rhs_arith, cmp_op, target,
            )?;
            Ok(Some(bm))
        }
        ColumnPayloadIndex::InvertedBytes { .. }
        | ColumnPayloadIndex::NumericMetaFloat { .. }
        | ColumnPayloadIndex::BinnedFloat { .. }
        | ColumnPayloadIndex::SortedHashBytes { .. }
        | ColumnPayloadIndex::InvertedArray { .. } => Ok(None),
    }
}

fn filter_restricted_int_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    restrict: &RoaringBitmap,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    if restrict.is_empty() {
        return Ok(out);
    }
    let min_doc = restrict.min().unwrap();
    let max_doc = restrict.max().unwrap();
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_int_le(&buf[off..off + width], signed);
            if cmp_i128(v, op, target) {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 16];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        if cmp_i128(v, op, target) {
            out.insert(doc);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn filter_restricted_int_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    restrict: &RoaringBitmap,
    lo: i128,
    lo_inc: bool,
    hi: i128,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    if restrict.is_empty() {
        return Ok(out);
    }
    let min_doc = restrict.min().unwrap();
    let max_doc = restrict.max().unwrap();
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_int_le(&buf[off..off + width], signed);
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 16];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        let ok_lo = if lo_inc { v >= lo } else { v > lo };
        let ok_hi = if hi_inc { v <= hi } else { v < hi };
        if ok_lo && ok_hi {
            out.insert(doc);
        }
    }
    Ok(out)
}

fn filter_restricted_float_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    restrict: &RoaringBitmap,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    if restrict.is_empty() {
        return Ok(out);
    }
    let min_doc = restrict.min().unwrap();
    let max_doc = restrict.max().unwrap();
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_float_le(&buf[off..off + width]);
            if cmp_f64(v, op, target) {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 8];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        if cmp_f64(v, op, target) {
            out.insert(doc);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn filter_restricted_float_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    restrict: &RoaringBitmap,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    if restrict.is_empty() {
        return Ok(out);
    }
    let min_doc = restrict.min().unwrap();
    let max_doc = restrict.max().unwrap();
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        if width == 8 && lo_inc && hi_inc {
            for doc in restrict.iter() {
                let off = ((doc - min_doc) as usize) * 8;
                let v = f64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
                if v >= lo && v <= hi {
                    out.insert(doc);
                }
            }
            return Ok(out);
        }
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_float_le(&buf[off..off + width]);
            if !v.is_nan() {
                let ok_lo = if lo_inc { v >= lo } else { v > lo };
                let ok_hi = if hi_inc { v <= hi } else { v < hi };
                if ok_lo && ok_hi {
                    out.insert(doc);
                }
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 8];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        if !v.is_nan() {
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                out.insert(doc);
            }
        }
    }
    Ok(out)
}

/** Fast O(log N) binary search on a sorted fixed-width integer disk column. */
fn binary_search_sorted_int(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    match op {
        ComparisonOp::Equals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo < hi {
                bm.insert_range(lo..hi);
            }
        }
        ComparisonOp::NotEquals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo > 0 {
                bm.insert_range(0..lo);
            }
            if hi < rows {
                bm.insert_range(hi..rows);
            }
        }
        ComparisonOp::Less => {
            let hi = lower_bound_int(file, width, signed, rows, target, false)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::LessOrEquals => {
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::Greater => {
            let lo = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
        ComparisonOp::GreaterOrEquals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
    }
    Ok(bm)
}

fn lower_bound_int(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    target: i128,
    upper: bool,
) -> Result<u32> {
    let mut lo = 0u32;
    let mut hi = rows;
    let mut buf = [0u8; 16];
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        file.read_exact_at(&mut buf[..width], u64::from(mid) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        let go_right = if upper { v <= target } else { v < target };
        if go_right {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

fn binary_search_sorted_float(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    match op {
        ComparisonOp::Equals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if lo < hi {
                bm.insert_range(lo..hi);
            }
        }
        ComparisonOp::NotEquals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if lo > 0 {
                bm.insert_range(0..lo);
            }
            if hi < rows {
                bm.insert_range(hi..rows);
            }
        }
        ComparisonOp::Less => {
            let hi = lower_bound_float(file, width, rows, target, false)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::LessOrEquals => {
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::Greater => {
            let lo = lower_bound_float(file, width, rows, target, true)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
        ComparisonOp::GreaterOrEquals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
    }
    Ok(bm)
}

fn lower_bound_float(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    target: f64,
    upper: bool,
) -> Result<u32> {
    let mut lo = 0u32;
    let mut hi = rows;
    let mut buf = [0u8; 8];
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        file.read_exact_at(&mut buf[..width], u64::from(mid) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        let go_right = if upper { v <= target } else { v < target };
        if go_right {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

fn scan_fixed_int_in_set(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    targets: &std::collections::HashSet<i128>,
    restrict: Option<&RoaringBitmap>,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    if targets.is_empty() || rows == 0 {
        return Ok(bm);
    }
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
    {
        if r.is_empty() {
            return Ok(bm);
        }
        let min_doc = r.min().unwrap();
        let max_doc = r.max().unwrap();
        let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
        if r.len() >= 16 && span_bytes <= (2 << 20) {
            let mut buf = vec![0u8; span_bytes];
            file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
            for doc in r.iter() {
                let off = ((doc - min_doc) as usize) * width;
                let v = decode_int_le(&buf[off..off + width], signed);
                if targets.contains(&v) {
                    bm.insert(doc);
                }
            }
            return Ok(bm);
        }
        let mut buf = [0u8; 16];
        for doc in r.iter() {
            file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
            let v = decode_int_le(&buf[..width], signed);
            if targets.contains(&v) {
                bm.insert(doc);
            }
        }
        return Ok(bm);
    }
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            if targets.contains(&v) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

/**
 * Multi-key lookup on a sorted fixed-width integer disk column:
 * - For compact columns (`<= 256 KiB`) with `>= 4` targets: 1 bulk `pread` + in-RAM binary searches.
 * - Otherwise: per-target `O(log N)` binary searches with monotonic `lo` advancing.
 */
fn binary_search_sorted_int_multi(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    sorted_targets: &[i128],
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    if sorted_targets.is_empty() || rows == 0 {
        return Ok(bm);
    }
    let total_bytes = (rows as usize).saturating_mul(width);
    if sorted_targets.len() >= 4 && total_bytes <= (256 << 10) {
        let mut buf = vec![0u8; total_bytes];
        file.read_exact_at(&mut buf, 0)?;
        let n = rows as usize;
        let mut base_lo = 0usize;
        for &target in sorted_targets {
            let mut lo = base_lo;
            let mut hi = n;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let v = decode_int_le(&buf[mid * width..(mid + 1) * width], signed);
                if v < target {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let start = lo;
            while lo < n && decode_int_le(&buf[lo * width..(lo + 1) * width], signed) == target {
                lo += 1;
            }
            if start < lo {
                bm.insert_range((start as u32)..(lo as u32));
            }
            base_lo = lo;
            if base_lo >= n {
                break;
            }
        }
        return Ok(bm);
    }
    for &t in sorted_targets {
        bm |= binary_search_sorted_int(file, width, signed, rows, ComparisonOp::Equals, t)?;
    }
    Ok(bm)
}

fn scan_fixed_int_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            if cmp_i128(v, op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[allow(clippy::too_many_arguments)]
fn scan_fixed_int_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    lo: i128,
    lo_inc: bool,
    hi: i128,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

fn scan_fixed_float_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_float_le(&buf[i * width..(i + 1) * width]);
            if cmp_f64(v, op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[allow(clippy::too_many_arguments)]
fn scan_fixed_float_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    if width == 8 && lo_inc && hi_inc {
        while start < rows {
            let count = ((rows - start) as usize).min(CHUNK_ROWS);
            let byte_len = count * 8;
            file.read_exact_at(&mut buf[..byte_len], u64::from(start) * 8)?;
            for (i, chunk) in buf[..byte_len].as_chunks::<8>().0.iter().enumerate() {
                let v = f64::from_le_bytes(*chunk);
                if v >= lo && v <= hi {
                    bm.insert(start + i as u32);
                }
            }
            start += count as u32;
        }
        return Ok(bm);
    }
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_float_le(&buf[i * width..(i + 1) * width]);
            if !v.is_nan() {
                let ok_lo = if lo_inc { v >= lo } else { v > lo };
                let ok_hi = if hi_inc { v <= hi } else { v < hi };
                if ok_lo && ok_hi {
                    bm.insert(start + i as u32);
                }
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

/**
 * Tight unboxed chunked scan for `col % d <op> target` and `col & mask <op> target` on
 * high-cardinality fixed-width integer columns (with power-of-two bitmask fast path).
 */
#[allow(clippy::too_many_arguments)]
fn scan_fixed_int_arith_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    arith_op: ArithmeticOp,
    rhs: i128,
    cmp_op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;

    if !signed
        && width == 8
        && arith_op == ArithmeticOp::Modulo
        && cmp_op == ComparisonOp::Equals
        && let (Ok(rhs_u64), Ok(rem)) = (u64::try_from(rhs), u64::try_from(target))
        && rhs_u64 > 0
        && rhs_u64.is_power_of_two()
    {
        let mask = rhs_u64 - 1;
        while start < rows {
            let count = ((rows - start) as usize).min(CHUNK_ROWS);
            let byte_len = count * 8;
            file.read_exact_at(&mut buf[..byte_len], u64::from(start) * 8)?;
            for (i, chunk) in buf[..byte_len].as_chunks::<8>().0.iter().enumerate() {
                let v = u64::from_le_bytes(*chunk);
                if (v & mask) == rem {
                    bm.insert(start + i as u32);
                }
            }
            start += count as u32;
        }
        return Ok(bm);
    }

    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            let computed = match arith_op {
                ArithmeticOp::Modulo => v % rhs,
                ArithmeticOp::BitAnd => v & rhs,
                _ => unreachable!(),
            };
            if cmp_i128(computed, cmp_op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[inline]
fn decode_int_le(bytes: &[u8], signed: bool) -> i128 {
    match (bytes.len(), signed) {
        (1, false) => bytes[0] as i128,
        (1, true) => (bytes[0] as i8) as i128,
        (2, false) => u16::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (2, true) => i16::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (4, false) => u32::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (4, true) => i32::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (8, false) => u64::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (8, true) => i64::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (16, false) => u128::from_le_bytes(bytes.try_into().unwrap()) as i128,
        (16, true) => i128::from_le_bytes(bytes.try_into().unwrap()),
        _ => 0,
    }
}

#[inline]
fn decode_float_le(bytes: &[u8]) -> f64 {
    match bytes.len() {
        4 => f32::from_le_bytes(bytes.try_into().unwrap()) as f64,
        8 => f64::from_le_bytes(bytes.try_into().unwrap()),
        _ => f64::NAN,
    }
}

fn expr_may_be_nullable(source: &dyn SegmentFilterSource, expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Column(c) => source
            .column_meta(*c)
            .is_none_or(|(_, m)| m.data_type.is_nullable()),
        EvalExpr::Literal(Value::Null) => true,
        EvalExpr::Literal(_) | EvalExpr::IsNull(_) | EvalExpr::NotNull(_) => false,
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(
                        name,
                        "array_contains"
                            | "array_contains_any"
                            | "array_contains_all"
                            | "map_contains_key"
                    )
                }) =>
        {
            false
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 1
                && kernel.signature().is_some_and(|(name, _, _)| {
                    matches!(name, "is_empty" | "is_not_empty" | "length")
                }) =>
        {
            extract_column(&args[0]).is_none_or(|c| {
                source
                    .column_meta(c)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
            })
        }
        EvalExpr::Func { .. } if extract_point_in_polygon_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _) = extract_point_in_polygon_call(expr).unwrap();
            source
                .column_meta(lon_col)
                .is_none_or(|(_, m)| m.data_type.is_nullable())
                || source
                    .column_meta(lat_col)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| matches!(name, "starts_with" | "ends_with")) =>
        {
            expr_may_be_nullable(source, &args[0]) || expr_may_be_nullable(source, &args[1])
        }
        EvalExpr::Func { .. } if extract_case_folded_column(expr).is_some() => {
            let (c, _) = extract_case_folded_column(expr).unwrap();
            source
                .column_meta(c)
                .is_none_or(|(_, m)| m.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_position_call(expr).is_some() => {
            let (c, _, _) = extract_position_call(expr).unwrap();
            source
                .column_meta(c)
                .is_none_or(|(_, m)| m.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_geo_distance_call(expr).is_some() => {
            let (_, lon_col, lat_col, _, _, _, _, _) = extract_geo_distance_call(expr).unwrap();
            source
                .column_meta(lon_col)
                .is_none_or(|(_, m)| m.data_type.is_nullable())
                || source
                    .column_meta(lat_col)
                    .is_none_or(|(_, m)| m.data_type.is_nullable())
        }
        EvalExpr::Func { .. } if extract_map_subscript(expr).is_some() => {
            let (c, _) = extract_map_subscript(expr).unwrap();
            !source
                .column_meta(c)
                .is_some_and(|(_, m)| is_indexable_string_map(&m.data_type))
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            expr_may_be_nullable(source, a) || expr_may_be_nullable(source, b)
        }
        EvalExpr::Compare { left, right, .. } | EvalExpr::Arith { left, right, .. } => {
            expr_may_be_nullable(source, left) || expr_may_be_nullable(source, right)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            expr_may_be_nullable(source, subject)
                || expr_may_be_nullable(source, low)
                || expr_may_be_nullable(source, high)
        }
        EvalExpr::InList { subject, .. } => expr_may_be_nullable(source, subject),
        _ => true,
    }
}

fn extract_column(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(c) => Some(*c),
        _ => None,
    }
}

fn extract_literal(expr: &EvalExpr) -> Option<&Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v),
        _ => None,
    }
}

/** Match `lower(col)` (`false`) or `upper(col)` (`true`). */
fn extract_case_folded_column(expr: &EvalExpr) -> Option<(usize, bool)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 1 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    let is_upper = match name {
        "lower" => false,
        "upper" => true,
        _ => return None,
    };
    Some((extract_column(&args[0])?, is_upper))
}

/** Match `position(col, 'needle')` or `position_case_insensitive(col, 'needle')`. */
fn extract_position_call(expr: &EvalExpr) -> Option<(usize, &[u8], bool)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 2 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    let ci = match name {
        "position" | "position_utf8" => false,
        "position_case_insensitive" => true,
        _ => return None,
    };
    let col = extract_column(&args[0])?;
    let Value::String(needle) = extract_literal(&args[1])? else {
        return None;
    };
    Some((col, needle.as_ref(), ci))
}

/**
 * Determine whether `position(...) <op> rhs` is equivalent to substring presence (`Some(true)`)
 * or absence (`Some(false)`). Returns `None` for exact-offset checks like `position(...) = 3`.
 */
fn position_cmp_is_presence(op: ComparisonOp, rhs: &Value) -> Option<bool> {
    let n = value_to_i128(rhs)?;
    match (op, n) {
        (ComparisonOp::Greater, 0)
        | (ComparisonOp::GreaterOrEquals, 1)
        | (ComparisonOp::NotEquals, 0) => Some(true),
        (ComparisonOp::Equals, 0) | (ComparisonOp::LessOrEquals, 0) | (ComparisonOp::Less, 1) => {
            Some(false)
        }
        _ => None,
    }
}

/** Exact ASCII-only `lower(k) == target` or `upper(k) == target` (matches CoordinatorDB `lower`/`upper`). */
#[inline]
fn eq_ascii_folded(k: &[u8], target: &[u8], is_upper: bool) -> bool {
    if k.len() != target.len() {
        return false;
    }
    if is_upper {
        k.iter()
            .zip(target.iter())
            .all(|(&a, &b)| a.to_ascii_uppercase() == b)
    } else {
        k.iter()
            .zip(target.iter())
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    }
}

#[inline]
fn starts_with_ascii_folded(k: &[u8], prefix: &[u8], is_upper: bool) -> bool {
    if k.len() < prefix.len() {
        return false;
    }
    eq_ascii_folded(&k[..prefix.len()], prefix, is_upper)
}

#[inline]
fn contains_bytes(haystack: &[u8], needle: &[u8], case_insensitive: bool) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > haystack.len() {
        return false;
    }
    if case_insensitive {
        haystack
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
    } else {
        haystack.windows(needle.len()).any(|w| w == needle)
    }
}

fn is_indexable_string_map(ty: &DataType) -> bool {
    if ty.is_nullable() {
        return false;
    }
    let DataType::Map(def) = ty.remove_low_cardinality() else {
        return false;
    };
    !def.key.is_nullable()
        && !def.value.is_nullable()
        && matches!(def.key.remove_low_cardinality(), DataType::String)
        && matches!(def.value.remove_low_cardinality(), DataType::String)
}

fn encode_map_presence_key(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + key.len());
    out.push(0x00);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(key);
    out
}

fn encode_map_kv_key(key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + key.len() + val.len());
    out.push(0x01);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(val);
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonLeafKind {
    String,
    Int64,
    Bool,
}

impl JsonLeafKind {
    #[inline]
    fn tag(self) -> u8 {
        match self {
            Self::String => 0x01,
            Self::Int64 => 0x02,
            Self::Bool => 0x03,
        }
    }
}

fn encode_json_prefix(tag: u8, path: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len());
    out.push(tag);
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out
}

fn encode_json_str_key(path: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len() + val.len());
    out.push(JsonLeafKind::String.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.extend_from_slice(val);
    out
}

/** Order-preserving big-endian encoding of signed `i64` for byte-lexicographical range queries. */
#[inline]
fn encode_i64_order_be(n: i64) -> [u8; 8] {
    ((n as u64) ^ (1u64 << 63)).to_be_bytes()
}

fn encode_json_int_key(path: &[u8], n: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len() + 8);
    out.push(JsonLeafKind::Int64.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.extend_from_slice(&encode_i64_order_be(n));
    out
}

fn encode_json_bool_key(path: &[u8], b: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + path.len());
    out.push(JsonLeafKind::Bool.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.push(u8::from(b));
    out
}

fn resolve_json_leaf_kind(
    col_ty: &DataType,
    path: &str,
    typed: Option<&DataType>,
) -> Option<JsonLeafKind> {
    if col_ty.is_nullable() {
        return None;
    }
    let DataType::Json(def) = col_ty.remove_low_cardinality() else {
        return None;
    };
    let leaf_ty = match typed {
        Some(t) => t,
        None => {
            let idx = def
                .typed_paths
                .binary_search_by(|(p, _)| p.as_ref().cmp(path))
                .ok()?;
            def.typed_paths[idx].1.remove_nullable()
        }
    };
    match leaf_ty {
        DataType::String => Some(JsonLeafKind::String),
        DataType::Int64 => Some(JsonLeafKind::Int64),
        DataType::Bool => Some(JsonLeafKind::Bool),
        _ => None,
    }
}

fn extract_json_subcolumn_for_table<'a>(
    table: &coordinator_catalog::TableDef,
    expr: &'a EvalExpr,
) -> Option<(usize, &'a str, JsonLeafKind)> {
    let EvalExpr::Subcolumn { sub, operand } = expr else {
        return None;
    };
    let col = extract_column(operand)?;
    let col_def = table.columns.get(col)?;
    let (path, typed) = sub.json_leaf_path()?;
    if path.len() > 128 {
        return None;
    }
    let kind = resolve_json_leaf_kind(&col_def.data_type, path, typed)?;
    Some((col, path, kind))
}

fn extract_json_subcolumn_for_source<'a>(
    source: &dyn SegmentFilterSource,
    expr: &'a EvalExpr,
) -> Option<(usize, &'a str, JsonLeafKind)> {
    let EvalExpr::Subcolumn { sub, operand } = expr else {
        return None;
    };
    let col = extract_column(operand)?;
    let (_, meta) = source.column_meta(col)?;
    let (path, typed) = sub.json_leaf_path()?;
    if path.len() > 128 {
        return None;
    }
    let kind = resolve_json_leaf_kind(&meta.data_type, path, typed)?;
    Some((col, path, kind))
}

fn json_prefix_bounds(keys: &[Vec<u8>], prefix: &[u8]) -> (usize, usize) {
    let start = keys.partition_point(|k| k.as_slice() < prefix);
    let end = start + keys[start..].partition_point(|k| k.starts_with(prefix));
    (start, end)
}

fn eval_json_path_present(
    keys: &[Vec<u8>],
    offsets: &[u32],
    blobs: &[u8],
    path: &[u8],
    kind: JsonLeafKind,
) -> RoaringBitmap {
    let prefix = encode_json_prefix(kind.tag(), path);
    let (lo, hi) = json_prefix_bounds(keys, &prefix);
    union_index_range(offsets, blobs, lo, hi)
}

fn encode_json_target_key(path: &[u8], kind: JsonLeafKind, val: &Value) -> Option<Vec<u8>> {
    match kind {
        JsonLeafKind::String => match val {
            Value::String(s) => Some(encode_json_str_key(path, s.as_ref())),
            _ => None,
        },
        JsonLeafKind::Int64 => {
            let n = i64::try_from(value_to_i128(val)?).ok()?;
            Some(encode_json_int_key(path, n))
        }
        JsonLeafKind::Bool => {
            let b = value_to_i128(val)? != 0;
            Some(encode_json_bool_key(path, b))
        }
    }
}

fn eval_json_subcolumn_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    op: ComparisonOp,
    rhs: &Value,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let Some(target_key) = encode_json_target_key(path.as_bytes(), kind, rhs) else {
        return Ok(None);
    };
    if kind == JsonLeafKind::Bool && !matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals) {
        return Ok(None);
    }
    match op {
        ComparisonOp::Equals => match keys.binary_search_by(|k| k.as_slice().cmp(&target_key)) {
            Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
            Err(_) => Ok(Some(RoaringBitmap::new())),
        },
        ComparisonOp::NotEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let mut parts = Vec::new();
            for (i, k) in keys[lo..hi].iter().enumerate() {
                if k.as_slice() != target_key.as_slice() {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, lo + i));
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        ComparisonOp::Less => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let end = lo + keys[lo..hi].partition_point(|k| k.as_slice() < target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, lo, end)))
        }
        ComparisonOp::LessOrEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let end = lo + keys[lo..hi].partition_point(|k| k.as_slice() <= target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, lo, end)))
        }
        ComparisonOp::Greater => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let start =
                lo + keys[lo..hi].partition_point(|k| k.as_slice() <= target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, start, hi)))
        }
        ComparisonOp::GreaterOrEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let start = lo + keys[lo..hi].partition_point(|k| k.as_slice() < target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, start, hi)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_json_subcolumn_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    lo_val: &Value,
    lo_inc: bool,
    hi_val: &Value,
    hi_inc: bool,
) -> Result<Option<RoaringBitmap>> {
    if !matches!(kind, JsonLeafKind::Int64 | JsonLeafKind::String) {
        return Ok(None);
    }
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let (Some(lo_key), Some(hi_key)) = (
        encode_json_target_key(path.as_bytes(), kind, lo_val),
        encode_json_target_key(path.as_bytes(), kind, hi_val),
    ) else {
        return Ok(None);
    };
    if lo_key > hi_key {
        return Ok(Some(RoaringBitmap::new()));
    }
    let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
    let (p_lo, p_hi) = json_prefix_bounds(keys, &prefix);
    let start = p_lo
        + if lo_inc {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() < lo_key.as_slice())
        } else {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() <= lo_key.as_slice())
        };
    let end = p_lo
        + if hi_inc {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() <= hi_key.as_slice())
        } else {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() < hi_key.as_slice())
        };
    Ok(Some(union_index_range(offsets, blobs, start, end)))
}

fn eval_json_subcolumn_in_list(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    values: &[Value],
    negated: bool,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let mut parts = Vec::with_capacity(values.len());
    for v in values {
        if let Some(target_key) = encode_json_target_key(path.as_bytes(), kind, v)
            && let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(&target_key))
        {
            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
        }
    }
    let matched = union_bitmaps(parts);
    if !negated {
        return Ok(Some(matched));
    }
    let mut present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
    present -= matched;
    Ok(Some(present))
}

fn extract_map_subscript(expr: &EvalExpr) -> Option<(usize, &[u8])> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 2
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "array_element")
    {
        return None;
    }
    let col = extract_column(&args[0])?;
    let Value::String(k) = extract_literal(&args[1])? else {
        return None;
    };
    Some((col, k.as_ref()))
}

fn lookup_map_kv_bitmap(
    row_count: u32,
    keys: &[Vec<u8>],
    offsets: &[u32],
    blobs: &[u8],
    map_key: &[u8],
    val: &[u8],
) -> RoaringBitmap {
    let kv = encode_map_kv_key(map_key, val);
    let exact = match keys.binary_search_by(|item| item.as_slice().cmp(kv.as_slice())) {
        Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
        Err(_) => RoaringBitmap::new(),
    };
    if !val.is_empty() {
        return exact;
    }
    // Missing map keys evaluate to empty string `""` in Map(String, String).
    let pkey = encode_map_presence_key(map_key);
    let present = match keys.binary_search_by(|item| item.as_slice().cmp(pkey.as_slice())) {
        Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
        Err(_) => RoaringBitmap::new(),
    };
    let mut out = all_docs(row_count);
    out -= present;
    out |= exact;
    out
}

fn extract_literal_array(expr: &EvalExpr) -> Option<Vec<&Value>> {
    match expr {
        EvalExpr::Literal(Value::Array(items)) => Some(items.iter().collect()),
        EvalExpr::Cast { operand, .. } => extract_literal_array(operand),
        EvalExpr::Func { kernel, args, .. }
            if kernel
                .signature()
                .is_some_and(|(name, _, _)| name == "array") =>
        {
            args.iter()
                .map(|a| match a {
                    EvalExpr::Cast { operand, .. } => extract_literal(operand),
                    other => extract_literal(other),
                })
                .collect()
        }
        _ => None,
    }
}

fn lookup_inverted_value(pidx: &ColumnPayloadIndex, needle: &Value) -> Option<RoaringBitmap> {
    let pidx = match pidx {
        ColumnPayloadIndex::InvertedArray { elements, .. } => elements.as_ref(),
        other => other,
    };
    match pidx {
        ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let Value::String(b) = needle else {
                return None;
            };
            match keys.binary_search_by(|k| k.as_slice().cmp(b.as_ref())) {
                Ok(idx) => Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx)),
                Err(_) => Some(RoaringBitmap::new()),
            }
        }
        ColumnPayloadIndex::InvertedInt {
            keys,
            offsets,
            blobs,
            ..
        } => {
            let k = value_to_i128(needle)?;
            match keys.binary_search(&k) {
                Ok(idx) => Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx)),
                Err(_) => Some(RoaringBitmap::new()),
            }
        }
        _ => None,
    }
}

fn eval_array_membership(
    row_count: u32,
    pidx: &ColumnPayloadIndex,
    func_name: &str,
    rhs: &EvalExpr,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    match func_name {
        "array_contains" => {
            let Some(v) = extract_literal(rhs) else {
                return Ok(None);
            };
            if matches!(v, Value::Null) {
                return Ok(Some(RoaringBitmap::new()));
            }
            Ok(lookup_inverted_value(pidx, v))
        }
        "array_contains_any" => {
            let Some(vals) = extract_literal_array(rhs) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(Some(RoaringBitmap::new()));
            }
            let mut parts = Vec::with_capacity(vals.len());
            for v in vals {
                if matches!(v, Value::Null) {
                    continue;
                }
                let Some(bm) = lookup_inverted_value(pidx, v) else {
                    return Ok(None);
                };
                if !bm.is_empty() {
                    parts.push(bm);
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        "array_contains_all" => {
            let Some(vals) = extract_literal_array(rhs) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(Some(match restrict {
                    Some(r) => r.clone(),
                    None => all_docs(row_count),
                }));
            }
            let mut acc: Option<RoaringBitmap> = restrict.cloned();
            for v in vals {
                if matches!(v, Value::Null) {
                    return Ok(Some(RoaringBitmap::new()));
                }
                let Some(bm) = lookup_inverted_value(pidx, v) else {
                    return Ok(None);
                };
                acc = Some(match acc {
                    Some(prev) => prev & bm,
                    None => bm,
                });
                if acc.as_ref().is_some_and(RoaringBitmap::is_empty) {
                    return Ok(Some(RoaringBitmap::new()));
                }
            }
            Ok(Some(acc.unwrap_or_default()))
        }
        _ => Ok(None),
    }
}

fn extract_col_modulo_or_bitand(expr: &EvalExpr) -> Option<(usize, ArithmeticOp, i128)> {
    let EvalExpr::Arith {
        op,
        call,
        left,
        right,
        ..
    } = expr
    else {
        return None;
    };
    if !matches!(op, ArithmeticOp::Modulo | ArithmeticOp::BitAnd) {
        return None;
    }
    let arg_types = call.arg_types();
    if arg_types.len() != 2
        || !is_plain_integer_type(&arg_types[0])
        || !is_plain_integer_type(&arg_types[1])
    {
        return None;
    }
    let col = extract_column(left)?;
    let lit = extract_literal(right)?;
    let rhs = value_to_i128(lit)?;
    Some((col, *op, rhs))
}

/** True when a planned comparison uses default raw bytewise ordering with no locale collation. */
#[inline]
fn is_binary_compare(call: &Dispatch<CompareSource>) -> bool {
    let col = &call.source().collation;
    col.whole.is_binary() && col.elements.is_none()
}

#[inline]
fn is_plain_integer(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
    )
}

#[inline]
fn is_plain_integer_type(ty: &DataType) -> bool {
    is_plain_integer(ty.remove_nullable().remove_low_cardinality())
}

#[inline]
fn is_plain_float_or_int(ty: &DataType) -> bool {
    let inner = ty.remove_nullable().remove_low_cardinality();
    is_float_like(inner) || is_plain_integer(inner)
}

#[inline]
fn is_plain_string(ty: &DataType) -> bool {
    matches!(
        ty.remove_nullable().remove_low_cardinality(),
        DataType::String
    )
}

#[inline]
fn json_rhs_type_ok(kind: JsonLeafKind, rhs_ty: &DataType) -> bool {
    match kind {
        JsonLeafKind::String => is_plain_string(rhs_ty),
        JsonLeafKind::Int64 | JsonLeafKind::Bool => is_plain_integer_type(rhs_ty),
    }
}

/**
 * True when comparing a stored value of `col_ty` against a literal of `rhs_ty` using raw
 * unscaled payload-index keys produces the exact same result as
 * [`CompareKernel`](coordinator_types::CompareKernel).
 *
 * Rejects unit-mismatched temporal comparisons (e.g. `DateTime` vs `Date`, `DateTime64(3)` vs
 * `DateTime64(6)` or `Int64`), scaled `Decimal` literals, and zero-padded `FixedString` literals.
 */
fn types_share_raw_order(col_ty: &DataType, rhs_ty: &DataType) -> bool {
    let col = col_ty.remove_nullable().remove_low_cardinality();
    let rhs = rhs_ty.remove_nullable().remove_low_cardinality();
    match col {
        _ if is_plain_integer(col) => is_plain_integer(rhs),
        DataType::Float32 | DataType::Float64 => is_float_like(rhs) || is_plain_integer(rhs),
        DataType::Date | DataType::Date32 => {
            matches!(rhs, DataType::Date | DataType::Date32) || is_plain_integer(rhs)
        }
        DataType::DateTime(_) => matches!(rhs, DataType::DateTime(_)) || is_plain_integer(rhs),
        DataType::DateTime64(p1, _) => matches!(rhs, DataType::DateTime64(p2, _) if p1 == p2),
        DataType::String => matches!(rhs, DataType::String),
        DataType::Uuid => matches!(rhs, DataType::Uuid),
        _ => false,
    }
}

fn flip_op(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
    }
}

#[inline]
fn cmp_i128(a: i128, op: ComparisonOp, b: i128) -> bool {
    match op {
        ComparisonOp::Equals => a == b,
        ComparisonOp::NotEquals => a != b,
        ComparisonOp::Less => a < b,
        ComparisonOp::LessOrEquals => a <= b,
        ComparisonOp::Greater => a > b,
        ComparisonOp::GreaterOrEquals => a >= b,
    }
}

#[inline]
fn cmp_f64(a: f64, op: ComparisonOp, b: f64) -> bool {
    match op {
        ComparisonOp::Equals => a == b,
        ComparisonOp::NotEquals => a != b,
        ComparisonOp::Less => a < b,
        ComparisonOp::LessOrEquals => a <= b,
        ComparisonOp::Greater => a > b,
        ComparisonOp::GreaterOrEquals => a >= b,
    }
}

fn is_integer_like(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::DateTime64(_, _)
    )
}

fn is_float_like(ty: &DataType) -> bool {
    matches!(ty, DataType::Float32 | DataType::Float64)
}

fn is_signed_int(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(_, _)
    )
}

fn value_to_i128(v: &Value) -> Option<i128> {
    match v {
        Value::Int64(n) => Some(*n as i128),
        Value::UInt64(n) => Some(*n as i128),
        Value::Int128(limbs) => Some(coordinator_types::u128_from_limbs(*limbs) as i128),
        Value::UInt128(limbs) => i128::try_from(coordinator_types::u128_from_limbs(*limbs)).ok(),
        _ => None,
    }
}

/**
 * Convert `v` to `f64` only when the conversion is mathematically exact.
 *
 * Integers whose magnitude exceeds `2^53` and cannot be represented exactly in IEEE-754
 * binary64 return `None`, forcing float-vs-integer predicates to fall back to
 * [`CompareKernel`](coordinator_types::CompareKernel)'s exact `compare_int_float`.
 */
fn value_to_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Float64(f) => Some(*f),
        Value::Int64(n) => {
            let f = *n as f64;
            ((f as i128) == i128::from(*n)).then_some(f)
        }
        Value::UInt64(n) => {
            let f = *n as f64;
            ((f as i128) == i128::from(*n)).then_some(f)
        }
        _ => None,
    }
}

fn value_to_index_key(v: &Value, col_ty: &DataType) -> Option<IndexKey> {
    let inner = col_ty.remove_nullable().remove_low_cardinality();
    if is_integer_like(inner) {
        value_to_i128(v).map(IndexKey::Int)
    } else if matches!(inner, DataType::String) {
        match v {
            Value::String(b) => Some(IndexKey::Bytes(b.to_vec())),
            _ => None,
        }
    } else if matches!(inner, DataType::Uuid) {
        uuid_to_be_bytes(v).map(|b| IndexKey::Bytes(b.to_vec()))
    } else {
        None
    }
}

#[inline]
fn uuid_to_be_bytes(v: &Value) -> Option<[u8; 16]> {
    let Value::UInt128(limbs) = v else {
        return None;
    };
    Some(coordinator_types::u128_from_limbs(*limbs).to_be_bytes())
}

#[inline]
fn value_to_bytes<'a>(
    v: &'a Value,
    col_ty: &DataType,
    uuid_buf: &'a mut [u8; 16],
) -> Option<&'a [u8]> {
    let inner = col_ty.remove_nullable().remove_low_cardinality();
    if matches!(inner, DataType::String) {
        match v {
            Value::String(b) => Some(b.as_ref()),
            _ => None,
        }
    } else if matches!(inner, DataType::Uuid) {
        *uuid_buf = uuid_to_be_bytes(v)?;
        Some(&uuid_buf[..])
    } else {
        None
    }
}

/** Pure `FnContext` stub for invoking deterministic geospatial distance kernels. */
struct PureGeoCtx;

impl FnContext for PureGeoCtx {
    fn now_unix_millis(&self) -> i64 {
        0
    }
    fn random_i64(&mut self) -> i64 {
        0
    }
    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(0);
    }
}

type GeoDistanceCall<'a> = (
    &'a Arc<dyn ScalarKernel>,
    usize,
    usize,
    f64,
    f64,
    &'a Value,
    &'a Value,
    bool,
);

/** Match `great_circle_distance(lon, lat, q_lon, q_lat)` or `geo_distance(...)` (either order). */
fn extract_geo_distance_call(expr: &EvalExpr) -> Option<GeoDistanceCall<'_>> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 4 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    if !matches!(name, "great_circle_distance" | "geo_distance") {
        return None;
    }
    if let (Some(lon_col), Some(lat_col), Some(q_lon_val), Some(q_lat_val)) = (
        extract_column(&args[0]),
        extract_column(&args[1]),
        extract_literal(&args[2]),
        extract_literal(&args[3]),
    ) {
        let q_lon = value_to_f64(q_lon_val)?;
        let q_lat = value_to_f64(q_lat_val)?;
        if q_lon.is_finite()
            && (-180.0..=180.0).contains(&q_lon)
            && q_lat.is_finite()
            && (-90.0..=90.0).contains(&q_lat)
        {
            return Some((
                kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, false,
            ));
        }
    }
    if let (Some(q_lon_val), Some(q_lat_val), Some(lon_col), Some(lat_col)) = (
        extract_literal(&args[0]),
        extract_literal(&args[1]),
        extract_column(&args[2]),
        extract_column(&args[3]),
    ) {
        let q_lon = value_to_f64(q_lon_val)?;
        let q_lat = value_to_f64(q_lat_val)?;
        if q_lon.is_finite()
            && (-180.0..=180.0).contains(&q_lon)
            && q_lat.is_finite()
            && (-90.0..=90.0).contains(&q_lat)
        {
            return Some((
                kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, true,
            ));
        }
    }
    None
}

fn pidx_float_bounds(pidx: &ColumnPayloadIndex) -> Option<(f64, f64)> {
    match pidx {
        ColumnPayloadIndex::BinnedFloat { min, max, .. }
        | ColumnPayloadIndex::NumericMetaFloat { min, max, .. } => Some((*min, *max)),
        _ => None,
    }
}

/**
 * Zero-I/O coarse candidate superset for `[lo, hi]` over a `BinnedFloat` index: unions every
 * bucket whose `[bmin, bmax]` overlaps `[lo, hi]` without touching disk for boundary bins.
 * Falls back to exact `eval_range` for `NumericMetaFloat`.
 */
fn coarse_float_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    pidx: &ColumnPayloadIndex,
    lo: f64,
    hi: f64,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    if let ColumnPayloadIndex::BinnedFloat {
        min,
        max,
        bucket_mins,
        bucket_maxs,
        offsets,
        blobs,
        nulls,
    } = pidx
    {
        if lo.is_nan() || hi.is_nan() || lo > hi || hi < *min || lo > *max {
            return Ok(Some(RoaringBitmap::new()));
        }
        if lo <= *min && hi >= *max {
            let mut out = match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            };
            if !nulls.is_empty() {
                out -= nulls;
            }
            return Ok(Some(out));
        }
        let mut parts = Vec::new();
        for b in 0..bucket_mins.len() {
            if bucket_maxs[b] < lo || bucket_mins[b] > hi {
                continue;
            }
            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        }
        let mut out = union_bitmaps(parts);
        if let Some(r) = restrict {
            out &= r;
        }
        if !nulls.is_empty() {
            out -= nulls;
        }
        return Ok(Some(out));
    }
    eval_range(
        source,
        col,
        &Value::Float64(lo),
        true,
        &Value::Float64(hi),
        true,
        restrict,
    )
}

/**
 * Exact inline geo-radius filter using zero-I/O coarse bounding-box intersection over the
 * `BinnedFloat` indexes on `(lat, lon)`, followed by one bulk read and exact distance
 * verification through the bound SQL `ScalarKernel` (`great_circle_distance` / `geo_distance`).
 */
#[allow(clippy::too_many_arguments)]
fn eval_geo_radius_compare(
    source: &dyn SegmentFilterSource,
    kernel: &Arc<dyn ScalarKernel>,
    lon_col: usize,
    lat_col: usize,
    q_lon: f64,
    q_lat: f64,
    q_lon_val: &Value,
    q_lat_val: &Value,
    swapped: bool,
    op: ComparisonOp,
    radius: f64,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((lon_seg_col, lon_meta)) = source.column_meta(lon_col) else {
        return Ok(None);
    };
    let Some((lat_seg_col, lat_meta)) = source.column_meta(lat_col) else {
        return Ok(None);
    };
    if lon_meta.data_type.is_nullable() || lat_meta.data_type.is_nullable() {
        return Ok(None);
    }
    let Some(lon_pidx) = source.payload_index(lon_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_pidx) = source.payload_index(lat_seg_col)? else {
        return Ok(None);
    };
    let (Some((lon_min, lon_max)), Some((lat_min, lat_max))) =
        (pidx_float_bounds(lon_pidx), pidx_float_bounds(lat_pidx))
    else {
        return Ok(None);
    };
    // Preserve exact SQL coordinate-validation error codes if any row is out of range.
    if lon_min < -180.0 || lon_max > 180.0 || lat_min < -90.0 || lat_max > 90.0 {
        return Ok(None);
    }
    if radius < 0.0 || (radius == 0.0 && op == ComparisonOp::Less) {
        return Ok(Some(RoaringBitmap::new()));
    }

    // Earth minimum meridional radius of curvature is ~6_335_439 m (~110_574 m/deg).
    // 110_000 m/deg + 1e-6 deg guarantees zero false negatives for both Haversine & WGS84.
    let d_lat = (radius / 110_000.0) + 1e-6;
    let lat_lo = (q_lat - d_lat).max(-90.0);
    let lat_hi = (q_lat + d_lat).min(90.0);
    let Some(lat_bm) = coarse_float_range(source, lat_col, lat_pidx, lat_lo, lat_hi, restrict)?
    else {
        return Ok(None);
    };
    if lat_bm.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let mut exact_lon_box: Option<(f64, f64)> = None;
    let candidates = if lat_lo > -89.5 && lat_hi < 89.5 {
        let max_abs_lat = lat_lo.abs().max(lat_hi.abs());
        let cos_lat = max_abs_lat.to_radians().cos().max(1e-4);
        let d_lon = (radius / (110_000.0 * cos_lat)) + 1e-6;
        if d_lon >= 180.0 {
            lat_bm
        } else {
            let lon_lo = q_lon - d_lon;
            let lon_hi = q_lon + d_lon;
            if lon_lo >= -180.0 && lon_hi <= 180.0 {
                exact_lon_box = Some((lon_lo, lon_hi));
                let Some(lon_bm) =
                    coarse_float_range(source, lon_col, lon_pidx, lon_lo, lon_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                lat_bm & lon_bm
            } else {
                // Antimeridian wrap: union `[wrap_lo, 180]` and `[-180, wrap_hi]`.
                let (a_lo, a_hi, b_lo, b_hi) = if lon_lo < -180.0 {
                    (lon_lo + 360.0, 180.0, -180.0, lon_hi)
                } else {
                    (lon_lo, 180.0, -180.0, lon_hi - 360.0)
                };
                let Some(bm_a) =
                    coarse_float_range(source, lon_col, lon_pidx, a_lo, a_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                let Some(bm_b) =
                    coarse_float_range(source, lon_col, lon_pidx, b_lo, b_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                lat_bm & (bm_a | bm_b)
            }
        }
    } else {
        lat_bm
    };

    if candidates.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let lon_open = source.open_column(lon_seg_col)?;
    let lat_open = source.open_column(lat_seg_col)?;
    let (Some((lon_file, lon_w, _)), Some((lat_file, lat_w, _))) =
        (lon_open.fixed_file(), lat_open.fixed_file())
    else {
        return Ok(None);
    };

    let min_doc = candidates.min().unwrap();
    let max_doc = candidates.max().unwrap();
    let span_rows = (max_doc - min_doc + 1) as usize;
    let lon_span = span_rows.saturating_mul(lon_w);
    let lat_span = span_rows.saturating_mul(lat_w);
    let use_bulk = candidates.len() >= 16
        && lon_span <= (candidates.len() as usize).saturating_mul(512)
        && lat_span <= (candidates.len() as usize).saturating_mul(512)
        && lon_span <= (2 << 20)
        && lat_span <= (2 << 20);

    let mut out = RoaringBitmap::new();
    let mut ctx = PureGeoCtx;
    let mut check_dist = |doc: u32, lon: f64, lat: f64| -> Result<()> {
        if lat < lat_lo || lat > lat_hi {
            return Ok(());
        }
        if let Some((llo, lhi)) = exact_lon_box
            && (lon < llo || lon > lhi)
        {
            return Ok(());
        }
        let args = if swapped {
            [
                q_lon_val.clone(),
                q_lat_val.clone(),
                Value::Float64(lon),
                Value::Float64(lat),
            ]
        } else {
            [
                Value::Float64(lon),
                Value::Float64(lat),
                q_lon_val.clone(),
                q_lat_val.clone(),
            ]
        };
        let Value::Float64(dist) = kernel.call(&args, &mut ctx)? else {
            return Ok(());
        };
        let matched = match op {
            ComparisonOp::Less => dist < radius,
            ComparisonOp::LessOrEquals => dist <= radius,
            _ => false,
        };
        if matched {
            out.insert(doc);
        }
        Ok(())
    };

    if use_bulk {
        let mut lon_buf = vec![0u8; lon_span];
        let mut lat_buf = vec![0u8; lat_span];
        lon_file.read_exact_at(&mut lon_buf, u64::from(min_doc) * (lon_w as u64))?;
        lat_file.read_exact_at(&mut lat_buf, u64::from(min_doc) * (lat_w as u64))?;
        for doc in candidates.iter() {
            let rel = (doc - min_doc) as usize;
            let lon = decode_float_le(&lon_buf[rel * lon_w..(rel + 1) * lon_w]);
            let lat = decode_float_le(&lat_buf[rel * lat_w..(rel + 1) * lat_w]);
            check_dist(doc, lon, lat)?;
        }
    } else {
        let mut lon_b = [0u8; 8];
        let mut lat_b = [0u8; 8];
        for doc in candidates.iter() {
            lon_file.read_exact_at(&mut lon_b[..lon_w], u64::from(doc) * (lon_w as u64))?;
            lat_file.read_exact_at(&mut lat_b[..lat_w], u64::from(doc) * (lat_w as u64))?;
            let lon = decode_float_le(&lon_b[..lon_w]);
            let lat = decode_float_le(&lat_b[..lat_w]);
            check_dist(doc, lon, lat)?;
        }
    }
    Ok(Some(out))
}

fn pack_u32_bitmaps(
    entries: BTreeMap<u32, RoaringBitmap>,
) -> Option<(Vec<u32>, Vec<u32>, Vec<u8>)> {
    let mut keys = Vec::with_capacity(entries.len());
    let mut offsets = Vec::with_capacity(entries.len() + 1);
    let mut blobs = Vec::new();
    offsets.push(0);
    for (k, bm) in entries {
        keys.push(k);
        bm.serialize_into(&mut blobs).ok()?;
        offsets.push(blobs.len() as u32);
    }
    Some((keys, offsets, blobs))
}

fn is_indexable_array(ty: &DataType) -> bool {
    if ty.is_nullable() {
        return false;
    }
    let DataType::Array(elem_ty) = ty.remove_low_cardinality() else {
        return false;
    };
    if elem_ty.is_nullable() {
        return false;
    }
    let elem_inner = elem_ty.remove_low_cardinality();
    is_integer_like(elem_inner) || matches!(elem_inner, DataType::String)
}

fn extract_array_length_call(expr: &EvalExpr) -> Option<usize> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 1
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "length")
    {
        return None;
    }
    extract_column(&args[0])
}

fn eval_array_len_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    op: ComparisonOp,
    rhs: &Value,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some(target) = value_to_i128(rhs) else {
        return Ok(None);
    };
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        nulls,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let rows = source.row_count();
    let max_k = i128::from(u32::MAX);
    match op {
        ComparisonOp::Equals => {
            if target < 0 || target > max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            match len_keys.binary_search(&(target as u32)) {
                Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(
                    len_offsets,
                    len_blobs,
                    idx,
                ))),
                Err(_) => Ok(Some(RoaringBitmap::new())),
            }
        }
        ComparisonOp::NotEquals => {
            let mut out = match restrict {
                Some(r) => r.clone(),
                None => all_docs(rows),
            };
            if target >= 0
                && target <= max_k
                && let Ok(idx) = len_keys.binary_search(&(target as u32))
            {
                out -= ColumnPayloadIndex::decode_blob(len_offsets, len_blobs, idx);
            }
            Ok(Some(out))
        }
        ComparisonOp::Less => {
            if target <= 0 {
                return Ok(Some(RoaringBitmap::new()));
            }
            let t = target.min(max_k) as u32;
            let end = len_keys.partition_point(|&k| k < t);
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                0,
                end,
            )))
        }
        ComparisonOp::LessOrEquals => {
            if target < 0 {
                return Ok(Some(RoaringBitmap::new()));
            }
            let t = target.min(max_k) as u32;
            let end = len_keys.partition_point(|&k| k <= t);
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                0,
                end,
            )))
        }
        ComparisonOp::Greater => {
            if target >= max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if target < 0 {
                0
            } else {
                len_keys.partition_point(|&k| k <= target as u32)
            };
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                start,
                len_keys.len(),
            )))
        }
        ComparisonOp::GreaterOrEquals => {
            if target > max_k {
                return Ok(Some(RoaringBitmap::new()));
            }
            let start = if target <= 0 {
                0
            } else {
                len_keys.partition_point(|&k| k < target as u32)
            };
            Ok(Some(union_index_range_smart(
                rows,
                nulls,
                len_offsets,
                len_blobs,
                len_keys.len(),
                start,
                len_keys.len(),
            )))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_array_len_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    lo_val: &Value,
    lo_inc: bool,
    hi_val: &Value,
    hi_inc: bool,
    negated: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let (Some(lo_i), Some(hi_i)) = (value_to_i128(lo_val), value_to_i128(hi_val)) else {
        return Ok(None);
    };
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        nulls,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let rows = source.row_count();
    let max_k = i128::from(u32::MAX);
    let mut matched = if lo_i > hi_i || hi_i < 0 || lo_i > max_k {
        RoaringBitmap::new()
    } else {
        let start = if lo_i < 0 {
            0
        } else if lo_inc {
            len_keys.partition_point(|&k| k < lo_i as u32)
        } else {
            len_keys.partition_point(|&k| k <= lo_i as u32)
        };
        let end = if hi_i > max_k {
            len_keys.len()
        } else if hi_inc {
            len_keys.partition_point(|&k| k <= hi_i as u32)
        } else {
            len_keys.partition_point(|&k| k < hi_i as u32)
        };
        union_index_range_smart(
            rows,
            nulls,
            len_offsets,
            len_blobs,
            len_keys.len(),
            start,
            end,
        )
    };
    if negated {
        let mut base = match restrict {
            Some(r) => r.clone(),
            None => all_docs(rows),
        };
        base -= matched;
        matched = base;
    }
    Ok(Some(matched))
}

fn eval_array_len_in_list(
    source: &dyn SegmentFilterSource,
    col: usize,
    values: &[Value],
    negated: bool,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, meta)) = source.column_meta(col) else {
        return Ok(None);
    };
    if !is_indexable_array(&meta.data_type) {
        return Ok(None);
    }
    let Some(ColumnPayloadIndex::InvertedArray {
        len_keys,
        len_offsets,
        len_blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let mut parts = Vec::with_capacity(values.len());
    for v in values {
        if let Some(n) = value_to_i128(v)
            && let Ok(u) = u32::try_from(n)
            && let Ok(idx) = len_keys.binary_search(&u)
        {
            parts.push(ColumnPayloadIndex::decode_blob(len_offsets, len_blobs, idx));
        }
    }
    let mut matched = union_bitmaps(parts);
    if negated {
        let mut base = match restrict {
            Some(r) => r.clone(),
            None => all_docs(source.row_count()),
        };
        base -= matched;
        matched = base;
    }
    Ok(Some(matched))
}

type PointInPolygonCall<'a> = (
    &'a Arc<dyn ScalarKernel>,
    usize,
    usize,
    (f64, f64, f64, f64),
    Vec<Value>,
);

fn extract_point_pair_cols(expr: &EvalExpr) -> Option<(usize, usize)> {
    match expr {
        EvalExpr::Tuple(items) if items.len() == 2 => {
            Some((extract_column(&items[0])?, extract_column(&items[1])?))
        }
        EvalExpr::Cast { operand, .. } => extract_point_pair_cols(operand),
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "tuple") =>
        {
            Some((extract_column(&args[0])?, extract_column(&args[1])?))
        }
        _ => None,
    }
}

fn extract_const_geo_value(expr: &EvalExpr) -> Option<Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v.clone()),
        EvalExpr::Tuple(items) => {
            let vals: Option<Vec<Value>> = items.iter().map(extract_const_geo_value).collect();
            Some(Value::Tuple(vals?.into_boxed_slice()))
        }
        EvalExpr::Array(items) => {
            let vals: Option<Vec<Value>> = items.iter().map(extract_const_geo_value).collect();
            Some(Value::Array(vals?.into_boxed_slice()))
        }
        _ => None,
    }
}

fn collect_geo_bbox(val: &Value, bbox: &mut (f64, f64, f64, f64), count: &mut usize) -> bool {
    match val {
        Value::Tuple(pair) if pair.len() == 2 => {
            let (Some(x), Some(y)) = (value_to_f64(&pair[0]), value_to_f64(&pair[1])) else {
                return false;
            };
            if !x.is_finite() || !y.is_finite() {
                return false;
            }
            bbox.0 = bbox.0.min(x);
            bbox.1 = bbox.1.max(x);
            bbox.2 = bbox.2.min(y);
            bbox.3 = bbox.3.max(y);
            *count += 1;
            true
        }
        Value::Array(items) => items.iter().all(|item| collect_geo_bbox(item, bbox, count)),
        _ => false,
    }
}

/** Match `point_in_polygon((lon_col, lat_col), literal_polygon, [literal_holes...])`. */
fn extract_point_in_polygon_call(expr: &EvalExpr) -> Option<PointInPolygonCall<'_>> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() < 2
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "point_in_polygon")
    {
        return None;
    }
    let (lon_col, lat_col) = extract_point_pair_cols(&args[0])?;
    let mut poly_args = Vec::with_capacity(args.len() - 1);
    for a in &args[1..] {
        poly_args.push(extract_const_geo_value(a)?);
    }
    let mut bbox = (
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::INFINITY,
        f64::NEG_INFINITY,
    );
    let mut count = 0usize;
    if !collect_geo_bbox(&poly_args[0], &mut bbox, &mut count) || count < 3 {
        return None;
    }
    Some((kernel, lon_col, lat_col, bbox, poly_args))
}

#[allow(clippy::too_many_arguments)]
fn eval_point_in_polygon(
    source: &dyn SegmentFilterSource,
    kernel: &Arc<dyn ScalarKernel>,
    lon_col: usize,
    lat_col: usize,
    bbox: (f64, f64, f64, f64),
    poly_args: &[Value],
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let (min_lon, max_lon, min_lat, max_lat) = bbox;
    let Some((lon_seg_col, lon_meta)) = source.column_meta(lon_col) else {
        return Ok(None);
    };
    let Some((lat_seg_col, lat_meta)) = source.column_meta(lat_col) else {
        return Ok(None);
    };
    if lon_meta.data_type.is_nullable() || lat_meta.data_type.is_nullable() {
        return Ok(None);
    }
    let Some(lon_pidx) = source.payload_index(lon_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_pidx) = source.payload_index(lat_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_bm) = coarse_float_range(source, lat_col, lat_pidx, min_lat, max_lat, restrict)?
    else {
        return Ok(None);
    };
    if lat_bm.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }
    let Some(lon_bm) =
        coarse_float_range(source, lon_col, lon_pidx, min_lon, max_lon, Some(&lat_bm))?
    else {
        return Ok(None);
    };
    let candidates = lat_bm & lon_bm;
    if candidates.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let lon_open = source.open_column(lon_seg_col)?;
    let lat_open = source.open_column(lat_seg_col)?;
    let (Some((lon_file, lon_w, _)), Some((lat_file, lat_w, _))) =
        (lon_open.fixed_file(), lat_open.fixed_file())
    else {
        return Ok(None);
    };

    let min_doc = candidates.min().unwrap();
    let max_doc = candidates.max().unwrap();
    let span_rows = (max_doc - min_doc + 1) as usize;
    let lon_span = span_rows.saturating_mul(lon_w);
    let lat_span = span_rows.saturating_mul(lat_w);
    let use_bulk = candidates.len() >= 16
        && lon_span <= (candidates.len() as usize).saturating_mul(512)
        && lat_span <= (candidates.len() as usize).saturating_mul(512)
        && lon_span <= (2 << 20)
        && lat_span <= (2 << 20);

    let mut out = RoaringBitmap::new();
    let mut ctx = PureGeoCtx;
    let mut call_args = Vec::with_capacity(1 + poly_args.len());
    call_args.push(Value::Null);
    call_args.extend(poly_args.iter().cloned());

    let mut check_point = |doc: u32, lon: f64, lat: f64| -> Result<()> {
        if lon < min_lon || lon > max_lon || lat < min_lat || lat > max_lat {
            return Ok(());
        }
        call_args[0] = Value::Tuple(Box::new([Value::Float64(lon), Value::Float64(lat)]));
        let res = kernel.call(&call_args, &mut ctx)?;
        if coordinator_types::truth(&res) == Some(true) {
            out.insert(doc);
        }
        Ok(())
    };

    if use_bulk {
        let mut lon_buf = vec![0u8; lon_span];
        let mut lat_buf = vec![0u8; lat_span];
        lon_file.read_exact_at(&mut lon_buf, u64::from(min_doc) * (lon_w as u64))?;
        lat_file.read_exact_at(&mut lat_buf, u64::from(min_doc) * (lat_w as u64))?;
        for doc in candidates.iter() {
            let rel = (doc - min_doc) as usize;
            let lon = decode_float_le(&lon_buf[rel * lon_w..(rel + 1) * lon_w]);
            let lat = decode_float_le(&lat_buf[rel * lat_w..(rel + 1) * lat_w]);
            check_point(doc, lon, lat)?;
        }
    } else {
        let mut lon_b = [0u8; 8];
        let mut lat_b = [0u8; 8];
        for doc in candidates.iter() {
            lon_file.read_exact_at(&mut lon_b[..lon_w], u64::from(doc) * (lon_w as u64))?;
            lat_file.read_exact_at(&mut lat_b[..lat_w], u64::from(doc) * (lat_w as u64))?;
            let lon = decode_float_le(&lon_b[..lon_w]);
            let lat = decode_float_le(&lat_b[..lat_w]);
            check_point(doc, lon, lat)?;
        }
    }
    Ok(Some(out))
}

fn is_boolean_predicate_expr(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Compare { .. }
        | EvalExpr::Between { .. }
        | EvalExpr::InList { .. }
        | EvalExpr::Like { .. }
        | EvalExpr::And(_, _)
        | EvalExpr::Or(_, _)
        | EvalExpr::Logic { .. }
        | EvalExpr::IsNull(_)
        | EvalExpr::NotNull(_) => true,
        EvalExpr::Func { kernel, .. } => kernel.signature().is_some_and(|(name, _, _)| {
            matches!(
                name,
                "array_contains"
                    | "array_contains_any"
                    | "array_contains_all"
                    | "map_contains_key"
                    | "starts_with"
                    | "ends_with"
                    | "is_empty"
                    | "is_not_empty"
                    | "point_in_polygon"
            )
        }),
        _ => false,
    }
}

fn unwrap_int_cast(mut expr: &EvalExpr) -> &EvalExpr {
    loop {
        match expr {
            EvalExpr::Cast {
                caster, operand, ..
            } if is_integer_like(caster.result_type().remove_nullable()) => {
                expr = operand;
            }
            EvalExpr::Func { kernel, args, .. }
                if args.len() == 1
                    && kernel.signature().is_some_and(|(name, _, _)| {
                        matches!(
                            name,
                            "to_uint8" | "to_uint16" | "to_uint32" | "to_uint64" | "to_int64"
                        )
                    }) =>
            {
                expr = &args[0];
            }
            _ => return expr,
        }
    }
}

fn collect_bool_sum_terms<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) -> bool {
    let inner = unwrap_int_cast(expr);
    if let EvalExpr::Arith {
        op: ArithmeticOp::Plus,
        left,
        right,
        ..
    } = inner
    {
        return collect_bool_sum_terms(left, out) && collect_bool_sum_terms(right, out);
    }
    if is_boolean_predicate_expr(inner) {
        out.push(inner);
        return true;
    }
    false
}

/**
 * Match a Qdrant `min_should`-style sum of 2..=32 boolean predicates:
 * `(CAST(c1 AS UInt8) + CAST(c2 AS UInt8) + ... + CAST(cN AS UInt8))`.
 */
fn extract_bool_sum_terms(expr: &EvalExpr) -> Option<Vec<&EvalExpr>> {
    let inner = unwrap_int_cast(expr);
    if !matches!(
        inner,
        EvalExpr::Arith {
            op: ArithmeticOp::Plus,
            ..
        }
    ) {
        return None;
    }
    let mut terms = Vec::new();
    if collect_bool_sum_terms(inner, &mut terms) && terms.len() >= 2 && terms.len() <= 32 {
        Some(terms)
    } else {
        None
    }
}

/** Exact `O(n * k)` threshold bitmap: docs matching at least `k` of `bitmaps`. */
fn at_least_k_bitmaps(bitmaps: &[RoaringBitmap], k: usize) -> RoaringBitmap {
    if k == 0 || k > bitmaps.len() {
        return RoaringBitmap::new();
    }
    let mut at_least: Vec<RoaringBitmap> = (0..k).map(|_| RoaringBitmap::new()).collect();
    for bm in bitmaps {
        for j in (1..k).rev() {
            let promoted = &at_least[j - 1] & bm;
            at_least[j] |= promoted;
        }
        at_least[0] |= bm;
    }
    at_least.pop().unwrap()
}

fn eval_bool_sum_compare(
    source: &dyn SegmentFilterSource,
    terms: &[&EvalExpr],
    op: ComparisonOp,
    target: i128,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    for &t in terms {
        if expr_may_be_nullable(source, t) {
            return Ok(None);
        }
    }
    let mut bms = Vec::with_capacity(terms.len());
    for &t in terms {
        let Some(mut bm) = eval_filter_with_restrict(source, t, restrict)? else {
            return Ok(None);
        };
        if let Some(r) = restrict {
            bm &= r;
        }
        bms.push(bm);
    }
    let base = || match restrict {
        Some(r) => r.clone(),
        None => all_docs(source.row_count()),
    };
    let n = bms.len() as i128;
    let at_least = |k: i128| -> RoaringBitmap {
        if k <= 0 {
            base()
        } else if k > n {
            RoaringBitmap::new()
        } else {
            at_least_k_bitmaps(&bms, k as usize)
        }
    };
    let out = match op {
        ComparisonOp::GreaterOrEquals => at_least(target),
        ComparisonOp::Greater => at_least(target + 1),
        ComparisonOp::Less => {
            let mut b = base();
            b -= at_least(target);
            b
        }
        ComparisonOp::LessOrEquals => {
            let mut b = base();
            b -= at_least(target + 1);
            b
        }
        ComparisonOp::Equals => {
            if target < 0 || target > n {
                RoaringBitmap::new()
            } else {
                let mut hi = at_least(target);
                hi -= at_least(target + 1);
                hi
            }
        }
        ComparisonOp::NotEquals => {
            if target < 0 || target > n {
                base()
            } else {
                let mut eq = at_least(target);
                eq -= at_least(target + 1);
                let mut b = base();
                b -= eq;
                b
            }
        }
    };
    Ok(Some(out))
}

fn all_docs(row_count: u32) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    if row_count > 0 {
        bm.insert_range(0..row_count);
    }
    bm
}

fn write_roaring(bm: &RoaringBitmap, out: &mut Vec<u8>) -> Result<()> {
    let mut tmp = Vec::with_capacity(bm.serialized_size());
    bm.serialize_into(&mut tmp)
        .map_err(|e| Error::io(format!("failed to serialize roaring bitmap: {e}")))?;
    out.extend_from_slice(&(tmp.len() as u32).to_le_bytes());
    out.extend_from_slice(&tmp);
    Ok(())
}

fn read_roaring(buf: &[u8], pos: &mut usize) -> Result<RoaringBitmap> {
    let len = read_u32(buf, pos)? as usize;
    let slice = read_slice(buf, pos, len)?;
    RoaringBitmap::deserialize_from(slice)
        .map_err(|e| Error::format(format!("corrupt roaring bitmap in payload index: {e}")))
}

fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| Error::format("unexpected EOF in payload index"))?;
    *pos += 1;
    Ok(b)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        read_slice(buf, pos, 4)?.try_into().unwrap(),
    ))
}

fn read_i128(buf: &[u8], pos: &mut usize) -> Result<i128> {
    Ok(i128::from_le_bytes(
        read_slice(buf, pos, 16)?.try_into().unwrap(),
    ))
}

fn read_f64(buf: &[u8], pos: &mut usize) -> Result<f64> {
    Ok(f64::from_le_bytes(
        read_slice(buf, pos, 8)?.try_into().unwrap(),
    ))
}

fn read_u32_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u32>> {
    let byte_len = count
        .checked_mul(4)
        .ok_or_else(|| Error::format("VectorStore payload index u32 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0u32; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<4>().0) {
        *dst = u32::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_i128_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<i128>> {
    let byte_len = count
        .checked_mul(16)
        .ok_or_else(|| Error::format("VectorStore payload index i128 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0i128; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<16>().0) {
        *dst = i128::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_i64_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<i64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("VectorStore payload index i64 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0i64; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<8>().0) {
        *dst = i64::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_u64_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("VectorStore payload index u64 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0u64; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<8>().0) {
        *dst = u64::from_le_bytes(*c);
    }
    Ok(out)
}

fn roaring_from_unsorted_docs(docs: &[u32]) -> RoaringBitmap {
    if docs.is_empty() {
        return RoaringBitmap::new();
    }
    let mut tmp = docs.to_vec();
    tmp.sort_unstable();
    RoaringBitmap::from_sorted_iter(tmp).unwrap_or_default()
}

fn sorted_docs_range_smart(
    row_count: u32,
    nulls: &RoaringBitmap,
    docs: &[u32],
    start: usize,
    end: usize,
    restrict: Option<&RoaringBitmap>,
) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    let included = end - start;
    let excluded = docs.len().saturating_sub(included);
    if let Some(r) = restrict
        && (r.len() as usize) * 4 < included
    {
        let mut tmp = Vec::with_capacity((r.len() as usize).min(included));
        for &d in &docs[start..end] {
            if r.contains(d) {
                tmp.push(d);
            }
        }
        tmp.sort_unstable();
        return RoaringBitmap::from_sorted_iter(tmp).unwrap_or_default();
    }
    if included > excluded && docs.len() >= 64 {
        let mut out = all_docs(row_count);
        if !nulls.is_empty() {
            out -= nulls;
        }
        if excluded > 0 {
            let mut excl = Vec::with_capacity(excluded);
            excl.extend_from_slice(&docs[..start]);
            excl.extend_from_slice(&docs[end..]);
            excl.sort_unstable();
            if let Ok(excl_bm) = RoaringBitmap::from_sorted_iter(excl) {
                out -= excl_bm;
            }
        }
        return out;
    }
    roaring_from_unsorted_docs(&docs[start..end])
}

#[allow(clippy::too_many_arguments)]
fn lookup_sorted_hash_bytes<'a>(
    source: &'a dyn SegmentFilterSource,
    seg_col: usize,
    hashes: &[u64],
    docs: &[u32],
    target: &[u8],
    open_col: &mut Option<&'a OpenColumnFile>,
    scratch: &mut Vec<u8>,
    out: &mut RoaringBitmap,
) -> Result<()> {
    let h = hash_bytes64(target);
    let lo = hashes.partition_point(|&x| x < h);
    if lo >= hashes.len() || hashes[lo] != h {
        return Ok(());
    }
    let col = match *open_col {
        Some(c) => c,
        None => {
            let opened = source.open_column(seg_col)?;
            *open_col = Some(opened);
            opened
        }
    };
    let mut i = lo;
    while i < hashes.len() && hashes[i] == h {
        let doc = docs[i];
        if col.string_equals_at(doc, target, scratch)? {
            out.insert(doc);
        }
        i += 1;
    }
    Ok(())
}

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("overflow in payload index"))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::format("unexpected EOF in payload index"))?;
    *pos = end;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;

    #[test]
    fn binned_float_sorted_int_and_sorted_hash_roundtrip() {
        let store = MemFiles::new();
        store.create_dir("seg").unwrap();

        // 1. Unsorted Float64 -> BinnedFloat (tag 5)
        let frows: Vec<Row> = (0..512u32)
            .map(|i| vec![Value::Float64(((i * 97) % 512) as f64 * 0.25)])
            .collect();
        let bidx = ColumnPayloadIndex::build(&DataType::Float64, &frows, 0).unwrap();
        assert!(matches!(bidx, ColumnPayloadIndex::BinnedFloat { .. }));
        bidx.write_file(&store, "seg", 0, false).unwrap();
        let bidx2 = ColumnPayloadIndex::read_file(&store, "seg", 0).unwrap();
        assert!(matches!(bidx2, ColumnPayloadIndex::BinnedFloat { .. }));

        // 2. Unsorted high-cardinality Int64 (> 65_536 distinct) -> SortedInt (tag 6)
        let n = MAX_INVERTED_DISTINCT + 128;
        let irows: Vec<Row> = (0..n)
            .map(|i| vec![Value::Int64(((i * 48_271 + 17) % n) as i64)])
            .collect();
        let sidx = ColumnPayloadIndex::build(&DataType::Int64, &irows, 0).unwrap();
        assert!(matches!(sidx, ColumnPayloadIndex::SortedInt { .. }));
        sidx.write_file(&store, "seg", 1, false).unwrap();
        let sidx2 = ColumnPayloadIndex::read_file(&store, "seg", 1).unwrap();
        match sidx2 {
            ColumnPayloadIndex::SortedInt { keys, docs, .. } => {
                assert_eq!(keys.len(), n);
                assert_eq!(docs.len(), n);
                assert!(keys.windows(2).all(|w| w[0] <= w[1]));
            }
            other => panic!("expected SortedInt, got {other:?}"),
        }

        // 3. Unsorted high-cardinality String (> 65_536 distinct) -> SortedHashBytes (tag 7)
        let srows: Vec<Row> = (0..n)
            .map(|i| {
                vec![Value::String(
                    format!("org-{:06}", (i * 31_337) % n).into_bytes().into(),
                )]
            })
            .collect();
        let hidx = ColumnPayloadIndex::build(&DataType::String, &srows, 0).unwrap();
        assert!(matches!(hidx, ColumnPayloadIndex::SortedHashBytes { .. }));
        hidx.write_file(&store, "seg", 2, false).unwrap();
        let hidx2 = ColumnPayloadIndex::read_file(&store, "seg", 2).unwrap();
        match hidx2 {
            ColumnPayloadIndex::SortedHashBytes { hashes, docs, .. } => {
                assert_eq!(hashes.len(), n);
                assert_eq!(docs.len(), n);
                assert!(hashes.windows(2).all(|w| w[0] <= w[1]));
            }
            other => panic!("expected SortedHashBytes, got {other:?}"),
        }

        // 4. Array(String) & Array(Int64) -> InvertedBytes / InvertedInt
        let a_str_rows: Vec<Row> = vec![
            vec![Value::Array(
                vec![
                    Value::String(b"rust".to_vec().into()),
                    Value::String(b"prod".to_vec().into()),
                ]
                .into_boxed_slice(),
            )],
            vec![Value::Array(
                vec![
                    Value::String(b"cloud".to_vec().into()),
                    Value::String(b"prod".to_vec().into()),
                ]
                .into_boxed_slice(),
            )],
        ];
        let a_str_idx = ColumnPayloadIndex::build(
            &DataType::Array(std::sync::Arc::new(DataType::String)),
            &a_str_rows,
            0,
        )
        .unwrap();
        assert!(matches!(
            a_str_idx,
            ColumnPayloadIndex::InvertedArray { .. }
        ));
        a_str_idx.write_file(&store, "seg", 3, false).unwrap();
        let a_str_idx = ColumnPayloadIndex::read_file(&store, "seg", 3).unwrap();
        assert!(matches!(
            a_str_idx,
            ColumnPayloadIndex::InvertedArray { .. }
        ));
        assert_eq!(
            lookup_inverted_value(&a_str_idx, &Value::String(b"prod".to_vec().into()))
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            lookup_inverted_value(&a_str_idx, &Value::String(b"rust".to_vec().into()))
                .unwrap()
                .len(),
            1
        );

        let a_int_rows: Vec<Row> = vec![
            vec![Value::Array(
                vec![Value::Int64(104), Value::Int64(219)].into_boxed_slice(),
            )],
            vec![Value::Array(
                vec![Value::Int64(219), Value::Int64(307)].into_boxed_slice(),
            )],
        ];
        let a_int_idx = ColumnPayloadIndex::build(
            &DataType::Array(std::sync::Arc::new(DataType::Int64)),
            &a_int_rows,
            0,
        )
        .unwrap();
        assert!(matches!(
            a_int_idx,
            ColumnPayloadIndex::InvertedArray { .. }
        ));
        assert_eq!(
            lookup_inverted_value(&a_int_idx, &Value::Int64(219))
                .unwrap()
                .len(),
            2
        );
        // Verify at_least_k_bitmaps (min_should threshold counting)
        let b0: RoaringBitmap = [0, 1, 2].into_iter().collect();
        let b1: RoaringBitmap = [1, 2, 3].into_iter().collect();
        let b2: RoaringBitmap = [2, 3, 4].into_iter().collect();
        assert_eq!(
            at_least_k_bitmaps(&[b0.clone(), b1.clone(), b2.clone()], 2)
                .iter()
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            at_least_k_bitmaps(&[b0, b1, b2], 3)
                .iter()
                .collect::<Vec<_>>(),
            vec![2]
        );
        // Embedding columns Array(Float32) must NOT build payload indexes.
        let vec_rows: Vec<Row> = vec![vec![Value::Array(
            vec![Value::Float64(0.1), Value::Float64(0.2)].into_boxed_slice(),
        )]];
        assert!(
            ColumnPayloadIndex::build(
                &DataType::Array(std::sync::Arc::new(DataType::Float32)),
                &vec_rows,
                0,
            )
            .is_none()
        );

        // 5. Map(String, String) -> InvertedBytes (presence + kv + missing key = "")
        let map_ty = DataType::Map(std::sync::Arc::new(coordinator_types::MapDef {
            key: DataType::String,
            value: DataType::String,
        }));
        let map_rows: Vec<Row> = vec![
            vec![Value::Map(Box::new([
                (
                    Value::String(b"env".to_vec().into()),
                    Value::String(b"prod".to_vec().into()),
                ),
                (
                    Value::String(b"vip".to_vec().into()),
                    Value::String(b"gold".to_vec().into()),
                ),
            ]))],
            vec![Value::Map(Box::new([(
                Value::String(b"env".to_vec().into()),
                Value::String(b"dev".to_vec().into()),
            )]))],
        ];
        let midx = ColumnPayloadIndex::build(&map_ty, &map_rows, 0).unwrap();
        let ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        } = midx
        else {
            panic!("expected InvertedBytes for Map(String, String)");
        };
        let prod = lookup_map_kv_bitmap(2, &keys, &offsets, &blobs, b"env", b"prod");
        assert_eq!(prod.iter().collect::<Vec<_>>(), vec![0]);
        let missing_vip = lookup_map_kv_bitmap(2, &keys, &offsets, &blobs, b"vip", b"");
        assert_eq!(missing_vip.iter().collect::<Vec<_>>(), vec![1]);

        // 6. ASCII case-fold and substring helpers
        assert!(eq_ascii_folded(b"Acme07", b"acme07", false));
        assert!(!eq_ascii_folded(b"Acme07", b"ACME07", false));
        assert!(eq_ascii_folded(b"Acme07", b"ACME07", true));
        assert!(starts_with_ascii_folded(
            b"DocsApi04P12",
            b"docsapi04",
            false
        ));
        assert!(contains_bytes(b"Guide_1_VectorDB_v2", b"vectordb", true));
        assert!(!contains_bytes(b"Guide_1_VectorDB_v2", b"vectordb", false));

        // 7. UUID payload index (low-card -> InvertedBytes with big-endian 16B keys;
        //    high-card > 65_536 -> SortedHashBytes) + DateTime high-card -> SortedInt
        let u0 = Value::UInt128([0x1111_2222_3333_4444, 0xaaaa_bbbb_cccc_dddd]);
        let u1 = Value::UInt128([0x5555_6666_7777_8888, 0xffff_0000_1111_2222]); // high bit set (> i128::MAX)
        let urows: Vec<Row> = vec![vec![u0.clone()], vec![u1.clone()], vec![u0.clone()]];
        let uidx = ColumnPayloadIndex::build(&DataType::Uuid, &urows, 0).unwrap();
        let ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        } = uidx
        else {
            panic!("expected InvertedBytes for UUID");
        };
        assert_eq!(keys.len(), 2);
        let target_be = uuid_to_be_bytes(&u1).unwrap();
        let pos = keys
            .binary_search_by(|k| k.as_slice().cmp(&target_be))
            .unwrap();
        assert_eq!(
            ColumnPayloadIndex::decode_blob(&offsets, &blobs, pos)
                .iter()
                .collect::<Vec<_>>(),
            vec![1]
        );

        let dt_rows: Vec<Row> = (0..1024u64)
            .map(|i| vec![Value::UInt64(1_700_000_000 + ((i * 7919) % 1024))])
            .collect();
        let dt_idx = ColumnPayloadIndex::build(&DataType::DateTime(None), &dt_rows, 0).unwrap();
        assert!(matches!(dt_idx, ColumnPayloadIndex::SortedInt { .. }));

        // 8. Nested JSON payload index (String, order-preserving signed Int64, Bool)
        let json_ty = DataType::Json(Arc::new(coordinator_types::JsonDef::default()));
        let make_json = |team: &str, tier: i64, active: bool| {
            Value::Json(Box::new(coordinator_types::JsonObject {
                paths: Box::new([
                    (
                        Box::from("flags.active"),
                        Value::Dynamic(Box::new((
                            DataType::Bool,
                            Value::UInt64(u64::from(active)),
                        ))),
                    ),
                    (
                        Box::from("user.team"),
                        Value::Dynamic(Box::new((
                            DataType::String,
                            Value::String(team.as_bytes().to_vec().into()),
                        ))),
                    ),
                    (
                        Box::from("user.tier"),
                        Value::Dynamic(Box::new((DataType::Int64, Value::Int64(tier)))),
                    ),
                ]),
            }))
        };
        let jrows: Vec<Row> = vec![
            vec![make_json("alpha", -5, true)],
            vec![make_json("beta", 4, false)],
            vec![make_json("alpha", 10, true)],
        ];
        let jidx = ColumnPayloadIndex::build(&json_ty, &jrows, 0).unwrap();
        let ColumnPayloadIndex::InvertedBytes {
            keys,
            offsets,
            blobs,
            ..
        } = jidx
        else {
            panic!("expected InvertedBytes for JSON");
        };
        let k_alpha = encode_json_str_key(b"user.team", b"alpha");
        let idx = keys
            .binary_search_by(|k| k.as_slice().cmp(&k_alpha))
            .unwrap();
        assert_eq!(
            ColumnPayloadIndex::decode_blob(&offsets, &blobs, idx)
                .iter()
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        // Verify order-preserving signed i64 encoding: -5 < 4 < 10.
        assert!(encode_json_int_key(b"user.tier", -5) < encode_json_int_key(b"user.tier", 4));
        assert!(encode_json_int_key(b"user.tier", 4) < encode_json_int_key(b"user.tier", 10));
    }

    #[test]
    fn payload_filter_guards_collation_nan_precision_and_cross_types() {
        use coordinator_expr::InSet;
        use coordinator_types::{ArgType, Collation};
        use std::num::NonZeroU32;

        struct StubSource {
            rows: u32,
            meta: SegmentColumnMeta,
            pidx: ColumnPayloadIndex,
        }

        impl SegmentFilterSource for StubSource {
            fn row_count(&self) -> u32 {
                self.rows
            }
            fn column_meta(&self, table_col: usize) -> Option<(usize, &SegmentColumnMeta)> {
                (table_col == 0).then_some((0, &self.meta))
            }
            fn payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>> {
                Ok((seg_col == 0).then_some(&self.pidx))
            }
            fn open_column(&self, _seg_col: usize) -> Result<&OpenColumnFile> {
                Err(Error::format("stub source has no column files"))
            }
        }

        // 1. Exactness guard on `value_to_f64` for large integers (> 2^53)
        assert_eq!(
            value_to_f64(&Value::Int64(1i64 << 53)),
            Some((1i64 << 53) as f64)
        );
        assert_eq!(value_to_f64(&Value::Int64((1i64 << 53) + 1)), None);
        assert_eq!(value_to_f64(&Value::Int64(i64::MAX)), None);
        assert_eq!(value_to_f64(&Value::Int64(i64::MIN)), Some(i64::MIN as f64));
        assert_eq!(value_to_f64(&Value::UInt64(u64::MAX)), None);
        assert_eq!(value_to_f64(&Value::UInt64((1u64 << 53) + 1)), None);

        // 2. Cross-type raw-order guard rejects unit/scale/padding mismatches
        assert!(!types_share_raw_order(
            &DataType::DateTime(None),
            &DataType::Date
        ));
        assert!(!types_share_raw_order(
            &DataType::DateTime(None),
            &DataType::Date32
        ));
        assert!(!types_share_raw_order(
            &DataType::DateTime(None),
            &DataType::DateTime64(3, None)
        ));
        assert!(!types_share_raw_order(
            &DataType::Date,
            &DataType::DateTime(None)
        ));
        assert!(!types_share_raw_order(
            &DataType::DateTime64(3, None),
            &DataType::DateTime64(6, None)
        ));
        assert!(!types_share_raw_order(
            &DataType::DateTime64(3, None),
            &DataType::Int64
        ));
        assert!(!types_share_raw_order(
            &DataType::Int64,
            &DataType::Decimal {
                precision: 10,
                scale: 2,
            }
        ));
        assert!(!types_share_raw_order(
            &DataType::Float64,
            &DataType::Decimal {
                precision: 10,
                scale: 2,
            }
        ));
        assert!(!types_share_raw_order(
            &DataType::String,
            &DataType::FixedString(8)
        ));
        assert!(types_share_raw_order(&DataType::Date, &DataType::Date32));
        assert!(types_share_raw_order(
            &DataType::DateTime(None),
            &DataType::from_name("DateTime('UTC')").unwrap()
        ));
        assert!(types_share_raw_order(
            &DataType::DateTime64(3, None),
            &DataType::from_name("DateTime64(3, 'UTC')").unwrap()
        ));
        assert!(types_share_raw_order(&DataType::Int64, &DataType::UInt32));
        assert!(types_share_raw_order(&DataType::Float64, &DataType::Int64));

        // 3. `Float64 != NaN` matches all non-NULL rows in both NumericMetaFloat and BinnedFloat
        let meta_f64 = SegmentColumnMeta {
            name: "score".into(),
            data_type: DataType::Nullable(Arc::new(DataType::Float64)),
            kind: crate::codec::ColumnStorageKind::Fixed { width: 8 },
            bytes_on_disk: 0,
        };
        let mut nulls = RoaringBitmap::new();
        nulls.insert(1);
        let num_src = StubSource {
            rows: 3,
            meta: meta_f64.clone(),
            pidx: ColumnPayloadIndex::NumericMetaFloat {
                min: 1.0,
                max: 5.0,
                sorted_asc: false,
                nulls: nulls.clone(),
            },
        };
        let neq_nan = EvalExpr::Compare {
            op: ComparisonOp::NotEquals,
            null_safe: false,
            call: Arc::new(
                CompareSource::dispatch(
                    ComparisonOp::NotEquals,
                    Collation::Binary,
                    ArgType::column(&meta_f64.data_type),
                    ArgType::constant(&DataType::Float64),
                )
                .unwrap(),
            ),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(Value::Float64(f64::NAN))),
        };
        let eq_nan = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::new(
                CompareSource::dispatch(
                    ComparisonOp::Equals,
                    Collation::Binary,
                    ArgType::column(&meta_f64.data_type),
                    ArgType::constant(&DataType::Float64),
                )
                .unwrap(),
            ),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(Value::Float64(f64::NAN))),
        };
        assert_eq!(
            eval_filter_bitmap(&num_src, &neq_nan)
                .unwrap()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert!(
            eval_filter_bitmap(&num_src, &eq_nan)
                .unwrap()
                .unwrap()
                .is_empty()
        );

        let frows: Vec<Row> = (0..512u32)
            .map(|i| {
                if i == 1 {
                    vec![Value::Null]
                } else {
                    vec![Value::Float64(((i * 97) % 512) as f64 * 0.25)]
                }
            })
            .collect();
        let bidx = ColumnPayloadIndex::build(&meta_f64.data_type, &frows, 0).unwrap();
        assert!(matches!(bidx, ColumnPayloadIndex::BinnedFloat { .. }));
        let bin_src = StubSource {
            rows: 512,
            meta: meta_f64,
            pidx: bidx,
        };
        let bin_neq = eval_filter_bitmap(&bin_src, &neq_nan).unwrap().unwrap();
        assert_eq!(bin_neq.len(), 511);
        assert!(!bin_neq.contains(1));
        assert!(
            eval_filter_bitmap(&bin_src, &eq_nan)
                .unwrap()
                .unwrap()
                .is_empty()
        );

        // 4. Non-binary collation falls back cleanly for Compare, Between, and InList
        let srows = vec![
            vec![Value::String(b"Alice".to_vec().into())],
            vec![Value::String(b"bob".to_vec().into())],
        ];
        let sidx = ColumnPayloadIndex::build(&DataType::String, &srows, 0).unwrap();
        let str_src = StubSource {
            rows: 2,
            meta: SegmentColumnMeta {
                name: "name".into(),
                data_type: DataType::String,
                kind: crate::codec::ColumnStorageKind::PlainString,
                bytes_on_disk: 0,
            },
            pidx: sidx,
        };
        let locale = Collation::Locale(NonZeroU32::new(1).unwrap());
        let locale_eq = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::new(
                CompareSource::dispatch(
                    ComparisonOp::Equals,
                    locale,
                    ArgType::column(&DataType::String),
                    ArgType::constant(&DataType::String),
                )
                .unwrap(),
            ),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(Value::String(b"alice".to_vec().into()))),
        };
        assert!(eval_filter_bitmap(&str_src, &locale_eq).unwrap().is_none());

        let locale_in = EvalExpr::InList {
            return_type: DataType::UInt8,
            negated: false,
            subject: Box::new(EvalExpr::Column(0)),
            set: InSet {
                ty: DataType::String,
                collation: locale,
                values: Arc::from([Value::String(b"alice".to_vec().into())]),
            },
            items: Vec::new(),
        };
        assert!(eval_filter_bitmap(&str_src, &locale_in).unwrap().is_none());
    }
}
