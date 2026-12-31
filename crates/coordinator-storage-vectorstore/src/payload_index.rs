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
 *
 * Implementation details are split across cohesive submodules under `payload_index/`:
 * - `build`: constructing [`ColumnPayloadIndex`] variants from column rows.
 * - `codec`: `VSP\x02` / legacy `VSP\x01` persistence, CRC verification, and binary decoders.
 * - `planner`: zero-I/O [`can_evaluate_filter_inline`] capability checks.
 * - `eval`: top-level `EvalExpr -> RoaringBitmap` compiler, `AND` cost-ordering, and boolean sums.
 * - `scalar`: scalar column comparisons, ranges, binned-float ranges, arithmetic, and hash lookups.
 * - `fixed_scan`: direct disk-backed fixed-width scans, restricted scans, and sorted binary search.
 * - `json_map`: JSON subcolumn and `Map(String, String)` key encoding and evaluation.
 * - `array`: array element membership and array-length predicate evaluation.
 * - `geo`: geospatial radius and `point_in_polygon` coarse-bbox + exact verification.
 * - `helpers`: bitmap utilities, expression extractors, ASCII folding, and type/value guards.
 */

use coordinator_types::Result;
use roaring::RoaringBitmap;

use crate::codec::{OpenColumnFile, SegmentColumnMeta};

mod array;
mod build;
mod codec;
mod eval;
mod fixed_scan;
mod geo;
mod helpers;
mod json_map;
mod planner;
mod scalar;

#[cfg(test)]
mod tests;

pub use eval::eval_filter_bitmap;
pub use planner::can_evaluate_filter_inline;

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
}

/** Context supplied by a segment for fast inline predicate evaluation. */
pub trait SegmentFilterSource {
    fn row_count(&self) -> u32;
    fn column_meta(&self, table_col: usize) -> Option<(usize, &SegmentColumnMeta)>;
    fn payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>>;
    fn open_column(&self, seg_col: usize) -> Result<&OpenColumnFile>;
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
