/*!
 * Lock-free, cache-friendly runtime Bloom + Min/Max join filters.
 *
 * A [`RuntimeFilter`] starts in [`RuntimeFilterState::Pending`] and transitions at most once
 * into either [`RuntimeFilterState::Ready`] (carrying a [`RuntimeFilterData`]) or
 * [`RuntimeFilterState::Bypassed`]. Readers on the hot scan path perform a single atomic
 * acquire load and zero heap allocations per row.
 *
 * All filter checks are strictly conservative (zero false negatives for SQL equality joins):
 * `NULL` and `NaN` keys never match under SQL `=`, `-0.0` is canonicalized to `+0.0`, and any
 * unsupported type, capacity overflow, or memory-budget refusal transitions the filter cleanly
 * to [`RuntimeFilterState::Bypassed`] without failing the query.
 */

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

use coordinator_columns::{
    CodesView, Column, ColumnBuffer, ColumnView, ColumnViewWithNulls, OffsetsView, RowSelection,
};
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{DataType, Value, bf16_to_f32, f16_to_f64};

/** Default upper bound in bytes for a single runtime Bloom filter (8 MiB). */
pub const DEFAULT_RUNTIME_FILTER_MAX_BYTES: usize = 8 * 1024 * 1024;

/** Maximum number of distinct keys stored in the exact zero-FPR [`SmallKeySet`] fast path. */
pub const SMALL_SET_MAX_KEYS: usize = 64;

/** Size of one 256-bit split-block Bloom filter block in bytes (`8 * sizeof(u32)`). */
const BLOOM_BLOCK_BYTES: usize = 32;

/** Target Bloom density in bits per distinct key (~1% false-positive rate). */
const TARGET_BITS_PER_KEY: u64 = 10;

/**
 * Minimum useful Bloom density in bits per distinct key (~9% FPR).
 * Beyond this load factor the filter degrades into noise and is bypassed to avoid wasted probes.
 */
const MIN_BITS_PER_KEY: u64 = 6;

/** Maximum byte length of a string/bytes key tracked inside [`MinMaxEnvelope::Bytes`]. */
const MAX_ENVELOPE_BYTES: usize = 256;

/** Upper bound on temporary 64-bit hashes buffered before promoting directly to a Bloom filter. */
const MAX_HASH_BUFFER_LEN: usize = 262_144;

/** Odd multiplicative salt constants for the 8 lanes of each 256-bit Bloom block. */
const BLOOM_SALT: [u32; 8] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

/** Golden-ratio seed mixed into 64-bit hashes so `0` gets full avalanche across all bits. */
const HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

const STATE_PENDING: u8 = 0;
const STATE_READY: u8 = 1;
const STATE_BYPASSED: u8 = 2;

static PENDING_STATE: RuntimeFilterState = RuntimeFilterState::Pending;

/** Strip `LowCardinality`, `Nullable`, and `SimpleAggregateFunction` wrappers from a key type. */
#[inline]
fn unwrap_key_type(mut ty: &DataType) -> &DataType {
    loop {
        match ty {
            DataType::LowCardinality(inner) | DataType::Nullable(inner) => ty = inner,
            DataType::SimpleAggregateFunction(sig) => ty = &sig.args[0],
            _ => return ty,
        }
    }
}

/** Canonical storage family for runtime filter keys. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    Unsigned,
    Signed,
    Float,
    Bytes,
    Uuid,
    IPv6,
    UInt128,
    Int128,
}

impl KeyKind {
    fn from_data_type(ty: &DataType) -> Option<Self> {
        match unwrap_key_type(ty) {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => Some(Self::Unsigned),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_) => Some(Self::Signed),
            DataType::Decimal { precision, .. } if *precision <= 18 => Some(Self::Signed),
            DataType::Decimal { precision, .. } if *precision <= 38 => Some(Self::Int128),
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                Some(Self::Float)
            }
            DataType::String | DataType::FixedString(_) => Some(Self::Bytes),
            DataType::Uuid => Some(Self::Uuid),
            DataType::IPv6 => Some(Self::IPv6),
            DataType::UInt128 => Some(Self::UInt128),
            DataType::Int128 => Some(Self::Int128),
            _ => None,
        }
    }

    #[inline]
    fn uses_bytes_storage(self) -> bool {
        matches!(
            self,
            Self::Bytes | Self::Uuid | Self::IPv6 | Self::UInt128 | Self::Int128
        )
    }
}

/** Canonicalize `-0.0` to `+0.0` so floating-point equality agrees with SQL `=`. */
#[inline(always)]
fn canonical_f64(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/** Fast deterministic 64-bit SplitMix64 avalanche mixer. */
#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/** Deterministic 64-bit hash of a scalar 64-bit word. */
#[inline(always)]
fn hash_u64(value: u64) -> u64 {
    mix64(value.wrapping_add(HASH_SEED))
}

/** Deterministic 64-bit hash of an arbitrary byte slice. */
#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    const K1: u64 = 0xa076_1d64_78bd_642f;
    const K2: u64 = 0xe703_7ed1_a0b4_28db;
    let mut h = (bytes.len() as u64).wrapping_mul(K1) ^ HASH_SEED;
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        h = mix64(h ^ word.wrapping_mul(K2));
    }
    if !rem.is_empty() {
        let mut tail = [0u8; 8];
        tail[..rem.len()].copy_from_slice(rem);
        let word = u64::from_le_bytes(tail);
        h = mix64(h ^ word.wrapping_mul(K2));
    }
    mix64(h)
}

/** Encode a UUID (`[low, high]` limbs) in ascending comparison order (low half first). */
#[inline(always)]
fn encode_uuid_limbs(limbs: [u64; 2]) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[0..8].copy_from_slice(&limbs[0].to_be_bytes());
    out[8..16].copy_from_slice(&limbs[1].to_be_bytes());
    out
}

/** Decode a UUID stored in `ColumnBuffer::Fixed` (`[high_le, low_le]`) into comparison-order bytes. */
#[inline(always)]
fn encode_uuid_fixed_slice(slice: &[u8]) -> [u8; 16] {
    let high = u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]);
    let low = u64::from_le_bytes([
        slice[8], slice[9], slice[10], slice[11], slice[12], slice[13], slice[14], slice[15],
    ]);
    encode_uuid_limbs([low, high])
}

/** Encode an unsigned 128-bit integer (`IPv6` or `UInt128`) into big-endian comparison-order bytes. */
#[inline(always)]
fn encode_u128_order(value: u128) -> [u8; 16] {
    value.to_be_bytes()
}

/** Encode a signed 128-bit integer (`Int128` / wide `Decimal`) into order-preserving big-endian bytes. */
#[inline(always)]
fn encode_i128_order(value: i128) -> [u8; 16] {
    ((value as u128) ^ (1u128 << 127)).to_be_bytes()
}

/** Decode a 16-byte canonical key back into a [`Value`] for the given [`KeyKind`]. */
fn decode_fixed16_value(kind: KeyKind, bytes: &[u8]) -> Value {
    let Ok(raw) = <[u8; 16]>::try_from(bytes) else {
        return Value::String(bytes.into());
    };
    match kind {
        KeyKind::Uuid => {
            let low = u64::from_be_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]);
            let high = u64::from_be_bytes([
                raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
            ]);
            Value::UInt128([low, high])
        }
        KeyKind::IPv6 | KeyKind::UInt128 => Value::from_u128(u128::from_be_bytes(raw)),
        KeyKind::Int128 => {
            let v = u128::from_be_bytes(raw);
            Value::from_i128((v ^ (1u128 << 127)) as i128)
        }
        _ => Value::String(bytes.into()),
    }
}

/** Extract canonical byte representation for byte-family values without heap allocation. */
enum CanonicalBytes<'a> {
    Borrowed(&'a [u8]),
    Fixed16([u8; 16]),
}

impl<'a> CanonicalBytes<'a> {
    #[inline(always)]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Borrowed(slice) => slice,
            Self::Fixed16(arr) => arr.as_slice(),
        }
    }
}

#[inline]
fn extract_canonical_bytes(kind: KeyKind, value: &Value) -> Option<CanonicalBytes<'_>> {
    match (kind, value) {
        (KeyKind::Bytes, Value::String(bytes)) => Some(CanonicalBytes::Borrowed(bytes.as_ref())),
        (KeyKind::Uuid, Value::UInt128(limbs)) => {
            Some(CanonicalBytes::Fixed16(encode_uuid_limbs(*limbs)))
        }
        (KeyKind::IPv6 | KeyKind::UInt128, Value::UInt128(_)) => {
            Some(CanonicalBytes::Fixed16(encode_u128_order(value.as_u128()?)))
        }
        (KeyKind::Int128, Value::Int128(_)) => {
            Some(CanonicalBytes::Fixed16(encode_i128_order(value.as_i128()?)))
        }
        _ => None,
    }
}

/** One cache-aligned 256-bit block of a [`SplitBlockBloom`] filter. */
#[repr(C, align(32))]
#[derive(Debug, Clone, Copy, Default)]
struct BloomBlock([u32; 8]);

const _: () = assert!(std::mem::size_of::<BloomBlock>() == BLOOM_BLOCK_BYTES);

/**
 * Cache-friendly 256-bit Split-Block Bloom filter with power-of-two block count.
 *
 * Every probe touches exactly one 32-byte aligned block (8 x `u32` words) using the upper
 * 32 bits of the 64-bit hash for block selection and the lower 32 bits multiplied by 8 odd
 * lane salts to compute one bit per 32-bit word.
 */
#[derive(Debug, Clone)]
pub struct SplitBlockBloom {
    blocks: Vec<BloomBlock>,
    block_mask: usize,
}

impl SplitBlockBloom {
    /**
     * Allocate a zeroed Split-Block Bloom filter with `num_blocks` 256-bit blocks.
     *
     * `num_blocks` is rounded up to a power of two (minimum 1).
     */
    pub fn with_blocks(num_blocks: usize) -> Self {
        let count = num_blocks.max(1).next_power_of_two();
        Self {
            blocks: vec![BloomBlock::default(); count],
            block_mask: count - 1,
        }
    }

    /** Number of 256-bit blocks (always a power of two). */
    #[inline]
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /** Total heap memory occupied by the Bloom block array in bytes. */
    #[inline]
    pub fn byte_size(&self) -> usize {
        self.blocks.len() * BLOOM_BLOCK_BYTES
    }

    /** Maximum distinct keys this filter can hold before exceeding the useful load factor. */
    #[inline]
    pub fn max_useful_keys(&self) -> u64 {
        max_useful_keys_for_blocks(self.blocks.len())
    }

    /** Insert a precomputed 64-bit key hash into the filter. */
    #[inline(always)]
    pub fn insert_hash(&mut self, hash: u64) {
        let block_idx = ((hash >> 32) as usize) & self.block_mask;
        let key = hash as u32;
        let words = &mut self.blocks[block_idx].0;
        for (word, &salt) in words.iter_mut().zip(&BLOOM_SALT) {
            *word |= 1u32 << (key.wrapping_mul(salt) >> 27);
        }
    }

    /**
     * Insert a precomputed 64-bit key hash and return `true` if at least one previously
     * unset bit was flipped (approximates distinct insertions during streaming build).
     */
    #[inline(always)]
    pub fn insert_hash_check_new(&mut self, hash: u64) -> bool {
        let block_idx = ((hash >> 32) as usize) & self.block_mask;
        let key = hash as u32;
        let words = &mut self.blocks[block_idx].0;
        let mut changed = 0u32;
        for (word, &salt) in words.iter_mut().zip(&BLOOM_SALT) {
            let mask = 1u32 << (key.wrapping_mul(salt) >> 27);
            changed |= mask & !*word;
            *word |= mask;
        }
        changed != 0
    }

    /** Probe a precomputed 64-bit key hash. Returns `false` only when provably absent. */
    #[inline(always)]
    pub fn contains_hash(&self, hash: u64) -> bool {
        let block_idx = ((hash >> 32) as usize) & self.block_mask;
        let key = hash as u32;
        let words = &self.blocks[block_idx].0;
        let mut present = true;
        for (&word, &salt) in words.iter().zip(&BLOOM_SALT) {
            let mask = 1u32 << (key.wrapping_mul(salt) >> 27);
            present &= (word & mask) != 0;
        }
        present
    }
}

/** Largest power-of-two block count fitting within `max_bytes`, or `0` if `< 32` bytes. */
#[inline]
fn max_blocks_for_bytes(max_bytes: usize) -> usize {
    let raw = max_bytes / BLOOM_BLOCK_BYTES;
    if raw == 0 {
        return 0;
    }
    1usize << (usize::BITS - 1 - raw.leading_zeros())
}

/** Maximum distinct keys that remain below the bypass load factor for `num_blocks`. */
#[inline]
fn max_useful_keys_for_blocks(num_blocks: usize) -> u64 {
    ((num_blocks as u64).saturating_mul(256)) / MIN_BITS_PER_KEY
}

/**
 * Compute the optimal power-of-two block count for `distinct_keys` at ~10 bits/key,
 * bounded by `max_blocks`. Returns `None` if `distinct_keys` exceeds useful capacity.
 */
fn choose_block_count(distinct_keys: u64, max_blocks: usize) -> Option<usize> {
    if max_blocks == 0 {
        return None;
    }
    if distinct_keys > max_useful_keys_for_blocks(max_blocks) {
        return None;
    }
    let min_bits = distinct_keys.saturating_mul(TARGET_BITS_PER_KEY);
    let min_blocks = min_bits.div_ceil(256).max(1);
    let desired = usize::try_from(min_blocks)
        .ok()
        .and_then(usize::checked_next_power_of_two)
        .unwrap_or(max_blocks);
    Some(desired.min(max_blocks))
}

/**
 * Typed inclusive `[min, max]` key range envelope for O(1) part and granule pruning.
 */
#[derive(Debug, Clone, PartialEq)]
pub enum MinMaxEnvelope {
    UInt64 { min: u64, max: u64 },
    Int64 { min: i64, max: i64 },
    Float64 { min: f64, max: f64 },
    Bytes { min: Box<[u8]>, max: Box<[u8]> },
}

impl MinMaxEnvelope {
    /** Check whether a single `u64` falls within the envelope. */
    #[inline(always)]
    pub fn contains_u64(&self, value: u64) -> bool {
        match self {
            Self::UInt64 { min, max } => value >= *min && value <= *max,
            _ => true,
        }
    }

    /** Check whether a single `i64` falls within the envelope. */
    #[inline(always)]
    pub fn contains_i64(&self, value: i64) -> bool {
        match self {
            Self::Int64 { min, max } => value >= *min && value <= *max,
            _ => true,
        }
    }

    /** Check whether a canonical non-NaN `f64` falls within the envelope. */
    #[inline(always)]
    pub fn contains_f64(&self, value: f64) -> bool {
        match self {
            Self::Float64 { min, max } => value >= *min && value <= *max,
            _ => true,
        }
    }

    /** Check whether a canonical byte key falls within the envelope. */
    #[inline(always)]
    pub fn contains_bytes(&self, value: &[u8]) -> bool {
        match self {
            Self::Bytes { min, max } => value >= min.as_ref() && value <= max.as_ref(),
            _ => true,
        }
    }
}

/** Whether a runtime filter built for `filter_ty` can safely prune a column of type `col_ty`. */
fn is_compatible_column_type(filter_ty: &DataType, col_ty: &DataType) -> bool {
    fn is_plain_signed_int(ty: &DataType) -> bool {
        matches!(
            ty,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    }
    fn is_plain_unsigned_int(ty: &DataType) -> bool {
        matches!(
            ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    }
    fn is_float_type(ty: &DataType) -> bool {
        matches!(
            ty,
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
        )
    }
    let f = unwrap_key_type(filter_ty);
    let c = unwrap_key_type(col_ty);
    if f == c {
        return KeyKind::from_data_type(f).is_some();
    }
    if (is_plain_signed_int(f) || is_plain_unsigned_int(f))
        && (is_plain_signed_int(c) || is_plain_unsigned_int(c))
    {
        return true;
    }
    if is_float_type(f) && is_float_type(c) {
        return true;
    }
    false
}

/** Unsigned integer domain upper bound for `ty`, when `ty` uses unsigned `Value::UInt64` storage. */
fn unsigned_domain_max(ty: &DataType) -> Option<u64> {
    match ty {
        DataType::Bool => Some(1),
        DataType::UInt8 => Some(u64::from(u8::MAX)),
        DataType::UInt16 | DataType::Date => Some(u64::from(u16::MAX)),
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => Some(u64::from(u32::MAX)),
        DataType::UInt64 => Some(u64::MAX),
        _ => None,
    }
}

/** Signed integer domain bounds for `ty`, when `ty` uses signed `Value::Int64` storage. */
fn signed_domain_bounds(ty: &DataType) -> Option<(i64, i64)> {
    match ty {
        DataType::Int8 | DataType::Enum8(_) => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 | DataType::Enum16(_) => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 | DataType::Date32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        DataType::Int64
        | DataType::DateTime64(..)
        | DataType::Time
        | DataType::Time64(_)
        | DataType::Interval(_) => Some((i64::MIN, i64::MAX)),
        DataType::Decimal { precision, .. } if *precision <= 18 => Some((i64::MIN, i64::MAX)),
        _ => None,
    }
}

impl MinMaxEnvelope {
    /** Convert this envelope into typed `(min, max)` [`Value`] bounds for storage index pruning. */
    pub fn to_values(&self, key_type: &DataType) -> (Value, Value) {
        match self {
            Self::UInt64 { min, max } => (Value::UInt64(*min), Value::UInt64(*max)),
            Self::Int64 { min, max } => (Value::Int64(*min), Value::Int64(*max)),
            Self::Float64 { min, max } => (Value::Float64(*min), Value::Float64(*max)),
            Self::Bytes { min, max } => match KeyKind::from_data_type(key_type) {
                Some(
                    kind @ (KeyKind::Uuid | KeyKind::IPv6 | KeyKind::UInt128 | KeyKind::Int128),
                ) => (
                    decode_fixed16_value(kind, min),
                    decode_fixed16_value(kind, max),
                ),
                _ => (Value::String(min.clone()), Value::String(max.clone())),
            },
        }
    }

    /**
     * Convert this envelope into typed inclusive `(min, max)` [`Value`] bounds matching `col_ty`.
     *
     * # Returns
     *
     * - `Some(Some((min, max)))` when the bounds safely translate into `col_ty`'s value domain.
     * - `Some(None)` when the envelope is provably disjoint from `col_ty`'s entire value domain.
     * - `None` when the column type is incompatible or cannot be conservatively bounded.
     */
    pub fn to_column_bounds(
        &self,
        filter_ty: &DataType,
        col_ty: &DataType,
    ) -> Option<Option<(Value, Value)>> {
        if !is_compatible_column_type(filter_ty, col_ty) {
            return None;
        }
        let base = unwrap_key_type(col_ty);
        if let Some(domain_max) = unsigned_domain_max(base) {
            return match self {
                Self::UInt64 { min, max } => {
                    if *min > domain_max {
                        Some(None)
                    } else {
                        Some(Some((
                            Value::UInt64(*min),
                            Value::UInt64((*max).min(domain_max)),
                        )))
                    }
                }
                Self::Int64 { min, max } => {
                    if *max < 0 {
                        return Some(None);
                    }
                    let lo = (*min).max(0) as u64;
                    let hi = *max as u64;
                    if lo > domain_max {
                        Some(None)
                    } else {
                        Some(Some((Value::UInt64(lo), Value::UInt64(hi.min(domain_max)))))
                    }
                }
                _ => None,
            };
        }
        if let Some((domain_min, domain_max)) = signed_domain_bounds(base) {
            return match self {
                Self::Int64 { min, max } => {
                    if *max < domain_min || *min > domain_max {
                        Some(None)
                    } else {
                        Some(Some((
                            Value::Int64((*min).max(domain_min)),
                            Value::Int64((*max).min(domain_max)),
                        )))
                    }
                }
                Self::UInt64 { min, max } => {
                    let max_pos = domain_max as u64;
                    if *min > max_pos {
                        return Some(None);
                    }
                    let lo = (*min as i64).max(domain_min);
                    let hi = (*max).min(max_pos) as i64;
                    if lo > hi {
                        Some(None)
                    } else {
                        Some(Some((Value::Int64(lo), Value::Int64(hi))))
                    }
                }
                _ => None,
            };
        }
        match (self, base) {
            (
                Self::Float64 { min, max },
                DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64,
            ) => {
                if min.is_nan() || max.is_nan() {
                    None
                } else {
                    Some(Some((Value::Float64(*min), Value::Float64(*max))))
                }
            }
            (Self::Bytes { .. }, _) => Some(Some(self.to_values(base))),
            _ => None,
        }
    }

    fn heap_bytes(&self) -> u64 {
        match self {
            Self::Bytes { min, max } => (min.len() + max.len()) as u64,
            _ => 0,
        }
    }
}

/**
 * Exact sorted key set used when the build side has at most [`SMALL_SET_MAX_KEYS`] distinct keys.
 *
 * Guarantees zero false positives and enables exact `IN (...)` pushdown into skipping indexes
 * and remote shard predicates.
 */
#[derive(Debug, Clone, PartialEq)]
pub enum SmallKeySet {
    UInt64(Vec<u64>),
    Int64(Vec<i64>),
    /** Canonical IEEE-754 bit patterns (`-0.0` mapped to `+0.0`, no `NaN`), sorted ascending. */
    Float64Bits(Vec<u64>),
    /** Canonical byte keys (or 16-byte order-encoded 128-bit keys), sorted lexicographically. */
    Bytes(Vec<Box<[u8]>>),
}

impl SmallKeySet {
    /** Number of distinct keys stored in this exact set. */
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::UInt64(v) | Self::Float64Bits(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Bytes(v) => v.len(),
        }
    }

    /** Whether the set contains no keys. */
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /** Exact lookup for an unsigned 64-bit key. */
    #[inline(always)]
    pub fn contains_u64(&self, value: u64) -> bool {
        match self {
            Self::UInt64(v) => {
                if v.len() <= 16 {
                    v.contains(&value)
                } else {
                    v.binary_search(&value).is_ok()
                }
            }
            _ => false,
        }
    }

    /** Exact lookup for a signed 64-bit key. */
    #[inline(always)]
    pub fn contains_i64(&self, value: i64) -> bool {
        match self {
            Self::Int64(v) => {
                if v.len() <= 16 {
                    v.contains(&value)
                } else {
                    v.binary_search(&value).is_ok()
                }
            }
            _ => false,
        }
    }

    /** Exact lookup for canonical IEEE-754 `f64` bits. */
    #[inline(always)]
    pub fn contains_f64_bits(&self, bits: u64) -> bool {
        match self {
            Self::Float64Bits(v) => {
                if v.len() <= 16 {
                    v.contains(&bits)
                } else {
                    v.binary_search(&bits).is_ok()
                }
            }
            _ => false,
        }
    }

    /** Exact lookup for a canonical byte slice. */
    #[inline]
    pub fn contains_bytes(&self, value: &[u8]) -> bool {
        match self {
            Self::Bytes(v) => v
                .binary_search_by(|entry| entry.as_ref().cmp(value))
                .is_ok(),
            _ => false,
        }
    }

    /** Materialize all keys in this small set as typed [`Value`]s. */
    pub fn to_values(&self, key_type: &DataType) -> Vec<Value> {
        match self {
            Self::UInt64(v) => v.iter().copied().map(Value::UInt64).collect(),
            Self::Int64(v) => v.iter().copied().map(Value::Int64).collect(),
            Self::Float64Bits(v) => v
                .iter()
                .copied()
                .map(|b| Value::Float64(f64::from_bits(b)))
                .collect(),
            Self::Bytes(v) => match KeyKind::from_data_type(key_type) {
                Some(
                    kind @ (KeyKind::Uuid | KeyKind::IPv6 | KeyKind::UInt128 | KeyKind::Int128),
                ) => v
                    .iter()
                    .map(|entry| decode_fixed16_value(kind, entry))
                    .collect(),
                _ => v.iter().map(|entry| Value::String(entry.clone())).collect(),
            },
        }
    }

    /**
     * Materialize keys matching `col_ty`'s value representation, filtering out keys outside
     * `col_ty`'s numeric domain. Returns `None` if `col_ty` is incompatible with `filter_ty`.
     */
    pub fn to_column_values(&self, filter_ty: &DataType, col_ty: &DataType) -> Option<Vec<Value>> {
        if !is_compatible_column_type(filter_ty, col_ty) {
            return None;
        }
        let base = unwrap_key_type(col_ty);
        if let Some(domain_max) = unsigned_domain_max(base) {
            return match self {
                Self::UInt64(v) => Some(
                    v.iter()
                        .copied()
                        .filter(|&x| x <= domain_max)
                        .map(Value::UInt64)
                        .collect(),
                ),
                Self::Int64(v) => Some(
                    v.iter()
                        .copied()
                        .filter(|&x| x >= 0 && (x as u64) <= domain_max)
                        .map(|x| Value::UInt64(x as u64))
                        .collect(),
                ),
                _ => None,
            };
        }
        if let Some((domain_min, domain_max)) = signed_domain_bounds(base) {
            return match self {
                Self::Int64(v) => Some(
                    v.iter()
                        .copied()
                        .filter(|&x| x >= domain_min && x <= domain_max)
                        .map(Value::Int64)
                        .collect(),
                ),
                Self::UInt64(v) => {
                    let max_pos = domain_max as u64;
                    Some(
                        v.iter()
                            .copied()
                            .filter(|&x| x <= max_pos && (x as i64) >= domain_min)
                            .map(|x| Value::Int64(x as i64))
                            .collect(),
                    )
                }
                _ => None,
            };
        }
        Some(self.to_values(base))
    }

    fn heap_bytes(&self) -> u64 {
        match self {
            Self::UInt64(v) | Self::Float64Bits(v) => (v.len() * std::mem::size_of::<u64>()) as u64,
            Self::Int64(v) => (v.len() * std::mem::size_of::<i64>()) as u64,
            Self::Bytes(v) => {
                let ptrs = v.len() * std::mem::size_of::<Box<[u8]>>();
                let data: usize = v.iter().map(|b| b.len()).sum();
                (ptrs + data) as u64
            }
        }
    }
}

/**
 * Immutable payload of a published [`RuntimeFilter`].
 *
 * Holds the key type, distinct key count, optional [`MinMaxEnvelope`], either an exact
 * [`SmallKeySet`] (for `<= 64` distinct keys) or a [`SplitBlockBloom`] filter, and the
 * [`Reservation`] charging the filter's heap footprint to `coordinator-memory`.
 */
#[derive(Debug)]
pub struct RuntimeFilterData {
    key_type: DataType,
    key_kind: KeyKind,
    distinct_count: u64,
    min_max: Option<MinMaxEnvelope>,
    small_set: Option<SmallKeySet>,
    bloom: Option<SplitBlockBloom>,
    reservation: Reservation,
}

impl RuntimeFilterData {
    /** Logical key data type this filter was built for. */
    #[inline]
    pub fn key_type(&self) -> &DataType {
        &self.key_type
    }

    /** Whether this filter can safely prune a scan column of type `col_ty` without false negatives. */
    #[inline]
    pub fn is_compatible_with(&self, col_ty: &DataType) -> bool {
        is_compatible_column_type(&self.key_type, col_ty)
    }

    /** Number of distinct non-null, non-NaN build-side keys represented by this filter. */
    #[inline]
    pub fn distinct_count(&self) -> u64 {
        self.distinct_count
    }

    /** Whether the build side contained zero matchable keys. */
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.distinct_count == 0
    }

    /** Optional inclusive `[min, max]` key envelope for O(1) part and granule pruning. */
    #[inline]
    pub fn min_max(&self) -> Option<&MinMaxEnvelope> {
        self.min_max.as_ref()
    }

    /** Optional exact small key set when distinct keys did not exceed [`SMALL_SET_MAX_KEYS`]. */
    #[inline]
    pub fn small_set(&self) -> Option<&SmallKeySet> {
        self.small_set.as_ref()
    }

    /** Optional Split-Block Bloom filter used when distinct keys exceeded [`SMALL_SET_MAX_KEYS`]. */
    #[inline]
    pub fn bloom(&self) -> Option<&SplitBlockBloom> {
        self.bloom.as_ref()
    }

    /** Memory currently charged to the statement's [`MemoryTracker`] by this filter. */
    #[inline]
    pub fn memory_bytes(&self) -> u64 {
        self.reservation.bytes()
    }

    /** Probe a single unsigned 64-bit integer key. */
    #[inline(always)]
    pub fn may_contain_u64(&self, value: u64) -> bool {
        if self.distinct_count == 0 {
            return false;
        }
        match self.key_kind {
            KeyKind::Unsigned => {
                if let Some(env) = &self.min_max
                    && !env.contains_u64(value)
                {
                    return false;
                }
                if let Some(set) = &self.small_set {
                    return set.contains_u64(value);
                }
                if let Some(bloom) = &self.bloom {
                    return bloom.contains_hash(hash_u64(value));
                }
                true
            }
            KeyKind::Signed => match i64::try_from(value) {
                Ok(signed) => self.may_contain_i64(signed),
                Err(_) => false,
            },
            _ => true,
        }
    }

    /** Probe a single signed 64-bit integer key. */
    #[inline(always)]
    pub fn may_contain_i64(&self, value: i64) -> bool {
        if self.distinct_count == 0 {
            return false;
        }
        match self.key_kind {
            KeyKind::Signed => {
                if let Some(env) = &self.min_max
                    && !env.contains_i64(value)
                {
                    return false;
                }
                if let Some(set) = &self.small_set {
                    return set.contains_i64(value);
                }
                if let Some(bloom) = &self.bloom {
                    return bloom.contains_hash(hash_u64(value as u64));
                }
                true
            }
            KeyKind::Unsigned => {
                if value < 0 {
                    false
                } else {
                    self.may_contain_u64(value as u64)
                }
            }
            _ => true,
        }
    }

    /** Probe a single floating-point key (`NaN` returns `false`, `-0.0` matches `+0.0`). */
    #[inline(always)]
    pub fn may_contain_f64(&self, value: f64) -> bool {
        if self.distinct_count == 0 || value.is_nan() {
            return false;
        }
        if self.key_kind != KeyKind::Float {
            return true;
        }
        let canon = canonical_f64(value);
        if let Some(env) = &self.min_max
            && !env.contains_f64(canon)
        {
            return false;
        }
        let bits = canon.to_bits();
        if let Some(set) = &self.small_set {
            return set.contains_f64_bits(bits);
        }
        if let Some(bloom) = &self.bloom {
            return bloom.contains_hash(hash_u64(bits));
        }
        true
    }

    /** Probe a raw byte key (for `String` / `FixedString` filters). */
    #[inline]
    pub fn may_contain_bytes(&self, value: &[u8]) -> bool {
        if self.distinct_count == 0 {
            return false;
        }
        if self.key_kind != KeyKind::Bytes {
            return true;
        }
        self.may_contain_canonical_bytes(value)
    }

    #[inline]
    fn may_contain_canonical_bytes(&self, bytes: &[u8]) -> bool {
        if let Some(env) = &self.min_max
            && !env.contains_bytes(bytes)
        {
            return false;
        }
        if let Some(set) = &self.small_set {
            return set.contains_bytes(bytes);
        }
        if let Some(bloom) = &self.bloom {
            return bloom.contains_hash(hash_bytes(bytes));
        }
        true
    }

    /** Probe a dynamically typed [`Value`]. Returns `false` for `Value::Null` and `NaN`. */
    pub fn may_contain_value(&self, value: &Value) -> bool {
        if self.distinct_count == 0 || value.is_null() {
            return false;
        }
        match self.key_kind {
            KeyKind::Unsigned => match value {
                Value::UInt64(v) => self.may_contain_u64(*v),
                Value::Int64(v) => self.may_contain_i64(*v),
                _ => true,
            },
            KeyKind::Signed => match value {
                Value::Int64(v) => self.may_contain_i64(*v),
                Value::UInt64(v) => self.may_contain_u64(*v),
                _ => true,
            },
            KeyKind::Float => match value {
                Value::Float64(v) => self.may_contain_f64(*v),
                _ => true,
            },
            KeyKind::Bytes | KeyKind::Uuid | KeyKind::IPv6 | KeyKind::UInt128 | KeyKind::Int128 => {
                match extract_canonical_bytes(self.key_kind, value) {
                    Some(encoded) => self.may_contain_canonical_bytes(encoded.as_slice()),
                    None => true,
                }
            }
        }
    }

    /**
     * Test whether a granule or part range `[min, max]` can overlap this filter.
     *
     * Returns `false` only when the range is provably disjoint from all build-side keys.
     * Conservatively returns `true` for missing/null bounds, NaN bounds, or mismatched types.
     */
    pub fn may_contain_min_max(&self, min: &Value, max: &Value) -> bool {
        if self.distinct_count == 0 {
            return false;
        }
        if min.is_null() || max.is_null() {
            return true;
        }
        let Some(env) = &self.min_max else {
            return true;
        };
        match (self.key_kind, env) {
            (
                KeyKind::Unsigned,
                MinMaxEnvelope::UInt64 {
                    min: emin,
                    max: emax,
                },
            ) => {
                let (Some(lo), Some(hi)) = (min.as_u64(), max.as_u64()) else {
                    return true;
                };
                if lo > hi {
                    return true;
                }
                if hi < *emin || lo > *emax {
                    return false;
                }
                if lo == hi {
                    return self.may_contain_u64(lo);
                }
                true
            }
            (
                KeyKind::Signed,
                MinMaxEnvelope::Int64 {
                    min: emin,
                    max: emax,
                },
            ) => {
                let (Some(lo), Some(hi)) = (min.as_i64(), max.as_i64()) else {
                    return true;
                };
                if lo > hi {
                    return true;
                }
                if hi < *emin || lo > *emax {
                    return false;
                }
                if lo == hi {
                    return self.may_contain_i64(lo);
                }
                true
            }
            (
                KeyKind::Float,
                MinMaxEnvelope::Float64 {
                    min: emin,
                    max: emax,
                },
            ) => {
                let (Some(lo), Some(hi)) = (min.as_f64(), max.as_f64()) else {
                    return true;
                };
                if lo.is_nan() || hi.is_nan() {
                    return true;
                }
                let lo = canonical_f64(lo);
                let hi = canonical_f64(hi);
                if lo > hi {
                    return true;
                }
                if hi < *emin || lo > *emax {
                    return false;
                }
                if lo.to_bits() == hi.to_bits() {
                    return self.may_contain_f64(lo);
                }
                true
            }
            (
                kind,
                MinMaxEnvelope::Bytes {
                    min: emin,
                    max: emax,
                },
            ) if kind.uses_bytes_storage() => {
                let (Some(lo), Some(hi)) = (
                    extract_canonical_bytes(kind, min),
                    extract_canonical_bytes(kind, max),
                ) else {
                    return true;
                };
                let lo = lo.as_slice();
                let hi = hi.as_slice();
                if lo > hi {
                    return true;
                }
                if hi < emin.as_ref() || lo > emax.as_ref() {
                    return false;
                }
                if lo == hi {
                    return self.may_contain_canonical_bytes(lo);
                }
                true
            }
            _ => true,
        }
    }

    /** Alias for [`Self::may_contain_min_max`]. */
    #[inline]
    pub fn may_contain_range(&self, min: &Value, max: &Value) -> bool {
        self.may_contain_min_max(min, max)
    }

    /** Vectorized probe over a [`Column`] restricted to `sel`, returning the surviving rows. */
    pub fn filter_column(&self, col: &Column, sel: RowSelection) -> RowSelection {
        let col_rows = col.len();
        if sel.len(col_rows) == 0 {
            return sel;
        }
        if self.distinct_count == 0 {
            return RowSelection::range(0..0);
        }
        match col {
            Column::Constant { value, .. } => {
                if self.may_contain_value(value) {
                    sel
                } else {
                    RowSelection::range(0..0)
                }
            }
            Column::Buffer {
                values,
                selection: col_sel,
            } => self.filter_view_with_selection(values.view(), col_rows, col_sel, sel),
        }
    }

    /** Vectorized probe over a [`ColumnBuffer`] restricted to `sel`, returning surviving rows. */
    pub fn filter_buffer(&self, buffer: &ColumnBuffer, sel: RowSelection) -> RowSelection {
        let rows = buffer.len();
        if sel.len(rows) == 0 {
            return sel;
        }
        if self.distinct_count == 0 {
            return RowSelection::range(0..0);
        }
        self.filter_view_with_selection(buffer.view(), rows, &RowSelection::All, sel)
    }

    fn filter_view_with_selection(
        &self,
        view: ColumnViewWithNulls<'_>,
        col_rows: usize,
        col_sel: &RowSelection,
        sel: RowSelection,
    ) -> RowSelection {
        let nulls = view.nulls;
        match &view.values {
            ColumnView::UInt8(vals) => match self.key_kind {
                KeyKind::Unsigned | KeyKind::Signed => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_u64(u64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::UInt16(vals) => match self.key_kind {
                KeyKind::Unsigned | KeyKind::Signed => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_u64(u64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::UInt32(vals) => match self.key_kind {
                KeyKind::Unsigned | KeyKind::Signed => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_u64(u64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::UInt64(vals) => match self.key_kind {
                KeyKind::Unsigned | KeyKind::Signed => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_u64(vals[src])
                    })
                }
                _ => sel,
            },
            ColumnView::Int8(vals) => match self.key_kind {
                KeyKind::Signed | KeyKind::Unsigned => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_i64(i64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::Int16(vals) => match self.key_kind {
                KeyKind::Signed | KeyKind::Unsigned => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_i64(i64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::Int32(vals) => match self.key_kind {
                KeyKind::Signed | KeyKind::Unsigned => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_i64(i64::from(vals[src]))
                    })
                }
                _ => sel,
            },
            ColumnView::Int64(vals) => match self.key_kind {
                KeyKind::Signed | KeyKind::Unsigned => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        self.may_contain_i64(vals[src])
                    })
                }
                _ => sel,
            },
            ColumnView::Float32(vals) => match self.key_kind {
                KeyKind::Float => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                    self.may_contain_f64(f64::from(vals[src]))
                }),
                _ => sel,
            },
            ColumnView::Float64(vals) => match self.key_kind {
                KeyKind::Float => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                    self.may_contain_f64(vals[src])
                }),
                _ => sel,
            },
            ColumnView::UInt128(vals) => match self.key_kind {
                KeyKind::UInt128 => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                    let encoded = encode_u128_order(vals[src]);
                    self.may_contain_canonical_bytes(&encoded)
                }),
                _ => sel,
            },
            ColumnView::Int128(vals) => match self.key_kind {
                KeyKind::Int128 => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                    let encoded = encode_i128_order(vals[src]);
                    self.may_contain_canonical_bytes(&encoded)
                }),
                _ => sel,
            },
            ColumnView::Strings { ends, bytes } => match self.key_kind {
                KeyKind::Bytes => match ends {
                    OffsetsView::U32(ends) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let start = if src == 0 { 0 } else { ends[src - 1] as usize };
                        let end = ends[src] as usize;
                        self.may_contain_canonical_bytes(&bytes[start..end])
                    }),
                    OffsetsView::U64(ends) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let start = if src == 0 { 0 } else { ends[src - 1] as usize };
                        let end = ends[src] as usize;
                        self.may_contain_canonical_bytes(&bytes[start..end])
                    }),
                },
                _ => sel,
            },
            ColumnView::Fixed { ty, width, bytes } => match (ty, self.key_kind) {
                (DataType::FixedString(_), KeyKind::Bytes) => {
                    let w = *width;
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let slice = &bytes[src * w..(src + 1) * w];
                        self.may_contain_canonical_bytes(slice)
                    })
                }
                (DataType::Uuid, KeyKind::Uuid) if *width == 16 => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let slice = &bytes[src * 16..(src + 1) * 16];
                        let encoded = encode_uuid_fixed_slice(slice);
                        self.may_contain_canonical_bytes(&encoded)
                    })
                }
                (DataType::IPv6, KeyKind::IPv6) if *width == 16 => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let slice = &bytes[src * 16..(src + 1) * 16];
                        self.may_contain_canonical_bytes(slice)
                    })
                }
                (DataType::Float16, KeyKind::Float) if *width == 2 => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let bits = u16::from_le_bytes([bytes[src * 2], bytes[src * 2 + 1]]);
                        self.may_contain_f64(f16_to_f64(bits))
                    })
                }
                (DataType::BFloat16, KeyKind::Float) if *width == 2 => {
                    filter_rows(col_rows, col_sel, sel, nulls, |src| {
                        let bits = u16::from_le_bytes([bytes[src * 2], bytes[src * 2 + 1]]);
                        self.may_contain_f64(f64::from(bf16_to_f32(bits)))
                    })
                }
                _ => sel,
            },
            ColumnView::Dictionary {
                keys,
                codes,
                nullable,
            } => self.filter_dictionary(keys, *codes, *nullable, col_rows, col_sel, sel, nulls),
            ColumnView::Values(vals) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                self.may_contain_value(&vals[src])
            }),
            ColumnView::Bitmaps { .. } => sel,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn filter_dictionary(
        &self,
        keys: &ColumnView<'_>,
        codes: CodesView<'_>,
        nullable: bool,
        col_rows: usize,
        col_sel: &RowSelection,
        sel: RowSelection,
        nulls: Option<&[u8]>,
    ) -> RowSelection {
        let dict_len = column_view_len(keys);
        if dict_len == 0 {
            return RowSelection::range(0..0);
        }
        let Some(dict_matches) = self.eval_dictionary_matches(keys, dict_len, nullable) else {
            return sel;
        };
        let any_match = dict_matches.iter().any(|&m| m);
        if !any_match {
            return RowSelection::range(0..0);
        }
        let all_match = !nullable && nulls.is_none() && dict_matches.iter().all(|&m| m);
        if all_match {
            return sel;
        }
        match codes {
            CodesView::U8(c) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                dict_matches[c[src] as usize]
            }),
            CodesView::U16(c) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                dict_matches[c[src] as usize]
            }),
            CodesView::U32(c) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                dict_matches[c[src] as usize]
            }),
            CodesView::U64(c) => filter_rows(col_rows, col_sel, sel, nulls, |src| {
                dict_matches[c[src] as usize]
            }),
        }
    }

    /** Evaluate the filter once per dictionary slot instead of once per row. */
    fn eval_dictionary_matches(
        &self,
        keys: &ColumnView<'_>,
        dict_len: usize,
        nullable: bool,
    ) -> Option<Vec<bool>> {
        let mut matches = vec![false; dict_len];
        let start = usize::from(nullable);
        match keys {
            ColumnView::UInt8(vals) => {
                if !matches!(self.key_kind, KeyKind::Unsigned | KeyKind::Signed) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_u64(u64::from(v));
                }
            }
            ColumnView::UInt16(vals) => {
                if !matches!(self.key_kind, KeyKind::Unsigned | KeyKind::Signed) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_u64(u64::from(v));
                }
            }
            ColumnView::UInt32(vals) => {
                if !matches!(self.key_kind, KeyKind::Unsigned | KeyKind::Signed) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_u64(u64::from(v));
                }
            }
            ColumnView::UInt64(vals) => {
                if !matches!(self.key_kind, KeyKind::Unsigned | KeyKind::Signed) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_u64(v);
                }
            }
            ColumnView::Int8(vals) => {
                if !matches!(self.key_kind, KeyKind::Signed | KeyKind::Unsigned) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_i64(i64::from(v));
                }
            }
            ColumnView::Int16(vals) => {
                if !matches!(self.key_kind, KeyKind::Signed | KeyKind::Unsigned) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_i64(i64::from(v));
                }
            }
            ColumnView::Int32(vals) => {
                if !matches!(self.key_kind, KeyKind::Signed | KeyKind::Unsigned) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_i64(i64::from(v));
                }
            }
            ColumnView::Int64(vals) => {
                if !matches!(self.key_kind, KeyKind::Signed | KeyKind::Unsigned) {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_i64(v);
                }
            }
            ColumnView::Float32(vals) => {
                if self.key_kind != KeyKind::Float {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_f64(f64::from(v));
                }
            }
            ColumnView::Float64(vals) => {
                if self.key_kind != KeyKind::Float {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_f64(v);
                }
            }
            ColumnView::UInt128(vals) => {
                if self.key_kind != KeyKind::UInt128 {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_canonical_bytes(&encode_u128_order(v));
                }
            }
            ColumnView::Int128(vals) => {
                if self.key_kind != KeyKind::Int128 {
                    return None;
                }
                for (slot, &v) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_canonical_bytes(&encode_i128_order(v));
                }
            }
            ColumnView::Strings { ends, bytes } => {
                if self.key_kind != KeyKind::Bytes {
                    return None;
                }
                for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                    let lo = if i == 0 { 0 } else { ends.end(i - 1) };
                    let hi = ends.end(i);
                    *slot = self.may_contain_canonical_bytes(&bytes[lo..hi]);
                }
            }
            ColumnView::Fixed { ty, width, bytes } => match (ty, self.key_kind) {
                (DataType::FixedString(_), KeyKind::Bytes) => {
                    let w = *width;
                    for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                        *slot = self.may_contain_canonical_bytes(&bytes[i * w..(i + 1) * w]);
                    }
                }
                (DataType::Uuid, KeyKind::Uuid) if *width == 16 => {
                    for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                        let encoded = encode_uuid_fixed_slice(&bytes[i * 16..(i + 1) * 16]);
                        *slot = self.may_contain_canonical_bytes(&encoded);
                    }
                }
                (DataType::IPv6, KeyKind::IPv6) if *width == 16 => {
                    for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                        *slot = self.may_contain_canonical_bytes(&bytes[i * 16..(i + 1) * 16]);
                    }
                }
                (DataType::Float16, KeyKind::Float) if *width == 2 => {
                    for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                        let bits = u16::from_le_bytes([bytes[i * 2], bytes[i * 2 + 1]]);
                        *slot = self.may_contain_f64(f16_to_f64(bits));
                    }
                }
                (DataType::BFloat16, KeyKind::Float) if *width == 2 => {
                    for (i, slot) in matches.iter_mut().enumerate().skip(start) {
                        let bits = u16::from_le_bytes([bytes[i * 2], bytes[i * 2 + 1]]);
                        *slot = self.may_contain_f64(f64::from(bf16_to_f32(bits)));
                    }
                }
                _ => return None,
            },
            ColumnView::Values(vals) => {
                for (slot, val) in matches[start..].iter_mut().zip(&vals[start..]) {
                    *slot = self.may_contain_value(val);
                }
            }
            ColumnView::Dictionary { .. } | ColumnView::Bitmaps { .. } => return None,
        }
        Some(matches)
    }
}

/**
 * Filter logical rows in `sel` through a monomorphized physical-index predicate.
 *
 * Specializes the common `col_sel == RowSelection::All` and contiguous `sel` cases to avoid
 * per-row indirection, returning `sel` unchanged if every candidate row survives.
 */
#[inline]
fn filter_rows<F>(
    col_rows: usize,
    col_sel: &RowSelection,
    sel: RowSelection,
    nulls: Option<&[u8]>,
    mut pred: F,
) -> RowSelection
where
    F: FnMut(usize) -> bool,
{
    let total = sel.len(col_rows);
    if total == 0 {
        return sel;
    }
    let mut kept = Vec::with_capacity(total.min(1024));
    match (col_sel, &sel) {
        (RowSelection::All, RowSelection::All) => {
            if let Some(nulls) = nulls {
                for (row, &is_null) in nulls.iter().enumerate().take(col_rows) {
                    if is_null == 0 && pred(row) {
                        kept.push(row as u32);
                    }
                }
            } else {
                for row in 0..col_rows {
                    if pred(row) {
                        kept.push(row as u32);
                    }
                }
            }
        }
        (RowSelection::All, RowSelection::Range { start, end }) => {
            let s = *start as usize;
            let e = *end as usize;
            if let Some(nulls) = nulls {
                for (row, &is_null) in nulls.iter().enumerate().take(e).skip(s) {
                    if is_null == 0 && pred(row) {
                        kept.push(row as u32);
                    }
                }
            } else {
                for row in s..e {
                    if pred(row) {
                        kept.push(row as u32);
                    }
                }
            }
        }
        (RowSelection::All, RowSelection::Indices(indices)) => {
            let slice: &[u32] = indices;
            if let Some(nulls) = nulls {
                for &row in slice {
                    let r = row as usize;
                    if nulls[r] == 0 && pred(r) {
                        kept.push(row);
                    }
                }
            } else {
                for &row in slice {
                    if pred(row as usize) {
                        kept.push(row);
                    }
                }
            }
        }
        (col_sel, RowSelection::All) => {
            if let Some(nulls) = nulls {
                for row in 0..col_rows {
                    let src = col_sel.source_row(row);
                    if nulls[src] == 0 && pred(src) {
                        kept.push(row as u32);
                    }
                }
            } else {
                for row in 0..col_rows {
                    if pred(col_sel.source_row(row)) {
                        kept.push(row as u32);
                    }
                }
            }
        }
        (col_sel, RowSelection::Range { start, end }) => {
            let s = *start as usize;
            let e = *end as usize;
            if let Some(nulls) = nulls {
                for row in s..e {
                    let src = col_sel.source_row(row);
                    if nulls[src] == 0 && pred(src) {
                        kept.push(row as u32);
                    }
                }
            } else {
                for row in s..e {
                    if pred(col_sel.source_row(row)) {
                        kept.push(row as u32);
                    }
                }
            }
        }
        (col_sel, RowSelection::Indices(indices)) => {
            let slice: &[u32] = indices;
            if let Some(nulls) = nulls {
                for &row in slice {
                    let src = col_sel.source_row(row as usize);
                    if nulls[src] == 0 && pred(src) {
                        kept.push(row);
                    }
                }
            } else {
                for &row in slice {
                    if pred(col_sel.source_row(row as usize)) {
                        kept.push(row);
                    }
                }
            }
        }
    }
    if kept.len() == total {
        sel
    } else if kept.is_empty() {
        RowSelection::range(0..0)
    } else {
        RowSelection::indices(kept)
    }
}

fn column_view_len(view: &ColumnView<'_>) -> usize {
    match view {
        ColumnView::UInt8(v) => v.len(),
        ColumnView::UInt16(v) => v.len(),
        ColumnView::UInt32(v) => v.len(),
        ColumnView::UInt64(v) => v.len(),
        ColumnView::Int8(v) => v.len(),
        ColumnView::Int16(v) => v.len(),
        ColumnView::Int32(v) => v.len(),
        ColumnView::Int64(v) => v.len(),
        ColumnView::UInt128(v) => v.len(),
        ColumnView::Int128(v) => v.len(),
        ColumnView::Float32(v) => v.len(),
        ColumnView::Float64(v) => v.len(),
        ColumnView::Fixed { width, bytes, .. } => bytes.len().checked_div(*width).unwrap_or(0),
        ColumnView::Strings { ends, .. } | ColumnView::Bitmaps { ends, .. } => match ends {
            OffsetsView::U32(v) => v.len(),
            OffsetsView::U64(v) => v.len(),
        },
        ColumnView::Dictionary { codes, .. } => match codes {
            CodesView::U8(v) => v.len(),
            CodesView::U16(v) => v.len(),
            CodesView::U32(v) => v.len(),
            CodesView::U64(v) => v.len(),
        },
        ColumnView::Values(v) => v.len(),
    }
}

/**
 * Explicit lifecycle state of a [`RuntimeFilter`].
 *
 * Transitions are monotonic and one-shot:
 * `Pending -> Ready(RuntimeFilterData)` or `Pending -> Bypassed`.
 */
#[derive(Debug)]
pub enum RuntimeFilterState {
    /** Build side has not published the filter yet; probes pass through conservatively. */
    Pending,
    /** Build side published a usable filter ready for lock-free probing. */
    Ready(RuntimeFilterData),
    /** Filter was disabled, unsupported, or exceeded memory/capacity limits; probes pass through. */
    Bypassed,
}

/**
 * Shared, lock-free runtime join filter handle passed between a join build operator and
 * one or more probe-side storage scans.
 *
 * Readers observe state transitions via a single `Acquire` atomic load without locking.
 *
 * # Examples
 *
 * ```
 * use coordinator_memory::MemoryTracker;
 * use coordinator_storage::{RuntimeFilter, RuntimeFilterBuilder, DEFAULT_RUNTIME_FILTER_MAX_BYTES};
 * use coordinator_types::{DataType, Value};
 *
 * let memory = MemoryTracker::unlimited();
 * let filter = RuntimeFilter::new(1, DataType::UInt64);
 * assert!(filter.is_pending());
 *
 * let mut builder = RuntimeFilterBuilder::new(
 *     DataType::UInt64,
 *     DEFAULT_RUNTIME_FILTER_MAX_BYTES,
 *     &memory,
 * );
 * builder.insert_u64(10);
 * builder.insert_u64(20);
 * assert!(builder.finish_into(&filter));
 * assert!(filter.is_ready());
 * assert!(filter.may_contain_value(&Value::UInt64(10)));
 * assert!(!filter.may_contain_value(&Value::UInt64(99)));
 * ```
 */
#[derive(Debug)]
pub struct RuntimeFilter {
    id: u32,
    key_type: DataType,
    state_tag: AtomicU8,
    settled: OnceLock<RuntimeFilterState>,
}

impl RuntimeFilter {
    /** Create a new filter in [`RuntimeFilterState::Pending`]. */
    pub fn new(id: u32, key_type: DataType) -> Self {
        Self {
            id,
            key_type,
            state_tag: AtomicU8::new(STATE_PENDING),
            settled: OnceLock::new(),
        }
    }

    /** Create a filter already settled in [`RuntimeFilterState::Ready`]. */
    pub fn ready(id: u32, data: RuntimeFilterData) -> Self {
        let key_type = data.key_type.clone();
        let settled = OnceLock::new();
        let _ = settled.set(RuntimeFilterState::Ready(data));
        Self {
            id,
            key_type,
            state_tag: AtomicU8::new(STATE_READY),
            settled,
        }
    }

    /** Create a filter already settled in [`RuntimeFilterState::Bypassed`]. */
    pub fn bypassed(id: u32, key_type: DataType) -> Self {
        let settled = OnceLock::new();
        let _ = settled.set(RuntimeFilterState::Bypassed);
        Self {
            id,
            key_type,
            state_tag: AtomicU8::new(STATE_BYPASSED),
            settled,
        }
    }

    /** Planner-assigned identifier of this runtime filter. */
    #[inline]
    pub fn id(&self) -> u32 {
        self.id
    }

    /** Logical key type of this runtime filter. */
    #[inline]
    pub fn key_type(&self) -> &DataType {
        &self.key_type
    }

    /**
     * Transition `Pending -> Ready(data)` atomically.
     *
     * # Returns
     *
     * `true` if this call published `data`; `false` if the filter was already settled.
     */
    pub fn publish(&self, data: RuntimeFilterData) -> bool {
        if self.settled.set(RuntimeFilterState::Ready(data)).is_ok() {
            self.state_tag.store(STATE_READY, Ordering::Release);
            true
        } else {
            false
        }
    }

    /**
     * Transition `Pending -> Bypassed` atomically.
     *
     * # Returns
     *
     * `true` if this call bypassed the filter; `false` if the filter was already settled.
     */
    pub fn bypass(&self) -> bool {
        if self.settled.set(RuntimeFilterState::Bypassed).is_ok() {
            self.state_tag.store(STATE_BYPASSED, Ordering::Release);
            true
        } else {
            false
        }
    }

    /** Inspect the current [`RuntimeFilterState`] without locking. */
    #[inline]
    pub fn state(&self) -> &RuntimeFilterState {
        if self.state_tag.load(Ordering::Acquire) == STATE_PENDING {
            return &PENDING_STATE;
        }
        self.settled.get().unwrap_or(&PENDING_STATE)
    }

    /** Borrow the [`RuntimeFilterData`] if and only if the filter is [`RuntimeFilterState::Ready`]. */
    #[inline]
    pub fn data(&self) -> Option<&RuntimeFilterData> {
        if self.state_tag.load(Ordering::Acquire) != STATE_READY {
            return None;
        }
        match self.settled.get() {
            Some(RuntimeFilterState::Ready(data)) => Some(data),
            _ => None,
        }
    }

    /** Whether the build side has not yet settled this filter. */
    #[inline]
    pub fn is_pending(&self) -> bool {
        self.state_tag.load(Ordering::Acquire) == STATE_PENDING
    }

    /** Whether this filter is populated and active for probing. */
    #[inline]
    pub fn is_ready(&self) -> bool {
        self.state_tag.load(Ordering::Acquire) == STATE_READY
    }

    /** Whether this filter was bypassed and should be skipped during probing. */
    #[inline]
    pub fn is_bypassed(&self) -> bool {
        self.state_tag.load(Ordering::Acquire) == STATE_BYPASSED
    }

    /** Whether this filter can safely prune a scan column of type `col_ty` without false negatives. */
    #[inline]
    pub fn is_compatible_with(&self, col_ty: &DataType) -> bool {
        is_compatible_column_type(&self.key_type, col_ty)
    }

    /**
     * Probe one [`Value`]. Returns `true` when `Pending` or `Bypassed` to preserve zero
     * false negatives.
     */
    #[inline]
    pub fn may_contain_value(&self, value: &Value) -> bool {
        match self.data() {
            Some(data) => data.may_contain_value(value),
            None => true,
        }
    }

    /** Probe one `u64` key without constructing a [`Value`]. */
    #[inline(always)]
    pub fn may_contain_u64(&self, value: u64) -> bool {
        match self.data() {
            Some(data) => data.may_contain_u64(value),
            None => true,
        }
    }

    /** Probe one `i64` key without constructing a [`Value`]. */
    #[inline(always)]
    pub fn may_contain_i64(&self, value: i64) -> bool {
        match self.data() {
            Some(data) => data.may_contain_i64(value),
            None => true,
        }
    }

    /** Probe one `f64` key without constructing a [`Value`]. */
    #[inline(always)]
    pub fn may_contain_f64(&self, value: f64) -> bool {
        match self.data() {
            Some(data) => data.may_contain_f64(value),
            None => true,
        }
    }

    /** Probe one raw byte slice without constructing a [`Value`]. */
    #[inline]
    pub fn may_contain_bytes(&self, value: &[u8]) -> bool {
        match self.data() {
            Some(data) => data.may_contain_bytes(value),
            None => true,
        }
    }

    /**
     * Test whether a part or granule `[min, max]` range overlaps this filter's envelope.
     * Returns `true` while `Pending` or `Bypassed`.
     */
    #[inline]
    pub fn may_contain_min_max(&self, min: &Value, max: &Value) -> bool {
        match self.data() {
            Some(data) => data.may_contain_min_max(min, max),
            None => true,
        }
    }

    /** Alias for [`Self::may_contain_min_max`]. */
    #[inline]
    pub fn may_contain_range(&self, min: &Value, max: &Value) -> bool {
        self.may_contain_min_max(min, max)
    }

    /**
     * Vectorized block probe over `col` restricted to `sel`.
     *
     * Returns `sel` unchanged while `Pending` or `Bypassed`.
     */
    #[inline]
    pub fn filter_column(&self, col: &Column, sel: RowSelection) -> RowSelection {
        match self.data() {
            Some(data) => data.filter_column(col, sel),
            None => sel,
        }
    }

    /**
     * Vectorized probe over a raw [`ColumnBuffer`] restricted to `sel`.
     *
     * Returns `sel` unchanged while `Pending` or `Bypassed`.
     */
    #[inline]
    pub fn filter_buffer(&self, buffer: &ColumnBuffer, sel: RowSelection) -> RowSelection {
        match self.data() {
            Some(data) => data.filter_buffer(buffer, sel),
            None => sel,
        }
    }
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RuntimeFilter>();
    assert_send_sync::<RuntimeFilterData>();
    assert_send_sync::<RuntimeFilterState>();
};

/** Internal accumulation stage of [`RuntimeFilterBuilder`]. */
enum BuildStage {
    /** Exact deduplicated small-set collection (up to [`SMALL_SET_MAX_KEYS`] distinct keys). */
    Small { set: SmallKeySet },
    /** Temporary 64-bit hash buffer used when final cardinality is not known upfront. */
    HashBuffer {
        hashes: Vec<u64>,
        cap: usize,
        reserved_bytes: u64,
    },
    /** Direct streaming insertion into a pre-allocated [`SplitBlockBloom`]. */
    DirectBloom {
        bloom: SplitBlockBloom,
        approx_distinct: u64,
        max_useful_keys: u64,
    },
    /** Bypassed due to unsupported type, capacity overflow, or memory budget refusal. */
    Bypassed,
}

/**
 * Builder that accumulates build-side join keys and finalizes a [`RuntimeFilterState`].
 *
 * Automatically chooses between an exact [`SmallKeySet`] (for `<= 64` distinct keys) and a
 * cache-friendly [`SplitBlockBloom`] (~10 bits/key, ~1% FPR), while tracking an inclusive
 * [`MinMaxEnvelope`] and accounting every allocation against `coordinator-memory`.
 */
pub struct RuntimeFilterBuilder {
    key_type: DataType,
    key_kind: Option<KeyKind>,
    expected_keys: Option<usize>,
    max_bytes: usize,
    max_blocks: usize,
    min_max: Option<MinMaxEnvelope>,
    min_max_disabled: bool,
    stage: BuildStage,
    reservation: Reservation,
}

impl RuntimeFilterBuilder {
    /**
     * Start building a runtime filter for `key_type` bounded by `max_bytes` and `memory`.
     *
     * Use [`Self::with_expected_keys`] when the build-side cardinality is already known
     * (for example, right after constructing a hash table).
     */
    pub fn new(key_type: DataType, max_bytes: usize, memory: &MemoryTracker) -> Self {
        Self::create(key_type, None, max_bytes, memory)
    }

    /**
     * Start building a runtime filter with a known `expected_keys` cardinality hint.
     *
     * When `expected_keys > SMALL_SET_MAX_KEYS`, spilling out of the small-set fast path
     * allocates the target [`SplitBlockBloom`] directly without buffering hashes.
     */
    pub fn with_expected_keys(
        key_type: DataType,
        expected_keys: usize,
        max_bytes: usize,
        memory: &MemoryTracker,
    ) -> Self {
        Self::create(key_type, Some(expected_keys), max_bytes, memory)
    }

    fn create(
        key_type: DataType,
        expected_keys: Option<usize>,
        max_bytes: usize,
        memory: &MemoryTracker,
    ) -> Self {
        let key_kind = KeyKind::from_data_type(&key_type);
        let max_blocks = max_blocks_for_bytes(max_bytes);
        let reservation = Reservation::new(memory);

        let stage = match (key_kind, max_blocks) {
            (Some(kind), blocks) if blocks > 0 => {
                // If expected cardinality already exceeds the useful Bloom capacity for max_bytes,
                // bypass immediately without doing wasted build work.
                if let Some(est) = expected_keys
                    && est > SMALL_SET_MAX_KEYS
                    && (est as u64) > max_useful_keys_for_blocks(blocks)
                {
                    BuildStage::Bypassed
                } else {
                    let set = match kind {
                        KeyKind::Unsigned => SmallKeySet::UInt64(Vec::new()),
                        KeyKind::Signed => SmallKeySet::Int64(Vec::new()),
                        KeyKind::Float => SmallKeySet::Float64Bits(Vec::new()),
                        KeyKind::Bytes
                        | KeyKind::Uuid
                        | KeyKind::IPv6
                        | KeyKind::UInt128
                        | KeyKind::Int128 => SmallKeySet::Bytes(Vec::new()),
                    };
                    BuildStage::Small { set }
                }
            }
            _ => BuildStage::Bypassed,
        };

        Self {
            key_type,
            key_kind,
            expected_keys,
            max_bytes,
            max_blocks,
            min_max: None,
            min_max_disabled: false,
            stage,
            reservation,
        }
    }

    /** Logical key type of this builder. */
    #[inline]
    pub fn key_type(&self) -> &DataType {
        &self.key_type
    }

    /** Whether this builder has already tripped into [`RuntimeFilterState::Bypassed`]. */
    #[inline]
    pub fn is_bypassed(&self) -> bool {
        matches!(self.stage, BuildStage::Bypassed)
    }

    fn mark_bypassed(&mut self) {
        self.stage = BuildStage::Bypassed;
        self.min_max = None;
        let held = self.reservation.bytes();
        if held > 0 {
            self.reservation.shrink(held);
            self.reservation.settle();
        }
    }

    /** Insert one unsigned 64-bit integer key. */
    #[inline]
    pub fn insert_u64(&mut self, value: u64) {
        if self.is_bypassed() {
            return;
        }
        match self.key_kind {
            Some(KeyKind::Unsigned) => self.record_u64(value),
            Some(KeyKind::Signed) => match i64::try_from(value) {
                Ok(signed) => self.record_i64(signed),
                Err(_) => self.mark_bypassed(),
            },
            _ => self.mark_bypassed(),
        }
    }

    /** Insert one signed 64-bit integer key. */
    #[inline]
    pub fn insert_i64(&mut self, value: i64) {
        if self.is_bypassed() {
            return;
        }
        match self.key_kind {
            Some(KeyKind::Signed) => self.record_i64(value),
            Some(KeyKind::Unsigned) => match u64::try_from(value) {
                Ok(unsigned) => self.record_u64(unsigned),
                Err(_) => self.mark_bypassed(),
            },
            _ => self.mark_bypassed(),
        }
    }

    /** Insert one floating-point key (`NaN` skipped, `-0.0` canonicalized to `+0.0`). */
    #[inline]
    pub fn insert_f64(&mut self, value: f64) {
        if self.is_bypassed() || value.is_nan() {
            return;
        }
        if self.key_kind != Some(KeyKind::Float) {
            self.mark_bypassed();
            return;
        }
        self.record_f64(canonical_f64(value));
    }

    /** Insert one raw byte key (`String` / `FixedString`). */
    #[inline]
    pub fn insert_bytes(&mut self, value: &[u8]) {
        if self.is_bypassed() {
            return;
        }
        if self.key_kind != Some(KeyKind::Bytes) {
            self.mark_bypassed();
            return;
        }
        self.record_canonical_bytes(value);
    }

    /** Insert one dynamically typed [`Value`] (`Value::Null` and `NaN` are ignored). */
    pub fn insert_value(&mut self, value: &Value) {
        if self.is_bypassed() || value.is_null() {
            return;
        }
        let Some(kind) = self.key_kind else {
            self.mark_bypassed();
            return;
        };
        match (kind, value) {
            (KeyKind::Unsigned, Value::UInt64(v)) => self.record_u64(*v),
            (KeyKind::Unsigned, Value::Int64(v)) => self.insert_i64(*v),
            (KeyKind::Signed, Value::Int64(v)) => self.record_i64(*v),
            (KeyKind::Signed, Value::UInt64(v)) => self.insert_u64(*v),
            (KeyKind::Float, Value::Float64(v)) => self.insert_f64(*v),
            (kind, val) if kind.uses_bytes_storage() => match extract_canonical_bytes(kind, val) {
                Some(encoded) => self.record_canonical_bytes(encoded.as_slice()),
                None => self.mark_bypassed(),
            },
            _ => self.mark_bypassed(),
        }
    }

    /** Insert all visible non-null keys from a [`Column`]. */
    pub fn insert_column(&mut self, column: &Column) {
        if self.is_bypassed() || column.is_empty() {
            return;
        }
        match column {
            Column::Constant { value, .. } => self.insert_value(value),
            Column::Buffer { values, selection } => {
                self.insert_view_with_selection(values.view(), column.len(), selection);
            }
        }
    }

    /** Insert all non-null keys from a [`ColumnBuffer`]. */
    pub fn insert_buffer(&mut self, buffer: &ColumnBuffer) {
        if self.is_bypassed() || buffer.is_empty() {
            return;
        }
        self.insert_view_with_selection(buffer.view(), buffer.len(), &RowSelection::All);
    }

    /** Insert `row_count` rows from a borrowed [`ColumnViewWithNulls`]. */
    pub fn insert_column_view(&mut self, view: &ColumnViewWithNulls<'_>, row_count: usize) {
        if self.is_bypassed() || row_count == 0 {
            return;
        }
        self.insert_view_with_selection(view.clone(), row_count, &RowSelection::All);
    }

    fn insert_view_with_selection(
        &mut self,
        view: ColumnViewWithNulls<'_>,
        row_count: usize,
        selection: &RowSelection,
    ) {
        let Some(kind) = self.key_kind else {
            self.mark_bypassed();
            return;
        };
        let nulls = view.nulls;
        match &view.values {
            ColumnView::UInt8(vals) => for_each_non_null_row(row_count, selection, nulls, |src| {
                self.insert_u64(u64::from(vals[src]));
                !self.is_bypassed()
            }),
            ColumnView::UInt16(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_u64(u64::from(vals[src]));
                    !self.is_bypassed()
                });
            }
            ColumnView::UInt32(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_u64(u64::from(vals[src]));
                    !self.is_bypassed()
                });
            }
            ColumnView::UInt64(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_u64(vals[src]);
                    !self.is_bypassed()
                });
            }
            ColumnView::Int8(vals) => for_each_non_null_row(row_count, selection, nulls, |src| {
                self.insert_i64(i64::from(vals[src]));
                !self.is_bypassed()
            }),
            ColumnView::Int16(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_i64(i64::from(vals[src]));
                    !self.is_bypassed()
                });
            }
            ColumnView::Int32(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_i64(i64::from(vals[src]));
                    !self.is_bypassed()
                });
            }
            ColumnView::Int64(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_i64(vals[src]);
                    !self.is_bypassed()
                });
            }
            ColumnView::Float32(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_f64(f64::from(vals[src]));
                    !self.is_bypassed()
                });
            }
            ColumnView::Float64(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_f64(vals[src]);
                    !self.is_bypassed()
                });
            }
            ColumnView::UInt128(vals) if kind == KeyKind::UInt128 => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    let encoded = encode_u128_order(vals[src]);
                    self.record_canonical_bytes(&encoded);
                    !self.is_bypassed()
                });
            }
            ColumnView::Int128(vals) if kind == KeyKind::Int128 => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    let encoded = encode_i128_order(vals[src]);
                    self.record_canonical_bytes(&encoded);
                    !self.is_bypassed()
                });
            }
            ColumnView::Strings { ends, bytes } if kind == KeyKind::Bytes => match ends {
                OffsetsView::U32(ends) => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        let start = if src == 0 { 0 } else { ends[src - 1] as usize };
                        let end = ends[src] as usize;
                        self.record_canonical_bytes(&bytes[start..end]);
                        !self.is_bypassed()
                    });
                }
                OffsetsView::U64(ends) => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        let start = if src == 0 { 0 } else { ends[src - 1] as usize };
                        let end = ends[src] as usize;
                        self.record_canonical_bytes(&bytes[start..end]);
                        !self.is_bypassed()
                    });
                }
            },
            ColumnView::Fixed { ty, width, bytes } => match (ty, kind) {
                (DataType::FixedString(_), KeyKind::Bytes) => {
                    let w = *width;
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        self.record_canonical_bytes(&bytes[src * w..(src + 1) * w]);
                        !self.is_bypassed()
                    });
                }
                (DataType::Uuid, KeyKind::Uuid) if *width == 16 => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        let encoded = encode_uuid_fixed_slice(&bytes[src * 16..(src + 1) * 16]);
                        self.record_canonical_bytes(&encoded);
                        !self.is_bypassed()
                    });
                }
                (DataType::IPv6, KeyKind::IPv6) if *width == 16 => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        self.record_canonical_bytes(&bytes[src * 16..(src + 1) * 16]);
                        !self.is_bypassed()
                    });
                }
                (DataType::Float16, KeyKind::Float) if *width == 2 => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        let bits = u16::from_le_bytes([bytes[src * 2], bytes[src * 2 + 1]]);
                        self.insert_f64(f16_to_f64(bits));
                        !self.is_bypassed()
                    });
                }
                (DataType::BFloat16, KeyKind::Float) if *width == 2 => {
                    for_each_non_null_row(row_count, selection, nulls, |src| {
                        let bits = u16::from_le_bytes([bytes[src * 2], bytes[src * 2 + 1]]);
                        self.insert_f64(f64::from(bf16_to_f32(bits)));
                        !self.is_bypassed()
                    });
                }
                _ => self.mark_bypassed(),
            },
            ColumnView::Dictionary {
                keys,
                codes,
                nullable,
            } => {
                // Collect distinct referenced dictionary codes once so duplicate rows do not
                // re-hash the same dictionary value.
                let dict_len = column_view_len(keys);
                if dict_len == 0 {
                    return;
                }
                let mut seen = vec![false; dict_len];
                match codes {
                    CodesView::U8(c) => {
                        for_each_non_null_row(row_count, selection, nulls, |src| {
                            seen[c[src] as usize] = true;
                            true
                        });
                    }
                    CodesView::U16(c) => {
                        for_each_non_null_row(row_count, selection, nulls, |src| {
                            seen[c[src] as usize] = true;
                            true
                        });
                    }
                    CodesView::U32(c) => {
                        for_each_non_null_row(row_count, selection, nulls, |src| {
                            seen[c[src] as usize] = true;
                            true
                        });
                    }
                    CodesView::U64(c) => {
                        for_each_non_null_row(row_count, selection, nulls, |src| {
                            seen[c[src] as usize] = true;
                            true
                        });
                    }
                }
                let start = usize::from(*nullable);
                let active_codes: Vec<u32> = seen
                    .iter()
                    .enumerate()
                    .skip(start)
                    .filter_map(|(code, &present)| present.then_some(code as u32))
                    .collect();
                if active_codes.is_empty() {
                    return;
                }
                let dict_sel = RowSelection::indices(active_codes);
                self.insert_view_with_selection(
                    ColumnViewWithNulls {
                        values: (**keys).clone(),
                        nulls: None,
                    },
                    dict_len,
                    &dict_sel,
                );
            }
            ColumnView::Values(vals) => {
                for_each_non_null_row(row_count, selection, nulls, |src| {
                    self.insert_value(&vals[src]);
                    !self.is_bypassed()
                });
            }
            _ => self.mark_bypassed(),
        }
    }

    #[inline]
    fn record_u64(&mut self, value: u64) {
        match &mut self.min_max {
            Some(MinMaxEnvelope::UInt64 { min, max }) => {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
            None if !self.min_max_disabled => {
                self.min_max = Some(MinMaxEnvelope::UInt64 {
                    min: value,
                    max: value,
                });
            }
            _ => {}
        }

        if let BuildStage::Small {
            set: SmallKeySet::UInt64(vec),
        } = &mut self.stage
        {
            if vec.contains(&value) {
                return;
            }
            if vec.len() < SMALL_SET_MAX_KEYS {
                vec.push(value);
                return;
            }
            self.promote_from_small(hash_u64(value));
            return;
        }
        self.insert_hash_after_small(hash_u64(value));
    }

    #[inline]
    fn record_i64(&mut self, value: i64) {
        match &mut self.min_max {
            Some(MinMaxEnvelope::Int64 { min, max }) => {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
            None if !self.min_max_disabled => {
                self.min_max = Some(MinMaxEnvelope::Int64 {
                    min: value,
                    max: value,
                });
            }
            _ => {}
        }

        if let BuildStage::Small {
            set: SmallKeySet::Int64(vec),
        } = &mut self.stage
        {
            if vec.contains(&value) {
                return;
            }
            if vec.len() < SMALL_SET_MAX_KEYS {
                vec.push(value);
                return;
            }
            self.promote_from_small(hash_u64(value as u64));
            return;
        }
        self.insert_hash_after_small(hash_u64(value as u64));
    }

    #[inline]
    fn record_f64(&mut self, canon: f64) {
        match &mut self.min_max {
            Some(MinMaxEnvelope::Float64 { min, max }) => {
                if canon < *min {
                    *min = canon;
                }
                if canon > *max {
                    *max = canon;
                }
            }
            None if !self.min_max_disabled => {
                self.min_max = Some(MinMaxEnvelope::Float64 {
                    min: canon,
                    max: canon,
                });
            }
            _ => {}
        }

        let bits = canon.to_bits();
        if let BuildStage::Small {
            set: SmallKeySet::Float64Bits(vec),
        } = &mut self.stage
        {
            if vec.contains(&bits) {
                return;
            }
            if vec.len() < SMALL_SET_MAX_KEYS {
                vec.push(bits);
                return;
            }
            self.promote_from_small(hash_u64(bits));
            return;
        }
        self.insert_hash_after_small(hash_u64(bits));
    }

    #[inline]
    fn record_canonical_bytes(&mut self, bytes: &[u8]) {
        if !self.min_max_disabled {
            if bytes.len() > MAX_ENVELOPE_BYTES {
                self.min_max = None;
                self.min_max_disabled = true;
            } else {
                match &mut self.min_max {
                    Some(MinMaxEnvelope::Bytes { min, max }) => {
                        if bytes < min.as_ref() {
                            *min = bytes.into();
                        }
                        if bytes > max.as_ref() {
                            *max = bytes.into();
                        }
                    }
                    None => {
                        self.min_max = Some(MinMaxEnvelope::Bytes {
                            min: bytes.into(),
                            max: bytes.into(),
                        });
                    }
                    _ => {}
                }
            }
        }

        let small_check = if let BuildStage::Small {
            set: SmallKeySet::Bytes(vec),
        } = &self.stage
        {
            if vec.iter().any(|existing| existing.as_ref() == bytes) {
                return;
            }
            if vec.len() < SMALL_SET_MAX_KEYS {
                let cur_small_bytes: u64 = vec
                    .iter()
                    .map(|b| (b.len() + std::mem::size_of::<Box<[u8]>>()) as u64)
                    .sum();
                let add_bytes = (bytes.len() + std::mem::size_of::<Box<[u8]>>()) as u64;
                let env_bytes = self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
                let needed = cur_small_bytes
                    .saturating_add(add_bytes)
                    .saturating_add(env_bytes);
                Some(needed)
            } else {
                None
            }
        } else {
            None
        };

        if let Some(needed) = small_check {
            if needed <= self.max_bytes as u64 && self.resize_reservation(needed) {
                if let BuildStage::Small {
                    set: SmallKeySet::Bytes(vec),
                } = &mut self.stage
                {
                    vec.push(bytes.into());
                }
                return;
            }
            self.promote_from_small(hash_bytes(bytes));
            return;
        }

        if matches!(
            self.stage,
            BuildStage::Small {
                set: SmallKeySet::Bytes(_)
            }
        ) {
            self.promote_from_small(hash_bytes(bytes));
            return;
        }
        self.insert_hash_after_small(hash_bytes(bytes));
    }

    /** Spill out of the exact small-set fast path into either a direct Bloom or hash buffer. */
    fn promote_from_small(&mut self, triggering_hash: u64) {
        let prev = std::mem::replace(&mut self.stage, BuildStage::Bypassed);
        let BuildStage::Small { set } = prev else {
            return;
        };

        let mut initial_hashes = Vec::with_capacity(set.len() + 1);
        match &set {
            SmallKeySet::UInt64(v) => {
                initial_hashes.extend(v.iter().map(|&k| hash_u64(k)));
            }
            SmallKeySet::Int64(v) => {
                initial_hashes.extend(v.iter().map(|&k| hash_u64(k as u64)));
            }
            SmallKeySet::Float64Bits(v) => {
                initial_hashes.extend(v.iter().map(|&b| hash_u64(b)));
            }
            SmallKeySet::Bytes(v) => {
                initial_hashes.extend(v.iter().map(|b| hash_bytes(b)));
            }
        }
        initial_hashes.push(triggering_hash);
        // Release the exact small-set heap buffers before resizing the memory reservation
        // to the promoted representation so `SmallKeySet::Bytes` bytes are not double-counted.
        drop(set);

        if let Some(est) = self.expected_keys
            && est > SMALL_SET_MAX_KEYS
        {
            let Some(blocks) = choose_block_count(est as u64, self.max_blocks) else {
                self.mark_bypassed();
                return;
            };
            self.install_direct_bloom(blocks, &initial_hashes);
            return;
        }

        // Unknown final cardinality: buffer 64-bit hashes bounded by max_bytes & memory limit.
        let max_by_bytes = (self.max_bytes / std::mem::size_of::<u64>()).max(128);
        let cap = max_by_bytes.min(MAX_HASH_BUFFER_LEN);
        let initial_bytes = (initial_hashes.capacity() * std::mem::size_of::<u64>()) as u64;
        let env_bytes = self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
        if !self.resize_reservation(initial_bytes.saturating_add(env_bytes)) {
            // Try direct bloom at maximum affordable size before bypassing.
            let min_blocks = choose_block_count(initial_hashes.len() as u64, self.max_blocks);
            match min_blocks {
                Some(blocks) => self.install_direct_bloom(blocks, &initial_hashes),
                None => self.mark_bypassed(),
            }
            return;
        }
        self.stage = BuildStage::HashBuffer {
            hashes: initial_hashes,
            cap,
            reserved_bytes: initial_bytes,
        };
    }

    fn install_direct_bloom(&mut self, blocks: usize, initial_hashes: &[u64]) {
        let bloom_bytes = (blocks * BLOOM_BLOCK_BYTES) as u64;
        let env_bytes = self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
        if !self.resize_reservation(bloom_bytes.saturating_add(env_bytes)) {
            self.mark_bypassed();
            return;
        }
        let mut bloom = SplitBlockBloom::with_blocks(blocks);
        let max_useful_keys = bloom.max_useful_keys();
        let mut approx_distinct = 0u64;
        for &h in initial_hashes {
            if bloom.insert_hash_check_new(h) {
                approx_distinct += 1;
            }
        }
        if approx_distinct > max_useful_keys {
            self.mark_bypassed();
            return;
        }
        self.stage = BuildStage::DirectBloom {
            bloom,
            approx_distinct,
            max_useful_keys,
        };
    }

    #[inline]
    fn insert_hash_after_small(&mut self, hash: u64) {
        match &mut self.stage {
            BuildStage::HashBuffer {
                hashes,
                cap,
                reserved_bytes,
            } => {
                if hashes.len() == hashes.capacity() {
                    let next_cap = (hashes.capacity().max(64) * 2).min(*cap);
                    if hashes.len() >= *cap {
                        // Compact duplicates before deciding whether to promote to direct Bloom.
                        hashes.sort_unstable();
                        hashes.dedup();
                        let unique = hashes.len() as u64;
                        if unique > max_useful_keys_for_blocks(self.max_blocks) {
                            self.mark_bypassed();
                            return;
                        }
                        if hashes.len() >= (*cap * 3) / 4 {
                            let existing = std::mem::take(hashes);
                            let blocks = self.max_blocks;
                            self.install_direct_bloom(blocks, &existing);
                            if let BuildStage::DirectBloom {
                                bloom,
                                approx_distinct,
                                max_useful_keys,
                            } = &mut self.stage
                                && bloom.insert_hash_check_new(hash)
                            {
                                *approx_distinct += 1;
                                if *approx_distinct > *max_useful_keys {
                                    self.mark_bypassed();
                                }
                            }
                            return;
                        }
                    } else {
                        let target_bytes = (next_cap * std::mem::size_of::<u64>()) as u64;
                        let env_bytes = self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
                        let target_total = target_bytes.saturating_add(env_bytes);
                        if target_bytes > *reserved_bytes {
                            let current = self.reservation.bytes();
                            let grew = if target_total > current {
                                self.reservation.grow(target_total - current).is_ok()
                            } else {
                                if current > target_total {
                                    self.reservation.shrink(current - target_total);
                                    self.reservation.settle();
                                }
                                true
                            };
                            if !grew {
                                // Budget cannot hold a larger hash buffer; compact and try Bloom.
                                hashes.sort_unstable();
                                hashes.dedup();
                                let existing = std::mem::take(hashes);
                                let Some(blocks) =
                                    choose_block_count(existing.len() as u64 + 1, self.max_blocks)
                                else {
                                    self.mark_bypassed();
                                    return;
                                };
                                self.install_direct_bloom(blocks, &existing);
                                if let BuildStage::DirectBloom {
                                    bloom,
                                    approx_distinct,
                                    max_useful_keys,
                                } = &mut self.stage
                                    && bloom.insert_hash_check_new(hash)
                                {
                                    *approx_distinct += 1;
                                    if *approx_distinct > *max_useful_keys {
                                        self.mark_bypassed();
                                    }
                                }
                                return;
                            }
                            *reserved_bytes = target_bytes;
                        }
                        hashes.reserve(next_cap - hashes.len());
                    }
                }
                hashes.push(hash);
            }
            BuildStage::DirectBloom {
                bloom,
                approx_distinct,
                max_useful_keys,
            } => {
                if bloom.insert_hash_check_new(hash) {
                    *approx_distinct += 1;
                    if *approx_distinct > *max_useful_keys {
                        self.mark_bypassed();
                    }
                }
            }
            BuildStage::Bypassed | BuildStage::Small { .. } => {}
        }
    }

    /**
     * Finalize the accumulated keys into a [`RuntimeFilterState`].
     *
     * Always succeeds: returns [`RuntimeFilterState::Bypassed`] if memory or capacity limits
     * were exceeded, otherwise [`RuntimeFilterState::Ready`].
     */
    pub fn finish(mut self) -> RuntimeFilterState {
        let Some(key_kind) = self.key_kind else {
            return RuntimeFilterState::Bypassed;
        };

        let stage = std::mem::replace(&mut self.stage, BuildStage::Bypassed);
        match stage {
            BuildStage::Bypassed => RuntimeFilterState::Bypassed,
            BuildStage::Small { mut set } => {
                match &mut set {
                    SmallKeySet::UInt64(v) | SmallKeySet::Float64Bits(v) => {
                        v.sort_unstable();
                        v.dedup();
                    }
                    SmallKeySet::Int64(v) => {
                        v.sort_unstable();
                        v.dedup();
                    }
                    SmallKeySet::Bytes(v) => {
                        v.sort_unstable();
                        v.dedup();
                    }
                }
                let distinct_count = set.len() as u64;
                let needed =
                    set.heap_bytes() + self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
                if needed > self.max_bytes as u64 {
                    return RuntimeFilterState::Bypassed;
                }
                if !self.resize_reservation(needed) {
                    return RuntimeFilterState::Bypassed;
                }
                RuntimeFilterState::Ready(RuntimeFilterData {
                    key_type: self.key_type,
                    key_kind,
                    distinct_count,
                    min_max: self.min_max,
                    small_set: Some(set),
                    bloom: None,
                    reservation: self.reservation,
                })
            }
            BuildStage::HashBuffer { mut hashes, .. } => {
                hashes.sort_unstable();
                hashes.dedup();
                let distinct_count = hashes.len() as u64;
                let Some(blocks) = choose_block_count(distinct_count, self.max_blocks) else {
                    return RuntimeFilterState::Bypassed;
                };
                let bloom_bytes = (blocks * BLOOM_BLOCK_BYTES) as u64;
                let env_bytes = self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes);
                let total_bytes = bloom_bytes.saturating_add(env_bytes);
                if total_bytes > self.max_bytes as u64 {
                    return RuntimeFilterState::Bypassed;
                }
                if !self.resize_reservation(total_bytes) {
                    return RuntimeFilterState::Bypassed;
                }
                let mut bloom = SplitBlockBloom::with_blocks(blocks);
                for h in hashes {
                    bloom.insert_hash(h);
                }
                RuntimeFilterState::Ready(RuntimeFilterData {
                    key_type: self.key_type,
                    key_kind,
                    distinct_count,
                    min_max: self.min_max,
                    small_set: None,
                    bloom: Some(bloom),
                    reservation: self.reservation,
                })
            }
            BuildStage::DirectBloom {
                bloom,
                approx_distinct,
                max_useful_keys,
            } => {
                if approx_distinct > max_useful_keys {
                    return RuntimeFilterState::Bypassed;
                }
                let total_bytes = (bloom.byte_size() as u64)
                    .saturating_add(self.min_max.as_ref().map_or(0, MinMaxEnvelope::heap_bytes));
                if !self.resize_reservation(total_bytes) {
                    return RuntimeFilterState::Bypassed;
                }
                RuntimeFilterState::Ready(RuntimeFilterData {
                    key_type: self.key_type,
                    key_kind,
                    distinct_count: approx_distinct,
                    min_max: self.min_max,
                    small_set: None,
                    bloom: Some(bloom),
                    reservation: self.reservation,
                })
            }
        }
    }

    /** Finalize this builder and atomically settle `filter` into `Ready` or `Bypassed`. */
    pub fn finish_into(self, filter: &RuntimeFilter) -> bool {
        match self.finish() {
            RuntimeFilterState::Ready(data) => filter.publish(data),
            RuntimeFilterState::Bypassed | RuntimeFilterState::Pending => filter.bypass(),
        }
    }

    /** Finalize this builder into a standalone settled [`RuntimeFilter`]. */
    pub fn build(self, id: u32) -> RuntimeFilter {
        let key_type = self.key_type.clone();
        match self.finish() {
            RuntimeFilterState::Ready(data) => RuntimeFilter::ready(id, data),
            RuntimeFilterState::Bypassed | RuntimeFilterState::Pending => {
                RuntimeFilter::bypassed(id, key_type)
            }
        }
    }

    fn resize_reservation(&mut self, target_bytes: u64) -> bool {
        let current = self.reservation.bytes();
        if target_bytes > current {
            if self.reservation.grow(target_bytes - current).is_err() {
                return false;
            }
        } else if current > target_bytes {
            self.reservation.shrink(current - target_bytes);
            self.reservation.settle();
        }
        true
    }
}

#[inline]
fn for_each_non_null_row<F>(
    row_count: usize,
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    mut f: F,
) where
    F: FnMut(usize) -> bool,
{
    match selection {
        RowSelection::All => {
            if let Some(nulls) = nulls {
                for (row, &is_null) in nulls.iter().enumerate().take(row_count) {
                    if is_null == 0 && !f(row) {
                        break;
                    }
                }
            } else {
                for row in 0..row_count {
                    if !f(row) {
                        break;
                    }
                }
            }
        }
        RowSelection::Range { start, end } => {
            let s = *start as usize;
            let e = *end as usize;
            if let Some(nulls) = nulls {
                for (row, &is_null) in nulls.iter().enumerate().take(e).skip(s) {
                    if is_null == 0 && !f(row) {
                        break;
                    }
                }
            } else {
                for row in s..e {
                    if !f(row) {
                        break;
                    }
                }
            }
        }
        RowSelection::Indices(indices) => {
            let slice: &[u32] = indices;
            if let Some(nulls) = nulls {
                for &row in slice {
                    let r = row as usize;
                    if nulls[r] == 0 && !f(r) {
                        break;
                    }
                }
            } else {
                for &row in slice {
                    if !f(row as usize) {
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn make_column(ty: &DataType, values: &[Value]) -> Column {
        let mut buf = ColumnBuffer::new(ty);
        for v in values {
            buf.push(v.clone()).unwrap();
        }
        Column::new(Arc::new(buf))
    }

    fn selected_indices(sel: &RowSelection, total: usize) -> Vec<usize> {
        (0..sel.len(total)).map(|i| sel.source_row(i)).collect()
    }

    #[test]
    fn pending_and_bypassed_states_are_conservative() {
        let filter = RuntimeFilter::new(7, DataType::UInt64);
        assert_eq!(filter.id(), 7);
        assert!(filter.is_pending());
        assert!(!filter.is_ready());
        assert!(!filter.is_bypassed());
        assert!(matches!(filter.state(), RuntimeFilterState::Pending));
        assert!(filter.may_contain_value(&Value::UInt64(42)));
        assert!(filter.may_contain_min_max(&Value::UInt64(0), &Value::UInt64(10)));

        let col = make_column(&DataType::UInt64, &[Value::UInt64(1), Value::UInt64(2)]);
        let kept = filter.filter_column(&col, RowSelection::All);
        assert_eq!(selected_indices(&kept, 2), vec![0, 1]);

        assert!(filter.bypass());
        assert!(!filter.bypass(), "second settle must be a no-op");
        assert!(filter.is_bypassed());
        assert!(!filter.is_ready());
        assert!(matches!(filter.state(), RuntimeFilterState::Bypassed));
        assert!(filter.may_contain_value(&Value::UInt64(999)));
    }

    #[test]
    fn empty_build_rejects_everything() {
        let mem = MemoryTracker::unlimited();
        let builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        let filter = builder.build(1);
        assert!(filter.is_ready());
        let data = filter.data().unwrap();
        assert!(data.is_empty());
        assert_eq!(data.distinct_count(), 0);
        assert!(!filter.may_contain_u64(0));
        assert!(!filter.may_contain_value(&Value::UInt64(1)));
        assert!(!filter.may_contain_value(&Value::Null));
        assert!(!filter.may_contain_min_max(&Value::UInt64(0), &Value::UInt64(100)));

        let col = make_column(&DataType::UInt64, &[Value::UInt64(1), Value::UInt64(2)]);
        let sel = filter.filter_column(&col, RowSelection::All);
        assert_eq!(sel.len(2), 0);
    }

    #[test]
    fn single_key_exact_small_set_has_zero_false_positives() {
        let mem = MemoryTracker::new(0);
        let mut builder =
            RuntimeFilterBuilder::new(DataType::Int64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        builder.insert_i64(-42);
        builder.insert_i64(-42);
        let filter = builder.build(2);

        let data = filter.data().unwrap();
        assert_eq!(data.distinct_count(), 1);
        assert!(data.small_set().is_some());
        assert!(data.bloom().is_none());
        assert_eq!(
            data.min_max(),
            Some(&MinMaxEnvelope::Int64 { min: -42, max: -42 })
        );
        assert!(filter.may_contain_i64(-42));
        for probe in -500..500 {
            assert_eq!(filter.may_contain_i64(probe), probe == -42);
        }
        assert!(filter.may_contain_min_max(&Value::Int64(-100), &Value::Int64(0)));
        assert!(!filter.may_contain_min_max(&Value::Int64(-100), &Value::Int64(-43)));
        assert!(!filter.may_contain_min_max(&Value::Int64(-41), &Value::Int64(100)));
    }

    #[test]
    fn hundred_thousand_keys_zero_false_negatives_and_low_fpr() {
        let mem = MemoryTracker::new(0);
        let n = 100_000u64;
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        for k in 0..n {
            // Non-contiguous stride so probes inside [min, max] actually exercise the Bloom filter.
            builder.insert_u64(k * 7);
        }
        let filter = builder.build(3);
        let data = filter.data().unwrap();
        assert_eq!(data.distinct_count(), n);
        assert!(data.small_set().is_none());
        let bloom = data.bloom().expect("bloom allocated for 100k keys");
        assert!(bloom.block_count().is_power_of_two());
        assert!(bloom.byte_size() <= DEFAULT_RUNTIME_FILTER_MAX_BYTES);
        assert_eq!(mem.used(), data.memory_bytes());
        assert!(mem.used() > 0);

        // Zero false negatives.
        for k in 0..n {
            assert!(
                filter.may_contain_u64(k * 7),
                "false negative at key {}",
                k * 7
            );
        }

        // Measure false positive rate on 100k unseen keys strictly inside [min, max].
        let mut false_positives = 0u64;
        for k in 0..n {
            let absent = k * 7 + 3;
            if filter.may_contain_u64(absent) {
                false_positives += 1;
            }
        }
        let fpr = false_positives as f64 / n as f64;
        assert!(
            fpr < 0.02,
            "expected Split-Block Bloom FPR < 2% at ~10 bits/key, got {:.4}% ({false_positives}/{n})",
            fpr * 100.0
        );

        drop(filter);
        assert_eq!(mem.used(), 0, "memory reservation released on drop");
    }

    #[test]
    fn nulls_negative_zero_and_nan_handling() {
        let mem = MemoryTracker::unlimited();
        let ty = DataType::from_name("Nullable(Float64)").unwrap();
        let build_col = make_column(
            &ty,
            &[
                Value::Null,
                Value::Float64(-0.0),
                Value::Float64(f64::NAN),
                Value::Float64(3.5),
            ],
        );
        let mut builder =
            RuntimeFilterBuilder::new(ty.clone(), DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        builder.insert_column(&build_col);
        let filter = builder.build(4);

        let data = filter.data().unwrap();
        assert_eq!(data.distinct_count(), 2);
        assert!(filter.may_contain_f64(0.0));
        assert!(filter.may_contain_f64(-0.0));
        assert!(filter.may_contain_value(&Value::Float64(0.0)));
        assert!(filter.may_contain_value(&Value::Float64(-0.0)));
        assert!(filter.may_contain_f64(3.5));
        assert!(!filter.may_contain_f64(f64::NAN));
        assert!(!filter.may_contain_value(&Value::Float64(f64::NAN)));
        assert!(!filter.may_contain_value(&Value::Null));

        let probe_col = make_column(
            &ty,
            &[
                Value::Null,
                Value::Float64(0.0),
                Value::Float64(-0.0),
                Value::Float64(f64::NAN),
                Value::Float64(2.0),
                Value::Float64(3.5),
            ],
        );
        let sel = filter.filter_column(&probe_col, RowSelection::All);
        assert_eq!(selected_indices(&sel, 6), vec![1, 2, 5]);
    }

    #[test]
    fn low_cardinality_nullable_and_chaining() {
        let mem = MemoryTracker::unlimited();
        let ty = DataType::from_name("LowCardinality(Nullable(String))").unwrap();
        let build_col = make_column(
            &ty,
            &[
                Value::Null,
                Value::string("alpha"),
                Value::string("gamma"),
                Value::string("alpha"),
            ],
        );
        let mut builder =
            RuntimeFilterBuilder::new(ty.clone(), DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        builder.insert_column(&build_col);
        let filter = builder.build(5);
        assert_eq!(filter.data().unwrap().distinct_count(), 2);

        let probe_col = make_column(
            &ty,
            &[
                Value::string("beta"),
                Value::string("alpha"),
                Value::Null,
                Value::string("gamma"),
                Value::string("delta"),
                Value::string("alpha"),
            ],
        );
        let sel = filter.filter_column(&probe_col, RowSelection::All);
        assert_eq!(selected_indices(&sel, 6), vec![1, 3, 5]);

        // Chaining a second selection refines the surviving logical indices.
        let sel2 = filter.filter_column(&probe_col, RowSelection::indices(vec![0, 1, 2, 5]));
        assert_eq!(selected_indices(&sel2, 6), vec![1, 5]);
    }

    #[test]
    fn special_types_uuid_ipv4_ipv6_dates_and_fixed_string() {
        let mem = MemoryTracker::unlimited();

        // UUID
        let u1 = Value::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        let u2 = Value::from_u128(0xaaaa_bbbb_cccc_dddd_0000_0000_0000_0001);
        let u3 = Value::from_u128(0xffff_ffff_ffff_ffff_ffff_ffff_ffff_fffe);
        let uuid_col = make_column(&DataType::Uuid, &[u1.clone(), u2.clone()]);
        let mut b =
            RuntimeFilterBuilder::new(DataType::Uuid, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        b.insert_column(&uuid_col);
        let f = b.build(10);
        assert!(f.may_contain_value(&u1));
        assert!(f.may_contain_value(&u2));
        assert!(!f.may_contain_value(&u3));
        let probe_uuid = make_column(&DataType::Uuid, &[u3.clone(), u1.clone(), u2.clone()]);
        let sel = f.filter_column(&probe_uuid, RowSelection::All);
        assert_eq!(selected_indices(&sel, 3), vec![1, 2]);

        // IPv6
        let ip1 = Value::from_u128(0x2001_0db8_0000_0000_0000_0000_0000_0001);
        let ip2 = Value::from_u128(0x2001_0db8_0000_0000_0000_0000_0000_0005);
        let ip3 = Value::from_u128(0x2001_0db8_0000_0000_0000_0000_0000_0009);
        let ipv6_col = make_column(&DataType::IPv6, &[ip1.clone(), ip2.clone()]);
        let mut b =
            RuntimeFilterBuilder::new(DataType::IPv6, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        b.insert_column(&ipv6_col);
        let f = b.build(11);
        assert!(f.may_contain_value(&ip1));
        assert!(!f.may_contain_value(&ip3));
        assert!(!f.may_contain_min_max(&ip3, &ip3));
        let probe_ip6 = make_column(&DataType::IPv6, &[ip2.clone(), ip3.clone()]);
        assert_eq!(
            selected_indices(&f.filter_column(&probe_ip6, RowSelection::All), 2),
            vec![0]
        );

        // FixedString(4)
        let fs_ty = DataType::FixedString(4);
        let fs_col = make_column(&fs_ty, &[Value::string("abcd"), Value::string("wxyz")]);
        let mut b =
            RuntimeFilterBuilder::new(fs_ty.clone(), DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        b.insert_column(&fs_col);
        let f = b.build(12);
        let probe_fs = make_column(
            &fs_ty,
            &[
                Value::string("0000"),
                Value::string("abcd"),
                Value::string("zzzz"),
            ],
        );
        assert_eq!(
            selected_indices(&f.filter_column(&probe_fs, RowSelection::All), 3),
            vec![1]
        );
        assert!(!f.may_contain_min_max(&Value::string("0000"), &Value::string("abcc")));

        // IPv4, Date, Date32, DateTime, DateTime64
        for (ty, hit, miss) in [
            (
                DataType::IPv4,
                Value::UInt64(0x0a00_0001),
                Value::UInt64(0x0a00_0002),
            ),
            (DataType::Date, Value::UInt64(19_723), Value::UInt64(19_724)),
            (DataType::Date32, Value::Int64(-100), Value::Int64(500)),
            (
                DataType::DateTime(None),
                Value::UInt64(1_700_000_000),
                Value::UInt64(1_700_000_001),
            ),
            (
                DataType::DateTime64(3, None),
                Value::Int64(1_700_000_000_123),
                Value::Int64(1_700_000_000_999),
            ),
        ] {
            let col = make_column(&ty, std::slice::from_ref(&hit));
            let mut b =
                RuntimeFilterBuilder::new(ty.clone(), DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
            b.insert_column(&col);
            let f = b.build(13);
            assert!(f.may_contain_value(&hit), "hit failed for {ty}");
            assert!(!f.may_contain_value(&miss), "miss failed for {ty}");
            let probe = make_column(&ty, &[miss.clone(), hit.clone()]);
            assert_eq!(
                selected_indices(&f.filter_column(&probe, RowSelection::All), 2),
                vec![1],
                "filter_column failed for {ty}"
            );
        }
    }

    #[test]
    fn min_max_granule_pruning() {
        let mem = MemoryTracker::unlimited();
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &mem);
        for k in 100..=200 {
            builder.insert_u64(k);
        }
        let filter = builder.build(6);
        assert_eq!(
            filter.data().unwrap().min_max(),
            Some(&MinMaxEnvelope::UInt64 { min: 100, max: 200 })
        );
        // Strictly below and above are pruned.
        assert!(!filter.may_contain_min_max(&Value::UInt64(0), &Value::UInt64(99)));
        assert!(!filter.may_contain_min_max(&Value::UInt64(201), &Value::UInt64(500)));
        // Boundary touch and partial/full overlap are retained.
        assert!(filter.may_contain_min_max(&Value::UInt64(50), &Value::UInt64(100)));
        assert!(filter.may_contain_min_max(&Value::UInt64(200), &Value::UInt64(250)));
        assert!(filter.may_contain_min_max(&Value::UInt64(120), &Value::UInt64(180)));
        // Missing/null granule bounds never prune.
        assert!(filter.may_contain_min_max(&Value::Null, &Value::UInt64(50)));
    }

    #[test]
    fn memory_cap_and_capacity_overflow_trigger_bypass() {
        // 1. Small max_bytes cannot usefully hold 1,000 keys (64 bytes = 2 blocks = max 85 keys).
        let mem = MemoryTracker::new(0);
        let mut builder = RuntimeFilterBuilder::new(DataType::UInt64, 64, &mem);
        for k in 0..1_000u64 {
            builder.insert_u64(k);
        }
        let filter = builder.build(7);
        assert!(filter.is_bypassed());
        assert_eq!(mem.used(), 0);
        assert!(filter.may_contain_u64(999_999));

        // 2. Tight MemoryTracker budget forces graceful bypass with zero leaked bytes.
        let tight = MemoryTracker::new(512);
        let mut builder = RuntimeFilterBuilder::with_expected_keys(
            DataType::UInt64,
            50_000,
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            &tight,
        );
        for k in 0..50_000u64 {
            builder.insert_u64(k);
        }
        let filter = builder.build(8);
        assert!(filter.is_bypassed());
        assert_eq!(tight.used(), 0);

        // 3. Unsupported type bypasses immediately.
        let unsupported = RuntimeFilterBuilder::new(
            DataType::Array(Arc::new(DataType::UInt64)),
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            &mem,
        )
        .build(9);
        assert!(unsupported.is_bypassed());
    }

    #[test]
    fn concurrent_publish_and_lock_free_reads() {
        let mem = MemoryTracker::new(0);
        let filter = Arc::new(RuntimeFilter::new(99, DataType::UInt64));

        // Spawn reader threads observing Pending -> Ready transition concurrently.
        let mut handles = Vec::new();
        for tid in 0..8usize {
            let f = Arc::clone(&filter);
            handles.push(thread::spawn(move || {
                // Spin until Ready (guaranteed to stay conservative before Ready).
                let mut seen_ready = false;
                for iter in 0..50_000 {
                    // Build key 42 must NEVER return false in any state.
                    assert!(f.may_contain_u64(42), "thread {tid} saw false negative");
                    if f.is_ready() {
                        seen_ready = true;
                        // All inserted keys in 0..500 must match.
                        let k = (iter as u64) % 500;
                        assert!(f.may_contain_u64(k));
                        assert!(!f.may_contain_u64(10_000 + tid as u64));
                        break;
                    }
                    thread::yield_now();
                }
                assert!(seen_ready, "thread {tid} never observed Ready state");
            }));
        }

        let mut builder = RuntimeFilterBuilder::with_expected_keys(
            DataType::UInt64,
            500,
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            &mem,
        );
        for k in 0..500u64 {
            builder.insert_u64(k);
        }
        assert!(builder.finish_into(&filter));
        assert!(!filter.bypass(), "cannot bypass after publish");

        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn direct_bloom_and_sliced_column_selection_and_stats_contracts() {
        let mem = MemoryTracker::new(0);
        let n = 10_000u64;
        let mut builder = RuntimeFilterBuilder::with_expected_keys(
            DataType::Int64,
            n as usize,
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            &mem,
        );
        for k in 0..n as i64 {
            builder.insert_i64(k * 5 - 25_000);
        }
        let filter = builder.build(14);
        let data = filter.data().unwrap();
        assert!(data.bloom().is_some());
        assert!(data.small_set().is_none());
        for k in 0..n as i64 {
            assert!(filter.may_contain_i64(k * 5 - 25_000));
        }

        // Sliced Column::Buffer (non-All internal selection) combined with Range/Indices sel.
        let mut buf = ColumnBuffer::new(&DataType::Int64);
        for v in [-25_000i64, -24_999, -24_995, -24_994, -24_990, 999_999] {
            buf.push(Value::Int64(v)).unwrap();
        }
        let sliced = Column::Buffer {
            values: Arc::new(buf),
            selection: RowSelection::range(1..6), // logical rows: [-24_999, -24_995, -24_994, -24_990, 999_999]
        };
        let kept = filter.filter_column(&sliced, RowSelection::range(1..5));
        let indices = selected_indices(&kept, sliced.len());
        assert!(indices.contains(&1)); // -24_995
        assert!(indices.contains(&3)); // -24_990
        assert!(!indices.contains(&4)); // 999_999 outside [min, max]

        // Verify StatsRequest / TableStats / ColumnStats helpers.
        assert_eq!(
            crate::StatsRequest::rows_only(),
            crate::StatsRequest {
                rows: true,
                columns: false,
            }
        );
        assert_eq!(
            crate::StatsRequest::with_columns(),
            crate::StatsRequest {
                rows: true,
                columns: true,
            }
        );
        let stats = crate::TableStats::default();
        assert!(stats.rows.is_none());
        assert!(stats.total_bytes.is_none());
        assert!(stats.columns.is_empty());
    }

    #[test]
    fn bytes_small_set_promotion_releases_prior_reservation_under_tight_budget() {
        // Budget fits ~15 large strings in SmallKeySet::Bytes, then forces spill to HashBuffer
        // (which only needs ~256 bytes for hashes + 0 envelope bytes because strings > 256 B).
        let mem = MemoryTracker::new(8 * 1024);
        let mut builder = RuntimeFilterBuilder::new(DataType::String, 64 * 1024, &mem);
        let mut keys = Vec::new();
        for i in 0..40usize {
            let key = format!("key-{i:04}-{}", "x".repeat(500));
            builder.insert_bytes(key.as_bytes());
            keys.push(key);
        }
        assert!(
            !builder.is_bypassed(),
            "spilling from SmallKeySet::Bytes must shrink old string reservation instead of bypassing"
        );
        assert!(
            mem.used() < 4 * 1024,
            "promoted HashBuffer reservation ({}) must not retain old SmallKeySet::Bytes bytes",
            mem.used()
        );

        let filter = builder.build(15);
        let data = filter.data().expect("filter must be Ready");
        assert!(data.bloom().is_some());
        assert_eq!(mem.used(), data.memory_bytes());
        for key in &keys {
            assert!(filter.may_contain_bytes(key.as_bytes()));
        }
    }
}
