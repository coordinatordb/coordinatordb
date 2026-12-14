/*!
 * 64-bit Roaring bitmap value ([`BitmapValue`]) backing [`DataType::Bitmap`](crate::DataType::Bitmap).
 *
 * Values hold a shared `Arc<RoaringTreemap>`, keeping [`Value`](crate::Value) at 24 bytes,
 * making clones O(1), and enabling copy-on-write updates in chained set operations via
 * [`BitmapValue::make_mut`]. On disk, on the wire, and in Arrow/Parquet, a bitmap is
 * represented in the portable 64-bit Roaring format (empty bitmap = 0 bytes).
 */

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use roaring::RoaringTreemap;

use crate::{Error, ErrorCode, Result};

/** Maximum serialized byte length accepted when decoding a single bitmap value (256 MiB). */
pub const MAX_BITMAP_BYTES: usize = 256 * 1024 * 1024;

/** Maximum number of elements materialized by `bitmap_to_array` or `CAST(Bitmap AS Array(...))`. */
pub const MAX_BITMAP_TO_ARRAY: usize = 10_000_000;

/** Maximum number of elements formatted by `bitmap_to_string`. */
pub const MAX_BITMAP_TO_STRING: usize = 1_000_000;

/**
 * Maximum span length allowed in one text range (`a..b`) or `bitmap_from_range(start, end)`.
 *
 * `RoaringTreemap::insert_range` allocates one 32-bit chunk per 2^32 span, so bounding the
 * span prevents a single expression like `bitmap_from_range(0, 18446744073709551615)` from
 * exhausting memory.
 */
pub const MAX_BITMAP_RANGE_LEN: u64 = 100_000_000;

/**
 * Shared immutable/copy-on-write 64-bit Roaring bitmap value.
 *
 * Equality compares the logical set of `u64` members (independent of internal run-length
 * container compression). Hashing and ordering are deterministic across processes and
 * container representations.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::BitmapValue;
 *
 * let a = BitmapValue::from_iter([1u64, 2, 10_000_000_000]);
 * let mut bytes = Vec::new();
 * a.to_bytes(&mut bytes);
 * let b = BitmapValue::from_bytes(&bytes).unwrap();
 * assert_eq!(a, b);
 * assert_eq!(b.len(), 3);
 * ```
 */
#[derive(Debug, Clone)]
pub struct BitmapValue(Arc<RoaringTreemap>);

impl Default for BitmapValue {
    fn default() -> Self {
        Self::empty()
    }
}

impl BitmapValue {
    /** Return the shared empty bitmap singleton without allocating. */
    pub fn empty() -> Self {
        static EMPTY: OnceLock<Arc<RoaringTreemap>> = OnceLock::new();
        Self(Arc::clone(
            EMPTY.get_or_init(|| Arc::new(RoaringTreemap::new())),
        ))
    }

    /** Wrap an owned [`RoaringTreemap`] in a [`BitmapValue`]. */
    pub fn from_treemap(map: RoaringTreemap) -> Self {
        if map.is_empty() {
            Self::empty()
        } else {
            Self(Arc::new(map))
        }
    }

    /** Borrow the underlying [`RoaringTreemap`]. */
    pub fn as_treemap(&self) -> &RoaringTreemap {
        &self.0
    }

    /**
     * Mutably borrow the underlying [`RoaringTreemap`], cloning on write only if shared.
     */
    pub fn make_mut(&mut self) -> &mut RoaringTreemap {
        Arc::make_mut(&mut self.0)
    }

    /** Return the number of distinct `u64` elements in this bitmap. */
    pub fn len(&self) -> u64 {
        self.0.len()
    }

    /** Return `true` when this bitmap contains no elements. */
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /**
     * Estimated heap memory footprint of this bitmap in bytes, used by `value_bytes` and
     * memory tracking.
     */
    pub fn memory_bytes(&self) -> usize {
        if self.0.is_empty() {
            0
        } else {
            // Portable serialized size closely tracks the actual container payload bytes.
            self.0.serialized_size().max(64)
        }
    }

    /**
     * Exact byte length produced by [`Self::to_bytes`].
     *
     * Empty bitmaps encode as 0 bytes; non-empty bitmaps use the portable 64-bit Roaring
     * format.
     */
    pub fn encoded_len(&self) -> usize {
        if self.0.is_empty() {
            0
        } else {
            self.0.serialized_size()
        }
    }

    /**
     * Append the portable 64-bit Roaring binary encoding of this bitmap to `out`.
     *
     * Empty bitmaps append 0 bytes so default values take a single zero length varint on
     * disk and on the wire.
     */
    pub fn to_bytes(&self, out: &mut Vec<u8>) {
        if self.0.is_empty() {
            return;
        }
        let start = out.len();
        out.reserve(self.0.serialized_size());
        // Writing into an in-memory Vec cannot fail with I/O errors.
        self.0
            .serialize_into(&mut *out)
            .expect("serializing RoaringTreemap into Vec<u8>");
        debug_assert!(out.len() >= start);
    }

    /**
     * Decode a bitmap from its portable 64-bit Roaring binary representation.
     *
     * An empty slice decodes to [`Self::empty`].
     *
     * # Errors
     *
     * Returns `FORMAT_ERROR` if `bytes` exceeds [`MAX_BITMAP_BYTES`], is truncated or
     * malformed, or contains trailing bytes after the bitmap payload.
     */
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            return Ok(Self::empty());
        }
        if bytes.len() > MAX_BITMAP_BYTES {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "Bitmap payload of {} bytes exceeds the {MAX_BITMAP_BYTES}-byte limit",
                    bytes.len()
                ),
            ));
        }
        let mut cursor = bytes;
        let map = RoaringTreemap::deserialize_from(&mut cursor).map_err(|err| {
            Error::new(
                ErrorCode::FormatError,
                format!("Invalid Bitmap binary payload: {err}"),
            )
        })?;
        if !cursor.is_empty() {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "Invalid Bitmap binary payload: {} trailing bytes",
                    cursor.len()
                ),
            ));
        }
        Ok(Self::from_treemap(map))
    }

    /**
     * Encode this bitmap as standard Base64 of its portable binary representation.
     *
     * Empty bitmaps produce `""`.
     */
    pub fn write_base64(&self, out: &mut Vec<u8>) {
        if self.0.is_empty() {
            return;
        }
        let mut raw = Vec::with_capacity(self.0.serialized_size());
        self.to_bytes(&mut raw);
        let encoded = BASE64_STANDARD.encode(&raw);
        out.extend_from_slice(encoded.as_bytes());
    }

    /**
     * Parse a bitmap from text: either empty text, a bracketed/comma-separated list of
     * unsigned integers and inclusive/half-open ranges (`[1, 2, 10..20]`, `1,2,3`), or
     * standard Base64 of a portable 64-bit Roaring payload.
     *
     * # Errors
     *
     * Returns `CANNOT_PARSE_TEXT` if the text matches neither syntax, or
     * `ARGUMENT_OUT_OF_BOUND` if a range exceeds [`MAX_BITMAP_RANGE_LEN`].
     */
    pub fn parse_text(text: &[u8]) -> Result<Self> {
        let s = std::str::from_utf8(text).map_err(|_| {
            Error::new(
                ErrorCode::CannotParseText,
                "Cannot parse Bitmap: input is not valid UTF-8",
            )
        })?;
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Ok(Self::empty());
        }
        if let Some(inner) = trimmed
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            return parse_element_list(inner);
        }
        if let Ok(raw) = BASE64_STANDARD.decode(trimmed)
            && let Ok(bm) = Self::from_bytes(&raw)
        {
            return Ok(bm);
        }
        if trimmed.bytes().all(|b| {
            b.is_ascii_digit() || matches!(b, b',' | b'.' | b'=' | b' ' | b'\t' | b'\r' | b'\n')
        }) {
            return parse_element_list(trimmed);
        }
        Err(Error::new(
            ErrorCode::CannotParseText,
            format!("Cannot parse Bitmap from '{trimmed}'"),
        ))
    }

    /**
     * Format the bitmap's elements as comma-separated unsigned integers (`1,2,3`).
     *
     * # Errors
     *
     * Returns `TOO_LARGE_ARRAY_SIZE` if the bitmap has more than [`MAX_BITMAP_TO_STRING`]
     * elements.
     */
    pub fn to_element_string(&self) -> Result<String> {
        let len = self.len();
        if len > MAX_BITMAP_TO_STRING as u64 {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                format!(
                    "Bitmap cardinality {len} exceeds bitmap_to_string limit ({MAX_BITMAP_TO_STRING})"
                ),
            ));
        }
        let mut out = String::with_capacity((len as usize).saturating_mul(4));
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(out, "{v}");
        }
        Ok(out)
    }

    /**
     * Feed a canonical, container-representation-independent hash of this bitmap into
     * `hasher`.
     *
     * Two equal bitmaps always feed the exact same byte sequence regardless of whether
     * internal containers use array, bitmap, or run-length encoding.
     */
    pub fn hash_canonical<H: Hasher>(&self, hasher: &mut H) {
        hasher.write_u64(self.0.len());
        for (hi, chunk) in self.0.bitmaps() {
            hasher.write_u32(hi);
            hasher.write_u64(chunk.len());
            // Hash contiguous runs (start, len) so dense ranges hash in O(runs) rather
            // than iterating every bit, while staying independent of Roaring container kind.
            let mut iter = chunk.iter();
            if let Some(first) = iter.next() {
                let mut run_start = first;
                let mut run_prev = first;
                for v in iter {
                    if v == run_prev.wrapping_add(1) {
                        run_prev = v;
                    } else {
                        hasher.write_u32(run_start);
                        hasher.write_u32(run_prev);
                        run_start = v;
                        run_prev = v;
                    }
                }
                hasher.write_u32(run_start);
                hasher.write_u32(run_prev);
            }
        }
    }
}

impl FromIterator<u64> for BitmapValue {
    fn from_iter<T: IntoIterator<Item = u64>>(iter: T) -> Self {
        Self::from_treemap(RoaringTreemap::from_iter(iter))
    }
}

impl PartialEq for BitmapValue {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || *self.0 == *other.0
    }
}

impl Eq for BitmapValue {}

impl Hash for BitmapValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash_canonical(state);
    }
}

impl PartialOrd for BitmapValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BitmapValue {
    fn cmp(&self, other: &Self) -> Ordering {
        if Arc::ptr_eq(&self.0, &other.0) {
            return Ordering::Equal;
        }
        self.0
            .len()
            .cmp(&other.0.len())
            .then_with(|| self.0.iter().cmp(other.0.iter()))
    }
}

/**
 * Parse a comma-separated list of unsigned integers and `start..end` / `start..=end` ranges.
 */
fn parse_element_list(text: &str) -> Result<BitmapValue> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(BitmapValue::empty());
    }
    let mut map = RoaringTreemap::new();
    let mut total_range_added: u64 = 0;
    for raw_part in trimmed.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            return Err(Error::new(
                ErrorCode::CannotParseText,
                format!("Cannot parse Bitmap: empty element in '{text}'"),
            ));
        }
        if let Some((left, right)) = part.split_once("..=") {
            let start = parse_u64_elem(left)?;
            let end = parse_u64_elem(right)?;
            if start <= end {
                let count = (end - start).saturating_add(1);
                total_range_added = total_range_added.saturating_add(count);
                if total_range_added > MAX_BITMAP_RANGE_LEN {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        format!(
                            "Bitmap text range exceeds maximum span of {MAX_BITMAP_RANGE_LEN} elements"
                        ),
                    ));
                }
                map.insert_range(start..=end);
            }
        } else if let Some((left, right)) = part.split_once("..") {
            let start = parse_u64_elem(left)?;
            let end = parse_u64_elem(right)?;
            if start < end {
                let count = end - start;
                total_range_added = total_range_added.saturating_add(count);
                if total_range_added > MAX_BITMAP_RANGE_LEN {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        format!(
                            "Bitmap text range exceeds maximum span of {MAX_BITMAP_RANGE_LEN} elements"
                        ),
                    ));
                }
                map.insert_range(start..end);
            }
        } else {
            map.insert(parse_u64_elem(part)?);
        }
    }
    Ok(BitmapValue::from_treemap(map))
}

fn parse_u64_elem(raw: &str) -> Result<u64> {
    let s = raw.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::new(
            ErrorCode::CannotParseText,
            format!("Cannot parse Bitmap element '{s}' as UInt64"),
        ));
    }
    s.parse::<u64>().map_err(|_| {
        Error::new(
            ErrorCode::CannotParseText,
            format!("Bitmap element '{s}' is out of UInt64 range"),
        )
    })
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;

    use super::*;

    fn hash_of(bm: &BitmapValue) -> u64 {
        let mut h = DefaultHasher::new();
        bm.hash(&mut h);
        h.finish()
    }

    #[test]
    fn round_trip_bytes_and_text() {
        let empty = BitmapValue::empty();
        let mut bytes = Vec::new();
        empty.to_bytes(&mut bytes);
        assert!(bytes.is_empty());
        assert_eq!(BitmapValue::from_bytes(&bytes).unwrap(), empty);
        assert_eq!(BitmapValue::parse_text(b"").unwrap(), empty);
        assert_eq!(BitmapValue::parse_text(b"[]").unwrap(), empty);

        let bm = BitmapValue::from_iter([0, 1, 2, 10, 1_000_000, u64::MAX]);
        bm.to_bytes(&mut bytes);
        assert_eq!(BitmapValue::from_bytes(&bytes).unwrap(), bm);

        let mut b64 = Vec::new();
        bm.write_base64(&mut b64);
        assert_eq!(BitmapValue::parse_text(&b64).unwrap(), bm);

        let list = BitmapValue::parse_text(b"[1, 2, 5..8, 10..=12]").unwrap();
        assert_eq!(
            list.as_treemap().iter().collect::<Vec<_>>(),
            vec![1, 2, 5, 6, 7, 10, 11, 12]
        );
    }

    #[test]
    fn canonical_hash_matches_equal_bitmaps() {
        let a = BitmapValue::from_iter(0..10_000u64);
        let mut raw = Vec::new();
        a.to_bytes(&mut raw);
        let b = BitmapValue::from_bytes(&raw).unwrap();
        assert_eq!(a, b);
        assert_eq!(hash_of(&a), hash_of(&b));
    }

    #[test]
    fn malformed_bytes_fail_with_format_error() {
        let err = BitmapValue::from_bytes(&[1, 2, 3]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }
}
