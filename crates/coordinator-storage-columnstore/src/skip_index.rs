/*! Summaries of one index block. A negative lookup certifies that every row in
 * the block fails the predicate. Unknown operations and saturated sets keep the block.
 * The surrounding part owns the definition, block boundaries and checksums.
 */

use std::cmp::Ordering;
use std::collections::HashSet;

use coordinator_catalog::SkippingIndexKind;
use coordinator_fileformat::{
    leb128::{read_var_uint, write_var_uint},
    value_codec::{read_value, write_value},
};
use coordinator_storage::SkipPredicate;
use coordinator_types::{ComparisonOp, DataType, Error, ErrorCode, Result, Value};
use fastbloom::BloomFilter;
use siphasher::sip::SipHasher13;

use crate::key::compare_key_values;

enum Summary {
    MinMax(Vec<Option<(Value, Value)>>),
    Set {
        limit: usize,
        keys: Option<HashSet<Vec<u8>>>,
    },
    Bloom {
        probability: f64,
        hashes: HashSet<u64>,
    },
}

/** Incremental summary for a single group of granules. */
pub(crate) struct BlockBuilder {
    ty: DataType,
    summary: Summary,
    scratch: Vec<u8>,
}

fn fields(ty: &DataType) -> &[DataType] {
    match ty.base() {
        DataType::Tuple(tuple) => &tuple.elements,
        _ => std::slice::from_ref(ty),
    }
}

fn array_element(ty: &DataType) -> Option<&DataType> {
    match ty.base() {
        DataType::Array(element) => Some(element),
        _ => None,
    }
}

/** SQL equality admits both signs of zero. Nested values can contain the same
 * exception, and array comparisons can also equate NaNs with different payloads. */
fn contains_nan(value: &Value) -> bool {
    match value {
        Value::Float64(x) => x.is_nan(),
        Value::Tuple(items) | Value::Array(items) => items.iter().any(contains_nan),
        Value::Map(items) => items
            .iter()
            .any(|(k, v)| contains_nan(k) || contains_nan(v)),
        Value::Variant(item) => contains_nan(&item.1),
        Value::Dynamic(item) => contains_nan(&item.1),
        Value::Json(object) => object.paths.iter().any(|(_, v)| contains_nan(v)),
        _ => false,
    }
}

fn normalized_float(x: f64) -> f64 {
    if x == 0.0 {
        0.0
    } else if x.is_nan() {
        f64::NAN
    } else {
        x
    }
}

fn needs_normalizing(value: &Value) -> bool {
    match value {
        Value::Float64(x) => x.to_bits() != normalized_float(*x).to_bits(),
        Value::Tuple(items) | Value::Array(items) => items.iter().any(needs_normalizing),
        Value::Map(items) => items
            .iter()
            .any(|(k, v)| needs_normalizing(k) || needs_normalizing(v)),
        Value::Variant(item) => needs_normalizing(&item.1),
        Value::Dynamic(item) => needs_normalizing(&item.1),
        Value::Json(object) => object.paths.iter().any(|(_, v)| needs_normalizing(v)),
        _ => false,
    }
}

fn normalize(value: &mut Value) {
    match value {
        Value::Float64(x) => *x = normalized_float(*x),
        Value::Tuple(items) | Value::Array(items) => items.iter_mut().for_each(normalize),
        Value::Map(items) => {
            for (key, value) in items.iter_mut() {
                normalize(key);
                normalize(value);
            }
        }
        Value::Variant(item) => normalize(&mut item.1),
        Value::Dynamic(item) => normalize(&mut item.1),
        Value::Json(object) => object
            .paths
            .iter_mut()
            .for_each(|(_, value)| normalize(value)),
        _ => {}
    }
}

fn encode_key(ty: &DataType, value: &Value, buffer: &mut Vec<u8>) -> Result<()> {
    buffer.clear();
    if needs_normalizing(value) {
        let mut key = value.clone();
        normalize(&mut key);
        write_value(ty, &key, buffer)
    } else {
        write_value(ty, value, buffer)
    }
}

fn hash_key(ty: &DataType, value: &Value, buffer: &mut Vec<u8>) -> Result<u64> {
    encode_key(ty, value, buffer)?;
    Ok(SipHasher13::new_with_keys(0, 0).hash(buffer))
}

impl BlockBuilder {
    /** Start an empty block with the expression's declared result type. */
    pub(crate) fn new(kind: &SkippingIndexKind, ty: &DataType) -> Result<Self> {
        let summary = match kind {
            SkippingIndexKind::MinMax => Summary::MinMax(vec![None; fields(ty).len()]),
            SkippingIndexKind::Set(limit) => Summary::Set {
                limit: *limit,
                keys: Some(HashSet::new()),
            },
            SkippingIndexKind::BloomFilter(p) if *p > 0.0 && *p < 1.0 => Summary::Bloom {
                probability: *p,
                hashes: HashSet::new(),
            },
            SkippingIndexKind::BloomFilter(_) => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Invalid Bloom filter probability",
                ));
            }
            SkippingIndexKind::FullText(_) => {
                return Err(Error::internal(
                    "full text uses its specialized block builder",
                ));
            }
            SkippingIndexKind::VectorSimilarity(_) => {
                return Err(Error::internal(
                    "vector similarity uses its specialized block builder",
                ));
            }
        };
        Ok(Self {
            ty: ty.clone(),
            summary,
            scratch: Vec::new(),
        })
    }

    /** Add the expression's value for one row, after applying merges and updates. */
    pub(crate) fn push(&mut self, value: &Value) -> Result<()> {
        match &mut self.summary {
            Summary::MinMax(bounds) => {
                if value.is_null() {
                    return Ok(());
                }
                let values: &[Value] = match (self.ty.base(), value) {
                    (DataType::Tuple(_), Value::Tuple(items)) => items,
                    _ => std::slice::from_ref(value),
                };
                for ((range, ty), value) in bounds.iter_mut().zip(fields(&self.ty)).zip(values) {
                    if value.is_null() {
                        continue;
                    }
                    match range {
                        None => *range = Some((value.clone(), value.clone())),
                        Some((low, high)) => {
                            if compare_key_values(ty, value, low).is_lt() {
                                low.clone_from(value);
                            }
                            if compare_key_values(ty, value, high).is_gt() {
                                high.clone_from(value);
                            }
                        }
                    }
                }
            }
            Summary::Set { limit, keys } => {
                let Some(set) = keys else { return Ok(()) };
                encode_key(&self.ty, value, &mut self.scratch)?;
                if !set.contains(self.scratch.as_slice()) {
                    if *limit != 0 && set.len() >= *limit {
                        *keys = None;
                    } else {
                        set.insert(self.scratch.clone());
                    }
                }
            }
            Summary::Bloom { hashes, .. } => {
                if let (Some(element), Value::Array(items)) = (array_element(&self.ty), value) {
                    for item in items {
                        hashes.insert(hash_key(element, item, &mut self.scratch)?);
                    }
                } else if !value.is_null() || array_element(&self.ty).is_none() {
                    hashes.insert(hash_key(&self.ty, value, &mut self.scratch)?);
                }
            }
        }
        Ok(())
    }

    /** Encode the completed block. Types and index parameters live in the catalog. */
    pub(crate) fn finish(self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        match self.summary {
            Summary::MinMax(bounds) => {
                for (range, ty) in bounds.into_iter().zip(fields(&self.ty)) {
                    bytes.push(u8::from(range.is_some()));
                    if let Some((low, high)) = range {
                        write_value(ty, &low, &mut bytes)?;
                        write_value(ty, &high, &mut bytes)?;
                    }
                }
            }
            Summary::Set { keys, .. } => {
                bytes.push(u8::from(keys.is_some()));
                if let Some(keys) = keys {
                    let mut keys: Vec<_> = keys.into_iter().collect();
                    keys.sort_unstable();
                    write_var_uint(keys.len() as u64, &mut bytes);
                    let mut end = 0u32;
                    for key in &keys {
                        end = u32::try_from(key.len())
                            .ok()
                            .and_then(|len| end.checked_add(len))
                            .ok_or_else(|| Error::internal("Set index block exceeds 4 GiB"))?;
                        bytes.extend_from_slice(&end.to_le_bytes());
                    }
                    for key in keys {
                        bytes.extend_from_slice(&key);
                    }
                }
            }
            Summary::Bloom {
                probability,
                hashes,
            } => {
                let mut filter =
                    BloomFilter::with_false_pos(probability).expected_items(hashes.len().max(1));
                for hash in hashes {
                    filter.insert_hash(hash);
                }
                write_var_uint(filter.num_hashes().into(), &mut bytes);
                for word in filter.as_slice() {
                    bytes.extend_from_slice(&word.to_le_bytes());
                }
            }
        }
        Ok(bytes)
    }
}

enum Block<'a> {
    MinMax(Vec<Option<(Value, Value)>>),
    Set(Option<SetKeys<'a>>),
    Bloom(BloomFilter),
}

/** Binary search the ordered keys directly in a decoded part block. Querying
 * an unlimited set does not allocate another hash table for its values. */
struct SetKeys<'a> {
    ends: &'a [[u8; 4]],
    data: &'a [u8],
}

impl SetKeys<'_> {
    fn contains(&self, key: &[u8]) -> Result<bool> {
        let (mut low, mut high) = (0, self.ends.len());
        while low < high {
            let mid = low + (high - low) / 2;
            let start = if mid == 0 {
                0
            } else {
                u32::from_le_bytes(self.ends[mid - 1]) as usize
            };
            let end = u32::from_le_bytes(self.ends[mid]) as usize;
            match self.data.get(start..end).ok_or_else(malformed)?.cmp(key) {
                Ordering::Less => low = mid + 1,
                Ordering::Equal => return Ok(true),
                Ordering::Greater => high = mid,
            }
        }
        Ok(false)
    }
}

fn malformed() -> Error {
    Error::new(ErrorCode::FormatError, "Invalid data skipping index block")
}

fn range_matches(op: ComparisonOp, low: Ordering, high: Ordering) -> bool {
    match op {
        ComparisonOp::Equals => !low.is_gt() && !high.is_lt(),
        ComparisonOp::Less => low.is_lt(),
        ComparisonOp::LessOrEquals => !low.is_gt(),
        ComparisonOp::Greater => high.is_gt(),
        ComparisonOp::GreaterOrEquals => !high.is_lt(),
        ComparisonOp::NotEquals => !(low.is_eq() && high.is_eq()),
    }
}

/** Independent component intervals form a box. Its lower and upper corners
 * also bound every complete tuple in lexicographic order. */
fn tuple_matches(
    types: &[DataType],
    bounds: &[Option<(Value, Value)>],
    op: ComparisonOp,
    value: &Value,
) -> bool {
    let Value::Tuple(items) = value else {
        return true;
    };
    if items.len() != types.len() {
        return true;
    }
    let mut low = Ordering::Equal;
    let mut high = Ordering::Equal;
    for ((ty, range), item) in types.iter().zip(bounds).zip(items) {
        let Some((min, max)) = range else { return true };
        if item.is_null() {
            return true;
        }
        let lo = compare_key_values(ty, min, item);
        let hi = compare_key_values(ty, max, item);
        if op == ComparisonOp::Equals && !range_matches(op, lo, hi) {
            return false;
        }
        if op != ComparisonOp::Equals && ty.holds_null() {
            return true;
        }
        low = low.then(lo);
        high = high.then(hi);
    }
    range_matches(op, low, high)
}

fn read_flag(bytes: &mut &[u8]) -> Result<bool> {
    let (&flag, rest) = bytes.split_first().ok_or_else(malformed)?;
    *bytes = rest;
    match flag {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(malformed()),
    }
}

impl<'a> Block<'a> {
    fn decode(kind: &SkippingIndexKind, ty: &DataType, mut bytes: &'a [u8]) -> Result<Self> {
        match kind {
            SkippingIndexKind::MinMax => {
                let mut bounds = Vec::with_capacity(fields(ty).len());
                for field in fields(ty) {
                    bounds.push(if read_flag(&mut bytes)? {
                        Some((
                            read_value(field, &mut bytes)?,
                            read_value(field, &mut bytes)?,
                        ))
                    } else {
                        None
                    });
                }
                if !bytes.is_empty() {
                    return Err(malformed());
                }
                Ok(Self::MinMax(bounds))
            }
            SkippingIndexKind::Set(_) => {
                if !read_flag(&mut bytes)? {
                    return if bytes.is_empty() {
                        Ok(Self::Set(None))
                    } else {
                        Err(malformed())
                    };
                }
                let count = usize::try_from(read_var_uint(&mut bytes)?).map_err(|_| malformed())?;
                let size = count.checked_mul(4).ok_or_else(malformed)?;
                let (offsets, data) = bytes.split_at_checked(size).ok_or_else(malformed)?;
                let (ends, _) = offsets.as_chunks::<4>();
                if ends
                    .last()
                    .map_or(0, |end| u32::from_le_bytes(*end) as usize)
                    != data.len()
                {
                    return Err(malformed());
                }
                Ok(Self::Set(Some(SetKeys { ends, data })))
            }
            SkippingIndexKind::BloomFilter(_) => {
                let count = read_var_uint(&mut bytes)?;
                if !(1..=2048).contains(&count)
                    || bytes.is_empty()
                    || !bytes.len().is_multiple_of(8)
                {
                    return Err(malformed());
                }
                let words = bytes
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .copied()
                    .map(u64::from_le_bytes)
                    .collect();
                Ok(Self::Bloom(
                    BloomFilter::from_vec(words).hashes(count as u32),
                ))
            }
            SkippingIndexKind::FullText(_) => {
                Err(Error::internal("full text is not a predicate index"))
            }
            SkippingIndexKind::VectorSimilarity(_) => Err(Error::internal(
                "vector similarity is not a predicate index",
            )),
        }
    }

    fn compare(
        &self,
        ty: &DataType,
        component: Option<usize>,
        op: ComparisonOp,
        value: &Value,
        scratch: &mut Vec<u8>,
    ) -> Result<bool> {
        if value.is_null() || (op == ComparisonOp::NotEquals && contains_nan(value)) {
            return Ok(true);
        }
        Ok(match self {
            Self::MinMax(bounds) => {
                let position = match (ty.base(), component) {
                    (DataType::Tuple(_), Some(i)) => i,
                    (DataType::Tuple(tuple), None) => {
                        return Ok(tuple_matches(&tuple.elements, bounds, op, value));
                    }
                    (_, Some(_)) => return Ok(true),
                    (_, None) => 0,
                };
                let Some(range) = bounds.get(position) else {
                    return Ok(true);
                };
                let Some((low, high)) = range else {
                    return Ok(false);
                };
                let field = &fields(ty)[position];
                let lo = compare_key_values(field, low, value);
                let hi = compare_key_values(field, high, value);
                range_matches(op, lo, hi)
            }
            Self::Set(Some(keys)) if component.is_none() && op == ComparisonOp::Equals => {
                encode_key(ty, value, scratch)?;
                keys.contains(scratch.as_slice())?
            }
            Self::Bloom(filter)
                if component.is_none()
                    && op == ComparisonOp::Equals
                    && array_element(ty).is_none() =>
            {
                filter.contains_hash(hash_key(ty, value, scratch)?)
            }
            _ => true,
        })
    }

    fn matches(
        &self,
        ty: &DataType,
        predicate: &SkipPredicate,
        scratch: &mut Vec<u8>,
    ) -> Result<bool> {
        match predicate {
            SkipPredicate::And(a, b) => {
                Ok(self.matches(ty, a, scratch)? && self.matches(ty, b, scratch)?)
            }
            SkipPredicate::Or(a, b) => {
                Ok(self.matches(ty, a, scratch)? || self.matches(ty, b, scratch)?)
            }
            SkipPredicate::Compare {
                component,
                op,
                value,
            } => self.compare(ty, *component, *op, value, scratch),
            SkipPredicate::In { component, values } => {
                for value in values {
                    if self.compare(ty, *component, ComparisonOp::Equals, value, scratch)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            SkipPredicate::HasAny(items) | SkipPredicate::HasAll(items) => {
                let (Self::Bloom(filter), Some(element)) = (self, array_element(ty)) else {
                    return Ok(true);
                };
                let all = matches!(predicate, SkipPredicate::HasAll(_));
                for item in items {
                    if item.is_null() && !element.is_nullable() {
                        return Ok(true);
                    }
                    let possible = filter.contains_hash(hash_key(element, item, scratch)?);
                    if possible != all {
                        return Ok(possible);
                    }
                }
                Ok(all)
            }
        }
    }
}

/** Decode one checksummed summary and decide whether any row could match.
 * A malformed payload returns FORMAT_ERROR. The caller applies the full SQL
 * filter to every row that survives index selection.
 */
pub(crate) fn may_match(
    kind: &SkippingIndexKind,
    ty: &DataType,
    bytes: &[u8],
    predicate: &SkipPredicate,
) -> Result<bool> {
    Block::decode(kind, ty, bytes)?.matches(ty, predicate, &mut Vec::new())
}

/** Decode a single-column `MinMax` index block into its `(min, max)` values, or `None` if all-NULL. */
pub(crate) fn decode_minmax_bounds(
    ty: &DataType,
    mut bytes: &[u8],
) -> Result<Option<(Value, Value)>> {
    let bounds = if read_flag(&mut bytes)? {
        let low = read_value(ty, &mut bytes)?;
        let high = read_value(ty, &mut bytes)?;
        Some((low, high))
    } else {
        None
    };
    if !bytes.is_empty() {
        return Err(malformed());
    }
    Ok(bounds)
}

/** Decode the optimistic scalar bound for ordered traversal. */
pub(crate) fn rank_bound(ty: &DataType, mut bytes: &[u8], desc: bool) -> Result<Option<Value>> {
    let bound = if read_flag(&mut bytes)? {
        Some(if *ty == DataType::String {
            use coordinator_fileformat::value_codec::read_bytes;
            use coordinator_types::ErrorCode;
            let low = read_bytes(&mut bytes, ErrorCode::FormatError)?;
            let high = read_bytes(&mut bytes, ErrorCode::FormatError)?;
            Value::string(if desc { high } else { low })
        } else {
            let low = read_value(ty, &mut bytes)?;
            let high = read_value(ty, &mut bytes)?;
            if desc { high } else { low }
        })
    } else {
        None
    };
    if !bytes.is_empty() {
        return Err(malformed());
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn equality(value: Value) -> SkipPredicate {
        SkipPredicate::Compare {
            component: None,
            op: ComparisonOp::Equals,
            value,
        }
    }

    #[test]
    fn minmax_does_not_prune_nan_not_equals_nan() {
        let kind = SkippingIndexKind::MinMax;
        let ty = DataType::Float64;
        let mut builder = BlockBuilder::new(&kind, &ty).unwrap();
        builder.push(&Value::Float64(f64::NAN)).unwrap();
        let encoded = builder.finish().unwrap();

        let predicate = SkipPredicate::Compare {
            component: None,
            op: ComparisonOp::NotEquals,
            value: Value::Float64(f64::NAN),
        };
        assert!(
            may_match(&kind, &ty, &encoded, &predicate).unwrap(),
            "NaN != NaN is true in SQL, so MinMax must not prune a NaN block"
        );
    }

    #[test]
    fn overflow_disables_only_the_saturated_set() {
        let kind = SkippingIndexKind::Set(1);
        let ty = DataType::UInt64;
        let probe = equality(Value::UInt64(3));
        let mut first = BlockBuilder::new(&kind, &ty).unwrap();
        first.push(&Value::UInt64(1)).unwrap();
        first.push(&Value::UInt64(2)).unwrap();
        assert!(may_match(&kind, &ty, &first.finish().unwrap(), &probe).unwrap());
        let mut second = BlockBuilder::new(&kind, &ty).unwrap();
        second.push(&Value::UInt64(1)).unwrap();
        assert!(!may_match(&kind, &ty, &second.finish().unwrap(), &probe).unwrap());
    }

    #[test]
    fn bloom_roundtrip_preserves_array_membership_and_signed_zero() {
        let kind = SkippingIndexKind::BloomFilter(0.025);
        let ty = DataType::array(DataType::Float64);
        let mut builder = BlockBuilder::new(&kind, &ty).unwrap();
        builder
            .push(&Value::Array(
                vec![Value::Float64(-0.0), Value::Float64(23.5)].into(),
            ))
            .unwrap();
        let block = builder.finish().unwrap();
        for query in [
            SkipPredicate::HasAny(vec![Value::Float64(0.0)]),
            SkipPredicate::HasAll(vec![Value::Float64(23.5), Value::Float64(0.0)]),
            SkipPredicate::HasAll(Vec::new()),
        ] {
            assert!(may_match(&kind, &ty, &block, &query).unwrap());
        }
        assert!(!may_match(&kind, &ty, &block, &SkipPredicate::HasAny(Vec::new())).unwrap());
    }

    #[test]
    fn tuple_minmax_tracks_independent_extremes() {
        let kind = SkippingIndexKind::MinMax;
        let ty = DataType::from_name("Tuple(UInt64, UInt64)").unwrap();
        let mut builder = BlockBuilder::new(&kind, &ty).unwrap();
        for (a, b) in [(2, 8), (7, 4)] {
            builder
                .push(&Value::Tuple(
                    vec![Value::UInt64(a), Value::UInt64(b)].into(),
                ))
                .unwrap();
        }
        let block = builder.finish().unwrap();
        let probe = |value| SkipPredicate::Compare {
            component: Some(1),
            op: ComparisonOp::Less,
            value: Value::UInt64(value),
        };
        assert!(may_match(&kind, &ty, &block, &probe(5)).unwrap());
        assert!(!may_match(&kind, &ty, &block, &probe(4)).unwrap());
    }
}
