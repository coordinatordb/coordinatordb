/*!
 * Physical partitioning for `ColumnStore`: canonical partition identifiers, human-readable
 * partition values, per-part partition metadata, lazy expression compilation, and
 * conservative partition-level pruning before opening part files.
 */

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use coordinator_catalog::TableDef;
use coordinator_files::FileStore;
use coordinator_storage::{PartitionCompilerSlot, PartitionPredicate, PartitionProgram};
use coordinator_types::{
    Collation, ComparisonOp, DataType, Error, NullOrder, Result, Value, compare_values,
};
use siphasher::sip128::{Hasher128, SipHasher13};

use crate::parts::PartEntry;

/** Canonical partition identifier for an unpartitioned table (or `PARTITION BY tuple()`). */
pub const ALL_PARTITION_ID: &str = "all";

/** Human-readable partition value for an unpartitioned table. */
pub const ALL_PARTITION_VALUE: &str = "tuple()";

/** Maximum length of a human-readable ASCII `partition_id` before falling back to a 128-bit hex hash. */
const MAX_READABLE_PARTITION_ID_LEN: usize = 64;

/**
 * Interned, filesystem-safe partition identifier embedded in every [`crate::PartName`].
 *
 * `PartitionId::ALL` (`0`) represents `"all"` with zero locking and zero allocation.
 * Any other canonical partition ID is interned once into a process-wide table so
 * `PartName`, `PartCache` keys, and MVCC overlays remain compact `Copy` values with
 * O(1) equality and hashing.
 *
 * # Invariants
 *
 * - Never empty.
 * - Never contains `_`, `/`, whitespace, or non-ASCII characters.
 * - Never starts with `tmp` (avoiding collisions with temporary staging directories).
 */
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct PartitionId(u32);

struct PartitionInterner {
    by_str: HashMap<&'static str, u32>,
    by_id: Vec<&'static str>,
}

fn interner() -> &'static RwLock<PartitionInterner> {
    static INTERNER: OnceLock<RwLock<PartitionInterner>> = OnceLock::new();
    INTERNER.get_or_init(|| {
        let mut by_str = HashMap::new();
        by_str.insert(ALL_PARTITION_ID, 0);
        RwLock::new(PartitionInterner {
            by_str,
            by_id: vec![ALL_PARTITION_ID],
        })
    })
}

impl PartitionId {
    /** Single partition of an unpartitioned table (`"all"`). */
    pub const ALL: PartitionId = PartitionId(0);

    /** View the canonical string representation of this partition identifier. */
    #[inline]
    pub fn as_str(self) -> &'static str {
        if self.0 == 0 {
            return ALL_PARTITION_ID;
        }
        let guard = interner().read().unwrap_or_else(PoisonError::into_inner);
        guard.by_id[self.0 as usize]
    }

    /** Construct from a validated canonical string (`"all"` normalizes to [`PartitionId::ALL`]). */
    pub fn from_canonical(s: &str) -> Self {
        if s == ALL_PARTITION_ID {
            return Self::ALL;
        }
        {
            let guard = interner().read().unwrap_or_else(PoisonError::into_inner);
            if let Some(&id) = guard.by_str.get(s) {
                return PartitionId(id);
            }
        }
        let mut guard = interner().write().unwrap_or_else(PoisonError::into_inner);
        if let Some(&id) = guard.by_str.get(s) {
            return PartitionId(id);
        }
        let leaked: &'static str = Box::leak(s.to_owned().into_boxed_str());
        let id = u32::try_from(guard.by_id.len()).expect("partition interner overflow");
        guard.by_id.push(leaked);
        guard.by_str.insert(leaked, id);
        PartitionId(id)
    }

    /**
     * Whether `s` is a valid canonical `partition_id` that can safely appear as the prefix of a
     * part directory name `<partition_id>_<min>_<max>_<level>[_<mutation>]`.
     */
    pub fn is_valid_canonical(s: &str) -> bool {
        !s.is_empty()
            && !s.starts_with("tmp")
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }
}

impl PartialOrd for PartitionId {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PartitionId {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            Ordering::Equal
        } else {
            self.as_str().cmp(other.as_str())
        }
    }
}

impl fmt::Display for PartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for PartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

/**
 * Persisted partition metadata carried inside [`crate::part::meta::PartMeta`] (version 17+)
 * and cached in RAM on every [`PartEntry`].
 */
#[derive(Debug, Clone, PartialEq)]
pub struct PartPartitionMeta {
    /** Canonical filesystem-safe partition ID (`"all"` for unpartitioned tables). */
    pub partition_id: PartitionId,
    /** Human-readable partition value shown in `system.data_parts.partition_value`. */
    pub partition_value: Arc<str>,
    /** Exact evaluated partition key tuple values (empty for unpartitioned tables). */
    pub partition_values: Arc<[Value]>,
    /** Declared types of [`Self::partition_values`], persisted for lossless `meta` decoding. */
    pub partition_value_types: Arc<[DataType]>,
    /**
     * Observed `(min, max)` bounds of each stored column referenced by `PARTITION BY`
     * (in `partition_key.columns` order). `None` means every value in the part was `NULL`.
     */
    pub col_minmax: Arc<[(Option<Value>, Option<Value>)]>,
    /** Declared types of [`Self::col_minmax`], persisted for lossless `meta` decoding. */
    pub col_minmax_types: Arc<[DataType]>,
}

impl Default for PartPartitionMeta {
    fn default() -> Self {
        Self {
            partition_id: PartitionId::ALL,
            partition_value: Arc::from(ALL_PARTITION_VALUE),
            partition_values: Arc::from([]),
            partition_value_types: Arc::from([]),
            col_minmax: Arc::from([]),
            col_minmax_types: Arc::from([]),
        }
    }
}

impl PartPartitionMeta {
    /** Build metadata for a partitioned part from its evaluated key values and observed column bounds. */
    pub fn new(
        values: Vec<Value>,
        value_types: Vec<DataType>,
        col_minmax: Vec<(Option<Value>, Option<Value>)>,
        col_minmax_types: Vec<DataType>,
    ) -> Self {
        if values.is_empty() {
            return Self::default();
        }
        let partition_id = format_partition_id(&values, &value_types);
        let partition_value = Arc::from(format_partition_value(&values, &value_types));
        Self {
            partition_id,
            partition_value,
            partition_values: values.into(),
            partition_value_types: value_types.into(),
            col_minmax: col_minmax.into(),
            col_minmax_types: col_minmax_types.into(),
        }
    }

    /** Merge partition metadata of several parts belonging to the same partition. */
    pub fn merge_inputs(inputs: &[Arc<PartEntry>]) -> Self {
        let Some((base_idx, first)) = inputs
            .iter()
            .enumerate()
            .find(|(_, p)| !p.partition.partition_values.is_empty())
        else {
            return Self::default();
        };
        let base = &first.partition;
        let mut merged_minmax: Vec<(Option<Value>, Option<Value>)> = base.col_minmax.to_vec();
        let types = &base.col_minmax_types;
        for (idx, part) in inputs.iter().enumerate() {
            if idx == base_idx || part.partition.col_minmax.len() != merged_minmax.len() {
                continue;
            }
            for ((dst, src), ty) in merged_minmax
                .iter_mut()
                .zip(part.partition.col_minmax.iter())
                .zip(types.iter())
            {
                if let Some(smin) = &src.0 {
                    dst.0 = Some(match &dst.0 {
                        Some(dmin)
                            if compare_values(
                                ty,
                                dmin,
                                smin,
                                NullOrder::Greatest,
                                Collation::Binary,
                            ) != Ordering::Greater =>
                        {
                            dmin.clone()
                        }
                        _ => smin.clone(),
                    });
                }
                if let Some(smax) = &src.1 {
                    dst.1 = Some(match &dst.1 {
                        Some(dmax)
                            if compare_values(
                                ty,
                                dmax,
                                smax,
                                NullOrder::Greatest,
                                Collation::Binary,
                            ) != Ordering::Less =>
                        {
                            dmax.clone()
                        }
                        _ => smax.clone(),
                    });
                }
            }
        }
        Self {
            partition_id: base.partition_id,
            partition_value: Arc::clone(&base.partition_value),
            partition_values: Arc::clone(&base.partition_values),
            partition_value_types: Arc::clone(&base.partition_value_types),
            col_minmax: merged_minmax.into(),
            col_minmax_types: Arc::clone(&base.col_minmax_types),
        }
    }
}

/** A table's lazily compiled `PARTITION BY` program. */
#[derive(Default)]
pub struct Partitions {
    compiled: OnceLock<std::result::Result<Option<Arc<PartitionProgram>>, Error>>,
}

impl Partitions {
    /** Compile the table's `PARTITION BY` expression once per [`crate::parts::TableShape`]. */
    pub fn get(
        &self,
        files: &dyn FileStore,
        def: &TableDef,
    ) -> Result<Option<Arc<PartitionProgram>>> {
        self.compiled
            .get_or_init(|| files.caches().get::<PartitionCompilerSlot>().compile(def))
            .clone()
    }
}

/**
 * Derive the deterministic, filesystem-safe canonical [`PartitionId`] for a partition key tuple.
 *
 * - Empty tuple → `PartitionId::All` (`"all"`).
 * - Short clean ASCII components (integers, `Date`/`Date32` as `YYYYMMDD`, safe strings without
 *   `_`, `/`, whitespace, or leading `tmp`) → joined with `-` when total length `<= 64`.
 * - Anything else (special characters, non-ASCII, empty string, floats, long tuples) →
 *   deterministic 128-bit lowercase hex hash (32 chars `[0-9a-f]`).
 */
pub fn format_partition_id(values: &[Value], types: &[DataType]) -> PartitionId {
    if values.is_empty() {
        return PartitionId::ALL;
    }
    if values.len() != types.len() {
        return PartitionId::from_canonical(&hash_partition_tuple(values, types));
    }
    let is_composite = values.len() > 1;
    let mut parts = Vec::with_capacity(values.len());
    let mut readable = true;
    for (val, ty) in values.iter().zip(types.iter()) {
        match format_id_component(val, ty, is_composite) {
            Some(token) => parts.push(token),
            None => {
                readable = false;
                break;
            }
        }
    }
    if readable {
        let joined = parts.join("-");
        let looks_like_hash = joined.len() == 32
            && joined
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'));
        if !looks_like_hash
            && joined.len() <= MAX_READABLE_PARTITION_ID_LEN
            && PartitionId::is_valid_canonical(&joined)
        {
            return PartitionId::from_canonical(&joined);
        }
    }
    PartitionId::from_canonical(&hash_partition_tuple(values, types))
}

fn format_id_component(val: &Value, ty: &DataType, is_composite: bool) -> Option<String> {
    let base = ty.base();
    match val {
        Value::Null => Some("null".to_string()),
        Value::Int64(n) => match base {
            DataType::Date | DataType::Date32 => {
                let s = format_date_compact(*n);
                if is_composite && s.contains('-') {
                    None
                } else {
                    Some(s)
                }
            }
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                if is_composite && *n < 0 {
                    None
                } else {
                    Some(n.to_string())
                }
            }
            _ => None,
        },
        Value::UInt64(n) => match base {
            DataType::Bool => Some(if *n != 0 { "1" } else { "0" }.to_string()),
            DataType::Date => Some(format_date_compact(*n as i64)),
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                Some(n.to_string())
            }
            _ => None,
        },
        Value::Int128(_) => match base {
            DataType::Int128 => val.as_i128().and_then(|n| {
                if is_composite && n < 0 {
                    None
                } else {
                    Some(n.to_string())
                }
            }),
            _ => None,
        },
        Value::UInt128(_) => match base {
            DataType::UInt128 => val.as_u128().map(|n| n.to_string()),
            _ => None,
        },
        Value::String(bytes) => {
            // Avoid colliding with `Value::Null` ("null"), `PartitionId::ALL` ("all"), or
            // the composite tuple delimiter ('-').
            if bytes.is_empty()
                || bytes.as_ref() == b"null"
                || bytes.as_ref() == b"all"
                || bytes.starts_with(b"tmp")
                || !bytes
                    .iter()
                    .all(|&b| b.is_ascii_alphanumeric() || (!is_composite && b == b'-'))
            {
                None
            } else {
                std::str::from_utf8(bytes).ok().map(str::to_owned)
            }
        }
        _ => None,
    }
}

fn format_date_compact(days: i64) -> String {
    let mut buf = Vec::with_capacity(12);
    coordinator_types::time::write_date(days, &mut buf);
    let iso = String::from_utf8_lossy(&buf);
    iso.replace('-', "")
}

fn hash_partition_tuple(values: &[Value], types: &[DataType]) -> String {
    use std::hash::Hasher;
    let mut hasher = SipHasher13::new_with_keys(0x5041_5254_4954_494f, 0x4e5f_4b45_595f_5631);
    hasher.write_u64(values.len() as u64);
    for (idx, val) in values.iter().enumerate() {
        let ty_str = types.get(idx).map(|ty| ty.to_string()).unwrap_or_default();
        hasher.write_u64(ty_str.len() as u64);
        hasher.write(ty_str.as_bytes());
        hash_canonical_value(val, &mut hasher);
    }
    let h = hasher.finish128();
    format!("{:016x}{:016x}", h.h1, h.h2)
}

fn hash_canonical_value(val: &Value, hasher: &mut SipHasher13) {
    use std::hash::Hasher;
    match val {
        Value::Null => hasher.write_u8(0),
        Value::Int64(n) => {
            hasher.write_u8(1);
            hasher.write(&n.to_le_bytes());
        }
        Value::UInt64(n) => {
            hasher.write_u8(2);
            hasher.write(&n.to_le_bytes());
        }
        Value::Int128(limbs) => {
            hasher.write_u8(3);
            hasher.write(&limbs[0].to_le_bytes());
            hasher.write(&limbs[1].to_le_bytes());
        }
        Value::UInt128(limbs) => {
            hasher.write_u8(4);
            hasher.write(&limbs[0].to_le_bytes());
            hasher.write(&limbs[1].to_le_bytes());
        }
        Value::Int256(v) => {
            hasher.write_u8(5);
            for limb in v.0 {
                hasher.write(&limb.to_le_bytes());
            }
        }
        Value::UInt256(v) => {
            hasher.write_u8(6);
            for limb in v.0 {
                hasher.write(&limb.to_le_bytes());
            }
        }
        Value::Float64(f) => {
            hasher.write_u8(7);
            let bits = if f.is_nan() {
                f64::NAN.to_bits()
            } else if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            };
            hasher.write(&bits.to_le_bytes());
        }
        Value::String(bytes) => {
            hasher.write_u8(8);
            hasher.write_u64(bytes.len() as u64);
            hasher.write(bytes);
        }
        Value::Array(items) => {
            hasher.write_u8(9);
            hasher.write_u64(items.len() as u64);
            for item in items.iter() {
                hash_canonical_value(item, hasher);
            }
        }
        Value::Tuple(items) => {
            hasher.write_u8(10);
            hasher.write_u64(items.len() as u64);
            for item in items.iter() {
                hash_canonical_value(item, hasher);
            }
        }
        Value::Map(entries) => {
            hasher.write_u8(11);
            hasher.write_u64(entries.len() as u64);
            for (k, v) in entries.iter() {
                hash_canonical_value(k, hasher);
                hash_canonical_value(v, hasher);
            }
        }
        Value::Variant(boxed) => {
            let (tag, inner) = boxed.as_ref();
            hasher.write_u8(12);
            hasher.write_u8(*tag);
            hash_canonical_value(inner, hasher);
        }
        Value::Dynamic(boxed) => {
            let (ty, inner) = boxed.as_ref();
            hasher.write_u8(13);
            let ty_str = ty.to_string();
            hasher.write_u64(ty_str.len() as u64);
            hasher.write(ty_str.as_bytes());
            hash_canonical_value(inner, hasher);
        }
        Value::AggState(bytes) => {
            hasher.write_u8(14);
            hasher.write_u64(bytes.len() as u64);
            hasher.write(bytes);
        }
        Value::Json(obj) => {
            hasher.write_u8(15);
            hasher.write_u64(obj.paths.len() as u64);
            for (path, inner) in obj.paths.iter() {
                hasher.write_u64(path.len() as u64);
                hasher.write(path.as_bytes());
                hash_canonical_value(inner, hasher);
            }
        }
        Value::Bitmap(bm) => {
            hasher.write_u8(16);
            bm.hash_canonical(hasher);
        }
    }
}

/** Format a human-readable partition value string for `system.data_parts.partition_value`. */
pub fn format_partition_value(values: &[Value], types: &[DataType]) -> String {
    match values {
        [] => ALL_PARTITION_VALUE.to_string(),
        [single] => types.first().map_or_else(
            || format!("{single:?}"),
            |ty| format_display_value(single, ty),
        ),
        many => {
            let items: Vec<String> = many
                .iter()
                .zip(types.iter())
                .map(|(v, t)| format_display_value(v, t))
                .collect();
            format!("({})", items.join(", "))
        }
    }
}

fn format_display_value(val: &Value, ty: &DataType) -> String {
    let base = ty.base();
    match val {
        Value::Null => "NULL".to_string(),
        Value::Int64(n) => match base {
            DataType::Date | DataType::Date32 => {
                let mut buf = Vec::with_capacity(12);
                coordinator_types::time::write_date(*n, &mut buf);
                format!("'{}'", String::from_utf8_lossy(&buf))
            }
            _ => n.to_string(),
        },
        Value::UInt64(n) => match base {
            DataType::Bool => if *n != 0 { "true" } else { "false" }.to_string(),
            DataType::Date => {
                let mut buf = Vec::with_capacity(12);
                coordinator_types::time::write_date(*n as i64, &mut buf);
                format!("'{}'", String::from_utf8_lossy(&buf))
            }
            _ => n.to_string(),
        },
        Value::Int128(_) => val
            .as_i128()
            .map_or_else(|| format!("{val:?}"), |n| n.to_string()),
        Value::UInt128(_) => val
            .as_u128()
            .map_or_else(|| format!("{val:?}"), |n| n.to_string()),
        Value::Float64(f) => f.to_string(),
        Value::String(bytes) => {
            let s = String::from_utf8_lossy(bytes);
            format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
        }
        other => format!("{other:?}"),
    }
}

/** Update an observed `(min, max)` bound with one non-NULL column value. */
pub fn observe_minmax(slot: &mut (Option<Value>, Option<Value>), ty: &DataType, val: &Value) {
    if matches!(val, Value::Null) {
        return;
    }
    match &slot.0 {
        None => slot.0 = Some(val.clone()),
        Some(min)
            if compare_values(ty, val, min, NullOrder::Greatest, Collation::Binary)
                == Ordering::Less =>
        {
            slot.0 = Some(val.clone());
        }
        _ => {}
    }
    match &slot.1 {
        None => slot.1 = Some(val.clone()),
        Some(max)
            if compare_values(ty, val, max, NullOrder::Greatest, Collation::Binary)
                == Ordering::Greater =>
        {
            slot.1 = Some(val.clone());
        }
        _ => {}
    }
}

/**
 * Conservatively test whether `part` may contain rows matching every predicate in `predicates`.
 *
 * Returns `false` ONLY when it is mathematically certain that no row in `part` can satisfy
 * the predicates (zero false negatives).
 */
pub fn part_matches_partition_filter(part: &PartEntry, predicates: &[PartitionPredicate]) -> bool {
    predicates
        .iter()
        .all(|pred| eval_predicate(&part.partition, pred))
}

fn is_nan_value(v: &Value) -> bool {
    match v {
        Value::Float64(f) => f.is_nan(),
        Value::Tuple(items) | Value::Array(items) => items.iter().any(is_nan_value),
        Value::Map(entries) => entries
            .iter()
            .any(|(k, val)| is_nan_value(k) || is_nan_value(val)),
        Value::Variant(boxed) => is_nan_value(&boxed.1),
        Value::Dynamic(boxed) => is_nan_value(&boxed.1),
        Value::Json(obj) => obj.paths.iter().any(|(_, val)| is_nan_value(val)),
        _ => false,
    }
}

fn eval_predicate(meta: &PartPartitionMeta, pred: &PartitionPredicate) -> bool {
    match pred {
        PartitionPredicate::KeyItem { item, op, value } => {
            let (Some(actual), Some(ty)) = (
                meta.partition_values.get(*item),
                meta.partition_value_types.get(*item),
            ) else {
                return true;
            };
            if matches!(actual, Value::Null) || matches!(value, Value::Null) {
                return false;
            }
            if is_nan_value(actual) || is_nan_value(value) {
                return true;
            }
            let ord = compare_values(ty, actual, value, NullOrder::Greatest, Collation::Binary);
            eval_comparison(*op, ord)
        }
        PartitionPredicate::KeyItemIn { item, values } => {
            let (Some(actual), Some(ty)) = (
                meta.partition_values.get(*item),
                meta.partition_value_types.get(*item),
            ) else {
                return true;
            };
            if matches!(actual, Value::Null) {
                return false;
            }
            if is_nan_value(actual) || values.iter().any(is_nan_value) {
                return true;
            }
            values.iter().any(|candidate| {
                !matches!(candidate, Value::Null)
                    && compare_values(
                        ty,
                        actual,
                        candidate,
                        NullOrder::Greatest,
                        Collation::Binary,
                    ) == Ordering::Equal
            })
        }
        PartitionPredicate::KeyItemNull { item, is_null } => {
            let Some(actual) = meta.partition_values.get(*item) else {
                return true;
            };
            matches!(actual, Value::Null) == *is_null
        }
        PartitionPredicate::ColumnMinMax {
            col_slot,
            op,
            value,
        } => {
            let (Some((min, max)), Some(ty)) = (
                meta.col_minmax.get(*col_slot),
                meta.col_minmax_types.get(*col_slot),
            ) else {
                return true;
            };
            if matches!(value, Value::Null) {
                return false;
            }
            let (Some(min), Some(max)) = (min.as_ref(), max.as_ref()) else {
                // Every value of this column in the part is NULL; no SQL comparison can be TRUE.
                return false;
            };
            if is_nan_value(min) || is_nan_value(max) || is_nan_value(value) {
                return true;
            }
            range_may_match(ty, min, max, *op, value)
        }
        PartitionPredicate::ColumnIn { col_slot, values } => {
            let (Some((min, max)), Some(ty)) = (
                meta.col_minmax.get(*col_slot),
                meta.col_minmax_types.get(*col_slot),
            ) else {
                return true;
            };
            let (Some(min), Some(max)) = (min.as_ref(), max.as_ref()) else {
                return false;
            };
            if is_nan_value(min) || is_nan_value(max) || values.iter().any(is_nan_value) {
                return true;
            }
            values.iter().any(|candidate| {
                !matches!(candidate, Value::Null)
                    && range_may_match(ty, min, max, ComparisonOp::Equals, candidate)
            })
        }
        PartitionPredicate::Or(branches) => {
            if branches.is_empty() {
                return true;
            }
            branches
                .iter()
                .any(|branch| branch.iter().all(|p| eval_predicate(meta, p)))
        }
    }
}

fn eval_comparison(op: ComparisonOp, ord: Ordering) -> bool {
    match op {
        ComparisonOp::Equals => ord == Ordering::Equal,
        ComparisonOp::NotEquals => ord != Ordering::Equal,
        ComparisonOp::Less => ord == Ordering::Less,
        ComparisonOp::LessOrEquals => ord != Ordering::Greater,
        ComparisonOp::Greater => ord == Ordering::Greater,
        ComparisonOp::GreaterOrEquals => ord != Ordering::Less,
    }
}

fn range_may_match(
    ty: &DataType,
    min: &Value,
    max: &Value,
    op: ComparisonOp,
    target: &Value,
) -> bool {
    let min_cmp = compare_values(ty, min, target, NullOrder::Greatest, Collation::Binary);
    let max_cmp = compare_values(ty, max, target, NullOrder::Greatest, Collation::Binary);
    match op {
        ComparisonOp::Equals => min_cmp != Ordering::Greater && max_cmp != Ordering::Less,
        ComparisonOp::NotEquals => !(min_cmp == Ordering::Equal && max_cmp == Ordering::Equal),
        ComparisonOp::Less => min_cmp == Ordering::Less,
        ComparisonOp::LessOrEquals => min_cmp != Ordering::Greater,
        ComparisonOp::Greater => max_cmp == Ordering::Greater,
        ComparisonOp::GreaterOrEquals => max_cmp != Ordering::Less,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_cardinality_nullable_partition_keys_use_base_type_formatting() {
        let lc_nullable_date =
            DataType::LowCardinality(Arc::new(DataType::Nullable(Arc::new(DataType::Date))));
        let lc_nullable_bool =
            DataType::LowCardinality(Arc::new(DataType::Nullable(Arc::new(DataType::Bool))));
        let lc_nullable_int =
            DataType::LowCardinality(Arc::new(DataType::Nullable(Arc::new(DataType::Int64))));

        // Day 20089 is 2025-01-01.
        let date_val = Value::UInt64(20_089);
        assert_eq!(
            format_partition_id(
                std::slice::from_ref(&date_val),
                std::slice::from_ref(&lc_nullable_date)
            )
            .as_str(),
            "20250101"
        );
        assert_eq!(
            format_partition_value(&[date_val], &[lc_nullable_date]),
            "'2025-01-01'"
        );

        let bool_val = Value::UInt64(1);
        assert_eq!(
            format_partition_id(
                std::slice::from_ref(&bool_val),
                std::slice::from_ref(&lc_nullable_bool)
            )
            .as_str(),
            "1"
        );
        assert_eq!(
            format_partition_value(&[bool_val], &[lc_nullable_bool]),
            "true"
        );

        let int_val = Value::Int64(42);
        assert_eq!(
            format_partition_id(
                std::slice::from_ref(&int_val),
                std::slice::from_ref(&lc_nullable_int)
            )
            .as_str(),
            "42"
        );
        assert_eq!(format_partition_value(&[int_val], &[lc_nullable_int]), "42");
    }
}
