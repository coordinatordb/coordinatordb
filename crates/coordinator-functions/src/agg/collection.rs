/*! Collection and exact-cardinality aggregate kernels with native mergeable states. */

mod float_distinct;
mod numeric_pair;
mod tuple_extremum;

use hashbrown::HashSet;
use std::borrow::Cow;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{
    AggregateParam, Collation, DataType, NullOrder, Result, Value, compare_values, value_bytes,
};

use super::state::{in_state, read_flag, read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate(
        "groupArray",
        Arity::Exact(1),
        Arc::new(CollectionAgg::GroupArray),
    );
    reg.add_aggregate(
        "groupUniqArray",
        Arity::Exact(1),
        Arc::new(CollectionAgg::GroupUniqArray),
    );
    reg.add_aggregate(
        "argMin",
        Arity::Exact(2),
        Arc::new(ArgExtremum { max: false }),
    );
    reg.add_aggregate(
        "argMax",
        Arity::Exact(2),
        Arc::new(ArgExtremum { max: true }),
    );
    reg.add_aggregate(
        "uniqExact",
        Arity::AtLeast(1),
        Arc::new(CollectionAgg::UniqExact),
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectionAgg {
    GroupArray,
    GroupUniqArray,
    UniqExact,
}

fn optional_max(name: &str, params: &[AggregateParam]) -> Result<Option<u64>> {
    match params {
        [] => Ok(None),
        [AggregateParam::UInt(n)] if *n > 0 => Ok(Some(*n)),
        [AggregateParam::Int(n)] if *n > 0 => Ok(Some(*n as u64)),
        [_] => Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::InvalidArgument,
            format!("parameter for aggregate function {name} should be a positive integer"),
        )),
        _ => Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::WrongArgumentCount,
            format!("aggregate function {name} takes zero or one parameter"),
        )),
    }
}

impl AggregateFunction for CollectionAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _: Collation,
    ) -> Result<BoundAggregate> {
        let max = match self {
            CollectionAgg::UniqExact if params.is_empty() => None,
            CollectionAgg::UniqExact => {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::InvalidArgument,
                    "uniqExact does not take parameters",
                ));
            }
            _ => optional_max(name, params)?,
        };
        let types: Vec<DataType> = args
            .iter()
            .map(|ty| {
                ty.storage_type()
                    .remove_low_cardinality_recursive()
                    .remove_nullable()
                    .clone()
            })
            .collect();
        let return_type = match self {
            CollectionAgg::UniqExact => DataType::UInt64,
            _ => DataType::Array(Box::new(types[0].clone()).into()),
        };
        Ok(BoundAggregate {
            return_type,
            kernel: Arc::new(CollectionKernel {
                kind: *self,
                max,
                types,
            }),
        })
    }

    fn is_duplicate_insensitive(&self) -> bool {
        matches!(self, CollectionAgg::UniqExact)
    }

    fn merges_in_any_order_with_params(
        &self,
        params: &[AggregateParam],
        _: &[DataType],
        _: Collation,
    ) -> bool {
        match self {
            CollectionAgg::GroupArray => false,
            CollectionAgg::GroupUniqArray => params.is_empty(),
            CollectionAgg::UniqExact => true,
        }
    }
}

#[derive(Debug)]
struct CollectionKernel {
    kind: CollectionAgg,
    max: Option<u64>,
    types: Vec<DataType>,
}

impl AggregateKernel for CollectionKernel {
    fn can_skip_group(&self) -> bool {
        self.kind == CollectionAgg::GroupUniqArray && self.types == [DataType::UInt8]
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if self.kind == CollectionAgg::UniqExact {
            if self.types == [DataType::Uuid] {
                return Some(float_distinct::uuid_groups());
            }
            if matches!(
                self.types.as_slice(),
                [DataType::String | DataType::FixedString(_)]
            ) {
                return Some(Box::new(BinaryDistinctGroups::default()));
            }
            unsigned_distinct_groups(&self.types).or_else(|| {
                float_distinct::Width::from_types(&self.types).map(|width| width.grouped(false))
            })
        } else if self.kind == CollectionAgg::GroupUniqArray && self.types == [DataType::UInt8] {
            Some(Box::new(ByteArrays {
                groups: Vec::new(),
                bytes: 0,
                limit: self.max.unwrap_or(256).min(256) as usize,
            }))
        } else {
            None
        }
    }

    fn dense_state_groups(&self) -> Option<Box<dyn GroupAggregate>> {
        if self.kind != CollectionAgg::UniqExact {
            return None;
        }
        unsigned_distinct_state_groups(&self.types).or_else(|| {
            float_distinct::Width::from_types(&self.types).map(|width| width.grouped(true))
        })
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        if self.kind == CollectionAgg::UniqExact && self.types == [DataType::Uuid] {
            return float_distinct::uuid_scalar();
        }
        if self.kind == CollectionAgg::UniqExact
            && let [ty @ (DataType::String | DataType::FixedString(_))] = self.types.as_slice()
        {
            return Box::new(BinaryDistinct {
                ty: ty.clone(),
                short: HashSet::new(),
                long: HashSet::new(),
                bytes: 0,
            });
        }
        if self.kind == CollectionAgg::UniqExact
            && let Some(width) = float_distinct::Width::from_types(&self.types)
        {
            return width.scalar();
        }
        if self.kind == CollectionAgg::UniqExact
            && let Some(pair) = numeric_pair::NumericPair::new(&self.types)
        {
            return Box::new(pair);
        }
        if self.kind == CollectionAgg::UniqExact
            && let Some(pair) = TextIntDistinct::new(&self.types)
        {
            return Box::new(pair);
        }
        if self.kind == CollectionAgg::UniqExact
            && (1..=2).contains(&self.types.len())
            && self.types.iter().all(|t| {
                matches!(
                    t,
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Date
                        | DataType::DateTime(_)
                )
            })
        {
            return Box::new(IntegerUniq {
                types: self.types.clone(),
                dense: None,
                words: Default::default(),
            });
        }
        Box::new(CollectionAcc {
            kind: self.kind,
            max: self.max,
            types: self.types.clone(),
            values: Vec::new(),
            unique: HashSet::new(),
            tuples: HashSet::new(),
            payload_bytes: 0,
        })
    }
}

/** Pack short byte strings (<= 15 bytes) into one `u128` for zero-alloc dictionary/set lookup. */
#[inline]
fn short_binary_key(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut buf = [0u8; 16];
    buf[0] = bytes.len() as u8;
    buf[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_ne_bytes(buf))
}

/** Unpack a [`short_binary_key`] `u128` back into its byte buffer and exact length. */
#[inline]
fn unpack_short_binary_key(packed: u128) -> ([u8; 15], usize) {
    let raw = packed.to_ne_bytes();
    let len = raw[0] as usize;
    let mut out = [0u8; 15];
    out[..len].copy_from_slice(&raw[1..1 + len]);
    (out, len)
}

/** Merge `source` into `target` with direct clone on empty target or single upfront reserve. */
fn merge_u128_set(target: &mut HashSet<u128>, source: &HashSet<u128>, slots: &mut usize) {
    if source.is_empty() {
        return;
    }
    let old = target.capacity();
    if target.is_empty() && source.len() >= 128 {
        target.clone_from(source);
        *slots = *slots - old + target.capacity();
        return;
    }
    if source.len() < 256 {
        target.reserve(source.len().saturating_sub(target.len()));
    } else if source.len() > target.capacity().saturating_sub(target.len()) {
        let mut keys = source.iter().copied();
        let before = target.len();
        for key in keys.by_ref().take(64) {
            target.insert(key);
        }
        if target.len() == before + 64 {
            target.reserve(keys.len());
        } else {
            target.reserve(source.len().saturating_sub(target.len()));
        }
        for key in keys {
            target.insert(key);
        }
        *slots += target.capacity() - old;
        return;
    }
    for &key in source {
        target.insert(key);
    }
    *slots += target.capacity() - old;
}

/**
 * Explicit storage state for [`BinaryDistinctGroups`]:
 * - `DictMask`: while `<= 64` distinct binary strings exist across the worker, store one
 *   shared dictionary and a single `u64` bitmask per group (8 bytes/group, O(1) `POPCNT`
 *   finalize, and byte-table remapped bitwise-OR merges).
 * - `PerGroup`: fallback for high-cardinality binary strings (`> 64` distinct values),
 *   storing inline `HashSet<u128>` for strings `<= 15` bytes (zero per-key heap allocations)
 *   and `HashSet<Box<[u8]>>` only for longer strings.
 */
enum BinaryDistinctStorage {
    DictMask {
        dict: Vec<Box<[u8]>>,
        short: hashbrown::HashMap<u128, u8>,
        long: hashbrown::HashMap<Box<[u8]>, u8>,
        masks: Vec<u64>,
        dict_bytes: usize,
    },
    PerGroup {
        short: Vec<HashSet<u128>>,
        long: Vec<HashSet<Box<[u8]>>>,
        short_slots: usize,
        long_bytes: usize,
    },
}

impl Default for BinaryDistinctStorage {
    fn default() -> Self {
        Self::DictMask {
            dict: Vec::new(),
            short: hashbrown::HashMap::new(),
            long: hashbrown::HashMap::new(),
            masks: Vec::new(),
            dict_bytes: 0,
        }
    }
}

/** Exact binary strings per group (`uniqExact` and `count(DISTINCT)` on binary strings). */
#[derive(Default)]
struct BinaryDistinctGroups {
    storage: BinaryDistinctStorage,
}

/** Both `uniqExact` and `count(DISTINCT)` over binary `String`/`FixedString` (including `Nullable`). */
pub(super) fn binary_distinct_groups(types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
    matches!(
        types,
        [ty] if matches!(ty.remove_nullable(), DataType::String | DataType::FixedString(_))
    )
    .then(|| Box::new(BinaryDistinctGroups::default()) as Box<dyn GroupAggregate>)
}

impl BinaryDistinctGroups {
    /** Transition from `DictMask` to `PerGroup` when the 65th distinct binary value arrives. */
    fn spill_to_per_group(&mut self) {
        let prev = std::mem::replace(
            &mut self.storage,
            BinaryDistinctStorage::PerGroup {
                short: Vec::new(),
                long: Vec::new(),
                short_slots: 0,
                long_bytes: 0,
            },
        );
        let BinaryDistinctStorage::DictMask { dict, masks, .. } = prev else {
            self.storage = prev;
            return;
        };
        let packed: Vec<Option<u128>> = dict.iter().map(|k| short_binary_key(k)).collect();
        let mut short = Vec::with_capacity(masks.len());
        let mut long = Vec::with_capacity(masks.len());
        let mut short_slots = 0usize;
        let mut long_bytes = 0usize;
        for mut mask in masks {
            let mut sset = HashSet::new();
            let mut lset = HashSet::new();
            while mask != 0 {
                let bit = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                if let Some(sk) = packed[bit] {
                    sset.insert(sk);
                } else {
                    insert_binary(&mut lset, &mut long_bytes, &dict[bit]);
                }
            }
            short_slots += sset.capacity();
            short.push(sset);
            long.push(lset);
        }
        self.storage = BinaryDistinctStorage::PerGroup {
            short,
            long,
            short_slots,
            long_bytes,
        };
    }

    /**
     * Intern a binary key into the `<= 64`-entry dictionary without spilling.
     *
     * # Returns
     * `Some(code)` in `0..64` while in `DictMask` mode with room in the dictionary,
     * or `None` once already spilled or when a 65th distinct key arrives.
     */
    #[inline]
    fn intern_dict_code(&mut self, key: &[u8]) -> Option<u8> {
        let BinaryDistinctStorage::DictMask {
            dict,
            short,
            long,
            dict_bytes,
            ..
        } = &mut self.storage
        else {
            return None;
        };
        if let Some(sk) = short_binary_key(key) {
            if let Some(&code) = short.get(&sk) {
                return Some(code);
            }
            if dict.len() < 64 {
                let code = dict.len() as u8;
                *dict_bytes += key.len() + size_of::<Box<[u8]>>() + size_of::<(u128, u8)>();
                dict.push(Box::from(key));
                short.insert(sk, code);
                return Some(code);
            }
            return None;
        }
        if let Some(&code) = long.get(key) {
            return Some(code);
        }
        if dict.len() < 64 {
            let code = dict.len() as u8;
            let owned: Box<[u8]> = Box::from(key);
            *dict_bytes +=
                key.len() * 2 + size_of::<Box<[u8]>>() * 2 + size_of::<(Box<[u8]>, u8)>();
            dict.push(owned.clone());
            long.insert(owned, code);
            return Some(code);
        }
        None
    }

    /**
     * Record `key` for `group`, returning its single-bit `DictMask` (`1u64 << code`) when
     * still in dictionary mode, or `0` once spilled to `PerGroup`.
     */
    #[inline]
    fn insert_for_group(&mut self, group: usize, key: &[u8]) -> u64 {
        if let Some(code) = self.intern_dict_code(key)
            && let BinaryDistinctStorage::DictMask { masks, .. } = &mut self.storage
        {
            let bit = 1u64 << code;
            masks[group] |= bit;
            return bit;
        }
        if matches!(self.storage, BinaryDistinctStorage::DictMask { .. }) {
            self.spill_to_per_group();
        }
        if let BinaryDistinctStorage::PerGroup {
            short,
            long,
            short_slots,
            long_bytes,
        } = &mut self.storage
        {
            if let Some(sk) = short_binary_key(key) {
                let set = &mut short[group];
                let cap = set.capacity();
                set.insert(sk);
                *short_slots += set.capacity() - cap;
            } else {
                insert_binary(&mut long[group], long_bytes, key);
            }
        }
        0
    }
}

fn insert_binary(set: &mut HashSet<Box<[u8]>>, bytes: &mut usize, key: &[u8]) {
    let capacity = set.capacity();
    set.get_or_insert_with(key, |key| {
        *bytes += key.len();
        Box::from(key)
    });
    *bytes += (set.capacity() - capacity) * (size_of::<Box<[u8]>>() + 1);
}

/** Keep one copy of each byte string across blocks and preserve the aggregate state encoding. */
struct BinaryDistinct {
    ty: DataType,
    short: HashSet<u128>,
    long: HashSet<Box<[u8]>>,
    bytes: usize,
}

impl BinaryDistinct {
    #[inline]
    fn insert(&mut self, key: &[u8]) {
        if let Some(sk) = short_binary_key(key) {
            let cap = self.short.capacity();
            self.short.insert(sk);
            self.bytes += (self.short.capacity() - cap) * (size_of::<u128>() + 1);
        } else {
            insert_binary(&mut self.long, &mut self.bytes, key);
        }
    }
}

impl AggregateAccumulator for BinaryDistinct {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let Some(key) = args[0].as_bytes() {
            self.insert(key);
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let coordinator_columns::ColumnView::Strings { ends, bytes } = view.values
            {
                let old_cap = self.short.capacity();
                for row in 0..column.len() {
                    let srow = selection.source_row(row);
                    let start = if srow == 0 { 0 } else { ends.end(srow - 1) };
                    let end = ends.end(srow);
                    let slice = &bytes[start..end];
                    if let Some(sk) = short_binary_key(slice) {
                        self.short.insert(sk);
                    } else {
                        insert_binary(&mut self.long, &mut self.bytes, slice);
                    }
                }
                self.bytes += (self.short.capacity() - old_cap) * (size_of::<u128>() + 1);
                return Ok(());
            }
        }
        let read = column.string_reader();
        for row in 0..column.len() {
            if !column.data_type().holds_null() || !column.is_null(row) {
                let key = read(row).ok_or_else(|| {
                    coordinator_types::Error::internal("expected binary distinct key")
                })?;
                self.insert(key);
            }
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.ty != other.ty {
            return false;
        }
        if self.short.len() + self.long.len() < other.short.len() + other.long.len() {
            std::mem::swap(self, other);
        }
        let mut short_slots = self.short.capacity();
        let before_short = short_slots;
        merge_u128_set(&mut self.short, &other.short, &mut short_slots);
        self.bytes += (short_slots - before_short) * (size_of::<u128>() + 1);
        other.short.clear();
        other.short.shrink_to_fit();

        let before = self.long.capacity();
        for key in other.long.drain() {
            let len = key.len();
            if self.long.insert(key) {
                self.bytes += len;
            }
        }
        self.bytes += (self.long.capacity() - before) * (size_of::<Box<[u8]>>() + 1);
        other.bytes = other.long.capacity() * (size_of::<Box<[u8]>>() + 1);
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64((self.short.len() + self.long.len()) as u64))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint((self.short.len() + self.long.len()) as u64, out);
        for &packed in &self.short {
            let (buf, len) = unpack_short_binary_key(packed);
            let key = &buf[..len];
            match &self.ty {
                DataType::String => super::state::write_string(key, out),
                DataType::FixedString(width) if key.len() == *width as usize => {
                    out.extend_from_slice(key)
                }
                ty => {
                    coordinator_fileformat::value_codec::write_value(ty, &Value::string(key), out)
                        .map_err(in_state)?
                }
            }
        }
        for key in &self.long {
            match &self.ty {
                DataType::String => super::state::write_string(key, out),
                DataType::FixedString(width) if key.len() == *width as usize => {
                    out.extend_from_slice(key)
                }
                ty => {
                    coordinator_fileformat::value_codec::write_value(ty, &Value::string(key), out)
                        .map_err(in_state)?
                }
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(super::state::corrupt(
                "too many values in a collection state",
            ));
        }
        for _ in 0..count {
            let key = coordinator_fileformat::value_codec::read_value(&self.ty, input)
                .map_err(in_state)?;
            self.insert(key.as_bytes().expect("decoded string"));
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.bytes
    }
}

impl GroupAggregate for BinaryDistinctGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        match &self.storage {
            BinaryDistinctStorage::DictMask { masks, .. } => masks.len(),
            BinaryDistinctStorage::PerGroup { short, .. } => short.len(),
        }
    }
    fn add_groups(&mut self, count: usize) {
        match &mut self.storage {
            BinaryDistinctStorage::DictMask { masks, .. } => {
                masks.resize(masks.len() + count, 0);
            }
            BinaryDistinctStorage::PerGroup { short, long, .. } => {
                short.resize_with(short.len() + count, HashSet::new);
                long.resize_with(long.len() + count, HashSet::new);
            }
        }
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if !column.data_type().holds_null()
            && matches!(self.storage, BinaryDistinctStorage::DictMask { .. })
        {
            let mut overflow = false;
            if let Some(codes) = column.map_string_cycles(|_, slice| {
                if overflow {
                    return Ok(u8::MAX);
                }
                match self.intern_dict_code(slice) {
                    Some(code) => Ok(code),
                    None => {
                        overflow = true;
                        Ok(u8::MAX)
                    }
                }
            })? && !overflow
                && let BinaryDistinctStorage::DictMask { masks, .. } = &mut self.storage
            {
                for (&group, &code) in ids.iter().zip(codes.iter()) {
                    masks[group as usize] |= 1u64 << code;
                }
                return Ok(());
            }
            if let Some((buffer, selection)) = column.buffer()
                && let view = buffer.view()
                && view.nulls.is_none()
                && let coordinator_columns::ColumnView::Dictionary {
                    keys,
                    codes,
                    nullable: false,
                } = view.values
                && let coordinator_columns::ColumnView::Strings { ends, bytes } = *keys
            {
                let dict_len = match ends {
                    coordinator_columns::OffsetsView::U32(e) => e.len(),
                    coordinator_columns::OffsetsView::U64(e) => e.len(),
                };
                if dict_len <= 64 {
                    let mut memo = [u8::MAX; 64];
                    let mut dict_overflow = false;
                    for (row, &group) in ids.iter().enumerate() {
                        let code = codes.get(selection.source_row(row));
                        let bit_idx = memo[code];
                        if bit_idx != u8::MAX {
                            if let BinaryDistinctStorage::DictMask { masks, .. } = &mut self.storage
                            {
                                masks[group as usize] |= 1u64 << bit_idx;
                            }
                        } else {
                            let start = if code == 0 { 0 } else { ends.end(code - 1) };
                            let slice = &bytes[start..ends.end(code)];
                            if let Some(c) = self.intern_dict_code(slice) {
                                memo[code] = c;
                                if let BinaryDistinctStorage::DictMask { masks, .. } =
                                    &mut self.storage
                                {
                                    masks[group as usize] |= 1u64 << c;
                                }
                            } else {
                                // Spill cleanly on the 65th distinct string and process the
                                // remaining rows through `insert_for_group`.
                                self.insert_for_group(group as usize, slice);
                                for (rem_row, &rem_group) in ids.iter().enumerate().skip(row + 1) {
                                    let rc = codes.get(selection.source_row(rem_row));
                                    let rs = if rc == 0 { 0 } else { ends.end(rc - 1) };
                                    self.insert_for_group(
                                        rem_group as usize,
                                        &bytes[rs..ends.end(rc)],
                                    );
                                }
                                dict_overflow = true;
                                break;
                            }
                        }
                    }
                    let _ = dict_overflow;
                    return Ok(());
                }
            }
        }
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let coordinator_columns::ColumnView::Strings { ends, bytes } = view.values
            {
                if let BinaryDistinctStorage::PerGroup {
                    short,
                    long,
                    short_slots,
                    long_bytes,
                } = &mut self.storage
                {
                    let batch_cap = short.len() <= ids.len() / 16;
                    for (row, &group) in ids.iter().enumerate() {
                        let srow = selection.source_row(row);
                        let start = if srow == 0 { 0 } else { ends.end(srow - 1) };
                        let end = ends.end(srow);
                        let slice = &bytes[start..end];
                        let g = group as usize;
                        if let Some(sk) = short_binary_key(slice) {
                            let set = &mut short[g];
                            if batch_cap {
                                set.insert(sk);
                            } else {
                                let cap = set.capacity();
                                set.insert(sk);
                                *short_slots += set.capacity() - cap;
                            }
                        } else {
                            insert_binary(&mut long[g], long_bytes, slice);
                        }
                    }
                    if batch_cap {
                        *short_slots = short.iter().map(HashSet::capacity).sum();
                    }
                    return Ok(());
                }
                let mut last_start = 0usize;
                let mut last_end = 0usize;
                let mut last_bit = 0u64;
                for (row, &group) in ids.iter().enumerate() {
                    let srow = selection.source_row(row);
                    let start = if srow == 0 { 0 } else { ends.end(srow - 1) };
                    let end = ends.end(srow);
                    let slice = &bytes[start..end];
                    if last_bit != 0
                        && slice == &bytes[last_start..last_end]
                        && let BinaryDistinctStorage::DictMask { masks, .. } = &mut self.storage
                    {
                        masks[group as usize] |= last_bit;
                        continue;
                    }
                    let bit = self.insert_for_group(group as usize, slice);
                    if bit != 0 {
                        last_start = start;
                        last_end = end;
                        last_bit = bit;
                    } else {
                        last_bit = 0;
                    }
                }
                return Ok(());
            }
        }
        let nullable = column.data_type().holds_null();
        let read = column.string_reader();
        for (row, &group) in ids.iter().enumerate() {
            if !nullable || !column.is_null(row) {
                let bytes = read(row).ok_or_else(|| {
                    coordinator_types::Error::internal("expected binary distinct key")
                })?;
                self.insert_for_group(group as usize, bytes);
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            coordinator_types::Error::internal("distinct group state types differ")
        })?;
        match &other.storage {
            BinaryDistinctStorage::DictMask {
                dict: other_dict,
                masks: other_masks,
                ..
            } => {
                if other_dict.is_empty() {
                    return Ok(());
                }
                if let BinaryDistinctStorage::DictMask { .. } = &self.storage {
                    // Try mapping every dictionary entry from `other` into `self`'s <= 64-entry
                    // dictionary once, then merge all group masks via O(1) bitwise OR.
                    let mut remap = [0u8; 64];
                    let mut identity = true;
                    let mut spilled = false;
                    for (idx, key) in other_dict.iter().enumerate() {
                        if let BinaryDistinctStorage::DictMask {
                            dict,
                            short,
                            long,
                            dict_bytes,
                            ..
                        } = &mut self.storage
                        {
                            let code = if let Some(sk) = short_binary_key(key) {
                                if let Some(&c) = short.get(&sk) {
                                    Some(c)
                                } else if dict.len() < 64 {
                                    let c = dict.len() as u8;
                                    *dict_bytes += key.len()
                                        + size_of::<Box<[u8]>>()
                                        + size_of::<(u128, u8)>();
                                    dict.push(key.clone());
                                    short.insert(sk, c);
                                    Some(c)
                                } else {
                                    None
                                }
                            } else if let Some(&c) = long.get(key.as_ref()) {
                                Some(c)
                            } else if dict.len() < 64 {
                                let c = dict.len() as u8;
                                *dict_bytes += key.len() * 2
                                    + size_of::<Box<[u8]>>() * 2
                                    + size_of::<(Box<[u8]>, u8)>();
                                dict.push(key.clone());
                                long.insert(key.clone(), c);
                                Some(c)
                            } else {
                                None
                            };
                            match code {
                                Some(c) => {
                                    remap[idx] = c;
                                    if c as usize != idx {
                                        identity = false;
                                    }
                                }
                                None => {
                                    self.spill_to_per_group();
                                    spilled = true;
                                    break;
                                }
                            }
                        }
                    }
                    if !spilled
                        && let BinaryDistinctStorage::DictMask { masks, .. } = &mut self.storage
                    {
                        if identity {
                            for &(from, to) in pairs {
                                masks[to as usize] |= other_masks[from as usize];
                            }
                        } else {
                            let num_bytes = other_dict.len().div_ceil(8);
                            let mut tables = [[0u64; 256]; 8];
                            for (b, table) in tables.iter_mut().take(num_bytes).enumerate() {
                                let base = b * 8;
                                let limit = (other_dict.len() - base).min(8);
                                let mut bit_targets = [0u64; 8];
                                for bit in 0..limit {
                                    bit_targets[bit] = 1u64 << remap[base + bit];
                                }
                                for byte_val in 1usize..256 {
                                    let lsb = byte_val.trailing_zeros() as usize;
                                    table[byte_val] =
                                        table[byte_val & (byte_val - 1)] | bit_targets[lsb];
                                }
                            }
                            for &(from, to) in pairs {
                                let m = other_masks[from as usize];
                                if m == 0 {
                                    continue;
                                }
                                let mut mapped = 0u64;
                                for (b, table) in tables.iter().take(num_bytes).enumerate() {
                                    let byte = ((m >> (b * 8)) & 0xff) as usize;
                                    mapped |= table[byte];
                                }
                                masks[to as usize] |= mapped;
                            }
                        }
                        return Ok(());
                    }
                }
                if let BinaryDistinctStorage::PerGroup {
                    short,
                    long,
                    short_slots,
                    long_bytes,
                } = &mut self.storage
                {
                    let packed: Vec<Option<u128>> =
                        other_dict.iter().map(|k| short_binary_key(k)).collect();
                    for &(from, to) in pairs {
                        let mut m = other_masks[from as usize];
                        let sdst = &mut short[to as usize];
                        let ldst = &mut long[to as usize];
                        let old_cap = sdst.capacity();
                        while m != 0 {
                            let bit = m.trailing_zeros() as usize;
                            m &= m - 1;
                            if let Some(sk) = packed[bit] {
                                sdst.insert(sk);
                            } else {
                                insert_binary(ldst, long_bytes, &other_dict[bit]);
                            }
                        }
                        *short_slots += sdst.capacity() - old_cap;
                    }
                }
                Ok(())
            }
            BinaryDistinctStorage::PerGroup {
                short: other_short,
                long: other_long,
                ..
            } => {
                if matches!(self.storage, BinaryDistinctStorage::DictMask { .. }) {
                    self.spill_to_per_group();
                }
                if let BinaryDistinctStorage::PerGroup {
                    short,
                    long,
                    short_slots,
                    long_bytes,
                } = &mut self.storage
                {
                    for &(from, to) in pairs {
                        merge_u128_set(
                            &mut short[to as usize],
                            &other_short[from as usize],
                            short_slots,
                        );
                        let src_long = &other_long[from as usize];
                        if !src_long.is_empty() {
                            let dst_long = &mut long[to as usize];
                            let old_cap = dst_long.capacity();
                            dst_long.reserve(src_long.len().saturating_sub(dst_long.len()));
                            *long_bytes +=
                                (dst_long.capacity() - old_cap) * (size_of::<Box<[u8]>>() + 1);
                            for key in src_long {
                                insert_binary(dst_long, long_bytes, key);
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let count = match &self.storage {
            BinaryDistinctStorage::DictMask { masks, .. } => u64::from(masks[group].count_ones()),
            BinaryDistinctStorage::PerGroup { short, long, .. } => {
                (short[group].len() + long[group].len()) as u64
            }
        };
        Ok(Value::UInt64(count))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        Some(coordinator_columns::ColumnBuffer::from_u64(
            match &self.storage {
                BinaryDistinctStorage::DictMask { masks, .. } => masks[range]
                    .iter()
                    .map(|m| u64::from(m.count_ones()))
                    .collect(),
                BinaryDistinctStorage::PerGroup { short, long, .. } => short[range.clone()]
                    .iter()
                    .zip(&long[range])
                    .map(|(s, l)| (s.len() + l.len()) as u64)
                    .collect(),
            },
        ))
    }
    fn heap_bytes(&self) -> usize {
        match &self.storage {
            BinaryDistinctStorage::DictMask {
                masks, dict_bytes, ..
            } => masks.capacity() * size_of::<u64>() + *dict_bytes,
            BinaryDistinctStorage::PerGroup {
                short,
                long,
                short_slots,
                long_bytes,
            } => {
                short.capacity() * size_of::<HashSet<u128>>()
                    + long.capacity() * size_of::<HashSet<Box<[u8]>>>()
                    + short_slots * (size_of::<u128>() + 1)
                    + *long_bytes
            }
        }
    }
}

/** Keep first appearances in insertion order; checking membership in the byte
 * domain takes a single bit lookup. Merges replay only distinct values. */
struct ByteArrays {
    groups: Vec<ByteArray>,
    bytes: usize,
    limit: usize,
}

#[derive(Default)]
struct ByteArray {
    seen: [u64; 4],
    values: smallvec::SmallVec<[u8; 24]>,
}

impl ByteArray {
    fn heap_bytes(&self) -> usize {
        if self.values.spilled() {
            self.values.capacity()
        } else {
            0
        }
    }
}

impl ByteArrays {
    fn insert(&mut self, group: u32, value: u8) {
        let group = &mut self.groups[group as usize];
        let mask = 1 << (value % 64);
        let word = &mut group.seen[usize::from(value / 64)];
        if *word & mask == 0 && group.values.len() < self.limit {
            *word |= mask;
            if group.values.len() == group.values.capacity() {
                let previous = group.heap_bytes();
                group.values.push(value);
                self.bytes += group.values.capacity() - previous;
            } else {
                group.values.push(value);
            }
        }
    }
}

impl GroupAggregate for ByteArrays {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.groups.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.groups
            .resize_with(self.groups.len() + count, ByteArray::default);
    }
    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        if let Some((buffer, selection)) = args[0].buffer()
            && let coordinator_columns::ColumnViewWithNulls {
                values: coordinator_columns::ColumnView::UInt8(values),
                nulls: None,
            } = buffer.view()
            && let Some(dense) = selection.contiguous(values)
        {
            for (&group, &value) in ids.iter().zip(dense) {
                self.insert(group, value);
            }
        } else {
            for (row, &group) in ids.iter().enumerate() {
                if !args[0].is_null(row) {
                    self.insert(
                        group,
                        args[0].as_u64(row).expect("UInt8 group argument") as u8,
                    );
                }
            }
        }
        Ok(())
    }
    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            coordinator_types::Error::internal("unique byte array group state types differ")
        })?;
        for &(from, to) in pairs {
            let source = &other.groups[from as usize];
            let target = &mut self.groups[to as usize];
            if target.values.len() == self.limit
                || (0..4).all(|word| source.seen[word] & !target.seen[word] == 0)
            {
                continue;
            }
            // Disjoint partials already have the required order. Append their
            // bytes in one copy when the entire partial fits the aggregate limit.
            if source.values.len() <= self.limit - target.values.len()
                && (0..4).all(|word| source.seen[word] & target.seen[word] == 0)
            {
                let previous = target.heap_bytes();
                target.values.extend_from_slice(&source.values);
                for (word, incoming) in target.seen.iter_mut().zip(source.seen) {
                    *word |= incoming;
                }
                self.bytes += target.heap_bytes() - previous;
            } else {
                for &value in &source.values {
                    self.insert(to, value);
                }
            }
        }
        Ok(())
    }
    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Array(
            self.groups[group]
                .values
                .iter()
                .map(|&n| Value::UInt64(u64::from(n)))
                .collect(),
        ))
    }
    fn heap_bytes(&self) -> usize {
        self.groups.capacity() * size_of::<ByteArray>() + self.bytes
    }
}

/** Both exact uniqueness and DISTINCT row counts can use the same unsigned sets. */
pub(super) fn unsigned_distinct_groups(types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
    matches!(
        types,
        [DataType::Date
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::DateTime(_)]
    )
    .then(|| Box::new(UnsignedGroups::default()) as Box<dyn GroupAggregate>)
}

/** Exact float distinct groups shared by `uniqExact` and `count(DISTINCT ...)` on dense grouping. */
pub(super) fn float_distinct_groups(types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
    float_distinct::Width::from_types(types).map(|width| width.grouped(false))
}

/** State-emitting variant of [`unsigned_distinct_groups`] for `uniqExactState` over unsigned integers. */
fn unsigned_distinct_state_groups(types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
    let [ty] = types else {
        return None;
    };
    matches!(
        ty,
        DataType::Date
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::DateTime(_)
    )
    .then(|| {
        Box::new(UnsignedGroups {
            output: UnsignedDistinctOutput::State(ty.clone()),
            ..UnsignedGroups::default()
        }) as Box<dyn GroupAggregate>
    })
}

/** Dense distinct unsigned sum accumulator for `sum(DISTINCT unsigned)` over `UInt8..UInt64`. */
pub(super) fn unsigned_distinct_sum_groups(types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
    matches!(
        types,
        [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64]
    )
    .then(|| {
        Box::new(UnsignedGroups {
            output: UnsignedDistinctOutput::SumU64,
            ..UnsignedGroups::default()
        }) as Box<dyn GroupAggregate>
    })
}

/** Final output emitted for each group by [`UnsignedGroups`]. */
#[derive(Clone, PartialEq, Eq, Default)]
enum UnsignedDistinctOutput {
    #[default]
    Count,
    SumU64,
    State(DataType),
}

/** The first 64-key range of each group fits inline. Keep other ranges in one
 * sparse table per overflowing group so merges visit only the selected groups. */
#[derive(Default)]
struct UnsignedGroups {
    first: Vec<(u64, u64)>,
    extra: hashbrown::HashMap<u32, hashbrown::HashMap<u64, u64>>,
    extra_slots: usize,
    next_grid_check: usize,
    extra_counts: Vec<u64>,
    grid: Option<DistinctGrid>,
    /** Whether `finalize` emits distinct count, distinct unsigned sum, or serialized state. */
    output: UnsignedDistinctOutput,
}

/** A bounded, contiguous set of words for groups with nearby unsigned keys.
 * Groups and keys outside its current bounds use the inline and sparse sets. */
struct DistinctGrid {
    groups: usize,
    base: u64,
    stride: usize,
    words: Vec<u64>,
    masks: Vec<u64>,
}

/** Sample ownership of the 64 bit positions in a word. Each insertion still
 * verifies that its group owns that position before writing to a shared bitmap. */
fn disjoint_masks(
    groups: usize,
    sample: impl Iterator<Item = Option<(u32, u64)>>,
) -> Option<Vec<u64>> {
    let mut masks = vec![0; groups];
    let mut used = 0u64;
    for item in sample.take(512) {
        let (group, value) = item?;
        let bit = 1u64 << (value & 63);
        let mask = &mut masks[group as usize];
        if used & bit != 0 && *mask & bit == 0 {
            return None;
        }
        *mask |= bit;
        used |= bit;
    }
    (used.count_ones() >= 8).then_some(masks)
}

impl DistinctGrid {
    /** Groups with disjoint low-bit patterns can share a word array. Every
     * later insert checks its mask, so a conflicting value stays in its own group. */
    fn shared<T: Copy + Into<u64>>(
        groups: usize,
        base: u64,
        stride: usize,
        ids: &[u32],
        values: &[T],
    ) -> Option<Self> {
        if !(2..=64).contains(&groups) || stride > ids.len().saturating_mul(4).min(32768) {
            return None;
        }
        let masks = disjoint_masks(
            groups,
            ids.iter()
                .copied()
                .zip(values.iter().copied())
                .map(|(id, value)| Some((id, value.into()))),
        )?;
        let aligned = base & !63;
        let stride = (stride + (base - aligned) as usize).next_multiple_of(64);
        Some(Self {
            groups,
            base: aligned,
            stride,
            words: vec![0; stride],
            masks,
        })
    }

    fn mask(&self, group: usize) -> u64 {
        self.masks.get(group).copied().unwrap_or(u64::MAX)
    }

    fn start(&self, group: usize) -> usize {
        if self.masks.is_empty() {
            group * self.stride
        } else {
            0
        }
    }

    /** Fill ordinary dense groups until a new group or an outlier needs sparse storage. */
    fn add_dense_prefix<T: Copy + Into<u64>>(&mut self, ids: &[u32], values: &[T]) -> usize {
        if !self.masks.is_empty() {
            return 0;
        }
        for (row, (&group, &value)) in ids.iter().zip(values).enumerate() {
            let value = value.into();
            let offset = (value >> 6).wrapping_sub(self.base);
            if group as usize >= self.groups || offset >= self.stride as u64 {
                return row;
            }
            self.words[group as usize * self.stride + offset as usize] |= 1 << (value & 63);
        }
        ids.len().min(values.len())
    }

    fn word(&mut self, group: u32, base: u64) -> Option<&mut u64> {
        let offset = usize::try_from(base.checked_sub(self.base)?).ok()?;
        if offset >= self.stride || group as usize >= self.groups {
            return None;
        }
        let start = self.start(group as usize);
        self.words.get_mut(start + offset)
    }
}

impl UnsignedGroups {
    /** Switch to contiguous words once their bounded range is small compared
     * with the observed input. Each word moves out of sparse storage exactly once. */
    fn install_grid(&mut self, base: u64, stride: usize, slots: usize) {
        let mut grid = DistinctGrid {
            base,
            stride,
            groups: self.groups(),
            words: vec![0; slots],
            masks: Vec::new(),
        };
        for (group, (key, bits)) in self.first.iter_mut().enumerate() {
            if let Some(word) = grid.word(group as u32, *key) {
                *word |= *bits;
                *bits = 0;
            }
        }
        self.extra_slots = 0;
        self.extra.retain(|&group, words| {
            words.retain(|&key, bits| {
                if let Some(word) = grid.word(group, key) {
                    *word |= *bits;
                    self.extra_counts[group as usize] -= u64::from(bits.count_ones());
                    false
                } else {
                    true
                }
            });
            let inline = &mut self.first[group as usize];
            if inline.1 == 0
                && let Some((&key, &bits)) = words.iter().next()
            {
                *inline = (key, bits);
                self.extra_counts[group as usize] -= u64::from(bits.count_ones());
                words.remove(&key);
            }
            if words.is_empty() {
                return false;
            }
            self.extra_slots += words.capacity();
            true
        });
        self.grid = Some(grid);
    }

    #[inline]
    fn insert_word(&mut self, group: u32, base: u64, mut bits: u64) {
        if bits == 0 {
            return;
        }
        if let Some(grid) = &mut self.grid {
            let mask = grid.mask(group as usize);
            if let Some(target) = grid.word(group, base) {
                *target |= bits & mask;
                bits &= !mask;
                if bits == 0 {
                    return;
                }
            }
        }
        self.insert_sparse_word(group, base, bits);
    }

    fn insert_sparse_word(&mut self, group: u32, base: u64, bits: u64) {
        let entry = &mut self.first[group as usize];
        if entry.1 == 0 {
            entry.0 = base;
        }
        if entry.0 == base {
            entry.1 |= bits;
            return;
        }
        let words = self.extra.entry(group).or_default();
        let before = words.capacity();
        let target = words.entry(base).or_default();
        let fresh = bits & !*target;
        *target |= bits;
        self.extra_slots += words.capacity() - before;
        if self.extra_counts.is_empty() {
            self.extra_counts.resize(self.first.len(), 0);
        }
        self.extra_counts[group as usize] += u64::from(fresh.count_ones());
    }

    fn sparse_is_empty(&self) -> bool {
        self.extra.is_empty() && self.first.iter().all(|&(_, bits)| bits == 0)
    }

    /** Count the inline word when reading the result so adding a common key
     * requires only one word update. Overflow words maintain a separate count. */
    fn count(&self, group: usize) -> u64 {
        let mut count = u64::from(self.first[group].1.count_ones())
            + self.extra_counts.get(group).copied().unwrap_or(0);
        if let Some(grid) = &self.grid
            && group < grid.groups
        {
            let start = grid.start(group);
            let mask = grid.mask(group);
            count += grid.words[start..start + grid.stride]
                .iter()
                .map(|word| u64::from((word & mask).count_ones()))
                .sum::<u64>();
        }
        count
    }

    /** Sum the exact distinct unsigned integers stored for `group` using wrapping `u64` addition. */
    fn sum_u64(&self, group: usize) -> u64 {
        #[inline]
        fn sum_word(base: u64, mut bits: u64) -> u64 {
            let base_val = base << 6;
            let mut sum = 0u64;
            while bits != 0 {
                let tz = u64::from(bits.trailing_zeros());
                sum = sum.wrapping_add(base_val.wrapping_add(tz));
                bits &= bits - 1;
            }
            sum
        }
        let mut total = 0u64;
        if let Some(grid) = &self.grid
            && group < grid.groups
        {
            let start = grid.start(group);
            let mask = grid.mask(group);
            for (offset, &word) in grid.words[start..start + grid.stride].iter().enumerate() {
                let bits = word & mask;
                if bits != 0 {
                    total = total.wrapping_add(sum_word(grid.base + offset as u64, bits));
                }
            }
        }
        let (first_base, first_bits) = self.first[group];
        if first_bits != 0 {
            total = total.wrapping_add(sum_word(first_base, first_bits));
        }
        if let Some(words) = self.extra.get(&(group as u32)) {
            for (&base, &bits) in words {
                if bits != 0 {
                    total = total.wrapping_add(sum_word(base, bits));
                }
            }
        }
        total
    }

    fn step_values<T: Copy + Ord + Into<u64>>(
        &mut self,
        ids: &[u32],
        values: &[T],
        selection: &coordinator_columns::RowSelection,
    ) {
        let Some(values) = selection.contiguous(values) else {
            let sparse = self.grid.is_none();
            for (row, &id) in ids.iter().enumerate() {
                let value = values[selection.source_row(row)].into();
                let bit = 1 << (value & 63);
                if sparse {
                    self.insert_sparse_word(id, value >> 6, bit);
                } else {
                    self.insert_word(id, value >> 6, bit);
                }
            }
            return;
        };
        let Some(&first) = values.first() else { return };
        if self.grid.is_none() && self.extra_slots >= self.next_grid_check {
            let (min, max) = values
                .iter()
                .fold((first, first), |(min, max), &v| (min.min(v), max.max(v)));
            let base = min.into() >> 6;
            let last = max.into() >> 6;
            if let Ok(stride) = usize::try_from(last - base + 1) {
                if let Some(slots) = stride.checked_mul(self.groups())
                    && (slots <= ids.len().min(32768)
                        || (self.extra_slots > 0
                            && slots <= self.extra_slots.saturating_mul(12).min(1 << 20)))
                {
                    self.install_grid(base, stride, slots);
                } else if self.sparse_is_empty() {
                    self.grid = DistinctGrid::shared(self.groups(), base, stride, ids, values);
                }
            }
            self.next_grid_check = self.extra_slots.saturating_mul(2).max(ids.len());
        }
        let done = self
            .grid
            .as_mut()
            .map_or(0, |grid| grid.add_dense_prefix(ids, values));
        for (&id, &value) in ids[done..].iter().zip(&values[done..]) {
            let value = value.into();
            self.insert_word(id, value >> 6, 1 << (value & 63));
        }
    }
}

impl GroupAggregate for UnsignedGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.first.len()
    }
    fn add_groups(&mut self, count: usize) {
        let old = self.groups();
        let groups = old + count;
        // A single dense word stays cheap as new groups arrive. Every appended
        // group is empty, so no existing inline or overflow bits need moving.
        if let Some(grid) = &mut self.grid
            && grid.stride == 1
            && grid.masks.is_empty()
            && grid.groups == old
            && groups <= 32_768
        {
            grid.words.resize(groups, 0);
            grid.groups = groups;
        }
        self.first.resize(groups, (0, 0));
        // Inline and dense words carry their own counts. No overflow count is
        // needed until a group actually stores a word in its sparse table.
        if !self.extra_counts.is_empty() {
            self.extra_counts.resize(self.groups(), 0);
        }
    }
    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        use coordinator_columns::ColumnView;
        if let Some((buffer, selection)) = args[0].buffer() {
            let view = buffer.view();
            if view.nulls.is_none() {
                match view.values {
                    ColumnView::UInt8(v) => {
                        return {
                            self.step_values(ids, v, selection);
                            Ok(())
                        };
                    }
                    ColumnView::UInt16(v) => {
                        return {
                            self.step_values(ids, v, selection);
                            Ok(())
                        };
                    }
                    ColumnView::UInt32(v) => {
                        return {
                            self.step_values(ids, v, selection);
                            Ok(())
                        };
                    }
                    ColumnView::UInt64(v) => {
                        return {
                            self.step_values(ids, v, selection);
                            Ok(())
                        };
                    }
                    _ => {}
                }
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            if args[0].is_null(row) {
                continue;
            }
            let value = args[0].as_u64(row).expect("unsigned group argument");
            self.insert_word(id, value / 64, 1 << (value % 64));
        }
        Ok(())
    }
    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .filter(|other| self.output == other.output)
            .ok_or_else(|| {
                coordinator_types::Error::internal("distinct group state types differ")
            })?;
        if self.grid.is_none()
            && let Some(source) = &other.grid
            && source.masks.is_empty()
            && let Some(slots) = source.stride.checked_mul(self.groups())
            && slots <= (1 << 20)
            && slots <= source.words.len().saturating_mul(2)
        {
            self.install_grid(source.base, source.stride, slots);
        }
        if self.grid.is_none()
            && let Some(source) = &other.grid
            && !source.masks.is_empty()
            && self.groups() <= 64
            && self.sparse_is_empty()
        {
            let mut masks = vec![0; self.groups()];
            let mut assigned = 0u64;
            for &(from, to) in pairs {
                if let Some(&mask) = source.masks.get(from as usize) {
                    masks[to as usize] |= mask & !assigned;
                    assigned |= mask;
                }
            }
            self.grid = Some(DistinctGrid {
                groups: masks.len(),
                base: source.base,
                stride: source.stride,
                words: vec![0; source.stride],
                masks,
            });
        }
        // With one common 64-value range per group, union is one word OR.
        // Verify that the source has no additional keys before taking this path.
        if let (Some(dest), Some(source)) = (&mut self.grid, &other.grid)
            && dest.stride == 1
            && source.stride == 1
            && dest.base == source.base
            && dest.masks.is_empty()
            && source.masks.is_empty()
            && dest.groups == self.first.len()
            && source.groups == other.first.len()
            && pairs.len() >= other.first.len().div_ceil(4)
            && other.sparse_is_empty()
        {
            for &(from, to) in pairs {
                dest.words[to as usize] |= source.words[from as usize];
            }
            return Ok(());
        }
        let mut copied = 0u64;
        if let (Some(dest), Some(source)) = (&mut self.grid, &other.grid)
            && !dest.masks.is_empty()
            && !source.masks.is_empty()
            && dest.base == source.base
            && dest.stride == source.stride
        {
            for &(from, to) in pairs {
                if let (Some(src), Some(dst)) =
                    (source.masks.get(from as usize), dest.masks.get(to as usize))
                {
                    copied |= src & dst;
                }
            }
            for (target, &word) in dest.words.iter_mut().zip(&source.words) {
                *target |= word & copied;
            }
        }
        for &(from, to) in pairs {
            if let Some(grid) = &other.grid
                && (from as usize) < grid.groups
            {
                let start = grid.start(from as usize);
                let source = &grid.words[start..start + grid.stride];
                let target_mask = self
                    .grid
                    .as_ref()
                    .and_then(|g| g.masks.get(to as usize))
                    .copied()
                    .unwrap_or(0);
                let mask = grid.mask(from as usize) & !(copied & target_mask);
                if let Some(dest) = &mut self.grid
                    && (to as usize) < dest.groups
                    && grid.masks.is_empty()
                    && dest.masks.is_empty()
                    && dest.base == grid.base
                    && dest.stride == grid.stride
                {
                    let first = to as usize * dest.stride;
                    for (target, word) in dest.words[first..first + dest.stride]
                        .iter_mut()
                        .zip(source)
                    {
                        *target |= word;
                    }
                } else if mask != 0 {
                    for (offset, &word) in source.iter().enumerate() {
                        self.insert_word(to, grid.base + offset as u64, word & mask);
                    }
                }
            }
            let (base, bits) = other.first[from as usize];
            self.insert_word(to, base, bits);
            if let Some(words) = other.extra.get(&from) {
                for (&base, &bits) in words {
                    self.insert_word(to, base, bits);
                }
            }
        }
        Ok(())
    }
    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let ty = match &self.output {
            UnsignedDistinctOutput::Count => return Ok(Value::UInt64(self.count(group))),
            UnsignedDistinctOutput::SumU64 => return Ok(Value::UInt64(self.sum_u64(group))),
            UnsignedDistinctOutput::State(ty) => ty,
        };
        let count = self.count(group);
        let mut out = Vec::with_capacity(
            9 + if *ty == DataType::UInt64 {
                (count as usize).saturating_mul(8)
            } else {
                (count as usize).saturating_mul(4)
            },
        );
        write_var_uint(count, &mut out);
        let mut emit_word = |base: u64, mut bits: u64| -> Result<()> {
            while bits != 0 {
                let value = (base << 6) | u64::from(bits.trailing_zeros());
                if *ty == DataType::UInt64 {
                    out.extend_from_slice(&value.to_le_bytes());
                } else {
                    coordinator_fileformat::value_codec::write_value(
                        ty,
                        &Value::UInt64(value),
                        &mut out,
                    )
                    .map_err(in_state)?;
                }
                bits &= bits - 1;
            }
            Ok(())
        };
        if let Some(grid) = &self.grid
            && group < grid.groups
        {
            let start = grid.start(group);
            let mask = grid.mask(group);
            for (offset, &word) in grid.words[start..start + grid.stride].iter().enumerate() {
                let bits = word & mask;
                if bits != 0 {
                    emit_word(grid.base + offset as u64, bits)?;
                }
            }
        }
        let (first_base, first_bits) = self.first[group];
        if first_bits != 0 {
            emit_word(first_base, first_bits)?;
        }
        if let Some(words) = self.extra.get(&(group as u32)) {
            for (&base, &bits) in words {
                if bits != 0 {
                    emit_word(base, bits)?;
                }
            }
        }
        Ok(Value::AggState(out.into_boxed_slice()))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        match &self.output {
            UnsignedDistinctOutput::Count => Some(coordinator_columns::ColumnBuffer::from_u64(
                range.map(|group| self.count(group)).collect(),
            )),
            UnsignedDistinctOutput::SumU64 => Some(coordinator_columns::ColumnBuffer::from_u64(
                range.map(|group| self.sum_u64(group)).collect(),
            )),
            UnsignedDistinctOutput::State(_) => None,
        }
    }
    fn heap_bytes(&self) -> usize {
        self.first.capacity() * size_of::<(u64, u64)>()
            + self.grid.as_ref().map_or(0, |grid| {
                (grid.words.capacity() + grid.masks.capacity()) * size_of::<u64>()
            })
            + self.extra_counts.capacity() * size_of::<u64>()
            + self.extra.capacity() * (size_of::<(u32, hashbrown::HashMap<u64, u64>)>() + 1)
            + self.extra_slots * (size_of::<(u64, u64)>() + 1)
    }
}

/** Compact bitmask-backed exact distinct accumulator for `(text, unsigned)` pairs. */
enum TextIntDense {
    None,
    Bits32 { base: u64, words: Vec<u32> },
    Bits64 { base: u64, words: Vec<u64> },
}

impl TextIntDense {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Bits32 { words, .. } => words.capacity() * size_of::<u32>(),
            Self::Bits64 { words, .. } => words.capacity() * size_of::<u64>(),
        }
    }
}

struct TextIntDistinct {
    types: [DataType; 2],
    text_pos: usize,
    labels: Vec<Box<[u8]>>,
    short_labels: hashbrown::HashMap<u128, usize>,
    long_labels: hashbrown::HashMap<Box<[u8]>, usize>,
    fast_cache: Box<[(u128, u16); 128]>,
    label_bytes: usize,
    dense: TextIntDense,
    sparse: hashbrown::HashSet<(u64, usize)>,
}

impl TextIntDistinct {
    const MAX_DENSE_SPAN: usize = 262_144;

    #[inline]
    fn cache_slot(key: u128) -> usize {
        let mix = ((key as u64) ^ ((key >> 64) as u64)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mix >> 57) as usize
    }

    fn new(types: &[DataType]) -> Option<Self> {
        let [a, b] = types else {
            return None;
        };
        let is_text = |t: &DataType| matches!(t, DataType::String | DataType::FixedString(_));
        let is_unsigned = |t: &DataType| {
            matches!(
                t,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date
                    | DataType::DateTime(_)
            )
        };
        let text_pos = if is_text(a) && is_unsigned(b) {
            0
        } else if is_unsigned(a) && is_text(b) {
            1
        } else {
            return None;
        };
        Some(Self {
            types: [a.clone(), b.clone()],
            text_pos,
            labels: Vec::new(),
            short_labels: hashbrown::HashMap::new(),
            long_labels: hashbrown::HashMap::new(),
            fast_cache: Box::new([(u128::MAX, u16::MAX); 128]),
            label_bytes: 0,
            dense: TextIntDense::None,
            sparse: hashbrown::HashSet::new(),
        })
    }

    #[inline]
    fn short_key(bytes: &[u8]) -> Option<u128> {
        if bytes.len() > 15 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[0] = bytes.len() as u8;
        buf[1..1 + bytes.len()].copy_from_slice(bytes);
        Some(u128::from_ne_bytes(buf))
    }

    #[inline]
    fn intern_label(&mut self, bytes: &[u8]) -> usize {
        if let Some(key) = Self::short_key(bytes) {
            let slot = Self::cache_slot(key);
            let (cached_key, cached_id) = self.fast_cache[slot];
            if cached_key == key {
                return usize::from(cached_id);
            }
            if let Some(&id) = self.short_labels.get(&key) {
                if id < usize::from(u16::MAX) {
                    self.fast_cache[slot] = (key, id as u16);
                }
                return id;
            }
            let id = self.labels.len();
            self.labels.push(Box::from(bytes));
            self.label_bytes += bytes.len();
            self.short_labels.insert(key, id);
            if id < usize::from(u16::MAX) {
                self.fast_cache[slot] = (key, id as u16);
            }
            return id;
        }
        if let Some(&id) = self.long_labels.get(bytes) {
            return id;
        }
        let id = self.labels.len();
        let owned: Box<[u8]> = Box::from(bytes);
        self.label_bytes += owned.len() * 2;
        self.labels.push(owned.clone());
        self.long_labels.insert(owned, id);
        id
    }

    fn promote_to_64(&mut self) {
        if let TextIntDense::Bits32 { base, words } =
            std::mem::replace(&mut self.dense, TextIntDense::None)
        {
            let wide: Vec<u64> = words.into_iter().map(u64::from).collect();
            self.dense = TextIntDense::Bits64 { base, words: wide };
        }
    }

    fn prepare_dense(&mut self, lo: u64, hi: u64, rows: usize) {
        if !matches!(self.dense, TextIntDense::None) || !self.sparse.is_empty() || rows < 32 {
            return;
        }
        let Some(span) = hi.checked_sub(lo).and_then(|d| usize::try_from(d).ok()) else {
            return;
        };
        if span < Self::MAX_DENSE_SPAN
            && (span as u64) < (rows as u64).saturating_mul(32).max(16_384)
        {
            if self.labels.len() <= 32 {
                self.dense = TextIntDense::Bits32 {
                    base: lo,
                    words: vec![0u32; span + 1],
                };
            } else {
                self.dense = TextIntDense::Bits64 {
                    base: lo,
                    words: vec![0u64; span + 1],
                };
            }
        }
    }

    #[inline]
    fn insert_pair(&mut self, id: u64, label: usize) {
        if (32..64).contains(&label) && matches!(self.dense, TextIntDense::Bits32 { .. }) {
            self.promote_to_64();
        }
        match &mut self.dense {
            TextIntDense::Bits32 { base, words } if label < 32 => {
                if let Some(idx) = id.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                    && let Some(word) = words.get_mut(idx)
                {
                    *word |= 1u32 << label;
                    return;
                }
            }
            TextIntDense::Bits64 { base, words } if label < 64 => {
                if let Some(idx) = id.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                    && let Some(word) = words.get_mut(idx)
                {
                    *word |= 1u64 << label;
                    return;
                }
            }
            _ => {}
        }
        self.sparse.insert((id, label));
    }

    fn count(&self) -> u64 {
        let dense_count: u64 = match &self.dense {
            TextIntDense::None => 0,
            TextIntDense::Bits32 { words, .. } => {
                words.iter().map(|w| u64::from(w.count_ones())).sum()
            }
            TextIntDense::Bits64 { words, .. } => {
                words.iter().map(|w| u64::from(w.count_ones())).sum()
            }
        };
        dense_count + self.sparse.len() as u64
    }
}

impl AggregateAccumulator for TextIntDistinct {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() || args[1].is_null() {
            return Ok(());
        }
        let Some(bytes) = args[self.text_pos].as_bytes() else {
            return Ok(());
        };
        let Some(id) = args[1 - self.text_pos].as_u64() else {
            return Ok(());
        };
        let label = self.intern_label(bytes);
        self.insert_pair(id, label);
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        use coordinator_columns::ColumnView;
        let strings = &args[self.text_pos];
        let numbers = &args[1 - self.text_pos];
        let n = numbers.len();
        if n == 0 {
            return Ok(());
        }
        if !strings.data_type().holds_null()
            && !numbers.data_type().holds_null()
            && let Some((buf, sel)) = numbers.buffer()
            && buf.view().nulls.is_none()
            && let ColumnView::UInt64(vals) = buf.view().values
        {
            if matches!(self.dense, TextIntDense::None) && self.sparse.is_empty() && n >= 32 {
                let mut lo = u64::MAX;
                let mut hi = 0u64;
                if let Some(slice) = sel.contiguous(vals) {
                    for &v in slice {
                        lo = lo.min(v);
                        hi = hi.max(v);
                    }
                } else {
                    for row in 0..n {
                        let v = vals[sel.source_row(row)];
                        lo = lo.min(v);
                        hi = hi.max(v);
                    }
                }
                if lo <= hi {
                    self.prepare_dense(lo, hi, n);
                }
            }
            let label_ids = strings.map_string_cycles(|_, bytes| Ok(self.intern_label(bytes)))?;
            if let Some(label_ids) = label_ids {
                if self.labels.len() <= 32
                    && let TextIntDense::Bits32 { base, words } = &mut self.dense
                {
                    let base = *base;
                    if let Some(slice) = sel.contiguous(vals) {
                        for (&id, &label) in slice.iter().zip(&label_ids) {
                            let off = id.wrapping_sub(base);
                            if (off as usize) < words.len() {
                                words[off as usize] |= 1u32 << label;
                            } else {
                                self.sparse.insert((id, label));
                            }
                        }
                    } else {
                        for (row, &label) in label_ids.iter().enumerate() {
                            let id = vals[sel.source_row(row)];
                            let off = id.wrapping_sub(base);
                            if (off as usize) < words.len() {
                                words[off as usize] |= 1u32 << label;
                            } else {
                                self.sparse.insert((id, label));
                            }
                        }
                    }
                    return Ok(());
                }
                if let Some(slice) = sel.contiguous(vals) {
                    for (&id, &label) in slice.iter().zip(&label_ids) {
                        self.insert_pair(id, label);
                    }
                } else {
                    for (row, &label) in label_ids.iter().enumerate() {
                        self.insert_pair(vals[sel.source_row(row)], label);
                    }
                }
                return Ok(());
            }
            if let Some((str_buf, str_sel)) = strings.buffer()
                && str_buf.view().nulls.is_none()
                && let ColumnView::Strings {
                    ends: str_ends,
                    bytes: str_bytes,
                } = str_buf.view().values
            {
                for row in 0..n {
                    let s_row = str_sel.source_row(row);
                    let start = if s_row == 0 {
                        0
                    } else {
                        str_ends.end(s_row - 1)
                    };
                    let label = self.intern_label(&str_bytes[start..str_ends.end(s_row)]);
                    self.insert_pair(vals[sel.source_row(row)], label);
                }
                return Ok(());
            }
            let read = strings.string_reader();
            for row in 0..n {
                let bytes = read(row).expect("string key");
                let label = self.intern_label(bytes);
                self.insert_pair(vals[sel.source_row(row)], label);
            }
            return Ok(());
        }
        for row in 0..n {
            if strings.is_null(row) || numbers.is_null(row) {
                continue;
            }
            if let (Some(bytes), Some(id)) = (strings.as_bytes(row), numbers.as_u64(row)) {
                let label = self.intern_label(bytes);
                self.insert_pair(id, label);
            }
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.types != other.types {
            return false;
        }
        if self.labels.is_empty() {
            std::mem::swap(self, other);
            return true;
        }
        if other.labels.is_empty() {
            return true;
        }
        let label_map: Vec<usize> = other.labels.iter().map(|b| self.intern_label(b)).collect();
        let identity = label_map.iter().enumerate().all(|(i, &m)| i == m);
        match (
            &mut self.dense,
            std::mem::replace(&mut other.dense, TextIntDense::None),
        ) {
            (
                TextIntDense::Bits32 { base, words },
                TextIntDense::Bits32 {
                    base: o_base,
                    words: o_words,
                },
            ) if identity && *base == o_base && words.len() == o_words.len() => {
                for (d, s) in words.iter_mut().zip(o_words) {
                    *d |= s;
                }
            }
            (
                TextIntDense::Bits64 { base, words },
                TextIntDense::Bits64 {
                    base: o_base,
                    words: o_words,
                },
            ) if identity && *base == o_base && words.len() == o_words.len() => {
                for (d, s) in words.iter_mut().zip(o_words) {
                    *d |= s;
                }
            }
            (
                _,
                TextIntDense::Bits32 {
                    base: o_base,
                    words: o_words,
                },
            ) => {
                for (off, mut word) in o_words.into_iter().enumerate() {
                    let id = o_base + off as u64;
                    while word != 0 {
                        let bit = word.trailing_zeros() as usize;
                        self.insert_pair(id, label_map[bit]);
                        word &= word - 1;
                    }
                }
            }
            (
                _,
                TextIntDense::Bits64 {
                    base: o_base,
                    words: o_words,
                },
            ) => {
                for (off, mut word) in o_words.into_iter().enumerate() {
                    let id = o_base + off as u64;
                    while word != 0 {
                        let bit = word.trailing_zeros() as usize;
                        self.insert_pair(id, label_map[bit]);
                        word &= word - 1;
                    }
                }
            }
            (_, TextIntDense::None) => {}
        }
        for (id, o_label) in other.sparse.drain() {
            self.insert_pair(id, label_map[o_label]);
        }
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.count()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.count(), out);
        let mut emit = |id: u64, label: usize| -> Result<()> {
            let text_val = Value::String(self.labels[label].clone());
            let int_val = Value::UInt64(id);
            let pair = if self.text_pos == 0 {
                (&text_val, &int_val)
            } else {
                (&int_val, &text_val)
            };
            coordinator_fileformat::value_codec::write_value(&self.types[0], pair.0, out)
                .map_err(in_state)?;
            coordinator_fileformat::value_codec::write_value(&self.types[1], pair.1, out)
                .map_err(in_state)?;
            Ok(())
        };
        match &self.dense {
            TextIntDense::None => {}
            TextIntDense::Bits32 { base, words } => {
                for (off, &w) in words.iter().enumerate() {
                    let mut rem = w;
                    let id = base + off as u64;
                    while rem != 0 {
                        let bit = rem.trailing_zeros() as usize;
                        emit(id, bit)?;
                        rem &= rem - 1;
                    }
                }
            }
            TextIntDense::Bits64 { base, words } => {
                for (off, &w) in words.iter().enumerate() {
                    let mut rem = w;
                    let id = base + off as u64;
                    while rem != 0 {
                        let bit = rem.trailing_zeros() as usize;
                        emit(id, bit)?;
                        rem &= rem - 1;
                    }
                }
            }
        }
        for &(id, label) in &self.sparse {
            emit(id, label)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(super::state::corrupt(
                "too many values in a collection state",
            ));
        }
        for _ in 0..count {
            let v0 = coordinator_fileformat::value_codec::read_value(&self.types[0], input)
                .map_err(in_state)?;
            let v1 = coordinator_fileformat::value_codec::read_value(&self.types[1], input)
                .map_err(in_state)?;
            let (text, num) = if self.text_pos == 0 {
                (&v0, &v1)
            } else {
                (&v1, &v0)
            };
            if let (Some(bytes), Some(id)) = (text.as_bytes(), num.as_u64()) {
                let label = self.intern_label(bytes);
                self.insert_pair(id, label);
            }
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.dense.heap_bytes()
            + self.sparse.capacity() * (size_of::<(u64, usize)>() + 1)
            + self.labels.capacity() * size_of::<Box<[u8]>>()
            + self.short_labels.capacity() * (size_of::<(u128, usize)>() + 1)
            + self.long_labels.capacity() * (size_of::<(Box<[u8]>, usize)>() + 1)
            + self.label_bytes
    }
}

/** Maximum contiguous 64-bit bitmap words kept in `IntegerUniq::dense` (512 KiB). */
const MAX_INTEGER_UNIQ_DENSE_WORDS: usize = 65_536;

/** Store one or two integer fields in a fixed-width key while preserving the state wire format. */
struct IntegerUniq {
    types: Vec<DataType>,
    /** Optional contiguous bitset for single-column `UInt64` keys covering `[base .. base + words.len())`. */
    dense: Option<(u64, Vec<u64>)>,
    words: hashbrown::HashMap<(u64, u64), u64>,
}

impl IntegerUniq {
    #[inline]
    fn insert(&mut self, first: u64, second: u64) {
        if second == 0
            && let Some((base, words)) = &mut self.dense
            && let Some(off) = (first >> 6).checked_sub(*base)
            && (off as usize) < words.len()
        {
            words[off as usize] |= 1 << (first & 63);
            return;
        }
        *self.words.entry((second, first >> 6)).or_default() |= 1 << (first & 63);
    }

    /** Ensure `self.dense` covers `[lo_word ..= hi_word]` when the combined span fits the cap. */
    fn ensure_dense(&mut self, lo_word: u64, hi_word: u64) -> Option<(u64, &mut [u64])> {
        if self.types.len() != 1 {
            return None;
        }
        match &mut self.dense {
            None => {
                let span = usize::try_from(hi_word.checked_sub(lo_word)?.checked_add(1)?).ok()?;
                if span > MAX_INTEGER_UNIQ_DENSE_WORDS {
                    return None;
                }
                let mut dense = vec![0u64; span];
                self.words.retain(|&(second, word_base), &mut bits| {
                    if second == 0
                        && let Some(off) = word_base.checked_sub(lo_word)
                        && (off as usize) < span
                    {
                        dense[off as usize] |= bits;
                        false
                    } else {
                        true
                    }
                });
                self.dense = Some((lo_word, dense));
            }
            Some((base, words)) => {
                let cur_lo = *base;
                let cur_hi = cur_lo + words.len() as u64 - 1;
                if lo_word < cur_lo || hi_word > cur_hi {
                    let new_lo = cur_lo.min(lo_word);
                    let new_hi = cur_hi.max(hi_word);
                    let new_span =
                        usize::try_from(new_hi.checked_sub(new_lo)?.checked_add(1)?).ok()?;
                    if new_span > MAX_INTEGER_UNIQ_DENSE_WORDS {
                        return None;
                    }
                    let shift = (cur_lo - new_lo) as usize;
                    let mut grown = vec![0u64; new_span];
                    grown[shift..shift + words.len()].copy_from_slice(words);
                    self.words.retain(|&(second, word_base), &mut bits| {
                        if second == 0
                            && let Some(off) = word_base.checked_sub(new_lo)
                            && (off as usize) < new_span
                        {
                            grown[off as usize] |= bits;
                            false
                        } else {
                            true
                        }
                    });
                    *base = new_lo;
                    *words = grown;
                }
            }
        }
        let (base, words) = self.dense.as_mut()?;
        Some((*base, words.as_mut_slice()))
    }

    fn insert_word_u64(&mut self, word_base: u64, bits: u64) {
        if bits == 0 {
            return;
        }
        if let Some((base, words)) = &mut self.dense
            && let Some(off) = word_base.checked_sub(*base)
            && (off as usize) < words.len()
        {
            words[off as usize] |= bits;
            return;
        }
        *self.words.entry((0, word_base)).or_default() |= bits;
    }

    fn count(&self) -> u64 {
        let dense_count: u64 = self.dense.as_ref().map_or(0, |(_, words)| {
            words.iter().map(|w| u64::from(w.count_ones())).sum()
        });
        let sparse_count: u64 = self
            .words
            .values()
            .map(|word| u64::from(word.count_ones()))
            .sum();
        dense_count + sparse_count
    }
}

impl AggregateAccumulator for IntegerUniq {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let Some(first) = args[0].as_u64() {
            match args.get(1) {
                None => {
                    self.insert(first, 0);
                }
                Some(Value::UInt64(second)) => {
                    self.insert(first, *second);
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        use coordinator_columns::ColumnView;
        if let Some((left, a)) = args[0].buffer()
            && let lhs = left.view()
            && lhs.nulls.is_none()
        {
            if args.len() == 1 {
                macro_rules! ingest_single_unsigned {
                    ($values:expr) => {{
                        if let Some(slice) = a.contiguous($values) {
                            if !slice.is_empty() {
                                let (low, high) =
                                    slice.iter().fold((u64::MAX, 0u64), |(lo, hi), &n| {
                                        let v = u64::from(n);
                                        (lo.min(v), hi.max(v))
                                    });
                                if let Some((base, dst)) = self.ensure_dense(low >> 6, high >> 6) {
                                    for &n in slice {
                                        let v = u64::from(n);
                                        dst[((v >> 6) - base) as usize] |= 1 << (v & 63);
                                    }
                                    return Ok(());
                                }
                                let base = low >> 6;
                                let span = (high >> 6) - base + 1;
                                if slice.len() >= 256
                                    && span <= slice.len().div_ceil(4).min(4096) as u64
                                {
                                    let mut words = vec![0u64; span as usize];
                                    for &n in slice {
                                        let v = u64::from(n);
                                        words[((v >> 6) - base) as usize] |= 1 << (v & 63);
                                    }
                                    for (offset, bits) in words.into_iter().enumerate() {
                                        if bits != 0 {
                                            *self
                                                .words
                                                .entry((0, base + offset as u64))
                                                .or_default() |= bits;
                                        }
                                    }
                                    return Ok(());
                                }
                                for &n in slice {
                                    self.insert(u64::from(n), 0);
                                }
                            }
                            return Ok(());
                        }
                        let len = args[0].len();
                        if len > 0 {
                            let (mut low, mut high) = (u64::MAX, 0u64);
                            for row in 0..len {
                                let v = u64::from($values[a.source_row(row)]);
                                low = low.min(v);
                                high = high.max(v);
                            }
                            if let Some((base, dst)) = self.ensure_dense(low >> 6, high >> 6) {
                                for row in 0..len {
                                    let v = u64::from($values[a.source_row(row)]);
                                    dst[((v >> 6) - base) as usize] |= 1 << (v & 63);
                                }
                                return Ok(());
                            }
                            for row in 0..len {
                                self.insert(u64::from($values[a.source_row(row)]), 0);
                            }
                        }
                        return Ok(());
                    }};
                }
                match lhs.values {
                    ColumnView::UInt64(first) => ingest_single_unsigned!(first),
                    ColumnView::UInt32(first) => ingest_single_unsigned!(first),
                    ColumnView::UInt16(first) => ingest_single_unsigned!(first),
                    ColumnView::UInt8(first) => ingest_single_unsigned!(first),
                    _ => {}
                }
            }
            if args.len() == 2
                && let ColumnView::UInt64(first) = lhs.values
                && let Some((right, b)) = args[1].buffer()
                && let rhs = right.view()
                && rhs.nulls.is_none()
                && let ColumnView::UInt16(second) = rhs.values
            {
                for row in 0..args[0].len() {
                    self.insert(first[a.source_row(row)], second[b.source_row(row)] as u64);
                }
                return Ok(());
            }
        }
        for row in 0..args[0].len() {
            if args[0].is_null(row) || args.get(1).is_some_and(|c| c.is_null(row)) {
                continue;
            }
            let first = args[0].as_u64(row).expect("unsigned key");
            let second = args
                .get(1)
                .map_or(0, |c| c.as_u64(row).expect("unsigned key"));
            self.insert(first, second);
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.types != other.types {
            return false;
        }
        let self_size = self.words.len() + self.dense.as_ref().map_or(0, |(_, w)| w.len());
        let other_size = other.words.len() + other.dense.as_ref().map_or(0, |(_, w)| w.len());
        if self_size < other_size {
            std::mem::swap(&mut self.dense, &mut other.dense);
            std::mem::swap(&mut self.words, &mut other.words);
        }
        if let Some((other_base, other_words)) = other.dense.take()
            && !other_words.is_empty()
        {
            let other_hi = other_base + other_words.len() as u64 - 1;
            if let Some((base, dst)) = self.ensure_dense(other_base, other_hi) {
                let start = (other_base - base) as usize;
                for (target, src) in dst[start..start + other_words.len()]
                    .iter_mut()
                    .zip(other_words)
                {
                    *target |= src;
                }
            } else {
                for (offset, bits) in other_words.into_iter().enumerate() {
                    self.insert_word_u64(other_base + offset as u64, bits);
                }
            }
        }
        for ((second, word_base), bits) in other.words.drain() {
            if second == 0 {
                self.insert_word_u64(word_base, bits);
            } else {
                *self.words.entry((second, word_base)).or_default() |= bits;
            }
        }
        true
    }
    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.count()))
    }
    fn heap_bytes(&self) -> usize {
        self.dense
            .as_ref()
            .map_or(0, |(_, w)| w.capacity() * size_of::<u64>())
            + self.words.capacity() * (size_of::<(u64, u64, u64)>() + 1)
            + self.types.capacity() * size_of::<DataType>()
    }
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        let count = self.count();
        write_var_uint(count, out);
        if self.types == [DataType::UInt64] {
            out.reserve((count as usize).saturating_mul(8));
        }
        if let Some((base, words)) = &self.dense {
            let is_u64 = self.types == [DataType::UInt64];
            for (offset, &word) in words.iter().enumerate() {
                let mut remaining = word;
                let word_base = base + offset as u64;
                while remaining != 0 {
                    let first = (word_base << 6) | u64::from(remaining.trailing_zeros());
                    if is_u64 {
                        out.extend_from_slice(&first.to_le_bytes());
                    } else {
                        coordinator_fileformat::value_codec::write_value(
                            &self.types[0],
                            &Value::UInt64(first),
                            out,
                        )
                        .map_err(in_state)?;
                    }
                    remaining &= remaining - 1;
                }
            }
        }
        for (&(second, base), &word) in &self.words {
            let mut remaining = word;
            while remaining != 0 {
                let first = (base << 6) | u64::from(remaining.trailing_zeros());
                if self.types == [DataType::UInt64] {
                    out.extend_from_slice(&first.to_le_bytes());
                } else {
                    for (ty, value) in self.types.iter().zip([first, second]) {
                        coordinator_fileformat::value_codec::write_value(
                            ty,
                            &Value::UInt64(value),
                            out,
                        )
                        .map_err(in_state)?;
                    }
                }
                remaining &= remaining - 1;
            }
        }
        Ok(())
    }
    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(super::state::corrupt(
                "too many values in a collection state",
            ));
        }
        if self.types == [DataType::UInt64]
            && let Some(length) = usize::try_from(count).ok().and_then(|n| n.checked_mul(8))
            && let Some((encoded, tail)) = input.split_at_checked(length)
        {
            let chunks = encoded.as_chunks::<8>().0;
            if chunks.len() >= 64 {
                let mut lo = u64::MAX;
                let mut hi = 0u64;
                for bytes in chunks {
                    let v = u64::from_le_bytes(*bytes);
                    lo = lo.min(v);
                    hi = hi.max(v);
                }
                if let Some((base, words)) = self.ensure_dense(lo >> 6, hi >> 6) {
                    for bytes in chunks {
                        let v = u64::from_le_bytes(*bytes);
                        words[((v >> 6) - base) as usize] |= 1 << (v & 63);
                    }
                    *input = tail;
                    return Ok(());
                }
            }
            for bytes in chunks {
                self.insert(u64::from_le_bytes(*bytes), 0);
            }
            *input = tail;
            return Ok(());
        }
        for _ in 0..count {
            let mut fields = [0; 2];
            for (i, ty) in self.types.iter().enumerate() {
                let value =
                    coordinator_fileformat::value_codec::read_value(ty, input).map_err(in_state)?;
                fields[i] = value.as_u64().expect("unsigned key");
            }
            self.insert(fields[0], fields[1]);
        }
        Ok(())
    }
}

struct CollectionAcc {
    kind: CollectionAgg,
    max: Option<u64>,
    types: Vec<DataType>,
    values: Vec<Value>,
    unique: HashSet<Value>,
    tuples: HashSet<Vec<Value>>,
    payload_bytes: usize,
}

impl CollectionAcc {
    fn insert_value(&mut self, value: Cow<'_, Value>) {
        if self.kind != CollectionAgg::GroupArray && self.unique.contains(value.as_ref()) {
            return;
        }
        let value = value.into_owned();
        let bytes = value_bytes(&value) - size_of::<Value>();
        match self.kind {
            CollectionAgg::GroupArray => self.values.push(value),
            CollectionAgg::GroupUniqArray => {
                self.unique.insert(value.clone());
                self.values.push(value);
                self.payload_bytes += bytes;
            }
            CollectionAgg::UniqExact => {
                self.unique.insert(value);
            }
        }
        self.payload_bytes += bytes;
    }

    fn insert_tuple(&mut self, tuple: Cow<'_, [Value]>) {
        if !self.tuples.contains(tuple.as_ref()) {
            let tuple = tuple.into_owned();
            self.payload_bytes += tuple.iter().map(value_bytes).sum::<usize>()
                + (tuple.capacity() - tuple.len()) * size_of::<Value>();
            self.tuples.insert(tuple);
        }
    }

    fn full(&self) -> bool {
        self.max
            .is_some_and(|max| self.values.len() >= max as usize)
    }

    fn write_values(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.kind {
            CollectionAgg::GroupArray | CollectionAgg::GroupUniqArray => {
                write_var_uint(self.values.len() as u64, out);
                for value in &self.values {
                    coordinator_fileformat::value_codec::write_value(&self.types[0], value, out)
                        .map_err(in_state)?;
                }
            }
            CollectionAgg::UniqExact if self.types.len() == 1 => {
                write_var_uint(self.unique.len() as u64, out);
                for value in &self.unique {
                    coordinator_fileformat::value_codec::write_value(&self.types[0], value, out)
                        .map_err(in_state)?;
                }
            }
            CollectionAgg::UniqExact => {
                write_var_uint(self.tuples.len() as u64, out);
                for tuple in &self.tuples {
                    for (ty, value) in self.types.iter().zip(tuple) {
                        coordinator_fileformat::value_codec::write_value(ty, value, out)
                            .map_err(in_state)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn read_values(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(super::state::corrupt(
                "too many values in a collection state",
            ));
        }
        for _ in 0..count {
            if self.types.len() == 1 {
                let value = coordinator_fileformat::value_codec::read_value(&self.types[0], input)
                    .map_err(in_state)?;
                if !self.full() {
                    self.insert_value(Cow::Owned(value));
                }
            } else {
                let mut tuple = Vec::with_capacity(self.types.len());
                for ty in &self.types {
                    tuple.push(
                        coordinator_fileformat::value_codec::read_value(ty, input)
                            .map_err(in_state)?,
                    );
                }
                self.insert_tuple(Cow::Owned(tuple));
            }
        }
        Ok(())
    }
}

impl AggregateAccumulator for CollectionAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        if args.len() == 1 {
            if !self.full() {
                self.insert_value(Cow::Borrowed(&args[0]));
            }
        } else {
            self.insert_tuple(Cow::Borrowed(args));
        }
        Ok(())
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.kind != CollectionAgg::UniqExact
            || self.kind != other.kind
            || self.types != other.types
        {
            return false;
        }
        if self.unique.len() + self.tuples.len() < other.unique.len() + other.tuples.len() {
            std::mem::swap(self, other);
        }
        for value in other.unique.drain() {
            self.insert_value(Cow::Owned(value));
        }
        for tuple in other.tuples.drain() {
            self.insert_tuple(Cow::Owned(tuple));
        }
        other.payload_bytes = 0;
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        match self.kind {
            CollectionAgg::UniqExact => Ok(Value::UInt64(
                (self.unique.len() + self.tuples.len()) as u64,
            )),
            _ => Ok(Value::Array(self.values.clone().into())),
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.write_values(out)
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.read_values(input)
    }

    fn heap_bytes(&self) -> usize {
        self.payload_bytes
            + (self.values.capacity() + self.unique.capacity()) * size_of::<Value>()
            + self.tuples.capacity() * size_of::<Vec<Value>>()
            + self.types.capacity() * size_of::<DataType>()
    }
}

#[derive(Debug)]
struct ArgExtremum {
    max: bool,
}

impl AggregateFunction for ArgExtremum {
    fn bind(&self, _: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        let types: Vec<DataType> = args
            .iter()
            .map(|ty| ty.storage_type().remove_low_cardinality_recursive())
            .collect();
        let return_type = if types.iter().any(DataType::is_nullable) {
            types[0].make_nullable()
        } else {
            types[0].clone()
        };
        let nullable = return_type.is_nullable();
        Ok(BoundAggregate {
            return_type,
            kernel: Arc::new(ArgExtremumKernel {
                max: self.max,
                value: types[0].clone(),
                key: types[1].clone(),
                collation,
                nullable,
            }),
        })
    }

    /**
     * `argMin`/`argMax` is associative: folding contiguous morsel ranges and merging
     * left-to-right preserves exact first-occurrence tie-breaking on equal keys.
     */
    fn merges_in_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct ArgExtremumKernel {
    max: bool,
    value: DataType,
    key: DataType,
    collation: Collation,
    nullable: bool,
}

impl AggregateKernel for ArgExtremumKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if let DataType::Tuple(tuple) = &self.key {
            if let Some(compact) = tuple_extremum::CompactPairGroups::try_new(self, tuple) {
                return Some(Box::new(compact));
            }
            return Some(Box::new(tuple_extremum::Groups::new(self, tuple.clone())));
        }
        tuple_extremum::CompactScalarGroups::try_new(self)
            .map(|compact| Box::new(compact) as Box<dyn GroupAggregate>)
    }

    fn stored_extremum(&self) -> Option<bool> {
        (!self.nullable
            && !self.value.holds_null()
            && !self.key.holds_null()
            && self.collation == Collation::Binary)
            .then_some(self.max)
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(ArgExtremumAcc {
            max: self.max,
            value_type: self.value.clone(),
            key_type: self.key.clone(),
            collation: self.collation,
            nullable: self.nullable,
            best: None,
        })
    }
}

struct ArgExtremumAcc {
    max: bool,
    value_type: DataType,
    key_type: DataType,
    collation: Collation,
    nullable: bool,
    best: Option<(Value, Value)>,
}

impl ArgExtremumAcc {
    fn order(&self) -> (NullOrder, std::cmp::Ordering) {
        if self.max {
            (NullOrder::Least, std::cmp::Ordering::Greater)
        } else {
            (NullOrder::Greatest, std::cmp::Ordering::Less)
        }
    }

    fn wins(&self, key: &Value) -> bool {
        let Some((_, current)) = &self.best else {
            return true;
        };
        let (nulls, wins) = self.order();
        compare_values(&self.key_type, key, current, nulls, self.collation) == wins
    }

    fn wins_row(
        &self,
        column: &coordinator_columns::Column,
        row: usize,
        current: usize,
    ) -> Result<bool> {
        let (_, wins) = self.order();
        let ordering = match self
            .key_type
            .remove_low_cardinality_recursive()
            .remove_nullable()
        {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => match (column.as_u64(row), column.as_u64(current)) {
                (Some(value), Some(current)) => Some(value.cmp(&current)),
                _ => None,
            },
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Time
            | DataType::DateTime64(..)
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_) => match (column.as_i64(row), column.as_i64(current)) {
                (Some(value), Some(current)) => Some(value.cmp(&current)),
                _ => None,
            },
            DataType::Decimal { precision, .. } if *precision <= 18 => {
                match (column.as_i64(row), column.as_i64(current)) {
                    (Some(value), Some(current)) => Some(value.cmp(&current)),
                    _ => None,
                }
            }
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                match (column.as_f64(row), column.as_f64(current)) {
                    (Some(value), Some(current)) => value.partial_cmp(&current),
                    _ => None,
                }
            }
            DataType::String if self.collation == Collation::Binary => {
                match (column.as_bytes(row), column.as_bytes(current)) {
                    (Some(value), Some(current)) => Some(value.cmp(current)),
                    _ => None,
                }
            }
            DataType::FixedString(_) => match (column.as_bytes(row), column.as_bytes(current)) {
                (Some(value), Some(current)) => Some(value.cmp(current)),
                _ => None,
            },
            _ => None,
        };
        if let Some(ordering) = ordering {
            return Ok(ordering == wins);
        }
        Ok(compare_values(
            &self.key_type,
            &column.value(row)?,
            &column.value(current)?,
            self.order().0,
            self.collation,
        ) == wins)
    }

    fn best_row_generic(&self, args: &[coordinator_columns::Column]) -> Result<Option<usize>> {
        let mut best_row = None;
        for row in 0..args[0].len() {
            if args[0].is_null(row) || args[1].is_null(row) {
                continue;
            }
            let replaces = match best_row {
                Some(current) => self.wins_row(&args[1], row, current)?,
                None => true,
            };
            if replaces {
                best_row = Some(row);
            }
        }
        Ok(best_row)
    }

    fn best_row_f64(&self, args: &[coordinator_columns::Column]) -> Option<Option<usize>> {
        if self
            .key_type
            .remove_low_cardinality_recursive()
            .remove_nullable()
            != &DataType::Float64
        {
            return None;
        }
        let (buffer, selection) = args[1].buffer()?;
        let view = buffer.view();
        let (values, nulls) = match view {
            coordinator_columns::ColumnViewWithNulls {
                values: coordinator_columns::ColumnView::Float64(values),
                nulls,
            } => (values, nulls),
            _ => return None,
        };
        let value_nullable = self.value_type.holds_null();
        if nulls.is_none() && !value_nullable {
            use coordinator_columns::RowSelection;
            let dense = match selection {
                RowSelection::All => Some(values),
                RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
                RowSelection::Indices(_) => None,
            };
            if let Some(dense) = dense
                && dense.len() >= 64
            {
                // Independent partial extrema remove the row-by-row dependency. Locate
                // the first equal value afterwards so ties preserve the input order.
                let extreme = if self.max {
                    dense_extreme(dense, f64::NEG_INFINITY, f64::max)
                } else {
                    dense_extreme(dense, f64::INFINITY, f64::min)
                };
                // NaNs lose to every number for both extrema. When every key is
                // NaN the initial infinity has no match, so the first row wins.
                return Some(Some(dense.iter().position(|&v| v == extreme).unwrap_or(0)));
            }
        }
        let mut best: Option<(usize, f64)> = None;
        for row in 0..args[0].len() {
            let source = selection.source_row(row);
            if nulls.is_some_and(|nulls| nulls[source] != 0)
                || value_nullable && args[0].is_null(row)
            {
                continue;
            }
            let value = values[source];
            if value.is_nan() {
                return None;
            }
            let replaces = best.is_none_or(|(_, current)| {
                if self.max {
                    value > current
                } else {
                    value < current
                }
            });
            if replaces {
                best = Some((row, value));
            }
        }
        Some(best.map(|(row, _)| row))
    }
}

fn dense_extreme(values: &[f64], initial: f64, combine: impl Fn(f64, f64) -> f64) -> f64 {
    let mut lanes = [initial; 8];
    let mut chunks = values.chunks_exact(lanes.len());
    for chunk in &mut chunks {
        for (lane, &v) in lanes.iter_mut().zip(chunk) {
            *lane = combine(*lane, v);
        }
    }
    lanes
        .into_iter()
        .chain(chunks.remainder().iter().copied())
        .fold(initial, combine)
}

impl AggregateAccumulator for ArgExtremumAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        if self.wins(&args[1]) {
            self.best = Some((args[0].clone(), args[1].clone()));
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let best_row = match self.best_row_f64(args) {
            Some(best_row) => best_row,
            None => self.best_row_generic(args)?,
        };
        if let Some(row) = best_row {
            let key = args[1].value(row)?;
            if self.wins(&key) {
                self.best = Some((args[0].value(row)?, key));
            }
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        match &self.best {
            Some((value, _)) => Ok(value.clone()),
            None if self.nullable => Ok(Value::Null),
            None => Ok(self.value_type.default_value()),
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.push(u8::from(self.best.is_some()));
        if let Some((value, key)) = &self.best {
            coordinator_fileformat::value_codec::write_value(&self.value_type, value, out)
                .map_err(in_state)?;
            out.push(1);
            coordinator_fileformat::value_codec::write_value(&self.key_type, key, out)
                .map_err(in_state)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        if read_flag(input, "the value flag of an argMin/argMax state")? {
            let value = coordinator_fileformat::value_codec::read_value(&self.value_type, input)
                .map_err(in_state)?;
            if !read_flag(input, "the key flag of an argMin/argMax state")? {
                return Err(super::state::corrupt(
                    "argMin/argMax state has a value without a key",
                ));
            }
            let key = coordinator_fileformat::value_codec::read_value(&self.key_type, input)
                .map_err(in_state)?;
            if self.wins(&key) {
                self.best = Some((value, key));
            }
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.best.as_ref().map_or(0, |(value, key)| {
            value_bytes(value) + value_bytes(key) - 2 * size_of::<Value>()
        })
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{AggregateParam, Collation, DataType, Value};

    use crate::FunctionRegistry;
    use crate::testing::aggregate;

    fn rows(values: &[Value]) -> Vec<Vec<Value>> {
        values.iter().map(|v| vec![v.clone()]).collect()
    }

    #[test]
    fn group_array_collects_non_null_values_and_preserves_element_type() {
        let (value, ty) = aggregate(
            "groupArray",
            &["Nullable(Int64)"],
            &rows(&[Value::Int64(1), Value::Null, Value::Int64(2)]),
        )
        .unwrap();
        assert_eq!(ty, DataType::Array(Box::new(DataType::Int64).into()));
        assert_eq!(
            value,
            Value::Array(Box::new([Value::Int64(1), Value::Int64(2)]))
        );
    }

    #[test]
    fn group_uniq_array_honors_its_limit() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("groupUniqArray", 1).unwrap();
        let bound = function
            .bind_with_params(
                "groupUniqArray",
                &[AggregateParam::UInt(2)],
                &[DataType::Int64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for value in [1, 2, 1, 3, 4] {
            acc.step(&[Value::Int64(value)], &mut ctx).unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([Value::Int64(1), Value::Int64(2)]))
        );
    }

    #[test]
    fn collection_limits_survive_state_merges() {
        let registry = FunctionRegistry::builtins();
        for name in ["groupArray", "groupUniqArray"] {
            let function = registry.resolve_aggregate(name, 1).unwrap();
            let bound = function
                .bind_with_params(
                    name,
                    &[AggregateParam::UInt(2)],
                    &[DataType::Int64],
                    Collation::Binary,
                )
                .unwrap();
            let mut left = bound.kernel.new_accumulator();
            let mut right = bound.kernel.new_accumulator();
            let mut ctx = crate::testing::Ctx::default();
            for row in 0..2 {
                left.step(&[Value::Int64(row)], &mut ctx).unwrap();
                right.step(&[Value::Int64(row + 2)], &mut ctx).unwrap();
            }
            let mut state = Vec::new();
            right.write_state(&mut state).unwrap();
            left.merge_state(&mut &state[..]).unwrap();
            assert_eq!(
                left.finalize(&mut ctx).unwrap(),
                Value::Array(Box::new([Value::Int64(0), Value::Int64(1)])),
                "{name}"
            );
        }
    }

    #[test]
    fn arg_min_max_and_uniq_exact_cover_ties_and_variadics() {
        let rows = vec![
            vec![Value::string("a"), Value::Int64(3)],
            vec![Value::string("b"), Value::Int64(2)],
            vec![Value::string("c"), Value::Int64(2)],
        ];
        assert_eq!(
            aggregate("argMin", &["String", "Int64"], &rows).unwrap().0,
            Value::string("b")
        );
        assert_eq!(
            aggregate("argMax", &["String", "Int64"], &rows).unwrap().0,
            Value::string("a")
        );
        let distinct = aggregate(
            "uniqExact",
            &["Int64", "String"],
            &[
                vec![Value::Int64(1), Value::string("a")],
                vec![Value::Int64(1), Value::string("a")],
                vec![Value::Int64(2), Value::string("b")],
            ],
        )
        .unwrap();
        assert_eq!(distinct.0, Value::UInt64(2));
    }

    #[test]
    fn arg_min_max_block_batches_match_row_batches() {
        let value_type = DataType::from_name("Nullable(String)").unwrap();
        let key_type = DataType::from_name("Nullable(Int64)").unwrap();
        let blocks = [
            vec![
                (Value::string("a"), Value::Int64(3)),
                (Value::string("b"), Value::Int64(2)),
                (Value::string("c"), Value::Int64(2)),
                (Value::string("d"), Value::Null),
                (Value::Null, Value::Int64(4)),
            ],
            vec![
                (Value::string("e"), Value::Int64(2)),
                (Value::string("f"), Value::Int64(4)),
                (Value::string("g"), Value::Int64(1)),
                (Value::string("h"), Value::Int64(4)),
            ],
        ];
        for (name, expected) in [("argMin", "g"), ("argMax", "f")] {
            let registry = FunctionRegistry::builtins();
            let bound = registry
                .resolve_aggregate(name, 2)
                .unwrap()
                .bind(
                    name,
                    &[value_type.clone(), key_type.clone()],
                    Collation::Binary,
                )
                .unwrap();
            let mut block_acc = bound.kernel.new_accumulator();
            let mut row_acc = bound.kernel.new_accumulator();
            let mut ctx = crate::testing::Ctx::default();
            for rows in &blocks {
                let mut values = coordinator_columns::ColumnBuffer::new(&value_type);
                let mut keys = coordinator_columns::ColumnBuffer::new(&key_type);
                for (value, key) in rows {
                    values.push(value.clone()).unwrap();
                    keys.push(key.clone()).unwrap();
                    row_acc
                        .step(&[value.clone(), key.clone()], &mut ctx)
                        .unwrap();
                }
                block_acc
                    .step_block(
                        &[
                            coordinator_columns::Column::new(std::sync::Arc::new(values)),
                            coordinator_columns::Column::new(std::sync::Arc::new(keys)),
                        ],
                        &mut ctx,
                    )
                    .unwrap();
            }
            assert_eq!(
                block_acc.finalize(&mut ctx).unwrap(),
                Value::string(expected)
            );
            assert_eq!(
                block_acc.finalize(&mut ctx).unwrap(),
                row_acc.finalize(&mut ctx).unwrap()
            );
        }
    }

    #[test]
    fn uniq_exact_dense_groups_skip_nulls_for_unsigned_and_uuid() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("uniqExact", 1).unwrap();
        let mut ctx = crate::testing::Ctx::default();

        // Nullable(UInt64): group 0 has [1, NULL, 1] -> 1, group 1 has [NULL, NULL] -> 0.
        let u64_ty = DataType::from_name("Nullable(UInt64)").unwrap();
        let bound = function
            .bind(
                "uniqExact",
                std::slice::from_ref(&u64_ty),
                Collation::Binary,
            )
            .unwrap();
        let mut groups = bound.kernel.dense_group_aggregate().unwrap();
        groups.add_groups(2);
        let mut buf = coordinator_columns::ColumnBuffer::new(&u64_ty);
        for v in [
            Value::UInt64(1),
            Value::Null,
            Value::UInt64(1),
            Value::Null,
            Value::Null,
        ] {
            buf.push(v).unwrap();
        }
        let col = coordinator_columns::Column::new(std::sync::Arc::new(buf));
        groups
            .step_groups_block(&[0, 0, 0, 1, 1], &[col], &mut ctx)
            .unwrap();
        // Constant NULL block must not panic or increment counts.
        let const_null = coordinator_columns::Column::constant(u64_ty, Value::Null, 2);
        groups
            .step_groups_block(&[0, 1], &[const_null], &mut ctx)
            .unwrap();
        assert_eq!(groups.finalize(0, &mut ctx).unwrap(), Value::UInt64(1));
        assert_eq!(groups.finalize(1, &mut ctx).unwrap(), Value::UInt64(0));

        // Nullable(UUID): group 0 has [uuid1, NULL, uuid1] -> 1, group 1 has [NULL] -> 0.
        let uuid_ty = DataType::from_name("Nullable(UUID)").unwrap();
        let bound = function
            .bind(
                "uniqExact",
                std::slice::from_ref(&uuid_ty),
                Collation::Binary,
            )
            .unwrap();
        let mut groups = bound.kernel.dense_group_aggregate().unwrap();
        groups.add_groups(2);
        let mut buf = coordinator_columns::ColumnBuffer::new(&uuid_ty);
        for v in [
            Value::from_u128(1),
            Value::Null,
            Value::from_u128(1),
            Value::Null,
        ] {
            buf.push(v).unwrap();
        }
        let col = coordinator_columns::Column::new(std::sync::Arc::new(buf));
        groups
            .step_groups_block(&[0, 0, 0, 1], &[col], &mut ctx)
            .unwrap();
        let const_null = coordinator_columns::Column::constant(uuid_ty, Value::Null, 2);
        groups
            .step_groups_block(&[0, 1], &[const_null], &mut ctx)
            .unwrap();
        assert_eq!(groups.finalize(0, &mut ctx).unwrap(), Value::UInt64(1));
        assert_eq!(groups.finalize(1, &mut ctx).unwrap(), Value::UInt64(0));
    }

    #[test]
    fn uniq_exact_narrow_unsigned_dense_state_round_trips_at_native_width() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("uniqExact", 1).unwrap();
        let mut ctx = crate::testing::Ctx::default();

        for (type_name, elem_width) in [
            ("UInt8", 1usize),
            ("UInt16", 2),
            ("UInt32", 4),
            ("Date", 2),
            ("DateTime('UTC')", 4),
            ("UInt64", 8),
        ] {
            let ty = DataType::from_name(type_name).unwrap();
            let bound = function
                .bind("uniqExact", std::slice::from_ref(&ty), Collation::Binary)
                .unwrap();

            let mut buf = coordinator_columns::ColumnBuffer::new(&ty);
            for v in [1u64, 2, 3, 2, 10] {
                buf.push(Value::UInt64(v)).unwrap();
            }
            let col = coordinator_columns::Column::new(std::sync::Arc::new(buf));

            let mut src = bound.kernel.new_accumulator();
            src.step_block(&[col], &mut ctx).unwrap();

            let mut bytes = Vec::new();
            src.write_state(&mut bytes).unwrap();
            // 1-byte VarUInt count (4) + 4 elements at the type's exact physical width.
            assert_eq!(bytes.len(), 1 + 4 * elem_width, "{type_name}");

            let mut dst = bound.kernel.new_accumulator();
            let mut slice = bytes.as_slice();
            dst.merge_state(&mut slice).unwrap();
            assert!(slice.is_empty(), "trailing bytes for {type_name}");
            assert_eq!(
                dst.finalize(&mut ctx).unwrap(),
                Value::UInt64(4),
                "{type_name}"
            );
        }
    }

    #[test]
    fn arg_extremum_disables_stored_extremum_for_non_binary_collation_and_nullable_key() {
        let registry = FunctionRegistry::builtins();
        let arg_min = registry.resolve_aggregate("argMin", 2).unwrap();
        let non_binary = arg_min
            .bind(
                "argMin",
                &[DataType::UInt64, DataType::String],
                Collation::Locale(std::num::NonZeroU32::new(1).unwrap()),
            )
            .unwrap();
        assert_eq!(non_binary.kernel.stored_extremum(), None);

        let composite_nullable_key = arg_min
            .bind(
                "argMin",
                &[
                    DataType::Array(DataType::Int64.into()),
                    DataType::UInt64.make_nullable(),
                ],
                Collation::Binary,
            )
            .unwrap();
        assert_eq!(composite_nullable_key.kernel.stored_extremum(), None);
    }
}
