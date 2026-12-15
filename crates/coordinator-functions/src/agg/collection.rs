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
        float_distinct::Width::from_types(&self.types).map(|width| width.grouped(true))
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        if self.kind == CollectionAgg::UniqExact
            && let [ty @ (DataType::String | DataType::FixedString(_))] = self.types.as_slice()
        {
            return Box::new(BinaryDistinct {
                ty: ty.clone(),
                keys: HashSet::new(),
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

/** Exact binary strings per group. Probe with the input slice and allocate
 * owned bytes only for the first occurrence of each value in that group. */
#[derive(Default)]
struct BinaryDistinctGroups {
    sets: Vec<HashSet<Box<[u8]>>>,
    bytes: usize,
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
    keys: HashSet<Box<[u8]>>,
    bytes: usize,
}

impl AggregateAccumulator for BinaryDistinct {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let Some(key) = args[0].as_bytes() {
            insert_binary(&mut self.keys, &mut self.bytes, key);
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        let read = column.string_reader();
        for row in 0..column.len() {
            if !column.data_type().holds_null() || !column.is_null(row) {
                let key = read(row).ok_or_else(|| {
                    coordinator_types::Error::internal("expected binary distinct key")
                })?;
                insert_binary(&mut self.keys, &mut self.bytes, key);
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
        if self.keys.len() < other.keys.len() {
            std::mem::swap(self, other);
        }
        let before = self.keys.capacity();
        for key in other.keys.drain() {
            let len = key.len();
            if self.keys.insert(key) {
                self.bytes += len;
            }
        }
        self.bytes += (self.keys.capacity() - before) * (size_of::<Box<[u8]>>() + 1);
        other.bytes = other.keys.capacity() * (size_of::<Box<[u8]>>() + 1);
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.keys.len() as u64))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.keys.len() as u64, out);
        for key in &self.keys {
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
            insert_binary(
                &mut self.keys,
                &mut self.bytes,
                key.as_bytes().expect("decoded string"),
            );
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
        self.sets.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.sets.resize_with(self.sets.len() + count, HashSet::new);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        let nullable = column.data_type().holds_null();
        let read = column.string_reader();
        for (row, &group) in ids.iter().enumerate() {
            if !nullable || !column.is_null(row) {
                let bytes = read(row).ok_or_else(|| {
                    coordinator_types::Error::internal("expected binary distinct key")
                })?;
                insert_binary(&mut self.sets[group as usize], &mut self.bytes, bytes);
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            coordinator_types::Error::internal("distinct group state types differ")
        })?;
        for &(from, to) in pairs {
            for key in &other.sets[from as usize] {
                insert_binary(&mut self.sets[to as usize], &mut self.bytes, key);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.sets[group].len() as u64))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        Some(coordinator_columns::ColumnBuffer::from_u64(
            self.sets[range]
                .iter()
                .map(|set| set.len() as u64)
                .collect(),
        ))
    }
    fn heap_bytes(&self) -> usize {
        self.sets.capacity() * size_of::<HashSet<Box<[u8]>>>() + self.bytes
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
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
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
        Ok(Value::UInt64(self.count(group)))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        Some(coordinator_columns::ColumnBuffer::from_u64(
            range.map(|group| self.count(group)).collect(),
        ))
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

/** Store one or two integer fields in a fixed-width key while preserving the state wire format. */
struct IntegerUniq {
    types: Vec<DataType>,
    words: hashbrown::HashMap<(u64, u64), u64>,
}

impl IntegerUniq {
    fn insert(&mut self, first: u64, second: u64) {
        *self.words.entry((second, first >> 6)).or_default() |= 1 << (first & 63);
    }

    fn count(&self) -> u64 {
        self.words
            .values()
            .map(|word| u64::from(word.count_ones()))
            .sum()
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
            && let ColumnView::UInt64(first) = lhs.values
        {
            if args.len() == 1 {
                if let Some(values) = a.contiguous(first)
                    && values.len() >= 256
                {
                    let (low, high) = values
                        .iter()
                        .copied()
                        .fold((u64::MAX, 0), |(lo, hi), n| (lo.min(n), hi.max(n)));
                    let base = low >> 6;
                    let span = (high >> 6) - base + 1;
                    if span <= values.len().div_ceil(4).min(4096) as u64 {
                        // Merge one word per occupied range instead of hashing
                        // the same word address for every input row.
                        let mut words = vec![0u64; span as usize];
                        for &value in values {
                            words[((value >> 6) - base) as usize] |= 1 << (value & 63);
                        }
                        for (offset, bits) in words.into_iter().enumerate() {
                            if bits != 0 {
                                *self.words.entry((0, base + offset as u64)).or_default() |= bits;
                            }
                        }
                        return Ok(());
                    }
                }
                for row in 0..args[0].len() {
                    self.insert(first[a.source_row(row)], 0);
                }
                return Ok(());
            }
            if let Some((right, b)) = args[1].buffer()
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
        if self.words.len() < other.words.len() {
            std::mem::swap(&mut self.words, &mut other.words);
        }
        for (key, bits) in other.words.drain() {
            *self.words.entry(key).or_default() |= bits;
        }
        true
    }
    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.count()))
    }
    fn heap_bytes(&self) -> usize {
        self.words.capacity() * (size_of::<(u64, u64, u64)>() + 1)
            + self.types.capacity() * size_of::<DataType>()
    }
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.count(), out);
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
            for bytes in encoded.as_chunks::<8>().0 {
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
    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        let DataType::Tuple(tuple) = &self.key else {
            return None;
        };
        Some(Box::new(tuple_extremum::Groups::new(self, tuple.clone())))
    }

    fn stored_extremum(&self) -> Option<bool> {
        (!self.nullable).then_some(self.max)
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
            read_flag(input, "the key flag of an argMin/argMax state")?;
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
}
