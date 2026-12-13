/*! Exact sets for floating-point and UUID keys. Float states retain signed zero and NaN payloads. */

use std::{any::Any, ops::Range};

use coordinator_columns::{Column, ColumnBuffer, ColumnView};
use coordinator_expr::{AggregateAccumulator, FnContext, GroupAggregate};
use coordinator_types::{DataType, Error, Result, Value};
use hashbrown::HashSet;
use smallvec::SmallVec;

use super::super::state::{corrupt, read_var_uint, write_var_uint};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Width {
    Single,
    Double,
}

impl Width {
    fn bytes(self) -> usize {
        match self {
            Self::Single => 4,
            Self::Double => 8,
        }
    }

    pub(super) fn from_types(types: &[DataType]) -> Option<Self> {
        match types {
            [DataType::Float32] => Some(Self::Single),
            [DataType::Float64] => Some(Self::Double),
            _ => None,
        }
    }

    pub(super) fn scalar(self) -> Box<dyn AggregateAccumulator> {
        Box::new(FloatDistinct {
            width: self,
            keys: FloatSet::Hash(HashSet::new()),
        })
    }

    fn write_set(self, keys: &HashSet<u64>, out: &mut Vec<u8>) {
        self.write_keys(keys.len(), keys.iter().copied(), out);
    }

    fn write_keys(self, count: usize, keys: impl Iterator<Item = u64>, out: &mut Vec<u8>) {
        write_var_uint(count as u64, out);
        out.reserve(count * self.bytes());
        match self {
            Width::Single => {
                for key in keys {
                    out.extend_from_slice(&(f64::from_bits(key) as f32).to_le_bytes());
                }
            }
            Width::Double => {
                for key in keys {
                    out.extend_from_slice(&key.to_le_bytes());
                }
            }
        }
    }

    pub(super) fn grouped(self, state: bool) -> Box<dyn GroupAggregate> {
        let mut groups = FixedGroups::<u64>::new(match self {
            Self::Single => DataType::Float32,
            Self::Double => DataType::Float64,
        });
        if state {
            groups.write = Some(match self {
                Self::Single => |set, out| Width::Single.write_set(set, out),
                Self::Double => |set, out| Width::Double.write_set(set, out),
            });
        }
        if !state && self == Self::Double {
            Box::new(FloatGridGroups {
                spill: groups,
                grid: None,
                sparse: Vec::new(),
                sparse_bytes: 0,
                sampled: false,
            })
        } else {
            Box::new(groups)
        }
    }
}

/** Pass logical row numbers and widened float bits to the set, skipping nulls. */
fn visit(column: &Column, mut insert: impl FnMut(usize, u64)) -> Result<()> {
    if let Some((buffer, rows)) = column.buffer() {
        let view = buffer.view();
        if view.nulls.is_none() {
            macro_rules! visit_values {
                ($values:expr) => {{
                    if let Some(dense) = rows.contiguous($values) {
                        for (row, &value) in dense.iter().enumerate() {
                            insert(row, f64::from(value).to_bits());
                        }
                    } else {
                        for row in 0..column.len() {
                            insert(row, f64::from($values[rows.source_row(row)]).to_bits());
                        }
                    }
                    return Ok(());
                }};
            }
            match view.values {
                ColumnView::Float32(values) => visit_values!(values),
                ColumnView::Float64(values) => visit_values!(values),
                _ => {}
            }
        }
    }
    for row in 0..column.len() {
        if !column.is_null(row) {
            let value = column
                .as_f64(row)
                .ok_or_else(|| Error::internal("expected float key"))?;
            insert(row, value.to_bits());
        }
    }
    Ok(())
}

struct FloatDistinct {
    width: Width,
    keys: FloatSet,
}

/** Each representation preserves the original IEEE keys. Values outside a sampled
 * decimal range retain their full bits in the companion hash set. */
enum FloatSet {
    Hash(HashSet<u64>),
    Integers(Vec<u64>),
    Decimal(DecimalGrid, HashSet<u64>),
}

impl FloatSet {
    fn integer(value: f64) -> Option<u32> {
        let n = value as u32;
        (f64::from(n).to_bits() == value.to_bits()).then_some(n)
    }

    fn integer_bits(words: &[u64]) -> impl Iterator<Item = u64> + '_ {
        words
            .iter()
            .copied()
            .enumerate()
            .flat_map(|(index, mut word)| {
                std::iter::from_fn(move || {
                    if word == 0 {
                        return None;
                    }
                    let value = index * 64 + word.trailing_zeros() as usize;
                    word &= word - 1;
                    Some((value as f64).to_bits())
                })
            })
    }

    fn len(&self) -> usize {
        match self {
            Self::Hash(keys) => keys.len(),
            Self::Integers(words) => words.iter().map(|w| w.count_ones() as usize).sum(),
            Self::Decimal(grid, extra) => {
                grid.group(0)
                    .iter()
                    .map(|w| w.count_ones() as usize)
                    .sum::<usize>()
                    + extra.len()
            }
        }
    }

    fn hash(&mut self) -> &mut HashSet<u64> {
        if let Self::Decimal(grid, extra) = self {
            let mut keys = std::mem::take(extra);
            keys.extend(grid.keys(0));
            *self = Self::Hash(keys);
        } else if let Self::Integers(words) = self {
            let count = words.iter().map(|word| word.count_ones() as usize).sum();
            let mut keys = HashSet::with_capacity(count);
            keys.extend(Self::integer_bits(words));
            *self = Self::Hash(keys);
        }
        let Self::Hash(keys) = self else {
            unreachable!()
        };
        keys
    }

    /** Sample only an empty state. An outlier switches back to the exact hash
     * set, and the caller replays the block including any already inserted prefix. */
    fn insert_block(&mut self, values: &[f64]) -> bool {
        if let Self::Hash(keys) = self {
            if !keys.is_empty() || values.len() < 256 {
                return false;
            }
            let limit = values.len().saturating_mul(64).min(1 << 20);
            let mut max = 0;
            for &value in values.iter().step_by(values.len() / 32) {
                let Some(n) = Self::integer(value) else {
                    return false;
                };
                if n as usize >= limit {
                    return false;
                }
                max = max.max(n as usize);
            }
            let span = (max + 1).next_power_of_two();
            *self = Self::Integers(vec![0; span.div_ceil(64)]);
        }
        let Self::Integers(words) = self else {
            unreachable!()
        };
        for &value in values {
            let Some(n) = Self::integer(value) else {
                return false;
            };
            let Some(word) = words.get_mut(n as usize / 64) else {
                return false;
            };
            *word |= 1 << (n % 64);
        }
        true
    }
}

impl AggregateAccumulator for FloatDistinct {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let Value::Float64(value) = args[0] {
            if let FloatSet::Decimal(grid, extra) = &mut self.keys {
                grid.insert_scalar(value.to_bits(), extra);
            } else {
                self.keys.hash().insert(value.to_bits());
            }
        }
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], _: &mut dyn FnContext) -> Result<()> {
        if self.width == Width::Double
            && matches!(&self.keys, FloatSet::Integers(_) | FloatSet::Hash(_))
            && !matches!(&self.keys, FloatSet::Hash(keys) if !keys.is_empty())
            && let Some((buffer, rows)) = args[0].buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::Float64(values) = view.values
            && let Some(values) = rows.contiguous(values)
            && self.keys.insert_block(values)
        {
            return Ok(());
        }
        if matches!(&self.keys, FloatSet::Hash(keys) if keys.is_empty())
            && let Some(grid) = DecimalGrid::sample(&args[0], 1, self.width, &[])
        {
            self.keys = FloatSet::Decimal(grid, HashSet::new());
        }
        if let FloatSet::Decimal(grid, extra) = &mut self.keys {
            return visit(&args[0], |_, key| grid.insert_scalar(key, extra));
        }
        let keys = self.keys.hash();
        visit(&args[0], |_, key| {
            keys.insert(key);
        })
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.width != other.width {
            return false;
        }
        if matches!(&self.keys, FloatSet::Hash(keys) if keys.is_empty()) {
            std::mem::swap(&mut self.keys, &mut other.keys);
            return true;
        }
        if matches!(&other.keys, FloatSet::Hash(keys) if keys.is_empty()) {
            return true;
        }
        if matches!(&other.keys, FloatSet::Decimal(..))
            && !matches!(&self.keys, FloatSet::Decimal(..))
        {
            std::mem::swap(&mut self.keys, &mut other.keys);
        }
        if let FloatSet::Decimal(left, extra) = &mut self.keys {
            let source = std::mem::replace(&mut other.keys, FloatSet::Hash(HashSet::new()));
            match source {
                FloatSet::Decimal(right, spill) => {
                    let end = right.base_word + right.stride as i64 - 1;
                    if left.scale == right.scale
                        && left.cover_scalar(right.base_word, end, right.stride, extra)
                    {
                        let offset = (right.base_word - left.base_word) as usize;
                        for (word, bits) in left.words[offset..].iter_mut().zip(right.words) {
                            *word |= bits;
                        }
                    } else {
                        for key in right.keys(0) {
                            left.insert_scalar(key, extra);
                        }
                    }
                    for key in spill {
                        left.insert_scalar(key, extra);
                    }
                }
                FloatSet::Integers(words) => {
                    for key in FloatSet::integer_bits(&words) {
                        left.insert_scalar(key, extra);
                    }
                }
                FloatSet::Hash(keys) => {
                    for key in keys {
                        left.insert_scalar(key, extra);
                    }
                }
            }
            return true;
        }
        if let (FloatSet::Integers(left), FloatSet::Integers(right)) =
            (&mut self.keys, &mut other.keys)
        {
            if left.len() < right.len() {
                std::mem::swap(left, right);
            }
            for (word, source) in left.iter_mut().zip(right.drain(..)) {
                *word |= source;
            }
            return true;
        }
        let left = self.keys.hash();
        let right = other.keys.hash();
        if left.len() < right.len() {
            std::mem::swap(left, right);
        }
        for key in right.drain() {
            left.insert(key);
        }
        true
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.keys.len() as u64))
    }

    fn heap_bytes(&self) -> usize {
        match &self.keys {
            FloatSet::Hash(keys) => keys.capacity() * (size_of::<u64>() + 1),
            FloatSet::Integers(words) => words.capacity() * size_of::<u64>(),
            FloatSet::Decimal(grid, extra) => {
                grid.words.capacity() * size_of::<u64>() + extra.capacity() * (size_of::<u64>() + 1)
            }
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        match &self.keys {
            FloatSet::Hash(keys) => self.width.write_set(keys, out),
            FloatSet::Integers(words) => {
                self.width
                    .write_keys(self.keys.len(), FloatSet::integer_bits(words), out);
            }
            FloatSet::Decimal(grid, extra) => {
                self.width.write_keys(
                    self.keys.len(),
                    grid.keys(0).chain(extra.iter().copied()),
                    out,
                );
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > 1_000_000_000 {
            return Err(corrupt("too many values in a collection state"));
        }
        let length = usize::try_from(count)
            .ok()
            .and_then(|n| n.checked_mul(self.width.bytes()));
        let (payload, rest) = length
            .and_then(|n| input.split_at_checked(n))
            .ok_or_else(|| corrupt("the state ends inside a number"))?;
        *input = rest;
        // A serialized set already has distinct entries. Its size is a lower
        // bound on the final cardinality even if it overlaps the entire target.
        let keys = self.keys.hash();
        keys.reserve((count as usize).saturating_sub(keys.len()));
        match self.width {
            Width::Single => {
                for &bytes in payload.as_chunks::<4>().0 {
                    let value = f32::from_le_bytes(bytes);
                    keys.insert(f64::from(value).to_bits());
                }
            }
            Width::Double => {
                for &bytes in payload.as_chunks::<8>().0 {
                    keys.insert(u64::from_le_bytes(bytes));
                }
            }
        }
        Ok(())
    }
}

trait FixedKey: Copy + Eq + std::hash::Hash + Send + Sync + 'static {
    fn visit(column: &Column, insert: impl FnMut(usize, Self)) -> Result<()>;
}

/** A bitmap for finite values on an observed decimal grid. Each insertion
 * verifies the reconstructed IEEE bits; other values retain their original key. */
struct DecimalGrid {
    scale: f64,
    width: Width,
    base_word: i64,
    stride: usize,
    groups: usize,
    words: Vec<u64>,
    masks: Vec<u64>,
}

impl DecimalGrid {
    fn restore(integer: i64, scale: f64, width: Width) -> u64 {
        let value = integer as f64 / scale;
        match width {
            Width::Single => f64::from(value as f32).to_bits(),
            Width::Double => value.to_bits(),
        }
    }

    fn integer(value: f64, scale: f64, width: Width) -> Option<i32> {
        let integer = (value * scale).round_ties_even() as i32;
        (Self::restore(i64::from(integer), scale, width) == value.to_bits()).then_some(integer)
    }

    fn sample(column: &Column, groups: usize, width: Width, ids: &[u32]) -> Option<Self> {
        const SAMPLE: usize = 64;
        if !(1..=64).contains(&groups) || column.len() < 2048 {
            return None;
        }
        let mut sample = [0.0; SAMPLE];
        for (i, value) in sample.iter_mut().enumerate() {
            let row = i * column.len() / SAMPLE;
            if column.is_null(row) {
                return None;
            }
            *value = column.as_f64(row)?;
        }
        for scale in [1., 10., 100., 1_000., 10_000., 100_000., 1_000_000.] {
            let mut integers = [0i32; SAMPLE];
            if !integers.iter_mut().zip(sample).all(|(out, value)| {
                Self::integer(value, scale, width).is_some_and(|integer| {
                    *out = integer;
                    true
                })
            }) {
                continue;
            }
            integers.sort_unstable();
            if integers
                .windows(2)
                .filter(|pair| pair[0] != pair[1])
                .count()
                < 16
            {
                return None;
            }
            let low = i64::from(integers[0]) >> 6;
            let high = i64::from(integers[SAMPLE - 1]) >> 6;
            let stride = ((high - low + 1) as usize).next_power_of_two();
            let (slots, masks) = if stride * groups <= column.len().saturating_mul(16).min(1 << 17)
            {
                (stride * groups, Vec::new())
            } else if groups > 1 && stride <= ids.len().saturating_mul(4).min(32768) {
                let masks = super::disjoint_masks(
                    groups,
                    ids.iter().enumerate().map(|(row, &id)| {
                        let value = Self::integer(column.as_f64(row)?, scale, width)?;
                        Some((id, value as u64))
                    }),
                )?;
                (stride, masks)
            } else {
                return None;
            };
            // Align independent partials to a common window when possible.
            let aligned = low.div_euclid(stride as i64) * stride as i64;
            let base_word = if high - aligned < stride as i64 {
                aligned
            } else {
                low
            };
            return Some(Self {
                scale,
                width,
                base_word,
                stride,
                groups,
                words: vec![0; slots],
                masks,
            });
        }
        None
    }

    #[inline]
    fn word(&mut self, group: usize, key: i64) -> Option<&mut u64> {
        let offset = key.wrapping_sub(self.base_word) as usize;
        if group >= self.groups || offset >= self.stride {
            return None;
        }
        let start = if self.masks.is_empty() {
            group * self.stride
        } else {
            0
        };
        Some(&mut self.words[start + offset])
    }

    #[inline]
    fn insert<const SHARED: bool>(&mut self, group: usize, bits: u64) -> bool {
        let Some(key) = Self::integer(f64::from_bits(bits), self.scale, self.width) else {
            return false;
        };
        let offset = ((i64::from(key) >> 6) - self.base_word) as usize;
        if group >= self.groups || offset >= self.stride {
            return false;
        }
        let bit = 1u64 << (key & 63);
        let start = if SHARED {
            if self.masks[group] & bit == 0 {
                return false;
            }
            0
        } else {
            group * self.stride
        };
        self.words[start + offset] |= bit;
        true
    }

    /** The layout is fixed for the whole block. Only unrepresentable values
     * enter the exact overflow set. Both paths retain the original float bits. */
    fn insert_block<const SHARED: bool>(
        &mut self,
        ids: &[u32],
        values: &Column,
        spill: &mut FixedGroups<u64>,
    ) -> Result<()> {
        visit(values, |row, bits| {
            let group = ids[row] as usize;
            if !self.insert::<SHARED>(group, bits) {
                spill.insert_key(group, bits);
            }
        })
    }

    /** Grow a scalar bitmap for adjacent blocks while bounding both its absolute
     * size and the space spent crossing a gap. Move newly covered spill keys exactly once. */
    fn cover_scalar(
        &mut self,
        first: i64,
        last: i64,
        source_words: usize,
        extra: &mut HashSet<u64>,
    ) -> bool {
        let old_end = self.base_word + self.stride as i64;
        if first >= self.base_word && last < old_end {
            return true;
        }
        let low = first.min(self.base_word);
        let end = (last + 1).max(old_end);
        let size = ((end - low) as usize).next_power_of_two();
        if size > (1 << 17) || size > 4 * (self.stride + source_words) {
            return false;
        }
        let base = if low < self.base_word {
            end - size as i64
        } else {
            low
        };
        let offset = (self.base_word - base) as usize;
        self.words.resize(size, 0);
        if offset > 0 {
            self.words.copy_within(..self.stride, offset);
            self.words[..offset].fill(0);
        }
        self.base_word = base;
        self.stride = size;
        extra.retain(|&bits| !self.insert::<false>(0, bits));
        true
    }

    #[inline]
    fn insert_scalar(&mut self, bits: u64, extra: &mut HashSet<u64>) {
        if let Some(key) = Self::integer(f64::from_bits(bits), self.scale, self.width) {
            let index = i64::from(key) >> 6;
            let mask = 1u64 << (key & 63);
            if let Some(word) = self
                .words
                .get_mut(index.wrapping_sub(self.base_word) as usize)
            {
                *word |= mask;
                return;
            }
            if self.cover_scalar(index, index, 0, extra) {
                self.words[(index - self.base_word) as usize] |= mask;
                return;
            }
        }
        extra.insert(bits);
    }

    fn group(&self, id: usize) -> &[u64] {
        if id >= self.groups {
            return &[];
        }
        let start = if self.masks.is_empty() {
            id * self.stride
        } else {
            0
        };
        &self.words[start..start + self.stride]
    }

    fn mask(&self, group: usize) -> u64 {
        self.masks.get(group).copied().unwrap_or(u64::MAX)
    }

    fn keys(&self, group: usize) -> impl Iterator<Item = u64> + '_ {
        self.group(group)
            .iter()
            .copied()
            .enumerate()
            .flat_map(move |(i, mut word)| {
                word &= self.mask(group);
                std::iter::from_fn(move || {
                    if word == 0 {
                        return None;
                    }
                    let integer =
                        (self.base_word + i as i64) * 64 + i64::from(word.trailing_zeros());
                    word &= word - 1;
                    Some(Self::restore(integer, self.scale, self.width))
                })
            })
    }
}

struct FloatGridGroups {
    spill: FixedGroups<u64>,
    grid: Option<DecimalGrid>,
    // Sparse partials can concatenate short runs before counting their distinct
    // bit patterns. Larger groups switch to the same hash set as dense inputs.
    sparse: Vec<SparseFloatKeys>,
    sparse_bytes: usize,
    sampled: bool,
}

const MAX_PENDING_KEYS: usize = 128;

enum SparseFloatKeys {
    Buffered(SmallVec<[u64; 4]>),
    Hashed(HashSet<u64>),
}

impl SparseFloatKeys {
    fn empty() -> Self {
        Self::Buffered(SmallVec::new())
    }

    /** Append one input row without copying a one-element slice. The bounded
     * buffer is deduplicated before counting or switching to a hash set. */
    #[inline]
    fn push(&mut self, key: u64, heap_bytes: &mut usize) {
        if let Self::Buffered(buffer) = self
            && buffer.len() < MAX_PENDING_KEYS
        {
            if buffer.last() == Some(&key) {
                return;
            }
            if buffer.len() < buffer.capacity() {
                buffer.push(key);
                return;
            }
        }
        self.append(std::slice::from_ref(&key), heap_bytes);
    }

    /** Bound the number of buffered keys, including duplicates across partials.
     * Charge only the active representation's heap capacity to the aggregate. */
    fn append(&mut self, keys: &[u64], heap_bytes: &mut usize) {
        if keys.is_empty() {
            return;
        }
        match self {
            Self::Buffered(buffer) => {
                if let [key] = keys
                    && (buffer.last() == Some(key) || (!buffer.spilled() && buffer.contains(key)))
                {
                    return;
                }
                if buffer.len() + keys.len() > MAX_PENDING_KEYS {
                    buffer.sort_unstable();
                    buffer.dedup();
                }
                if buffer.len() + keys.len() <= MAX_PENDING_KEYS {
                    let old_slots = if buffer.spilled() {
                        buffer.capacity()
                    } else {
                        0
                    };
                    buffer.extend_from_slice(keys);
                    if buffer.spilled() {
                        *heap_bytes += (buffer.capacity() - old_slots) * size_of::<u64>();
                    }
                    return;
                }
                let old_bytes = if buffer.spilled() {
                    buffer.capacity() * size_of::<u64>()
                } else {
                    0
                };
                let mut set = HashSet::with_capacity(buffer.len() + keys.len());
                set.extend(buffer.iter().copied());
                for &key in keys {
                    set.insert(key);
                }
                *heap_bytes = *heap_bytes - old_bytes + set.capacity() * (size_of::<u64>() + 1);
                *self = Self::Hashed(set);
            }
            Self::Hashed(set) => {
                let old_capacity = set.capacity();
                for &key in keys {
                    set.insert(key);
                }
                *heap_bytes += (set.capacity() - old_capacity) * (size_of::<u64>() + 1);
            }
        }
    }

    fn count(&self, scratch: &mut [u64; MAX_PENDING_KEYS]) -> usize {
        match self {
            Self::Hashed(set) => set.len(),
            Self::Buffered(keys) if keys.len() < 2 => keys.len(),
            Self::Buffered(keys) => {
                let sorted = &mut scratch[..keys.len()];
                sorted.copy_from_slice(keys);
                sorted.sort_unstable();
                1 + sorted.windows(2).filter(|pair| pair[0] != pair[1]).count()
            }
        }
    }
}

impl FloatGridGroups {
    fn start_sparse(&mut self) {
        let groups = self.spill.groups();
        self.spill.sets = Vec::new();
        self.sparse.resize_with(groups, SparseFloatKeys::empty);
    }

    fn insert(&mut self, group: usize, bits: u64) {
        if let Some(grid) = &mut self.grid {
            let inserted = if grid.masks.is_empty() {
                grid.insert::<false>(group, bits)
            } else {
                grid.insert::<true>(group, bits)
            };
            if inserted {
                return;
            }
        }
        if let Some(keys) = self.sparse.get_mut(group) {
            keys.push(bits, &mut self.sparse_bytes);
            return;
        }
        self.spill.insert_key(group, bits);
    }

    fn count(&self, group: usize, scratch: &mut [u64; MAX_PENDING_KEYS]) -> u64 {
        if let Some(keys) = self.sparse.get(group) {
            return keys.count(scratch) as u64;
        }
        let dense = self.grid.as_ref().map_or(0, |grid| {
            grid.group(group)
                .iter()
                .map(|word| u64::from((word & grid.mask(group)).count_ones()))
                .sum()
        });
        self.spill.sets[group].len() as u64 + dense
    }
}

impl GroupAggregate for FloatGridGroups {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn add_groups(&mut self, count: usize) {
        if self.sparse.is_empty() {
            self.spill.add_groups(count);
        } else {
            self.sparse
                .resize_with(self.sparse.len() + count, SparseFloatKeys::empty);
        }
    }
    fn groups(&self) -> usize {
        self.sparse.len() + self.spill.groups()
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        if !self.sampled && !ids.is_empty() {
            self.sampled = true;
            if self.groups() >= 128 && self.groups() >= ids.len().div_ceil(8) {
                self.start_sparse();
            } else {
                self.grid = DecimalGrid::sample(&args[0], self.groups(), Width::Double, ids);
            }
        }
        if !self.sparse.is_empty() {
            return visit(&args[0], |row, key| {
                self.sparse[ids[row] as usize].push(key, &mut self.sparse_bytes);
            });
        }
        let Some(grid) = &mut self.grid else {
            return self.spill.step_groups_block(ids, args, ctx);
        };
        if grid.masks.is_empty() {
            grid.insert_block::<false>(ids, &args[0], &mut self.spill)
        } else {
            grid.insert_block::<true>(ids, &args[0], &mut self.spill)
        }
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let source = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("distinct group state types differ"))?;
        self.sampled = true;
        if let Some(grid) = &source.grid
            && self.grid.is_none()
            && self.sparse.is_empty()
            && self.spill.slots == 0
            && grid.masks.is_empty()
            && let Some(slots) = self.groups().checked_mul(grid.stride)
            && slots <= grid.words.len()
            && slots != 0
        {
            // An empty merge destination can combine compatible words directly.
            // Existing spill keys must stay disjoint from any adopted bitmap.
            self.grid = Some(DecimalGrid {
                scale: grid.scale,
                width: grid.width,
                base_word: grid.base_word,
                stride: grid.stride,
                groups: self.groups(),
                words: vec![0; slots],
                masks: Vec::new(),
            });
        }
        if let Some(grid) = &source.grid
            && !grid.masks.is_empty()
            && self.grid.is_none()
            && self.sparse.is_empty()
            && self.spill.slots == 0
            && (1..=64).contains(&self.groups())
        {
            let mut masks = vec![0; self.groups()];
            let mut assigned = 0;
            for &(from, to) in pairs {
                if let Some(&mask) = grid.masks.get(from as usize) {
                    masks[to as usize] |= mask & !assigned;
                    assigned |= mask;
                }
            }
            self.grid = Some(DecimalGrid {
                scale: grid.scale,
                width: grid.width,
                base_word: grid.base_word,
                stride: grid.stride,
                groups: masks.len(),
                words: vec![0; grid.stride],
                masks,
            });
        }
        if self.grid.is_none()
            && self.sparse.is_empty()
            && !source.sparse.is_empty()
            && self.spill.slots == 0
            && self.groups() >= 128
        {
            self.start_sparse();
        }
        if self.grid.is_none()
            && source.grid.is_none()
            && self.sparse.is_empty()
            && source.sparse.is_empty()
        {
            return self.spill.merge_from(&source.spill, pairs);
        }
        let mut copied = 0;
        if let (Some(dest), Some(src)) = (&mut self.grid, &source.grid)
            && !dest.masks.is_empty()
            && !src.masks.is_empty()
            && dest.scale == src.scale
            && dest.base_word == src.base_word
            && dest.stride == src.stride
        {
            // A bit position belongs to exactly one source and destination group.
            // Merge all their compatible positions in one pass over the shared words.
            for &(from, to) in pairs {
                if let (Some(a), Some(b)) =
                    (src.masks.get(from as usize), dest.masks.get(to as usize))
                {
                    copied |= a & b;
                }
            }
            for (target, &incoming) in dest.words.iter_mut().zip(&src.words) {
                *target |= incoming & copied;
            }
        }
        for &(from, to) in pairs {
            let (from, to) = (from as usize, to as usize);
            if let Some(partial) = source.sparse.get(from) {
                match partial {
                    SparseFloatKeys::Buffered(keys) => match self.sparse.get_mut(to) {
                        Some(target) => target.append(keys, &mut self.sparse_bytes),
                        None => {
                            for &key in keys {
                                self.insert(to, key);
                            }
                        }
                    },
                    SparseFloatKeys::Hashed(keys) => {
                        for &key in keys {
                            self.insert(to, key);
                        }
                    }
                }
                continue;
            }
            let copied_for_group = if copied == 0 {
                0
            } else {
                copied
                    & self
                        .grid
                        .as_ref()
                        .and_then(|grid| grid.masks.get(to))
                        .copied()
                        .unwrap_or(0)
            };
            if let Some(grid) = &source.grid
                && let source_mask = grid.mask(from) & !copied_for_group
                && source_mask != 0
            {
                for (i, &bits) in grid.group(from).iter().enumerate() {
                    let key = grid.base_word + i as i64;
                    let mut bits = bits & source_mask;
                    if let Some(target) = &mut self.grid
                        && target.scale == grid.scale
                    {
                        let covered = target.mask(to);
                        if let Some(word) = target.word(to, key) {
                            *word |= bits & covered;
                            bits &= !covered;
                        }
                    }
                    // Different ranges, scales or group masks may cover the same SQL value.
                    // Decode uncovered bits before inserting them into this state.
                    while bits != 0 {
                        let integer = key * 64 + i64::from(bits.trailing_zeros());
                        self.insert(to, (integer as f64 / grid.scale).to_bits());
                        bits &= bits - 1;
                    }
                }
            }
            for &key in &source.spill.sets[from] {
                self.insert(to, key);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.count(group, &mut [0; MAX_PENDING_KEYS])))
    }
    fn numeric_results(&self, range: Range<usize>) -> Option<ColumnBuffer> {
        if self.grid.is_none() && self.sparse.is_empty() {
            return self.spill.numeric_results(range);
        }
        let mut scratch = [0; MAX_PENDING_KEYS];
        Some(ColumnBuffer::from_u64(
            range.map(|i| self.count(i, &mut scratch)).collect(),
        ))
    }
    fn heap_bytes(&self) -> usize {
        self.spill.heap_bytes()
            + self.sparse.capacity() * size_of::<SparseFloatKeys>()
            + self.sparse_bytes
            + self.grid.as_ref().map_or(0, |grid| {
                (grid.words.capacity() + grid.masks.capacity()) * size_of::<u64>()
            })
    }
}

impl FixedKey for u64 {
    fn visit(column: &Column, insert: impl FnMut(usize, Self)) -> Result<()> {
        visit(column, insert)
    }
}

impl FixedKey for [u8; 16] {
    fn visit(column: &Column, mut insert: impl FnMut(usize, Self)) -> Result<()> {
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let ColumnView::Fixed {
                    width: 16, bytes, ..
                } = view.values
            {
                let (keys, tail) = bytes.as_chunks::<16>();
                debug_assert!(tail.is_empty());
                if let Some(slice) = selection.contiguous(keys) {
                    for (row, &key) in slice.iter().enumerate() {
                        insert(row, key);
                    }
                } else {
                    for row in 0..column.len() {
                        insert(row, keys[selection.source_row(row)]);
                    }
                }
                return Ok(());
            }
        }
        for row in 0..column.len() {
            if column.is_null(row) {
                continue;
            }
            let value = column
                .value(row)?
                .as_u128()
                .ok_or_else(|| Error::internal("expected UUID key"))?;
            // UUID columns encode the high little-endian limb before the low limb.
            insert(row, value.rotate_left(64).to_le_bytes());
        }
        Ok(())
    }
}

pub(super) fn uuid_groups() -> Box<dyn GroupAggregate> {
    Box::new(FixedGroups::<[u8; 16]>::new(DataType::Uuid))
}

type SetWriter<K> = fn(&HashSet<K>, &mut Vec<u8>);

struct FixedGroups<K> {
    ty: DataType,
    sets: Vec<HashSet<K>>,
    write: Option<SetWriter<K>>,
    slots: usize,
}

impl FixedGroups<u64> {
    fn insert_key(&mut self, group: usize, bits: u64) {
        let set = &mut self.sets[group];
        let old = set.capacity();
        set.insert(bits);
        self.slots += set.capacity() - old;
    }
}

impl<K> FixedGroups<K> {
    fn new(ty: DataType) -> Self {
        Self {
            ty,
            sets: Vec::new(),
            slots: 0,
            write: None,
        }
    }
}

impl<K: FixedKey> GroupAggregate for FixedGroups<K> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.sets.resize_with(self.sets.len() + count, HashSet::new);
    }

    fn groups(&self) -> usize {
        self.sets.len()
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        // With few groups, inspect capacities once after the block instead of
        // reading and updating the memory charge for each inserted key.
        if self.sets.len() <= ids.len() / 32 {
            const SAMPLE: usize = 128;
            if self.sets.len() <= 8 && ids.len() >= 2048 {
                // New distinct keys in the prefix estimate growth per group,
                // including very uneven group sizes and duplicate-heavy inputs.
                let mut before = [0; 8];
                for (size, set) in before.iter_mut().zip(&self.sets) {
                    *size = set.len();
                }
                K::visit(&args[0], |row, key| {
                    self.sets[ids[row] as usize].insert(key);
                    if row + 1 == SAMPLE {
                        for (set, size) in self.sets.iter_mut().zip(before) {
                            let growth = set.len() - size;
                            if growth >= 8 {
                                set.reserve(growth * ((ids.len() - SAMPLE) / SAMPLE));
                            }
                        }
                    }
                })?;
            } else {
                K::visit(&args[0], |row, key| {
                    self.sets[ids[row] as usize].insert(key);
                })?;
            }
            self.slots = self.sets.iter().map(HashSet::capacity).sum();
            return Ok(());
        }
        K::visit(&args[0], |row, key| {
            let set = &mut self.sets[ids[row] as usize];
            let old = set.capacity();
            set.insert(key);
            self.slots += set.capacity() - old;
        })
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .filter(|other| self.ty == other.ty && self.write.is_some() == other.write.is_some())
            .ok_or_else(|| Error::internal("distinct group state types differ"))?;
        for &(from, to) in pairs {
            let target = &mut self.sets[to as usize];
            let old = target.capacity();
            let source = &other.sets[from as usize];
            if source.len() < 256 {
                target.reserve(source.len().saturating_sub(target.len()));
            } else if target.is_empty() {
                target.clone_from(source);
                self.slots = self.slots - old + target.capacity();
                continue;
            }
            let mut keys = source.iter().copied();
            if source.len() >= 256 && source.len() > target.capacity() - target.len() {
                // Disjoint partial aggregates can grow the table repeatedly during a
                // merge. Check for overlap before reserving space for the remainder.
                let before = target.len();
                for key in keys.by_ref().take(64) {
                    target.insert(key);
                }
                if target.len() == before + 64 {
                    target.reserve(keys.len());
                } else {
                    target.reserve(source.len().saturating_sub(target.len()));
                }
            }
            for key in keys {
                target.insert(key);
            }
            self.slots += target.capacity() - old;
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let set = &self.sets[group];
        if let Some(write) = self.write {
            let mut bytes = Vec::new();
            write(set, &mut bytes);
            Ok(Value::AggState(bytes.into_boxed_slice()))
        } else {
            Ok(Value::UInt64(set.len() as u64))
        }
    }

    fn numeric_results(&self, range: Range<usize>) -> Option<ColumnBuffer> {
        if self.write.is_some() {
            return None;
        }
        Some(ColumnBuffer::from_u64(
            range.map(|i| self.sets[i].len() as u64).collect(),
        ))
    }

    fn heap_bytes(&self) -> usize {
        self.slots * (size_of::<K>() + 1) + self.sets.capacity() * size_of::<HashSet<K>>()
    }
}
