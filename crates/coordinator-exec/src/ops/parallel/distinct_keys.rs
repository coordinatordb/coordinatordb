/*! Specialized distinct-key sets shared by parallel `DISTINCT`, set operations, and aggregates. */

use std::collections::HashSet;
use std::mem::size_of;

use coordinator_columns::{Block, Column};
use coordinator_types::{Collation, DataType, Error, Result, Row};

use crate::keys::{BlockKey, column_key};
use crate::memory::Reservation;

/** Exact pairs of an integer and an interned binary label. Small observed integer ranges
 * use one label mask per integer. All other pairs use the sparse set. */
#[derive(Default)]
pub(in crate::ops) struct TextIntegerKeys {
    short_labels: hashbrown::HashMap<u128, usize>,
    labels: hashbrown::HashMap<Box<[u8]>, usize>,
    dense: Option<(u64, Vec<u64>)>,
    sparse: hashbrown::HashSet<(u64, usize)>,
}

impl TextIntegerKeys {
    /** Include the byte length so embedded and trailing zeros remain part of the key. */
    fn short_label(name: &[u8]) -> Option<u128> {
        if name.len() > 15 {
            return None;
        }
        let mut bytes = [0; 16];
        bytes[..name.len()].copy_from_slice(name);
        bytes[15] = name.len() as u8;
        Some(u128::from_le_bytes(bytes))
    }

    pub(in crate::ops) fn known_label(&self, name: &[u8]) -> Option<usize> {
        match Self::short_label(name) {
            Some(key) => self.short_labels.get(&key).copied(),
            None => self.labels.get(name).copied(),
        }
    }

    pub(in crate::ops) fn label(&mut self, name: &[u8], held: &mut Reservation) -> Result<usize> {
        let id = self.short_labels.len() + self.labels.len();
        if let Some(key) = Self::short_label(name) {
            let old = self.short_labels.capacity();
            let id = *self.short_labels.entry(key).or_insert(id);
            let growth = self.short_labels.capacity() - old;
            if growth != 0 {
                held.grow((growth * (size_of::<(u128, usize)>() + 1)) as u64)?;
            }
            return Ok(id);
        }
        if let Some(&id) = self.labels.get(name) {
            return Ok(id);
        }
        held.grow((name.len() + size_of::<(Box<[u8]>, usize)>() + 1) as u64)?;
        self.labels.insert(name.into(), id);
        Ok(id)
    }

    pub(in crate::ops) fn prepare(
        &mut self,
        numbers: &Column,
        held: &mut Reservation,
    ) -> Result<()> {
        if self.dense.is_some() || !self.sparse.is_empty() || numbers.len() < 64 {
            return Ok(());
        }
        let mut lo = u64::MAX;
        let mut hi = 0;
        crate::ops::aggregate::for_each_u64(numbers, |_, id| {
            lo = lo.min(id);
            hi = hi.max(id);
            Ok(())
        })?;
        let span = hi - lo;
        if span < 262144 && span < (numbers.len() as u64).saturating_mul(8) {
            held.grow((span + 1) * size_of::<u64>() as u64)?;
            self.dense = Some((lo, vec![0; span as usize + 1]));
        }
        Ok(())
    }

    /** Once all known labels occur beside every integer in a small range,
     * a block of already interned labels can add rows only outside that range. */
    fn covers_block(&self, numbers: &Column) -> bool {
        use coordinator_columns::ColumnView;
        let Some((base, words)) = &self.dense else {
            return false;
        };
        let labels = self.short_labels.len() + self.labels.len();
        if !(1..=64).contains(&labels) || words.len() > numbers.len() / 8 {
            return false;
        }
        let mask = u64::MAX >> (64 - labels);
        if !words.iter().all(|word| word & mask == mask) {
            return false;
        }

        let Some((buffer, selection)) = numbers.buffer() else {
            return false;
        };
        fn within<T: Copy + Into<u64>>(
            values: &[T],
            selection: &coordinator_columns::RowSelection,
            base: u64,
            span: u64,
        ) -> bool {
            selection.contiguous(values).is_some_and(|values| {
                values
                    .iter()
                    .all(|&value| value.into().wrapping_sub(base) < span)
            })
        }
        let span = words.len() as u64;
        let view = buffer.view();
        if view.nulls.is_some() {
            return false;
        }
        match view.values {
            ColumnView::UInt8(v) => within(v, selection, *base, span),
            ColumnView::UInt16(v) => within(v, selection, *base, span),
            ColumnView::UInt32(v) => within(v, selection, *base, span),
            ColumnView::UInt64(v) => within(v, selection, *base, span),
            _ => false,
        }
    }

    #[inline]
    pub(in crate::ops) fn insert(
        &mut self,
        number: u64,
        label: usize,
        held: &mut Reservation,
    ) -> Result<bool> {
        if label < 64
            && let Some((lo, words)) = &mut self.dense
            && let Some(index) = number
                .checked_sub(*lo)
                .and_then(|i| usize::try_from(i).ok())
            && let Some(word) = words.get_mut(index)
        {
            let mask = 1 << label;
            let fresh = *word & mask == 0;
            *word |= mask;
            return Ok(fresh);
        }
        self.insert_sparse(number, label, held)
    }

    fn insert_sparse(&mut self, number: u64, label: usize, held: &mut Reservation) -> Result<bool> {
        let before = self.sparse.capacity();
        let fresh = self.sparse.insert((number, label));
        if self.sparse.capacity() > before {
            held.grow(
                ((self.sparse.capacity() - before) * (size_of::<(u64, usize)>() + 1)) as u64,
            )?;
        }
        Ok(fresh)
    }

    pub(in crate::ops) fn contains(&self, number: u64, label: usize) -> bool {
        if label < 64
            && let Some((base, words)) = &self.dense
            && let Some(word) = number
                .checked_sub(*base)
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| words.get(i))
        {
            return word & (1 << label) != 0;
        }
        self.sparse.contains(&(number, label))
    }
}

pub(in crate::ops) enum DistinctKeys {
    Compact(crate::ops::distinct::CompactKeys),
    Float(crate::ops::distinct::FloatKeys),
    TextInteger {
        text: usize,
        values: TextIntegerKeys,
    },
    Generic(HashSet<Vec<BlockKey>>),
    U64 {
        direct: Vec<u64>,
        overflow: HashSet<u64>,
    },
}

/** A non-null binary label paired with a lossless unsigned integer or timestamp. */
pub(in crate::ops) fn text_integer_position(
    types: &[DataType],
    collations: &[Collation],
) -> Option<usize> {
    if types.len() != 2 || collations.iter().any(|&c| c != Collation::Binary) {
        return None;
    }
    (0..2).find(|&text| {
        matches!(
            types[text].remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        ) && matches!(
            types[1 - text],
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date
                | DataType::DateTime(_)
        )
    })
}

impl DistinctKeys {
    const DIRECT_KEYS: u64 = 1 << 24;

    pub(in crate::ops) fn with_collations(types: &[DataType], collations: &[Collation]) -> Self {
        if let Some(keys) = crate::ops::distinct::CompactKeys::new(types, collations) {
            return Self::Compact(keys);
        }
        if let Some(text) = text_integer_position(types, collations) {
            return Self::TextInteger {
                text,
                values: Default::default(),
            };
        }
        Self::new(types)
    }

    pub(in crate::ops) fn new(types: &[DataType]) -> Self {
        if matches!(types, [DataType::Float32 | DataType::Float64]) {
            Self::Float(Default::default())
        } else if types == [DataType::UInt64] {
            Self::U64 {
                direct: Vec::new(),
                overflow: HashSet::new(),
            }
        } else {
            Self::Generic(HashSet::new())
        }
    }

    /** A populated bitmap word needs one load and one store on the hot path. */
    #[inline]
    fn insert_u64(
        direct: &mut Vec<u64>,
        overflow: &mut HashSet<u64>,
        key: u64,
        held: &mut Reservation,
    ) -> Result<bool> {
        let word = key / 64;
        if word < direct.len() as u64 {
            let bits = &mut direct[word as usize];
            let mask = 1_u64 << (key % 64);
            let fresh = *bits & mask == 0;
            *bits |= mask;
            return Ok(fresh);
        }
        Self::insert_outside_bitmap(direct, overflow, key, held)
    }

    fn insert_outside_bitmap(
        direct: &mut Vec<u64>,
        overflow: &mut HashSet<u64>,
        key: u64,
        held: &mut Reservation,
    ) -> Result<bool> {
        if key >= Self::DIRECT_KEYS {
            let previous = overflow.capacity();
            let inserted = overflow.insert(key);
            if overflow.capacity() != previous {
                held.grow(((overflow.capacity() - previous) * (size_of::<u64>() + 2)) as u64)?;
            }
            return Ok(inserted);
        }
        let word = key as usize / 64;
        let len = (word + 1).next_power_of_two();
        held.grow(((len - direct.len()) * size_of::<u64>()) as u64)?;
        direct.resize(len, 0);
        direct[word] = 1_u64 << (key % 64);
        Ok(true)
    }

    /** Set a whole run of consecutive new keys or skip one already represented.
     * Mixed ranges keep the ordinary row-level insertion order. */
    fn insert_run(
        column: &Column,
        direct: &mut Vec<u64>,
        held: &mut Reservation,
    ) -> Result<Option<bool>> {
        let Some((buffer, selection)) = column.buffer() else {
            return Ok(None);
        };
        let coordinator_columns::ColumnView::UInt64(values) = buffer.view().values else {
            return Ok(None);
        };
        let Some(values) = selection.contiguous(values) else {
            return Ok(None);
        };
        if values.len() < 64 {
            return Ok(None);
        }
        let first = values[0];
        let last = values[values.len() - 1];
        if last >= Self::DIRECT_KEYS
            || first.checked_add(values.len() as u64 - 1) != Some(last)
            || !values
                .iter()
                .enumerate()
                .all(|(i, &k)| k == first + i as u64)
        {
            return Ok(None);
        }
        let start = first as usize / 64;
        let end = last as usize / 64;
        let mask = |i| {
            let low = if i == start {
                u64::MAX << (first % 64)
            } else {
                u64::MAX
            };
            let high = if i == end {
                u64::MAX >> (63 - last % 64)
            } else {
                u64::MAX
            };
            low & high
        };
        let fresh = direct.get(start).is_none_or(|word| word & mask(start) == 0);
        for i in start..=end.min(direct.len().saturating_sub(1)) {
            let word = direct.get(i).copied().unwrap_or(0);
            if word & mask(i) != (if fresh { 0 } else { mask(i) }) {
                return Ok(None);
            }
        }
        if !fresh {
            return Ok((end < direct.len()).then_some(false));
        }
        if end >= direct.len() {
            let len = (end + 1).next_power_of_two();
            held.grow(((len - direct.len()) * size_of::<u64>()) as u64)?;
            direct.resize(len, 0);
        }
        for (offset, word) in direct[start..=end].iter_mut().enumerate() {
            *word |= mask(start + offset);
        }
        Ok(Some(true))
    }

    /** Insert one key when the caller has already read its typed value. */
    #[inline]
    pub(in crate::ops) fn insert_unsigned(
        &mut self,
        key: u64,
        held: &mut Reservation,
    ) -> Result<bool> {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        Self::insert_u64(direct, overflow, key, held)
    }

    /**
     * Insert a contiguous slice of non-null unsigned keys into the bitmap with one
     * pre-flight range check and resize per block instead of per-row bounds checks.
     *
     * # Errors
     *
     * Returns memory-limit errors if growing the bitmap or overflow set exceeds budget.
     */
    pub(in crate::ops) fn insert_unsigned_slice(
        &mut self,
        values: &[u64],
        held: &mut Reservation,
    ) -> Result<()> {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        let Some(&max_key) = values.iter().max() else {
            return Ok(());
        };
        if max_key < Self::DIRECT_KEYS {
            let need = (max_key as usize >> 6) + 1;
            if need > direct.len() {
                let target = need
                    .next_multiple_of(64)
                    .min((Self::DIRECT_KEYS as usize) >> 6);
                held.grow(((target - direct.len()) * size_of::<u64>()) as u64)?;
                direct.resize(target, 0);
            }
            let bits = direct.as_mut_slice();
            for &key in values {
                let word = (key >> 6) as usize;
                bits[word] |= 1u64 << (key & 63);
            }
            return Ok(());
        }
        for &key in values {
            Self::insert_u64(direct, overflow, key, held)?;
        }
        Ok(())
    }

    pub(in crate::ops) fn unsigned_cardinality(&self) -> usize {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        direct
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum::<usize>()
            + overflow.len()
    }

    /** Borrow the dense bitmap words and overflow set of an unsigned `DistinctKeys`. */
    pub(in crate::ops) fn unsigned_parts(&self) -> (&[u64], &HashSet<u64>) {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        (direct.as_slice(), overflow)
    }

    /** Count common keys without materializing the distinct intersection. */
    pub(in crate::ops) fn unsigned_overlap(&self, other: &Self) -> usize {
        let (
            Self::U64 {
                direct: a,
                overflow: left,
            },
            Self::U64 {
                direct: b,
                overflow: right,
            },
        ) = (self, other)
        else {
            unreachable!("unsigned distinct state")
        };
        a.iter()
            .zip(b)
            .map(|(&x, &y)| (x & y).count_ones() as usize)
            .sum::<usize>()
            + left.intersection(right).count()
    }

    #[inline]
    pub(in crate::ops) fn contains_unsigned(&self, key: u64) -> bool {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        if key >= Self::DIRECT_KEYS {
            return overflow.contains(&key);
        }
        direct
            .get(key as usize / 64)
            .is_some_and(|&word| word & (1 << (key % 64)) != 0)
    }

    /** Consume one right-hand key after its first match in a distinct intersection. */
    #[inline]
    pub(in crate::ops) fn take_unsigned(&mut self, key: u64) -> bool {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        if key >= Self::DIRECT_KEYS {
            return overflow.remove(&key);
        }
        let Some(word) = direct.get_mut(key as usize / 64) else {
            return false;
        };
        let bit = 1u64 << (key % 64);
        let present = *word & bit != 0;
        *word &= !bit;
        present
    }

    /** Merge storage already reserved by the two partial aggregations. */
    pub(in crate::ops) fn union_unsigned(&mut self, other: Self) {
        let Self::U64 { direct, overflow } = self else {
            unreachable!("unsigned distinct state")
        };
        let Self::U64 {
            direct: mut words,
            overflow: mut extra,
        } = other
        else {
            unreachable!("unsigned distinct state")
        };
        if words.len() > direct.len() {
            std::mem::swap(direct, &mut words);
        }
        for (target, source) in direct.iter_mut().zip(words) {
            *target |= source;
        }
        if extra.len() > overflow.len() {
            std::mem::swap(overflow, &mut extra);
        }
        overflow.extend(extra);
    }

    pub(in crate::ops) fn insert_row(
        &mut self,
        row: &Row,
        collations: &[Collation],
        held: &mut Reservation,
    ) -> Result<bool> {
        match self {
            Self::Compact(keys) => keys.insert_row(row, held),
            Self::Float(keys) => {
                let old = keys.bytes();
                let fresh = keys.insert(row[0].as_f64().expect("float key"));
                if keys.bytes() > old {
                    held.grow((keys.bytes() - old) as u64)?;
                }
                Ok(fresh)
            }
            Self::TextInteger { text, values } => {
                let key = row[*text]
                    .as_bytes()
                    .ok_or_else(|| Error::internal("binary distinct key is missing"))?;
                let id = row[1 - *text]
                    .as_u64()
                    .ok_or_else(|| Error::internal("unsigned distinct key is missing"))?;
                let label = values.label(key, held)?;
                values.insert(id, label, held)
            }
            Self::U64 { direct, overflow } => {
                let key = row[0].as_u64().ok_or_else(|| {
                    Error::internal("an unsigned distinct key has no integer value")
                })?;
                Self::insert_u64(direct, overflow, key, held)
            }
            Self::Generic(seen) => {
                let key = row
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(position, value)| {
                        BlockKey::from_value(
                            value,
                            collations
                                .get(position)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                    })
                    .collect::<Vec<_>>();
                let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                if seen.insert(key) {
                    held.grow(bytes)?;
                    return Ok(true);
                }
                Ok(false)
            }
        }
    }

    /** The ordered reader owns the final set. Skip the local hash table when
     * sampled keys are mostly unique and a second table would remove few rows. */
    pub(super) fn useful_partial(&self, block: &Block) -> Result<bool> {
        const SAMPLE: usize = 64;
        if block.rows() < SAMPLE * 4 || !matches!(self, Self::TextInteger { .. } | Self::Float(_)) {
            return Ok(true);
        }
        let mut sample = [0u64; SAMPLE];
        let stride = block.rows() / SAMPLE;
        match self {
            Self::Float(_) => {
                let column = block.column(0)?;
                for (position, key) in sample.iter_mut().enumerate() {
                    *key = crate::ops::distinct::float_bits(
                        column.as_f64(position * stride).expect("float key"),
                    );
                }
            }
            Self::TextInteger { text, .. } => {
                let numbers = block.column(1 - *text)?;
                for (position, key) in sample.iter_mut().enumerate() {
                    *key = numbers
                        .as_u64(position * stride)
                        .expect("unsigned distinct key");
                }
            }
            _ => unreachable!(),
        }
        sample.sort_unstable();
        Ok(sample.windows(2).filter(|pair| pair[0] == pair[1]).count() >= SAMPLE / 8)
    }

    pub(in crate::ops) fn insert_block(
        &mut self,
        block: Block,
        collations: &[Collation],
        held: &mut Reservation,
    ) -> Result<Block> {
        match self {
            Self::Compact(keys) => keys.insert_block(block, held),
            Self::Float(keys) => {
                let column = block.column(0)?;
                let old = keys.bytes();
                keys.prepare(column, held);
                use coordinator_columns::ColumnView;
                let native =
                    column
                        .buffer()
                        .and_then(|(buffer, selection)| match buffer.view().values {
                            ColumnView::Float32(v) => selection
                                .contiguous(v)
                                .map(|v| keys.select(v.iter().copied().map(f64::from))),
                            ColumnView::Float64(v) => selection
                                .contiguous(v)
                                .map(|v| keys.select(v.iter().copied())),
                            _ => None,
                        });
                let keep = native.unwrap_or_else(|| {
                    keys.select((0..block.rows()).map(|row| column.as_f64(row).expect("float key")))
                });
                let new = keys.bytes();
                if new > old {
                    held.grow((new - old) as u64)?;
                } else if new < old {
                    held.shrink((old - new) as u64);
                }
                if keep.len() == block.rows() {
                    Ok(block)
                } else {
                    block.selected(coordinator_columns::RowSelection::indices(keep))
                }
            }
            Self::TextInteger { text, values } => {
                let keys = block.column(*text)?;
                let numbers = block.column(1 - *text)?;
                values.prepare(numbers, held)?;
                let codes = keys.map_string_cycles(|_, bytes| values.label(bytes, held))?;
                if codes.is_some() && values.covers_block(numbers) {
                    return block.selected(coordinator_columns::RowSelection::range(0..0));
                }
                let mut retained = Vec::with_capacity(block.rows());
                {
                    let read = keys.string_reader();
                    crate::ops::aggregate::for_each_u64(numbers, |row, id| {
                        let label = match &codes {
                            Some(codes) => codes[row],
                            None => values.label(read(row).expect("binary distinct key"), held)?,
                        };
                        if values.insert(id, label, held)? {
                            retained.push(row as u32);
                        }
                        Ok(())
                    })?;
                }
                if retained.len() == block.rows() {
                    Ok(block)
                } else {
                    block.selected(coordinator_columns::RowSelection::indices(retained))
                }
            }
            Self::U64 { direct, overflow } => {
                let column = block.column(0)?;
                if let Some(fresh) = Self::insert_run(column, direct, held)? {
                    return if fresh {
                        Ok(block)
                    } else {
                        block.selected(coordinator_columns::RowSelection::range(0..0))
                    };
                }
                let mut retained = Vec::with_capacity(block.rows());
                crate::ops::aggregate::for_each_u64(column, |row, key| {
                    if Self::insert_u64(direct, overflow, key, held)? {
                        retained.push(row as u32);
                    }
                    Ok(())
                })?;
                if retained.len() == block.rows() {
                    return Ok(block);
                }
                block.selected(coordinator_columns::RowSelection::indices(retained))
            }
            Self::Generic(seen) => {
                let mut retained = Vec::with_capacity(block.rows());
                for row in 0..block.rows() {
                    let key = (0..block.schema().len())
                        .map(|register| match block.column(register) {
                            Ok(column) => column_key(
                                column,
                                row,
                                collations
                                    .get(register)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            ),
                            Err(_) => BlockKey::Null,
                        })
                        .collect::<Vec<_>>();
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if seen.insert(key) {
                        held.grow(bytes)?;
                        retained.push(row as u32);
                    }
                }
                block.selected(coordinator_columns::RowSelection::indices(retained))
            }
        }
    }
}
