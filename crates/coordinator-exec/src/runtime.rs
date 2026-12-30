use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use coordinator_columns::{Block, Column, ColumnBuffer};
use coordinator_plan::RuntimeFilterConsumer;
use coordinator_storage::{
    Bm25GlobalStats, RuntimeFilter, RuntimeFilterBinding, RuntimeFilterData,
};
use coordinator_system::{
    ClientInfo, ConnectionSource, NodeSource, ProcessList, QueryCancellation, QueryGuard, QueryId,
    QueryInfo, QueryStatus, SystemProcess,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value, value_bytes};

use crate::corr_key::CorrCell;
use crate::keys::CellKey;
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::profile::QueryProfiler;
use crate::settings::QuerySettings;
use crate::spill::SpillManager;

const DEFAULT_SEED: u64 = 0x2545_F491_4F6C_DD1D;

/**
 * The maximum number of distinct `(subquery-id, correlation-key)` entries the
 * [correlated-subquery cache](Runtime::correlated_subquery_cache) holds in TOTAL before it
 * stops accepting NEW keys within a statement. A tunable bound so peak memory stays bounded
 * even when the correlating outer columns are high-cardinality (peak RSS matters here):
 * once the cache is full, a miss simply re-runs the subquery, as an unmemoized correlated
 * subquery does, rather than growing the map without limit. 65,536 entries is generous for
 * the low-cardinality correlation this optimization targets (~tens of distinct keys) while
 * capping a pathological case.
 */
const CORRELATED_CACHE_CAP: usize = 65_536;

type FastSet<T> = hashbrown::HashSet<T, foldhash::fast::FixedState>;

/** A prepared IN set with a primitive fast path and canonical values for every other type. */
#[derive(Debug)]
pub(crate) enum InSet {
    U64(FastSet<u64>, Option<IntegerMembership>),
    Generic(FastSet<CellKey>),
}

#[derive(Debug)]
pub(crate) enum IntegerMembership {
    Stride { first: u64, span: u64, mask: u64 },
    Bitmap { first: u64, words: Vec<u64> },
}

impl IntegerMembership {
    fn in_stride(key: u64, first: u64, span: u64, mask: u64) -> bool {
        let offset = key.wrapping_sub(first);
        (offset <= span) & (offset & mask == 0)
    }

    fn in_bitmap(key: u64, first: u64, words: &[u64]) -> bool {
        let offset = key.wrapping_sub(first);
        words
            .get((offset / 64) as usize)
            .is_some_and(|word| word & (1 << (offset % 64)) != 0)
    }

    fn contains(&self, key: u64) -> bool {
        match self {
            Self::Stride { first, span, mask } => Self::in_stride(key, *first, *span, *mask),
            Self::Bitmap { first, words } => Self::in_bitmap(key, *first, words),
        }
    }
}

impl Default for InSet {
    fn default() -> Self {
        Self::Generic(FastSet::default())
    }
}

impl InSet {
    pub(crate) fn u64() -> Self {
        Self::U64(FastSet::default(), None)
    }

    pub(crate) fn from_u64_set(values: FastSet<u64>) -> Self {
        Self::U64(values, None)
    }

    /**
     * Merge another partial [`InSet`] into `self`, reserving only newly added keys.
     *
     * # Errors
     *
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - growing the merged set exceeds the statement budget.
     */
    pub(crate) fn merge_from(&mut self, other: Self, held: &mut Reservation) -> Result<()> {
        match (self, other) {
            (Self::U64(dst, bits), Self::U64(src, _)) => {
                *bits = None;
                let before = dst.len();
                if dst.len() < src.len() {
                    let mut big = src;
                    big.extend(dst.drain());
                    *dst = big;
                } else {
                    dst.extend(src);
                }
                let added = dst.len().saturating_sub(before);
                if added > 0 {
                    held.grow((added * size_of::<u64>()) as u64)?;
                }
                Ok(())
            }
            (this, Self::U64(src, _)) => {
                for key in src {
                    let v = Value::UInt64(key);
                    if !this.contains(&v) {
                        held.grow(value_bytes(&v) as u64)?;
                        this.insert(v);
                    }
                }
                Ok(())
            }
            (this, Self::Generic(src)) => {
                for key in src {
                    if !this.contains(&key) {
                        held.grow(value_bytes(&key) as u64)?;
                        this.insert(key);
                    }
                }
                Ok(())
            }
        }
    }

    pub(crate) fn insert(&mut self, key: CellKey) {
        match (self, key) {
            (Self::U64(values, bits), Value::UInt64(key)) => {
                *bits = None;
                values.insert(key);
            }
            (Self::Generic(values), key) => {
                values.insert(key);
            }
            (this @ Self::U64(..), key) => {
                let Self::U64(values, _) = std::mem::take(this) else {
                    unreachable!()
                };
                let mut generic = FastSet::default();
                generic.extend(values.into_iter().map(Value::UInt64));
                generic.insert(key);
                *this = Self::Generic(generic);
            }
        }
    }

    pub(crate) fn contains(&self, key: &CellKey) -> bool {
        match (self, key) {
            (Self::U64(values, _), Value::UInt64(key)) => values.contains(key),
            (Self::U64(..), _) => false,
            (Self::Generic(values), key) => values.contains(key),
        }
    }

    /** Recognize complete power-of-two strides. Other bounded sets use a bitmap
     * when it costs less than the candidate hash table. */
    pub(crate) fn prepare_bitmap(&mut self, held: &mut Reservation) -> Result<()> {
        let Self::U64(values, bitmap) = self else {
            return Ok(());
        };
        let (Some(&min), Some(&max)) = (values.iter().min(), values.iter().max()) else {
            return Ok(());
        };
        let span = max - min;
        let intervals = values.len() as u64 - 1;
        let stride = span.checked_div(intervals).unwrap_or(1);
        if stride.is_power_of_two()
            && stride * intervals == span
            && (stride == 1 || values.iter().all(|v| (v - min) & (stride - 1) == 0))
        {
            // The distinct key count equals the number of positions on this stride.
            *bitmap = Some(IntegerMembership::Stride {
                first: min,
                span,
                mask: stride - 1,
            });
            return Ok(());
        }
        let words = span / 64 + 1;
        if words > values.len() as u64 {
            return Ok(());
        }
        held.grow(words * 8)?;
        let mut bits = vec![0u64; words as usize];
        for &v in values.iter() {
            let offset = v - min;
            bits[(offset / 64) as usize] |= 1 << (offset % 64);
        }
        *bitmap = Some(IntegerMembership::Bitmap {
            first: min,
            words: bits,
        });
        Ok(())
    }

    /** Visit matches in input order. A join can collect row positions directly,
     * while an IN expression writes a byte per row. NULL never matches a build key. */
    pub(crate) fn visit_membership(
        &self,
        column: &Column,
        negated: bool,
        mut visit: impl FnMut(usize, bool),
    ) -> Option<()> {
        use coordinator_columns::ColumnView;
        let Self::U64(set, bitmap) = self else {
            return None;
        };
        let (buffer, selection) = column.buffer()?;
        let view = buffer.view();
        let ColumnView::UInt64(values) = view.values else {
            return None;
        };

        fn probe(
            values: &[u64],
            selection: &coordinator_columns::RowSelection,
            nulls: Option<&[u8]>,
            negated: bool,
            contains: impl Fn(u64) -> bool,
            visit: &mut impl FnMut(usize, bool),
        ) {
            if nulls.is_none()
                && let Some(dense) = selection.contiguous(values)
            {
                for (i, &key) in dense.iter().enumerate() {
                    visit(i, contains(key) != negated);
                }
            } else {
                for i in 0..selection.len(values.len()) {
                    let at = selection.source_row(i);
                    let matched = nulls.is_none_or(|flags| flags[at] == 0) && contains(values[at]);
                    visit(i, matched != negated);
                }
            }
        }

        match bitmap {
            Some(IntegerMembership::Stride { first, span, mask }) => probe(
                values,
                selection,
                view.nulls,
                negated,
                |key| IntegerMembership::in_stride(key, *first, *span, *mask),
                &mut visit,
            ),
            Some(IntegerMembership::Bitmap { first, words }) => probe(
                values,
                selection,
                view.nulls,
                negated,
                |key| IntegerMembership::in_bitmap(key, *first, words),
                &mut visit,
            ),
            None => probe(
                values,
                selection,
                view.nulls,
                negated,
                |key| set.contains(&key),
                &mut visit,
            ),
        }
        Some(())
    }

    fn dense_stride<'a>(&self, column: &'a Column) -> Option<(&'a [u64], u64, u64, u64)> {
        if let Self::U64(_, Some(IntegerMembership::Stride { first, span, mask })) = self
            && let Some((buffer, selection)) = column.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let coordinator_columns::ColumnView::UInt64(values) = view.values
            && let Some(keys) = selection.contiguous(values)
        {
            return Some((keys, *first, *span, *mask));
        }
        None
    }

    /** Append matching positions in input order, skipping eight nonmatching keys at once. */
    pub(crate) fn stride_rows(
        &self,
        column: &Column,
        negated: bool,
        rows: &mut Vec<u32>,
    ) -> Option<()> {
        let (keys, first, span, mask) = self.dense_stride(column)?;
        let matches = |key| IntegerMembership::in_stride(key, first, span, mask) != negated;
        let (chunks, tail) = keys.as_chunks::<8>();
        for (i, chunk) in chunks.iter().enumerate() {
            let mut flags = u64::from_le_bytes(chunk.map(|key| u8::from(matches(key))));
            while flags != 0 {
                rows.push((i * 8) as u32 + flags.trailing_zeros() / 8);
                flags &= flags - 1;
            }
        }
        let base = (8 * chunks.len()) as u32;
        rows.extend(
            tail.iter()
                .enumerate()
                .filter_map(|(i, &key)| matches(key).then_some(base + i as u32)),
        );
        Some(())
    }

    pub(crate) fn membership_mask(&self, column: &Column, negated: bool) -> Option<Vec<u8>> {
        if let Some((keys, first, span, mask)) = self.dense_stride(column) {
            return Some(
                keys.iter()
                    .map(|&key| {
                        u8::from(IntegerMembership::in_stride(key, first, span, mask) != negated)
                    })
                    .collect(),
            );
        }
        let mut mask = Vec::with_capacity(column.len());
        self.visit_membership(column, negated, |_, keep| mask.push(u8::from(keep)))?;
        Some(mask)
    }

    pub(crate) fn contains_column(&self, column: &Column, row: usize) -> Option<bool> {
        match self {
            Self::U64(_, Some(membership)) => {
                Some(column.as_u64(row).is_some_and(|v| membership.contains(v)))
            }
            Self::U64(values, None) => {
                Some(column.as_u64(row).is_some_and(|key| values.contains(&key)))
            }
            Self::Generic(_) => None,
        }
    }
}

/** Composite membership keeps binary text and integer pairs in borrowed-probe tables. */
/** Compact bitmask + sparse fallback set for binary `(text, unsigned)` row-IN subqueries. */
#[derive(Debug)]
pub(crate) struct TextIntRowSet {
    short_labels: hashbrown::HashMap<u128, usize>,
    labels: hashbrown::HashMap<Box<[u8]>, usize>,
    label_list: Vec<Box<[u8]>>,
    /** Direct-mapped 128-slot L1 cache for short (<= 15 byte) labels; sentinel key is `u128::MAX`. */
    fast_cache: Box<[(u128, u16); 128]>,
    /** True when every label in the set lives in `fast_cache` with zero slot collisions. */
    cache_complete: bool,
    dense: Option<(u64, Vec<u64>)>,
    sparse: hashbrown::HashSet<(u64, usize)>,
}

impl Default for TextIntRowSet {
    fn default() -> Self {
        Self {
            short_labels: hashbrown::HashMap::new(),
            labels: hashbrown::HashMap::new(),
            label_list: Vec::new(),
            fast_cache: Box::new([(u128::MAX, u16::MAX); 128]),
            cache_complete: false,
            dense: None,
            sparse: hashbrown::HashSet::new(),
        }
    }
}

impl TextIntRowSet {
    #[inline]
    fn short_label(name: &[u8]) -> Option<u128> {
        if name.len() > 15 {
            return None;
        }
        let mut bytes = [0u8; 16];
        bytes[0] = name.len() as u8;
        bytes[1..1 + name.len()].copy_from_slice(name);
        Some(u128::from_ne_bytes(bytes))
    }

    #[inline]
    fn cache_slot(key: u128) -> usize {
        let mix = ((key as u64) ^ ((key >> 64) as u64)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (mix >> 57) as usize
    }

    #[inline]
    fn lookup_label(&self, name: &[u8]) -> Option<usize> {
        if let Some(key) = Self::short_label(name) {
            let (cached_key, cached_id) = self.fast_cache[Self::cache_slot(key)];
            if cached_key == key {
                return Some(usize::from(cached_id));
            }
            if self.cache_complete {
                return None;
            }
            return self.short_labels.get(&key).copied();
        }
        self.labels.get(name).copied()
    }

    fn finalize_cache(&mut self) {
        self.fast_cache.fill((u128::MAX, u16::MAX));
        let mut complete = self.labels.is_empty() && self.short_labels.len() <= 128;
        for (&key, &id) in &self.short_labels {
            if id >= usize::from(u16::MAX) {
                complete = false;
                continue;
            }
            let slot = Self::cache_slot(key);
            if self.fast_cache[slot].0 != u128::MAX {
                complete = false;
            } else {
                self.fast_cache[slot] = (key, id as u16);
            }
        }
        self.cache_complete = complete;
    }

    fn intern_label(&mut self, name: &[u8], held: &mut Reservation) -> Result<usize> {
        let next_id = self.label_list.len();
        if let Some(key) = Self::short_label(name) {
            let slot = Self::cache_slot(key);
            let (cached_key, cached_id) = self.fast_cache[slot];
            if cached_key == key {
                return Ok(usize::from(cached_id));
            }
            if let Some(&id) = self.short_labels.get(&key) {
                if id < usize::from(u16::MAX) {
                    self.fast_cache[slot] = (key, id as u16);
                }
                return Ok(id);
            }
            let old = self.short_labels.capacity();
            self.short_labels.insert(key, next_id);
            let growth = self.short_labels.capacity() - old;
            if growth != 0 {
                held.grow((growth * (size_of::<(u128, usize)>() + 1)) as u64)?;
            }
            held.grow((name.len() + size_of::<Box<[u8]>>()) as u64)?;
            self.label_list.push(Box::from(name));
            if next_id < usize::from(u16::MAX) {
                self.fast_cache[slot] = (key, next_id as u16);
            }
            self.cache_complete = false;
            return Ok(next_id);
        }
        if let Some(&id) = self.labels.get(name) {
            return Ok(id);
        }
        held.grow(
            (name.len() * 2 + size_of::<(Box<[u8]>, usize)>() + size_of::<Box<[u8]>>() + 1) as u64,
        )?;
        let owned: Box<[u8]> = Box::from(name);
        self.label_list.push(owned.clone());
        self.labels.insert(owned, next_id);
        self.cache_complete = false;
        Ok(next_id)
    }

    pub(crate) fn merge_from(&mut self, mut other: Self, held: &mut Reservation) -> Result<()> {
        if other.label_list.is_empty() {
            return Ok(());
        }
        if self.label_list.is_empty() {
            *self = other;
            return Ok(());
        }
        let mut label_map = Vec::with_capacity(other.label_list.len());
        for label in &other.label_list {
            label_map.push(self.intern_label(label, held)?);
        }
        let identity = label_map.iter().enumerate().all(|(i, &m)| i == m);
        if let Some((o_base, o_words)) = other.dense.take() {
            if let Some((base, words)) = &mut self.dense
                && identity
                && *base == o_base
                && words.len() == o_words.len()
            {
                for (dst, src) in words.iter_mut().zip(o_words) {
                    *dst |= src;
                }
            } else {
                for (off, mut word) in o_words.into_iter().enumerate() {
                    let id = o_base + off as u64;
                    while word != 0 {
                        let bit = word.trailing_zeros() as usize;
                        self.insert_pair(id, label_map[bit], held)?;
                        word &= word - 1;
                    }
                }
            }
        }
        for (id, o_label) in other.sparse.drain() {
            self.insert_pair(id, label_map[o_label], held)?;
        }
        Ok(())
    }

    fn prepare_dense(&mut self, numbers: &Column, held: &mut Reservation) -> Result<()> {
        if self.dense.is_some() || !self.sparse.is_empty() || numbers.len() < 32 {
            return Ok(());
        }
        let mut lo = u64::MAX;
        let mut hi = 0u64;
        for row in 0..numbers.len() {
            if let Some(id) = numbers.as_u64(row) {
                lo = lo.min(id);
                hi = hi.max(id);
            }
        }
        if lo > hi {
            return Ok(());
        }
        let span = hi - lo;
        if span < 262_144 && span < (numbers.len() as u64).saturating_mul(32).max(16_384) {
            held.grow((span + 1) * size_of::<u64>() as u64)?;
            self.dense = Some((lo, vec![0u64; span as usize + 1]));
        }
        Ok(())
    }

    #[inline]
    fn insert_pair(&mut self, id: u64, label: usize, held: &mut Reservation) -> Result<()> {
        if label < 64
            && let Some((base, words)) = &mut self.dense
            && let Some(idx) = id.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
            && let Some(word) = words.get_mut(idx)
        {
            *word |= 1u64 << label;
            return Ok(());
        }
        let before = self.sparse.capacity();
        self.sparse.insert((id, label));
        if self.sparse.capacity() > before {
            held.grow(
                ((self.sparse.capacity() - before) * (size_of::<(u64, usize)>() + 1)) as u64,
            )?;
        }
        Ok(())
    }

    #[inline]
    fn contains_pair(&self, id: u64, label: usize) -> bool {
        if label < 64
            && let Some((base, words)) = &self.dense
            && let Some(word) = id
                .checked_sub(*base)
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| words.get(i))
        {
            return (word & (1u64 << label)) != 0;
        }
        self.sparse.contains(&(id, label))
    }

    pub(crate) fn insert_block(
        &mut self,
        strings: &Column,
        numbers: &Column,
        held: &mut Reservation,
    ) -> Result<()> {
        let n = numbers.len();
        if n == 0 {
            return Ok(());
        }
        let nullable = strings.data_type().holds_null() || numbers.data_type().holds_null();
        if !nullable {
            self.prepare_dense(numbers, held)?;
            let ids = strings.map_string_cycles(|_, bytes| self.intern_label(bytes, held))?;
            let read = strings.string_reader();
            if let Some(ids) = ids {
                crate::ops::aggregate::for_each_u64(numbers, |row, id| {
                    self.insert_pair(id, ids[row], held)
                })?;
            } else {
                crate::ops::aggregate::for_each_u64(numbers, |row, id| {
                    let bytes = read(row)
                        .ok_or_else(|| coordinator_types::Error::internal("expected string key"))?;
                    let label = self.intern_label(bytes, held)?;
                    self.insert_pair(id, label, held)
                })?;
            }
            return Ok(());
        }
        for row in 0..n {
            if strings.is_null(row) || numbers.is_null(row) {
                continue;
            }
            if let (Some(id), Some(bytes)) = (numbers.as_u64(row), strings.as_bytes(row)) {
                let label = self.intern_label(bytes, held)?;
                self.insert_pair(id, label, held)?;
            }
        }
        Ok(())
    }

    /**
     * Count distinct `(id, label)` pairs in `self` that are (`!anti`) or are not (`anti`)
     * present in `other`, returning total matches across all labels.
     */
    pub(crate) fn count_set_op(&self, other: &Self, anti: bool) -> u64 {
        self.count_set_op_by_label(other, anti)
            .into_iter()
            .map(|(_, count)| count)
            .sum()
    }

    /**
     * Count distinct `(id, label)` pairs in `self` that are (`!anti`) or are not (`anti`)
     * present in `other`, grouped by each label with at least one surviving pair.
     */
    pub(crate) fn count_set_op_by_label(&self, other: &Self, anti: bool) -> Vec<(Box<[u8]>, u64)> {
        let num_labels = self.label_list.len();
        if num_labels == 0 {
            return Vec::new();
        }
        let other_label_of: Vec<Option<usize>> = self
            .label_list
            .iter()
            .map(|label| other.lookup_label(label))
            .collect();
        let mut counts = vec![0u64; num_labels];
        if let Some((base, words)) = &self.dense {
            for (idx, &word) in words.iter().enumerate() {
                if word == 0 {
                    continue;
                }
                let id = *base + idx as u64;
                let mut bits = word;
                while bits != 0 {
                    let l = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    let matched = other_label_of[l].is_some_and(|ol| other.contains_pair(id, ol));
                    if matched != anti {
                        counts[l] += 1;
                    }
                }
            }
        }
        for &(id, l) in &self.sparse {
            let matched = other_label_of[l].is_some_and(|ol| other.contains_pair(id, ol));
            if matched != anti {
                counts[l] += 1;
            }
        }
        self.label_list
            .iter()
            .zip(counts)
            .filter(|&(_, c)| c > 0)
            .map(|(label, c)| (label.clone(), c))
            .collect()
    }
}

#[derive(Debug)]
pub(crate) enum RowSet {
    TextInteger { text: usize, values: TextIntRowSet },
    Generic(HashSet<Vec<CellKey>>),
}

impl RowSet {
    pub(crate) fn new(key: &coordinator_plan::InSetKey) -> Self {
        if key.collations == [coordinator_types::Collation::Binary; 2] {
            for text in 0..2 {
                let integer = key.casters[1 - text].result_type().base();
                if key.casters[text].result_type().base() == &DataType::String
                    && matches!(
                        integer,
                        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                    )
                {
                    return Self::TextInteger {
                        text,
                        values: TextIntRowSet::default(),
                    };
                }
            }
        }
        Self::Generic(HashSet::new())
    }

    pub(crate) fn is_text_integer(&self) -> bool {
        matches!(self, Self::TextInteger { .. })
    }

    pub(crate) fn merge_from(&mut self, other: Self, held: &mut Reservation) -> Result<()> {
        match (self, other) {
            (
                Self::TextInteger { text, values },
                Self::TextInteger {
                    text: o_text,
                    values: o_values,
                },
            ) if *text == o_text => values.merge_from(o_values, held),
            _ => Err(coordinator_types::Error::internal(
                "cannot merge mismatched RowSet variants",
            )),
        }
    }

    pub(crate) fn finalize_cache(&mut self) {
        if let Self::TextInteger { values, .. } = self {
            values.finalize_cache();
        }
    }

    pub(crate) fn insert_block(&mut self, block: &Block, held: &mut Reservation) -> Result<()> {
        let Self::TextInteger { text, values } = self else {
            return Err(coordinator_types::Error::internal(
                "block insert only supported for TextInteger RowSet",
            ));
        };
        let strings = block.column(*text)?;
        let numbers = block.column(1 - *text)?;
        values.insert_block(strings, numbers, held)
    }

    pub(crate) fn insert(&mut self, key: Vec<CellKey>, held: &mut Reservation) -> Result<()> {
        match self {
            Self::TextInteger { text, values } => {
                let id = key[1 - *text]
                    .as_u64()
                    .expect("converted unsigned candidate");
                let bytes = key[*text].as_bytes().expect("converted text candidate");
                let label = values.intern_label(bytes, held)?;
                values.insert_pair(id, label, held)
            }
            Self::Generic(set) => {
                if !set.contains(&key) {
                    held.grow(crate::memory::row_bytes(&key))?;
                    set.insert(key);
                }
                Ok(())
            }
        }
    }

    pub(crate) fn contains(&self, probe: &[CellKey]) -> bool {
        match self {
            Self::TextInteger { text, values } => probe[1 - *text]
                .as_u64()
                .zip(probe[*text].as_bytes().and_then(|b| values.lookup_label(b)))
                .is_some_and(|(id, label)| values.contains_pair(id, label)),
            Self::Generic(set) => set.contains(probe),
        }
    }

    pub(crate) fn probe(
        &self,
        columns: &[Column],
        negated: bool,
        result: &DataType,
    ) -> Result<Option<Column>> {
        let Self::TextInteger { text, values } = self else {
            return Ok(None);
        };
        let ids = &columns[1 - *text];
        let strings = &columns[*text];
        let n = ids.len();
        let nullable = ids.data_type().holds_null() || strings.data_type().holds_null();
        let mut bytes = Vec::with_capacity(n);
        if !nullable {
            let label_ids = strings.map_string_cycles(|_, s| Ok(values.lookup_label(s)))?;
            let read = strings.string_reader();
            if let Some(label_ids) = label_ids {
                if let Some((base, words)) = &values.dense
                    && values.sparse.is_empty()
                    && let Some((buf, sel)) = ids.buffer()
                    && buf.view().nulls.is_none()
                    && let coordinator_columns::ColumnView::UInt64(slice) = buf.view().values
                    && let Some(dense_ids) = sel.contiguous(slice)
                {
                    let base = *base;
                    let len = words.len() as u64;
                    let hit = u8::from(!negated);
                    let miss = u8::from(negated);
                    for (&id, &label) in dense_ids.iter().zip(&label_ids) {
                        let off = id.wrapping_sub(base);
                        let found = label.is_some_and(|l| {
                            l < 64 && off < len && (words[off as usize] & (1u64 << l)) != 0
                        });
                        bytes.push(if found { hit } else { miss });
                    }
                } else {
                    crate::ops::aggregate::for_each_u64(ids, |row, id| {
                        let found = label_ids[row].is_some_and(|l| values.contains_pair(id, l));
                        bytes.push(u8::from(found != negated));
                        Ok(())
                    })?;
                }
            } else if let Some((base, words)) = &values.dense
                && values.sparse.is_empty()
                && let Some((id_buf, id_sel)) = ids.buffer()
                && id_buf.view().nulls.is_none()
                && let coordinator_columns::ColumnView::UInt64(id_vals) = id_buf.view().values
                && let Some((str_buf, str_sel)) = strings.buffer()
                && str_buf.view().nulls.is_none()
                && let coordinator_columns::ColumnView::Strings {
                    ends: str_ends,
                    bytes: str_bytes,
                } = str_buf.view().values
            {
                let base = *base;
                let len = words.len() as u64;
                let hit = u8::from(!negated);
                let miss = u8::from(negated);
                for row in 0..n {
                    let s_row = str_sel.source_row(row);
                    let start = if s_row == 0 {
                        0
                    } else {
                        str_ends.end(s_row - 1)
                    };
                    let s = &str_bytes[start..str_ends.end(s_row)];
                    let id = id_vals[id_sel.source_row(row)];
                    let off = id.wrapping_sub(base);
                    let found = off < len
                        && values
                            .lookup_label(s)
                            .is_some_and(|l| l < 64 && (words[off as usize] & (1u64 << l)) != 0);
                    bytes.push(if found { hit } else { miss });
                }
            } else {
                crate::ops::aggregate::for_each_u64(ids, |row, id| {
                    let found = read(row)
                        .and_then(|s| values.lookup_label(s))
                        .is_some_and(|l| values.contains_pair(id, l));
                    bytes.push(u8::from(found != negated));
                    Ok(())
                })?;
            }
        } else {
            for row in 0..n {
                let found = !ids.is_null(row)
                    && !strings.is_null(row)
                    && ids
                        .as_u64(row)
                        .zip(strings.as_bytes(row).and_then(|s| values.lookup_label(s)))
                        .is_some_and(|(id, l)| values.contains_pair(id, l));
                bytes.push(u8::from(found != negated));
            }
        }
        let buffer = if *result == DataType::UInt8 {
            ColumnBuffer::from_u8(result, bytes)?
        } else {
            let mut output = ColumnBuffer::new(result);
            output.reserve(bytes.len());
            for v in bytes {
                output.push_u64(v.into())?;
            }
            output
        };
        Ok(Some(Column::new(Arc::new(buffer))))
    }
}

#[derive(Debug)]
pub(crate) enum CachedSubquery {
    /** A scalar subquery's value: the first column of the first row, or NULL if empty. */
    Scalar(Value),

    /** An `EXISTS` subquery's truth: whether the subplan yields at least one row. */
    Exists(bool),
    /**
     * An `IN (subquery)` candidate set, materialized once for O(1) membership probes:
     * the key ([`cell_key`](crate::keys::cell_key)) of each candidate converted to the
     * subject's type, without the NULLs, which the engine's `IN` ignores.
     */
    InSet(Arc<InSet>),
    /**
     * A row-value `(a, …) IN (subquery)` candidate set, materialized once: the keys of
     * each candidate row converted to the subject's element types, without the rows that
     * hold a NULL, which match no subject.
     */
    InRowSet(Arc<RowSet>),
}

/**
 * A cached subquery result with the memory it takes against the statement's budget. The
 * memory is given back when the entry is dropped: the statement ends, the caches are
 * cleared or restored, a recursive CTE forgets the result, or a newer result replaces it.
 */
#[derive(Debug)]
struct CacheEntry {
    /** The result. */
    result: CachedSubquery,
    /**
     * The memory the result takes (with its key, in the correlated memo). Only held, for
     * its release on drop.
     */
    _held: Reservation,
}

enum RecursiveFrame {
    Rows(Vec<Row>),
    Block(Block),
}

/** Blocks shared by the readers of a materialized CTE within one statement. */
pub(crate) struct MaterializedBlocks {
    pub blocks: VecDeque<Block>,
    pub _held: Reservation,
}

/** Immutable session metadata snapshotted once per statement for parallel worker contexts. */
#[derive(Clone)]
pub(crate) struct WorkerSession {
    pub database: Arc<str>,
    pub user: Arc<str>,
    pub current_roles: Arc<[String]>,
    pub uptime_seconds: u64,
    pub connection_id: u128,
}

/**
 * Statement-scoped, thread-safe registry mapping planner-assigned runtime filter IDs to
 * shared lock-free [`RuntimeFilter`] instances.
 *
 * Join build operators register, publish (`Ready`), or bypass (`Bypassed`) filters strictly
 * before opening probe-side scans; scan operators (both serial and parallel morsels) resolve
 * all `Ready` filters into [`RuntimeFilterBinding`]s and skip any `Pending` or `Bypassed`
 * entries to preserve zero false negatives.
 */
#[derive(Debug, Default)]
pub struct RuntimeFilterRegistry {
    filters: RwLock<HashMap<u32, Arc<RuntimeFilter>>>,
}

impl RuntimeFilterRegistry {
    /** Create an empty statement-scoped runtime filter registry. */
    pub fn new() -> Self {
        Self {
            filters: RwLock::new(HashMap::new()),
        }
    }

    /**
     * Register a [`RuntimeFilter`] in `Pending` state for `id` if absent, returning the shared
     * handle. If an entry already exists for `id`, returns the existing handle.
     */
    pub fn register(&self, id: u32, key_type: DataType) -> Arc<RuntimeFilter> {
        let mut map = self
            .filters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            map.entry(id)
                .or_insert_with(|| Arc::new(RuntimeFilter::new(id, key_type))),
        )
    }

    /**
     * Store a settled [`RuntimeFilter`] under `filter.id()`, replacing any prior entry from
     * an earlier iteration so re-executed joins never leak stale keys.
     */
    pub fn publish(&self, filter: Arc<RuntimeFilter>) {
        let mut map = self
            .filters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.insert(filter.id(), filter);
    }

    /**
     * Publish `data` as a `Ready` runtime filter for `id`.
     *
     * Transitions an existing `Pending` slot in place when present; otherwise inserts a fresh
     * `Ready` handle (safely replacing any already-settled entry from an earlier execution).
     */
    pub fn publish_data(&self, id: u32, data: RuntimeFilterData) -> Arc<RuntimeFilter> {
        let mut map = self
            .filters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = map.get(&id)
            && existing.is_pending()
        {
            let filter = Arc::clone(existing);
            if filter.publish(data) {
                return filter;
            }
            // Raced with another settler; unreachable under write lock, but keep safe.
            return filter;
        }
        let filter = Arc::new(RuntimeFilter::ready(id, data));
        map.insert(id, Arc::clone(&filter));
        filter
    }

    /**
     * Mark filter `id` as `Bypassed` so consumers skip it without blocking or false negatives.
     *
     * Transitions an existing `Pending` slot in place when present; otherwise stores a fresh
     * `Bypassed` handle (replacing any stale filter from an earlier execution).
     */
    pub fn bypass(&self, id: u32, key_type: DataType) {
        let mut map = self
            .filters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = map.get(&id)
            && existing.is_pending()
            && existing.bypass()
        {
            return;
        }
        map.insert(id, Arc::new(RuntimeFilter::bypassed(id, key_type)));
    }

    /** Look up the shared [`RuntimeFilter`] registered for `id`, if any. */
    pub fn get(&self, id: u32) -> Option<Arc<RuntimeFilter>> {
        let map = self
            .filters
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(&id).cloned()
    }

    /** Remove all registered filters, releasing any reserved Bloom filter memory immediately. */
    pub fn clear(&self) {
        let mut map = self
            .filters
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.clear();
    }

    /**
     * Resolve planner [`RuntimeFilterConsumer`] specs into [`RuntimeFilterBinding`]s ready to
     * pass in [`ScanRequest::runtime_filters`](coordinator_storage::ScanRequest::runtime_filters).
     *
     * Only `Ready` filters are returned; missing, `Pending`, and `Bypassed` entries are skipped.
     */
    pub fn resolve_bindings(
        &self,
        consumers: &[RuntimeFilterConsumer],
    ) -> Vec<RuntimeFilterBinding> {
        if consumers.is_empty() {
            return Vec::new();
        }
        let map = self
            .filters
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut bindings = Vec::with_capacity(consumers.len());
        for consumer in consumers {
            if let Some(filter) = map.get(&consumer.id.0)
                && filter.is_ready()
            {
                bindings.push(RuntimeFilterBinding {
                    column: consumer.column,
                    filter: Arc::clone(filter),
                });
            }
        }
        bindings
    }
}

/**
 * Live mid-query quota budgets shared between the owning statement's quota guard and
 * [`Runtime`] (including parallel scan workers) so long-running scans abort promptly
 * with `QUOTA_EXCEEDED` (`6012`) before finishing a full table scan.
 *
 * Every metric is optional: `None` means no active quota limit applies to that metric.
 */
#[derive(Debug, Clone, Default)]
pub struct QuotaLiveBudget {
    /** Display name of the quota owning the tightest `read_rows` budget. */
    pub read_rows_quota: Option<String>,
    /** Remaining physical rows this statement may read before triggering `QUOTA_EXCEEDED`. */
    pub remaining_read_rows: Option<u64>,
    /** Display name of the quota owning the tightest `result_rows` budget. */
    pub result_rows_quota: Option<String>,
    /** Remaining result rows this statement may emit before triggering `QUOTA_EXCEEDED`. */
    pub remaining_result_rows: Option<u64>,
    /** Display name of the quota owning the tightest `execution_time` budget. */
    pub execution_time_quota: Option<String>,
    /** Monotonic deadline after which `QUOTA_EXCEEDED` triggers mid-query. */
    pub execution_deadline: Option<Instant>,
}

impl QuotaLiveBudget {
    /** Check live `read_rows` and `execution_time` budgets against the running statement. */
    pub(crate) fn check_read_and_time(&self, read_rows: u64) -> Result<()> {
        if let Some(remaining) = self.remaining_read_rows
            && read_rows > remaining
        {
            let name = self.read_rows_quota.as_deref().unwrap_or("active");
            return Err(Error::new(
                ErrorCode::QuotaExceeded,
                format!("Quota '{name}' exceeded for read_rows (remaining budget: {remaining})"),
            ));
        }
        if let Some(deadline) = self.execution_deadline
            && Instant::now() >= deadline
        {
            let name = self.execution_time_quota.as_deref().unwrap_or("active");
            return Err(Error::new(
                ErrorCode::QuotaExceeded,
                format!("Quota '{name}' exceeded for execution_time"),
            ));
        }
        Ok(())
    }

    /** Check live `result_rows` budget against the running statement. */
    pub fn check_result_rows(&self, emitted_rows: u64) -> Result<()> {
        if let Some(remaining) = self.remaining_result_rows
            && emitted_rows > remaining
        {
            let name = self.result_rows_quota.as_deref().unwrap_or("active");
            return Err(Error::new(
                ErrorCode::QuotaExceeded,
                format!("Quota '{name}' exceeded for result_rows (remaining budget: {remaining})"),
            ));
        }
        Ok(())
    }
}

pub struct Runtime {
    /** The selected database captured before executing the current statement. */
    current_database: String,
    /** Fallback UUIDv4 identifying an embedded session when no transport connection ID is set. */
    connection_id: u128,
    /** Monotonic instant when the owning server or engine instance started. */
    server_started_at: Instant,
    /** Whole seconds elapsed since `server_started_at`, captured once per statement. */
    statement_uptime_secs: Option<u64>,
    /** The wall-clock timestamp captured once for the running statement. */
    now_ns: i128,
    /** SplitMix64 state, advanced whenever a function requests random data. */
    rng_state: u64,
    /**
     * The recursive-CTE working-table STACK. Each recursive-CTE step round pushes
     * the current row or block frontier produced by the previous round so a
     * `RecursiveScan` nested in the step can read it; the round pops it afterward.
     * A stack (not a single slot) so nested recursive CTEs each address their OWN
     * frontier — the innermost is always on top. Empty outside any recursive step.
     */
    recursive_frames: Vec<RecursiveFrame>,

    subquery_cache: HashMap<usize, CacheEntry>,
    pub(crate) materialized_ctes: HashMap<usize, Arc<MaterializedBlocks>>,
    /** Statement-scoped runtime join Bloom + Min/Max filter registry shared with scan workers. */
    runtime_filters: Arc<RuntimeFilterRegistry>,

    correlated_subquery_cache: HashMap<usize, HashMap<Vec<CorrCell>, CacheEntry>>,

    /**
     * TEST/DIAGNOSTIC ONLY: when `true`, the correlated-subquery memo is bypassed and
     * every correlated subquery re-runs its subplan per outer row. Defaults to `false`
     * (memo active). It exists so tests
     * can prove cache-on == cache-off through the real eval path; normal operation never
     * sets it and it is not reachable from the facade. This is a plain runtime bool, NOT a
     * behavior-selecting cargo feature — it selects nothing at build time and both paths
     * compile into the one live route.
     */
    correlated_cache_disabled: bool,

    /**
     * The query settings the running statement uses: the connection's (`SET`), with a
     * `SELECT`'s own `SETTINGS` over them while it runs. The engine sets them.
     */
    settings: QuerySettings,
    /**
     * The memory budget of the running statement, made from `settings` when it starts
     * ([`start_statement_memory`](Runtime::start_statement_memory)); every operator, on
     * every thread of the statement, reserves what it buffers from it.
     */
    memory: MemoryTracker,
    /** Process-wide parent of `memory`. */
    server_memory: MemoryTracker,
    /** Monotonic deadline of the running statement, if `max_query_time` is nonzero. */
    deadline: Option<Instant>,
    /** Statement-local atomic physical read-row counter (covers paths without `QueryStatus`). */
    statement_read_rows: Arc<AtomicU64>,
    /** Baseline `QueryStatus::read_rows()` captured at statement start. */
    statement_read_rows_baseline: u64,
    /** Active live quota budget for mid-query `read_rows`, `result_rows`, and `execution_time` checks. */
    quota_budget: Option<Arc<QuotaLiveBudget>>,
    /** Base for this connection's temporary files, or the OS temporary directory. */
    spill_root: Option<PathBuf>,
    /** Files of the current statement, removed when it ends or another begins. */
    spill: Option<Arc<SpillManager>>,
    /** The bounded decoded payload available to an `input(...)` scan in this batch. */
    input_rows: Vec<Row>,
    /** In-memory captured row blocks for active incremental materialized view triggers. */
    inserted_batches: HashMap<usize, Arc<Vec<coordinator_columns::Block>>>,
    /** Current nesting depth of executing SQL triggers (`<= MAX_TRIGGER_DEPTH`). */
    trigger_depth: usize,
    /** The server connection registry exposed through `system.client_connections`, if any. */
    connections: Option<Arc<dyn ConnectionSource>>,
    /** External S3/R2 `<connections>` exposed through `system.storage_connections`, if any. */
    storage_connections: Option<Arc<dyn coordinator_system::StorageConnectionSource>>,
    /** The server cluster topology source exposed through `system.nodes`, if any. */
    nodes: Option<Arc<dyn NodeSource>>,
    /** The server replication status source exposed through `system.replication_status`, if any. */
    replication: Option<Arc<dyn coordinator_system::ReplicationSource>>,
    metastore: Option<Arc<dyn coordinator_system::MetastoreSource>>,
    /** The active-transaction source exposed through `system.transactions`, if any. */
    transactions: Option<Arc<dyn coordinator_system::TransactionSource>>,
    /** The active distributed-transaction source exposed through `system.distributed_transactions`, if any. */
    distributed_transactions: Option<Arc<dyn coordinator_system::DistributedTransactionSource>>,
    /** The materialized-view refresh source exposed through `system.materialized_view_refreshes`, if any. */
    mv_refreshes: Option<Arc<dyn coordinator_system::MvRefreshSource>>,
    /** The async insert queue source exposed through `system.async_inserts`, if any. */
    async_inserts: Option<Arc<dyn coordinator_system::AsyncInsertSource>>,
    /** The online backup/restore job registry exposed through `system.backups`, if any. */
    backups: Option<Arc<dyn coordinator_system::BackupSource>>,
    /** The RBAC state source exposed through `system.{users, roles, role_grants, grants}`, if any. */
    access_source: Option<Arc<dyn coordinator_system::AccessSource>>,
    /** Sorted active roles cached for `current_roles()` evaluation on this session. */
    current_roles: Vec<String>,
    /** The running-query registry exposed through `system.running_queries`. */
    processes: Arc<ProcessList>,
    /** The current statement's registration, kept across streaming batches when needed. */
    process_guard: Option<QueryGuard>,
    /** The status operators update; it remains valid until `process_guard` drops. */
    process: Option<Arc<QueryStatus>>,
    /** Whether the caller finishes the query after writing its response. */
    process_deferred: bool,
    /** A server owns completion even when a batch itself finishes. */
    process_external: bool,
    /** Client metadata and id supplied by a server, or local defaults. */
    client: ClientInfo,
    /** Session-level client metadata restored by [`finish_query`](Self::finish_query) (e.g. for sibling sessions). */
    base_client: ClientInfo,
    query_id: Option<QueryId>,
    /** Transport-owned cancellation, independent of statement registration timing. */
    cancellation: QueryCancellation,
    /** External-input resources shared with schema-only system-table expansion. */
    table_function_resources: Option<Arc<coordinator_functions::TableFunctionBindResources>>,
    /**
     * When `Some(user)`, restricts `system.client_connections` and `system.running_queries`
     * to rows belonging to that authenticated user (preventing cross-user disclosure).
     */
    system_user_scope: Option<String>,
    /**
     * When `Some(user)`, restricts `system.{users, roles, role_grants, grants}` to rows
     * visible to that unprivileged user. `None` grants full visibility (admin, `SYSTEM`,
     * or `ACCESS` privilege).
     */
    access_user_scope: Option<String>,
    /** Backing FileStore for persistent sequence state (`store/<3hex>/<uuid>/state.bin`). */
    sequence_files: Option<Arc<dyn coordinator_files::FileStore>>,
    /** Shared server-wide persistent sequence counter store. */
    sequence_store: Option<Arc<coordinator_catalog::SequenceStateStore>>,
    /** Session-local in-memory counter store for `TEMPORARY` sequences. */
    temp_sequence_store: Arc<coordinator_catalog::SequenceStateStore>,
    /** Most recent `nextval` value per sequence UUID in this session (`currval`). */
    session_sequence_values: HashMap<u128, Value>,
    /** Most recent `nextval` value across any sequence in this session (`lastval`). */
    session_last_sequence: Option<Value>,
    /** Whether persistent sequence mutations (`nextval`/`setval`) are currently blocked (`READ ONLY` tx or replica). */
    sequence_writes_blocked: bool,
    /** Active execution profiler for `EXPLAIN ANALYZE`, or `None` for normal zero-overhead execution. */
    profiler: Option<Arc<QueryProfiler>>,
    /**
     * Optional cluster-wide BM25 corpus statistics injected for the current distributed search
     * request when `bm25_global_idf = 1`; `None` incurs zero overhead on the hot path.
     */
    bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
}

impl Runtime {
    pub fn new() -> Runtime {
        Self::with_config(MemoryTracker::unlimited(), QuerySettings::default())
    }

    pub fn with_config(server_memory: MemoryTracker, settings: QuerySettings) -> Runtime {
        Runtime {
            current_database: "default".into(),
            connection_id: QueryId::random().bits(),
            server_started_at: Instant::now(),
            statement_uptime_secs: None,
            now_ns: 0,
            rng_state: DEFAULT_SEED,
            recursive_frames: Vec::new(),
            subquery_cache: HashMap::new(),
            materialized_ctes: HashMap::new(),
            runtime_filters: Arc::new(RuntimeFilterRegistry::new()),
            correlated_subquery_cache: HashMap::new(),

            correlated_cache_disabled: false,

            settings,
            memory: MemoryTracker::unlimited(),
            server_memory,
            deadline: None,
            statement_read_rows: Arc::new(AtomicU64::new(0)),
            statement_read_rows_baseline: 0,
            quota_budget: None,
            spill_root: None,
            spill: None,
            input_rows: Vec::new(),
            inserted_batches: HashMap::new(),
            trigger_depth: 0,
            connections: None,
            storage_connections: None,
            nodes: None,
            replication: None,
            metastore: None,
            transactions: None,
            distributed_transactions: None,
            mv_refreshes: None,
            async_inserts: None,
            backups: None,
            access_source: None,
            current_roles: Vec::new(),
            processes: ProcessList::global(),
            process_guard: None,
            process: None,
            process_deferred: false,
            process_external: false,
            client: ClientInfo::default(),
            base_client: ClientInfo::default(),
            query_id: None,
            cancellation: QueryCancellation::default(),
            table_function_resources: None,
            system_user_scope: None,
            access_user_scope: None,
            sequence_files: None,
            sequence_store: None,
            temp_sequence_store: coordinator_catalog::SequenceStateStore::new_in_memory(),
            session_sequence_values: HashMap::new(),
            session_last_sequence: None,
            sequence_writes_blocked: false,
            profiler: None,
            bm25_global_stats: None,
        }
    }

    /**
     * Install or clear cluster-wide BM25 corpus statistics for the current distributed search
     * execution, returning the previous override if any.
     */
    pub fn set_bm25_global_stats(
        &mut self,
        stats: Option<Arc<Bm25GlobalStats>>,
    ) -> Option<Arc<Bm25GlobalStats>> {
        std::mem::replace(&mut self.bm25_global_stats, stats)
    }

    /**
     * Active cluster-wide BM25 corpus statistics override for this statement, or `None` when
     * local engine statistics should be used.
     */
    #[inline]
    pub fn bm25_global_stats(&self) -> Option<&Arc<Bm25GlobalStats>> {
        self.bm25_global_stats.as_ref()
    }

    /** Attach or replace the active execution profiler (`EXPLAIN ANALYZE`), returning the previous one. */
    pub fn set_profiler(
        &mut self,
        profiler: Option<Arc<QueryProfiler>>,
    ) -> Option<Arc<QueryProfiler>> {
        std::mem::replace(&mut self.profiler, profiler)
    }

    /** Active execution profiler, or `None` when profiling is disabled (zero-overhead path). */
    #[inline]
    pub fn profiler(&self) -> Option<&Arc<QueryProfiler>> {
        self.profiler.as_ref()
    }

    /** Attach the shared persistent [`FileStore`] and its [`SequenceStateStore`] to this runtime. */
    pub fn set_sequence_files(&mut self, files: Arc<dyn coordinator_files::FileStore>) {
        self.sequence_store = Some(coordinator_catalog::SequenceStateStore::of(&*files));
        self.sequence_files = Some(files);
    }

    /** Backing [`FileStore`] for persistent sequences, if configured. */
    pub fn sequence_files(&self) -> Option<&Arc<dyn coordinator_files::FileStore>> {
        self.sequence_files.as_ref()
    }

    /** Shared persistent [`SequenceStateStore`], if configured. */
    pub fn sequence_store(&self) -> Option<&Arc<coordinator_catalog::SequenceStateStore>> {
        self.sequence_store.as_ref()
    }

    /** Session-local in-memory [`SequenceStateStore`] for `TEMPORARY` sequences. */
    pub fn temp_sequence_store(&self) -> &Arc<coordinator_catalog::SequenceStateStore> {
        &self.temp_sequence_store
    }

    /** Enable or disable blocking of persistent sequence advances (`READ ONLY` tx or replica). */
    pub fn set_sequence_writes_blocked(&mut self, blocked: bool) {
        self.sequence_writes_blocked = blocked;
    }

    /** Whether persistent sequence advances are currently blocked. */
    pub fn sequence_writes_blocked(&self) -> bool {
        self.sequence_writes_blocked
    }

    /** Record the most recent `nextval` value returned for sequence `uuid` in this session. */
    pub fn record_sequence_value(&mut self, uuid: u128, value: Value) {
        self.session_sequence_values.insert(uuid, value.clone());
        self.session_last_sequence = Some(value);
    }

    /** Look up the session's `currval` for sequence `uuid`. */
    pub fn session_sequence_value(&self, uuid: u128) -> Option<&Value> {
        self.session_sequence_values.get(&uuid)
    }

    /** Look up the session's `lastval`. */
    pub fn session_last_sequence(&self) -> Option<&Value> {
        self.session_last_sequence.as_ref()
    }

    /** Clear all session-local sequence state (`currval`, `lastval`, and temporary counters). */
    pub fn reset_sequence_session(&mut self) {
        self.session_sequence_values.clear();
        self.session_last_sequence = None;
        self.temp_sequence_store.clear();
    }

    /** Expose `source` through `system.client_connections`; `None` leaves the table empty. */
    pub fn set_connection_source(&mut self, source: Option<Arc<dyn ConnectionSource>>) {
        self.connections = source;
    }

    /** Share the connection source with lightweight sessions of the same server. */
    pub fn connection_source_shared(&self) -> Option<Arc<dyn ConnectionSource>> {
        self.connections.clone()
    }

    /** The server connection registry, borrowed for one system-table context. */
    pub(crate) fn connection_source(&self) -> Option<&dyn ConnectionSource> {
        self.connections.as_deref()
    }

    /** Expose `source` through `system.storage_connections`; `None` leaves the table empty. */
    pub fn set_storage_connection_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::StorageConnectionSource>>,
    ) {
        self.storage_connections = source;
    }

    /** Share the external storage connection source with lightweight sessions of the same server. */
    pub fn storage_connection_source_shared(
        &self,
    ) -> Option<Arc<dyn coordinator_system::StorageConnectionSource>> {
        self.storage_connections.clone()
    }

    /** The external storage connection registry, borrowed for one system-table context. */
    pub(crate) fn storage_connection_source(
        &self,
    ) -> Option<&dyn coordinator_system::StorageConnectionSource> {
        self.storage_connections.as_deref()
    }

    /** Expose `source` through `system.nodes`; `None` leaves the table empty. */
    pub fn set_node_source(&mut self, source: Option<Arc<dyn NodeSource>>) {
        self.nodes = source;
    }

    /** The server cluster node source, borrowed for one system-table context. */
    pub(crate) fn node_source(&self) -> Option<&dyn NodeSource> {
        self.nodes.as_deref()
    }

    /** Expose `source` through `system.replication_status`; `None` leaves the table empty. */
    pub fn set_replication_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::ReplicationSource>>,
    ) {
        self.replication = source;
    }

    /** The server replication status source, borrowed for one system-table context. */
    pub(crate) fn replication_source(&self) -> Option<&dyn coordinator_system::ReplicationSource> {
        self.replication.as_deref()
    }

    /** Expose `source` through `system.metastore`; `None` leaves the table empty. */
    pub fn set_metastore_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::MetastoreSource>>,
    ) {
        self.metastore = source;
    }

    /** The server Raft metastore source, borrowed for one system-table context. */
    pub(crate) fn metastore_source(&self) -> Option<&dyn coordinator_system::MetastoreSource> {
        self.metastore.as_deref()
    }

    /** Expose `source` through `system.transactions`; `None` leaves the table empty. */
    pub fn set_transaction_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::TransactionSource>>,
    ) {
        self.transactions = source;
    }

    /** Expose `source` through `system.distributed_transactions`; `None` leaves the table empty. */
    pub fn set_distributed_transaction_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::DistributedTransactionSource>>,
    ) {
        self.distributed_transactions = source;
    }

    /** The distributed-transaction source, borrowed for one system-table context. */
    pub(crate) fn distributed_transaction_source(
        &self,
    ) -> Option<&dyn coordinator_system::DistributedTransactionSource> {
        self.distributed_transactions.as_deref()
    }

    /** Expose `source` through `system.materialized_view_refreshes`; `None` leaves the table empty. */
    pub fn set_mv_refresh_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::MvRefreshSource>>,
    ) {
        self.mv_refreshes = source;
    }

    /** The materialized-view refresh source, borrowed for one system-table context. */
    pub(crate) fn mv_refresh_source(&self) -> Option<&dyn coordinator_system::MvRefreshSource> {
        self.mv_refreshes.as_deref()
    }

    /** Expose `source` through `system.async_inserts`; `None` leaves the table empty. */
    pub fn set_async_insert_source(
        &mut self,
        source: Option<Arc<dyn coordinator_system::AsyncInsertSource>>,
    ) {
        self.async_inserts = source;
    }

    /** The async insert queue source, borrowed for one system-table context. */
    pub(crate) fn async_insert_source(&self) -> Option<&dyn coordinator_system::AsyncInsertSource> {
        self.async_inserts.as_deref()
    }

    /** Expose `source` through `system.backups`; `None` leaves the table empty. */
    pub fn set_backup_source(&mut self, source: Option<Arc<dyn coordinator_system::BackupSource>>) {
        self.backups = source;
    }

    /** The online backup/restore job registry, borrowed for one system-table context. */
    pub(crate) fn backup_source(&self) -> Option<&dyn coordinator_system::BackupSource> {
        self.backups.as_deref()
    }

    /** Expose `source` through `system.{users, roles, role_grants, grants}`; `None` leaves them empty. */
    pub fn set_access_source(&mut self, source: Option<Arc<dyn coordinator_system::AccessSource>>) {
        self.access_source = source;
    }

    /** The RBAC system-table source, borrowed for one system-table context. */
    pub(crate) fn access_source(&self) -> Option<&dyn coordinator_system::AccessSource> {
        self.access_source.as_deref()
    }

    /** Set the active roles exposed to `current_roles()` in this session. */
    pub fn set_current_roles(&mut self, roles: Vec<String>) {
        self.current_roles = roles;
    }

    /** Active roles exposed to `current_roles()` in this session. */
    pub fn current_roles(&self) -> &[String] {
        &self.current_roles
    }

    /** The active-transaction source, borrowed for one system-table context. */
    pub(crate) fn transaction_source(&self) -> Option<&dyn coordinator_system::TransactionSource> {
        self.transactions.as_deref()
    }

    /** Use an isolated process registry, or the process-wide default when `None`. */
    pub fn set_process_list(&mut self, processes: Option<Arc<ProcessList>>) {
        self.processes = processes.unwrap_or_else(ProcessList::global);
    }

    /** The running-query registry, borrowed for one system-table context. */
    pub(crate) fn process_list(&self) -> &ProcessList {
        &self.processes
    }

    /** A snapshot for callers testing query progress without a system-table cursor. */
    pub fn process_snapshot(&self) -> Vec<SystemProcess> {
        self.processes.snapshot()
    }

    /** Request cancellation of a query in this process. */
    pub fn cancel_query(&self, id: QueryId) -> bool {
        self.processes.cancel(id)
    }

    /** The authenticated user of the current statement, or `default` for embedded execution. */
    pub fn user(&self) -> &str {
        &self.client.user
    }

    /** Immutable client metadata attached to the active query, or local defaults. */
    pub fn client_info(&self) -> &ClientInfo {
        &self.client
    }

    /**
     * Set the session-level client metadata (e.g. inherited by a sibling session) so
     * authorization and system-table scoping keep the caller's user identity across statements.
     */
    pub fn set_base_client_info(&mut self, client: ClientInfo) {
        self.base_client = client.clone();
        self.client = client;
    }

    /** Server-supplied query identifier if [`set_query_context`](Self::set_query_context) is active. */
    pub fn current_query_id(&self) -> Option<QueryId> {
        self.query_id
    }

    /** Whether cancellation has been requested via transport or active [`QueryStatus`]. */
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
            || self
                .process
                .as_ref()
                .is_some_and(|status| status.is_cancelled())
    }

    /** Restrict `system.client_connections` and `system.running_queries` to one user, or `None` for full visibility. */
    pub fn set_system_user_scope(&mut self, user: Option<String>) {
        self.system_user_scope = user;
    }

    /** The user filter enforced on per-user system tables, if any. */
    pub(crate) fn system_user_scope(&self) -> Option<&str> {
        self.system_user_scope.as_deref()
    }

    /** Restrict `system.{users, roles, role_grants, grants}` to one user, or `None` for full visibility. */
    pub fn set_access_user_scope(&mut self, user: Option<String>) {
        self.access_user_scope = user;
    }

    /** The user filter enforced on RBAC system tables, if any. */
    pub(crate) fn access_user_scope(&self) -> Option<&str> {
        self.access_user_scope.as_deref()
    }

    /** Supply the server's client metadata, query id, and transport cancellation. */
    pub fn set_query_context(
        &mut self,
        id: QueryId,
        client: ClientInfo,
        cancellation: QueryCancellation,
    ) {
        debug_assert!(self.process_guard.is_none());
        self.query_id = Some(id);
        self.client = client;
        self.cancellation = cancellation;
        self.process_external = true;
    }

    /** Keep the registration alive until [`finish_query`](Runtime::finish_query). */
    pub fn defer_query_completion(&mut self, deferred: bool) {
        self.process_deferred = deferred;
    }

    /** Register the current statement unless a streaming statement is already active. */
    pub fn begin_query(
        &mut self,
        query: String,
        normalized_query_hash: u64,
        query_kind: &'static str,
        settings: BTreeMap<String, String>,
    ) -> Result<()> {
        if self.process_guard.is_some() {
            return Ok(());
        }
        let id = self.query_id.unwrap_or_else(QueryId::random);
        let mut client = self.client.clone();
        if client.initial_query_id.is_empty() {
            client.initial_query_id = id.to_string();
        }
        let redacted_query = coordinator_sql::redact_sql_secrets(&query).into_owned();
        let guard = self.processes.register(QueryInfo {
            id,
            query: redacted_query,
            normalized_query_hash,
            query_kind,
            current_database: self.current_database.clone(),
            client,
            settings,
            memory: self.memory.clone(),
        })?;
        self.process = Some(guard.status());
        if self.cancellation.is_cancelled() {
            self.process
                .as_ref()
                .expect("query status was installed")
                .cancel();
        }
        self.process_guard = Some(guard);
        Ok(())
    }

    /** The current query status, shared with parallel workers. */
    pub fn query_status(&self) -> Option<Arc<QueryStatus>> {
        self.process.as_ref().map(Arc::clone)
    }

    /** Whether a formatted INSERT keeps its physical recovery group open for another batch. */
    pub fn query_completion_deferred(&self) -> bool {
        self.process_deferred
    }

    /** Account one physical source row and its uncompressed values. */
    pub(crate) fn process_read(&self, row: &[Value]) {
        self.statement_read_rows.fetch_add(1, Ordering::Relaxed);
        if let Some(process) = &self.process {
            process.add_read(1, row.iter().map(value_bytes).sum::<usize>() as u64);
        }
    }

    /** Account a block read from a physical source without materializing its rows. */
    pub(crate) fn process_block_read(&self, block: &Block) {
        let rows = block.rows() as u64;
        self.statement_read_rows.fetch_add(rows, Ordering::Relaxed);
        if let Some(process) = &self.process {
            process.add_read(rows, block.estimated_bytes());
        }
    }

    /** Total physical source rows read by the current statement (across serial and parallel workers). */
    pub fn current_read_rows(&self) -> u64 {
        let local = self.statement_read_rows.load(Ordering::Relaxed);
        let process_delta = self.process.as_ref().map_or(0, |process| {
            process
                .read_rows()
                .saturating_sub(self.statement_read_rows_baseline)
        });
        local.max(process_delta)
    }

    /** Install or clear the live mid-query quota budget for the active statement. */
    pub fn set_quota_budget(
        &mut self,
        budget: Option<Arc<QuotaLiveBudget>>,
    ) -> Option<Arc<QuotaLiveBudget>> {
        std::mem::replace(&mut self.quota_budget, budget)
    }

    /** Active live mid-query quota budget for this statement, if any. */
    pub fn quota_budget(&self) -> Option<&Arc<QuotaLiveBudget>> {
        self.quota_budget.as_ref()
    }

    /** Client-supplied quota bucket key (`ClientInfo::quota_key`), or empty if unset. */
    pub fn client_quota_key(&self) -> &str {
        &self.client.quota_key
    }

    /**
     * Enforce `QuerySettings::max_result_rows` and any active [`QuotaLiveBudget`]
     * `result_rows` cap against `emitted_rows`.
     *
     * # Errors
     *
     * - `RESULT_ROWS_LIMIT_EXCEEDED` (`6015`) - `max_result_rows > 0` and `emitted_rows > max_result_rows`.
     * - `QUOTA_EXCEEDED` (`6012`) - active quota `result_rows` budget was exceeded.
     */
    pub fn check_result_rows(&self, emitted_rows: u64) -> Result<()> {
        let limit = self.settings.max_result_rows;
        if limit > 0 && emitted_rows > limit {
            return Err(Error::new(
                ErrorCode::ResultRowsLimitExceeded,
                format!(
                    "Result rows limit exceeded: emitted {emitted_rows} rows, max_result_rows = {limit}"
                ),
            ));
        }
        if let Some(budget) = &self.quota_budget {
            budget.check_result_rows(emitted_rows)?;
        }
        Ok(())
    }

    /** Add a source's row estimate once when it opens. */
    pub(crate) fn process_total_rows(&self, rows: Option<u64>) {
        if let (Some(process), Some(rows)) = (&self.process, rows) {
            process.add_total_rows_approx(rows);
        }
    }

    /** Finish an ordinary call automatically; deferred callers finish after their response. */
    pub fn finish_automatic_query(&mut self) {
        if !self.process_deferred && !self.process_external {
            self.finish_query();
        }
    }

    /** Finish an embedded batch without pre-empting a server-owned response. */
    pub fn finish_batch_query(&mut self) {
        if !self.process_external {
            self.finish_query();
        }
    }

    /** Mark the response sent, remove the registration, and restore local defaults. */
    pub fn finish_query(&mut self) {
        self.materialized_ctes.clear();
        self.runtime_filters.clear();
        self.profiler = None;
        if let Some(guard) = self.process_guard.take() {
            guard.mark_all_data_sent();
            drop(guard);
        }
        self.process = None;
        self.process_deferred = false;
        self.process_external = false;
        self.query_id = None;
        self.client = self.base_client.clone();
        self.cancellation = QueryCancellation::default();
        self.statement_uptime_secs = None;
        self.statement_read_rows.store(0, Ordering::Relaxed);
        self.statement_read_rows_baseline = 0;
        self.quota_budget = None;
    }

    /** Restore request-local state while preserving the process registries and spill root. */
    pub fn reset_for_request(&mut self, settings: QuerySettings) {
        self.base_client = ClientInfo::default();
        self.finish_query();
        self.current_database = "default".into();
        self.connection_id = QueryId::random().bits();
        self.statement_uptime_secs = None;
        self.now_ns = 0;
        self.rng_state = DEFAULT_SEED;
        self.recursive_frames.clear();
        self.subquery_cache.clear();
        self.correlated_subquery_cache.clear();
        self.runtime_filters = Arc::new(RuntimeFilterRegistry::new());
        self.settings = settings;
        self.memory = MemoryTracker::unlimited();
        self.deadline = None;
        self.statement_read_rows = Arc::new(AtomicU64::new(0));
        self.statement_read_rows_baseline = 0;
        self.quota_budget = None;
        self.spill = None;
        self.input_rows.clear();
        self.inserted_batches.clear();
        self.trigger_depth = 0;
        self.table_function_resources = None;
        self.system_user_scope = None;
        self.access_user_scope = None;
        self.current_roles.clear();
        self.profiler = None;
        self.bm25_global_stats = None;
    }

    /** Share the running statement's input cache and memory with system-table view expansion. */
    pub fn set_table_function_resources(
        &mut self,
        resources: Option<Arc<coordinator_functions::TableFunctionBindResources>>,
    ) -> Option<Arc<coordinator_functions::TableFunctionBindResources>> {
        std::mem::replace(&mut self.table_function_resources, resources)
    }

    /** The running statement's input resources, or standalone defaults outside a statement. */
    pub(crate) fn table_function_resources(
        &self,
    ) -> Arc<coordinator_functions::TableFunctionBindResources> {
        self.table_function_resources.clone().unwrap_or_else(|| {
            Arc::new(coordinator_functions::TableFunctionBindResources {
                format_options: self.settings.format_options.clone(),
                spool_root: self.spill_root.clone(),
                memory: self.memory.clone(),
                check: Some(self.statement_check()),
                ..Default::default()
            })
        })
    }

    /** The selected database captured for function evaluation. */
    pub fn current_database(&self) -> &str {
        &self.current_database
    }

    /** Capture the selected database for function evaluation and background commands. */
    pub fn set_current_database(&mut self, name: &str) {
        self.current_database.clear();
        self.current_database.push_str(name);
    }

    /** Monotonic start instant shared across sessions of the same server instance. */
    pub fn server_started_at(&self) -> Instant {
        self.server_started_at
    }

    /** Align this session's `uptime()` origin with the owning server instance. */
    pub fn set_server_started_at(&mut self, started_at: Instant) {
        self.server_started_at = started_at;
    }

    /** Whole seconds elapsed since `server_started_at`, stable within the active statement. */
    pub fn uptime_seconds(&self) -> u64 {
        self.statement_uptime_secs
            .unwrap_or_else(|| self.server_started_at.elapsed().as_secs())
    }

    /** The operating-system hostname of this node, cached once per process. */
    pub fn host_name(&self) -> &str {
        coordinator_system::hostname()
    }

    /** Unique UUIDv4 of the active network connection (`system.client_connections`) or embedded session. */
    pub fn connection_id(&self) -> u128 {
        self.client.connection_id.unwrap_or(self.connection_id)
    }

    /** Snapshot the session context fields needed by parallel worker threads. */
    pub(crate) fn worker_session(&self) -> WorkerSession {
        WorkerSession {
            database: Arc::from(self.current_database.as_str()),
            user: Arc::from(self.user()),
            current_roles: Arc::from(self.current_roles.as_slice()),
            uptime_seconds: self.uptime_seconds(),
            connection_id: self.connection_id(),
        }
    }

    pub fn query_settings(&self) -> &QuerySettings {
        &self.settings
    }

    /** Shared statement-scoped registry of runtime join filters. */
    pub fn runtime_filters(&self) -> &Arc<RuntimeFilterRegistry> {
        &self.runtime_filters
    }

    /**
     * Resolve `Ready` runtime filter bindings for a base table scan, returning an empty vector
     * immediately when runtime filters are disabled or `consumers` is empty.
     */
    pub(crate) fn resolve_runtime_filters(
        &self,
        consumers: &[RuntimeFilterConsumer],
    ) -> Vec<RuntimeFilterBinding> {
        if consumers.is_empty()
            || !self.settings.enable_runtime_bloom_filters
            || self.settings.runtime_filter_max_bytes == 0
        {
            return Vec::new();
        }
        self.runtime_filters.resolve_bindings(consumers)
    }

    /** Replace the bounded decoded rows available to an `input(...)` scan. */
    pub fn set_input_rows(&mut self, rows: Vec<Row>) {
        self.input_rows = rows;
    }

    /** Clone one row of the current input batch for its streaming scan. */
    pub(crate) fn input_row(&self, index: usize) -> Option<Row> {
        self.input_rows.get(index).cloned()
    }

    /**
     * Register captured source blocks for an incremental materialized view delta plan,
     * returning any previously bound batch for `batch_id` so re-entrant triggers can restore it.
     */
    pub(crate) fn set_inserted_batch(
        &mut self,
        batch_id: usize,
        blocks: Arc<Vec<coordinator_columns::Block>>,
    ) -> Option<Arc<Vec<coordinator_columns::Block>>> {
        self.inserted_batches.insert(batch_id, blocks)
    }

    /** Fetch captured source blocks for `PlanNode::InsertedBatch { batch_id }`. */
    pub(crate) fn inserted_batch(
        &self,
        batch_id: usize,
    ) -> Option<Arc<Vec<coordinator_columns::Block>>> {
        self.inserted_batches.get(&batch_id).cloned()
    }

    /** Restore a previously bound batch for `batch_id`, or clear it when `previous` is `None`. */
    pub(crate) fn restore_inserted_batch(
        &mut self,
        batch_id: usize,
        previous: Option<Arc<Vec<coordinator_columns::Block>>>,
    ) {
        if let Some(prev) = previous {
            self.inserted_batches.insert(batch_id, prev);
        } else {
            self.inserted_batches.remove(&batch_id);
        }
    }

    /**
     * Increment the active SQL trigger nesting depth, failing with `TRIGGER_RECURSION_LIMIT`
     * (`1121`) when `MAX_TRIGGER_DEPTH` (`16`) would be exceeded.
     */
    pub(crate) fn enter_trigger(&mut self, trigger_name: &str) -> Result<()> {
        if self.trigger_depth >= coordinator_plan::MAX_TRIGGER_DEPTH {
            return Err(Error::new(
                ErrorCode::TriggerRecursionLimit,
                format!(
                    "Trigger {trigger_name} exceeded maximum trigger recursion depth of {}",
                    coordinator_plan::MAX_TRIGGER_DEPTH
                ),
            ));
        }
        self.trigger_depth += 1;
        Ok(())
    }

    /** Decrement the active SQL trigger nesting depth on exit from a trigger invocation. */
    pub(crate) fn exit_trigger(&mut self) {
        self.trigger_depth = self.trigger_depth.saturating_sub(1);
    }

    /**
     * Use `settings` from now on: the connection's after a `SET`, a `SELECT`'s own while
     * it runs. A budget already made keeps its limit; the next
     * [`start_statement_memory`](Runtime::start_statement_memory) takes the new one.
     */
    pub fn set_query_settings(&mut self, settings: QuerySettings) {
        self.settings = settings;
    }

    /**
     * Start the memory budget of a new statement, of `max_query_memory` bytes. The engine
     * calls it before each statement; a streaming statement keeps its first budget across batches.
     */
    pub fn start_statement_memory(&mut self) {
        if self.process_guard.is_some() {
            return;
        }
        self.spill = None;
        self.now_ns = wall_now_ns();
        self.statement_uptime_secs = Some(self.server_started_at.elapsed().as_secs());
        self.memory =
            MemoryTracker::with_parent(self.settings.max_query_memory, &self.server_memory);
        self.deadline = (self.settings.max_query_time != 0)
            .then(|| Instant::now().checked_add(Duration::from_secs(self.settings.max_query_time)))
            .flatten();
        self.statement_read_rows = Arc::new(AtomicU64::new(0));
        self.statement_read_rows_baseline = self
            .process
            .as_ref()
            .map_or(0, |process| process.read_rows());
    }

    /**
     * Override the running statement's memory limit and/or monotonic deadline (e.g. when a
     * prepared statement carries its own `SETTINGS max_query_memory` / `max_query_time`)
     * and return the previous `(memory, deadline)` pair for [`Self::restore_statement_limits`].
     */
    pub fn override_statement_limits(
        &mut self,
        max_query_memory: Option<u64>,
        max_query_time: Option<u64>,
    ) -> (MemoryTracker, Option<Instant>) {
        let prev_memory = if let Some(limit) = max_query_memory {
            std::mem::replace(
                &mut self.memory,
                MemoryTracker::with_parent(limit, &self.server_memory),
            )
        } else {
            self.memory.clone()
        };
        let prev_deadline = if let Some(secs) = max_query_time {
            std::mem::replace(
                &mut self.deadline,
                (secs != 0).then(|| Instant::now() + Duration::from_secs(secs)),
            )
        } else {
            self.deadline
        };
        (prev_memory, prev_deadline)
    }

    /** Restore the `(memory, deadline)` pair saved by [`Self::override_statement_limits`]. */
    pub fn restore_statement_limits(&mut self, memory: MemoryTracker, deadline: Option<Instant>) {
        self.memory = memory;
        self.deadline = deadline;
    }

    /** The wall-clock timestamp shared by every evaluation of this statement. */
    pub(crate) fn now_ns(&self) -> i128 {
        self.now_ns
    }

    /**
     * Check the running statement's cancellation flag, monotonic deadline, `max_read_rows`,
     * and live quota budget (`read_rows` / `execution_time`).
     *
     * # Errors
     *
     * - `QUERY_WAS_CANCELLED` (`6007`) when cancelled.
     * - `TIMEOUT_EXCEEDED` (`6005`) when `max_query_time` is nonzero and has elapsed.
     * - `READ_ROWS_LIMIT_EXCEEDED` (`6014`) when `max_read_rows` is nonzero and exceeded.
     * - `QUOTA_EXCEEDED` (`6012`) when a live quota budget is exceeded mid-query.
     */
    pub fn check_deadline(&self) -> Result<()> {
        if self.cancellation.is_cancelled()
            || self
                .process
                .as_ref()
                .is_some_and(|process| process.is_cancelled())
        {
            return Err(Error::new(
                ErrorCode::QueryWasCancelled,
                "Query was cancelled",
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "Timeout exceeded: elapsed query execution time",
            ));
        }
        self.check_read_rows_limit()
    }

    /**
     * Check `max_read_rows` and live `read_rows` / `execution_time` quota limits immediately
     * after accounting physical source rows. Fast-paths to `Ok(())` with two cheap checks
     * when neither a read-row cap nor a quota budget is active.
     *
     * # Errors
     *
     * - `READ_ROWS_LIMIT_EXCEEDED` (`6014`) - `max_read_rows > 0` and physical rows read
     *   exceeded the limit.
     * - `QUOTA_EXCEEDED` (`6012`) - active quota `read_rows` or `execution_time` budget
     *   was exceeded.
     */
    #[inline]
    pub(crate) fn check_read_rows_limit(&self) -> Result<()> {
        if self.settings.max_read_rows == 0 && self.quota_budget.is_none() {
            return Ok(());
        }
        let read_rows = self.current_read_rows();
        if self.settings.max_read_rows > 0 && read_rows > self.settings.max_read_rows {
            return Err(Error::new(
                ErrorCode::ReadRowsLimitExceeded,
                format!(
                    "Read rows limit exceeded: read {read_rows} rows, max_read_rows = {}",
                    self.settings.max_read_rows
                ),
            ));
        }
        if let Some(budget) = &self.quota_budget {
            budget.check_read_and_time(read_rows)?;
        }
        Ok(())
    }

    /** Share this statement's cancellation flag, deadline, read-row cap, and quota budget with binding-time input probes. */
    pub fn statement_check(&self) -> coordinator_functions::StatementCheck {
        let process = self.process.clone();
        let cancellation = self.cancellation.clone();
        let deadline = self.deadline;
        let max_read_rows = self.settings.max_read_rows;
        let read_rows_counter = Arc::clone(&self.statement_read_rows);
        let read_rows_baseline = self.statement_read_rows_baseline;
        let quota_budget = self.quota_budget.clone();
        coordinator_functions::StatementCheck::new(move || {
            if cancellation.is_cancelled()
                || process
                    .as_ref()
                    .is_some_and(|process| process.is_cancelled())
            {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    "Timeout exceeded: elapsed query execution time",
                ));
            }
            let local = read_rows_counter.load(Ordering::Relaxed);
            let process_delta = process
                .as_ref()
                .map_or(0, |p| p.read_rows().saturating_sub(read_rows_baseline));
            let read_rows = local.max(process_delta);
            if max_read_rows > 0 && read_rows > max_read_rows {
                return Err(Error::new(
                    ErrorCode::ReadRowsLimitExceeded,
                    format!(
                        "Read rows limit exceeded: read {read_rows} rows, max_read_rows = {max_read_rows}"
                    ),
                ));
            }
            if let Some(budget) = &quota_budget {
                budget.check_read_and_time(read_rows)?;
            }
            Ok(())
        })
    }

    /** Shared read-row counter and baseline for parallel scan workers. */
    pub(crate) fn parallel_read_limits(
        &self,
    ) -> (u64, u64, Arc<AtomicU64>, Option<Arc<QuotaLiveBudget>>) {
        (
            self.settings.max_read_rows,
            self.statement_read_rows_baseline,
            Arc::clone(&self.statement_read_rows),
            self.quota_budget.clone(),
        )
    }

    /** The running statement's monotonic deadline, shared with parallel workers. */
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /** Place this connection's disposable files under `root`. */
    pub fn set_spill_root(&mut self, root: &Path) {
        self.spill_root = Some(root.to_path_buf());
    }

    /** The root for statement-owned input spools, or `None` for the OS temporary directory. */
    pub fn temporary_root(&self) -> Option<PathBuf> {
        self.spill_root.clone()
    }

    /** The current statement's spill manager, created on first use. */
    pub(crate) fn spill_manager(&mut self) -> Result<Arc<SpillManager>> {
        if let Some(manager) = &self.spill {
            return Ok(Arc::clone(manager));
        }
        let base = self.spill_root.clone().unwrap_or_else(std::env::temp_dir);
        let manager = SpillManager::new(
            &base,
            self.memory(),
            self.statement_check(),
            self.profiler.clone(),
        )?;
        self.spill = Some(Arc::clone(&manager));
        Ok(manager)
    }

    /** The memory budget of the running statement. */
    pub fn memory(&self) -> &MemoryTracker {
        &self.memory
    }

    /**
     * Look up an uncorrelated subquery's cached result by its `SubqueryId`. `None`
     * is a cache MISS — the first use of that subquery within a statement, or any
     * use after [`clear_subquery_cache`](Runtime::clear_subquery_cache).
     */
    pub(crate) fn cached_subquery(&self, id: usize) -> Option<&CachedSubquery> {
        self.subquery_cache.get(&id).map(|e| &e.result)
    }

    /**
     * Store an uncorrelated subquery's once-evaluated result under its `SubqueryId`,
     * so every later use in the same statement reuses it. Only the caller in
     * `context.rs` populates this, and only for `SubPlan.correlated == false`.
     *
     * `held` is the memory `entry` takes against the statement's budget, as its caller
     * counted it while building it; the cache holds it while it holds the entry.
     *
     * # Examples
     *
     * ```ignore
     * let mut held = Reservation::new(rt.memory());
     * held.grow(value_bytes(&value) as u64)?;
     * rt.cache_subquery(id, CachedSubquery::Scalar(value), held);
     * ```
     */
    pub(crate) fn cache_subquery(&mut self, id: usize, entry: CachedSubquery, held: Reservation) {
        self.subquery_cache.insert(
            id,
            CacheEntry {
                result: entry,
                _held: held,
            },
        );
    }

    /**
     * Drop the cached results of the uncorrelated subqueries `ids`, so their next use
     * runs them again. A recursive CTE calls it whenever its working table changes, with
     * the subqueries that read the working table
     * ([`SubPlan::reads_working_table`](coordinator_plan::SubPlan)): within one round such
     * a subquery still runs once, but every round sees its own working table.
     *
     * # Examples
     *
     * ```ignore
     * rt.push_recursive_frame(frontier);
     * rt.forget_subqueries(&readers);
     * ```
     */
    pub(crate) fn forget_subqueries(&mut self, ids: &[usize]) {
        for id in ids {
            self.subquery_cache.remove(id);
        }
    }

    /**
     * Drop cached subquery and materialized-CTE results after a sub-statement stages
     * writes (e.g. inside triggers or before `AFTER` triggers) so subsequent read-your-own-writes
     * queries observe the freshly staged snapshot instead of stale cached values.
     */
    pub(crate) fn invalidate_read_caches(&mut self) {
        self.materialized_ctes.clear();
        self.subquery_cache.clear();
        self.correlated_subquery_cache.clear();
    }

    pub(crate) fn clear_subquery_cache(&mut self) {
        self.invalidate_read_caches();
        self.runtime_filters.clear();
    }

    /**
     * Look up a *correlated* subquery's cached result by `(SubqueryId, correlation key)`.
     * `None` is a cache MISS — this outer-value combination has not been computed within
     * the statement (or the cache was cleared / is at capacity). The `key` is one
     * [`CorrCell`] per [`SubPlan::correlated_cols`](coordinator_plan::SubPlan) entry, in
     * that sorted order (build it with [`corr_key`](crate::corr_key::corr_key)).
     */
    pub(crate) fn cached_correlated_subquery(
        &self,
        id: usize,
        key: &[CorrCell],
    ) -> Option<&CachedSubquery> {
        // Alloc-free HIT probe (the hot per-outer-row path): the outer `get(&id)` is by a copy
        // `usize`, and the inner `get(key)` borrows the caller's `&[CorrCell]` directly
        // (`Vec<CorrCell>: Borrow<[CorrCell]>`) — so a hit clones NOTHING, where a flat
        // `(id, Vec<CorrCell>)` map would rebuild the whole tuple (deep-copying Text/Blob key
        // bytes) on every probe.
        self.correlated_subquery_cache
            .get(&id)
            .and_then(|inner| inner.get(key))
            .map(|e| &e.result)
    }

    /**
     * Store a *correlated* subquery's result under `(SubqueryId, correlation key)`, so a
     * later outer row with the same key reuses it. Bounded: once the cache holds
     * [`CORRELATED_CACHE_CAP`] entries in TOTAL (across all ids), a NEW key is DROPPED (this
     * is a no-op) rather than growing memory without limit — the evaluator simply re-runs the
     * subquery on the next miss for that key. An existing key is always updated
     * (it does not grow the map), so a re-store of a live key is never dropped.
     *
     * `held` is the memory `entry` takes against the statement's budget, as its caller
     * counted it; the memo adds the key's and holds both while it holds the entry, and
     * gives them back at once for a dropped key.
     *
     * # Errors
     *
     * `QUERY_MEMORY_LIMIT_EXCEEDED` - the key would take more memory than the statement's
     * `max_query_memory` allows.
     */
    pub(crate) fn cache_correlated_subquery(
        &mut self,
        id: usize,
        key: Vec<CorrCell>,
        entry: CachedSubquery,
        mut held: Reservation,
    ) -> Result<()> {
        // Cap on TOTAL entries across every id's inner map (the whole memo's memory). It is
        // summed here rather than tracked as a running counter so `take`/`restore` (which swap
        // whole maps) need no extra bookkeeping. This runs on a MISS only (~once per distinct
        // key) and #ids is tiny (the correlated subqueries in one statement), so the sum is
        // cheap; the hot HIT path never sums. An EXISTING key is always updated (no growth); a
        // NEW key is admitted only below the cap, else dropped so the caller re-runs next miss.
        let total: usize = self
            .correlated_subquery_cache
            .values()
            .map(|inner| inner.len())
            .sum();
        // The map keeps one key: the stored one for a live key (whose old entry, with the
        // key's memory, is dropped), else this one.
        let key_bytes = row_bytes(&key);
        match self.correlated_subquery_cache.get_mut(&id) {
            Some(inner) => {
                if total >= CORRELATED_CACHE_CAP && !inner.contains_key(&key) {
                    return Ok(());
                }
                held.grow(key_bytes)?;
                inner.insert(
                    key,
                    CacheEntry {
                        result: entry,
                        _held: held,
                    },
                );
            }
            None => {
                // A brand-new id always contributes a NEW key; admit only below the cap, and
                // avoid inserting an empty inner map when we would immediately drop the key.
                if total >= CORRELATED_CACHE_CAP {
                    return Ok(());
                }
                held.grow(key_bytes)?;
                let mut inner = HashMap::new();
                inner.insert(
                    key,
                    CacheEntry {
                        result: entry,
                        _held: held,
                    },
                );
                self.correlated_subquery_cache.insert(id, inner);
            }
        }
        Ok(())
    }

    /**
     * Whether the correlated-subquery memo is currently bypassed (see
     * [`correlated_cache_disabled`](Runtime#structfield.correlated_cache_disabled)). Read by
     * the `EvalCtx` subquery callbacks so a disabled memo re-runs the subplan for every
     * outer row rather than consulting or populating the cache.
     */
    pub(crate) fn correlated_cache_disabled(&self) -> bool {
        self.correlated_cache_disabled
    }

    /**
     * TEST/DIAGNOSTIC hook: turn the correlated-subquery memo off (`true`) or on
     * (`false`, the default). Tests drive cache-on vs cache-off through this to prove the
     * memo path returns byte-identical results to the per-row re-run path; normal operation
     * never calls it.
     */
    pub fn set_correlated_cache_disabled(&mut self, disabled: bool) {
        self.correlated_cache_disabled = disabled;
    }

    /**
     * TEST/DIAGNOSTIC hook: the number of distinct correlated-memo entries currently held
     * (across all subquery ids). A correctness test reads it after a drain to prove the
     * memo COLLAPSED many outer rows sharing a key into few subplan runs (a genuine hit),
     * not merely that it returned the right value. It reflects the LAST statement's run,
     * because the caches are cleared at the START of each statement's drain, not the end.
     */
    pub fn correlated_cache_len(&self) -> usize {
        self.correlated_subquery_cache
            .values()
            .map(|inner| inner.len())
            .sum()
    }

    /**
     * Push `rows` as the current recursive-CTE frontier before running a step round.
     * The matching [`pop_recursive_frame`](Runtime::pop_recursive_frame) must run
     * after the round so the stack stays balanced (nested recursive CTEs rely on it).
     */
    pub(crate) fn push_recursive_frame(&mut self, rows: Vec<Row>) {
        self.recursive_frames.push(RecursiveFrame::Rows(rows));
    }

    /** Push a native block frontier for a recursive CTE round. */
    pub(crate) fn push_recursive_block(&mut self, block: Block) {
        self.recursive_frames.push(RecursiveFrame::Block(block));
    }

    /**
     * Pop the current recursive-CTE frontier after a step round. Debug-asserts a
     * frame was present, catching a push/pop imbalance during development; in release
     * a stray pop is a harmless no-op rather than a panic.
     */
    pub(crate) fn pop_recursive_frame(&mut self) {
        let popped = self.recursive_frames.pop();
        debug_assert!(
            popped.is_some(),
            "pop_recursive_frame with no active frame (push/pop imbalance)"
        );
    }

    /**
     * A CLONE of the current recursive-CTE frontier (the top of the stack), for a
     * [`RecursiveScan`] to stream. Cloning gives the scan a stable view even if it is
     * rebuilt several times within one round (e.g. as a join's inner side). Reading it
     * with no active frame is a malformed plan (a `RecursiveScan` outside a recursive
     * step), so it errors rather than panicking.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` `RecursiveScan outside a recursive CTE step` when no frame is pushed.
     *
     * [`RecursiveScan`]: coordinator_plan::PlanNode::RecursiveScan
     */
    pub(crate) fn current_recursive_frame(&self) -> Result<Vec<Row>> {
        match self.recursive_frames.last() {
            Some(RecursiveFrame::Rows(rows)) => Ok(rows.clone()),
            Some(RecursiveFrame::Block(block)) => block.to_rows(),
            None => Err(Error::internal(
                "RecursiveScan outside a recursive CTE step",
            )),
        }
    }

    /** Clone the current native frontier without decoding its cells. */
    pub(crate) fn current_recursive_block(&self) -> Result<Block> {
        match self.recursive_frames.last() {
            Some(RecursiveFrame::Block(block)) => Ok(block.clone()),
            Some(RecursiveFrame::Rows(_)) => Err(Error::internal(
                "a block RecursiveScan cannot read a row frontier",
            )),
            None => Err(Error::internal(
                "RecursiveScan outside a recursive CTE step",
            )),
        }
    }

    /** Draw the next pseudo-random `i64`, advancing the connection's generator. */
    pub fn random_i64(&mut self) -> i64 {
        self.next_u64() as i64
    }

    /**
     * Fill `buf` with pseudo-random bytes, advancing the connection's generator.
     * Draws 8 bytes at a time and copies the needed prefix, so a partial trailing
     * chunk costs one draw, not one per byte.
     */
    pub fn fill_random(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }

    /**
     * SplitMix64: a fast, well-distributed 64-bit PRNG with a full 2^64 period. Each
     * call advances `rng_state` by the golden-ratio odd constant, then applies the
     * finalizing mix. Reproducible from the seed and free of the LCG lattice
     * artifacts a naive `state * a + c` would show.
     */
    fn next_u64(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/** Read the host clock as Unix nanoseconds, degrading a pre-epoch clock to zero. */
pub(crate) fn wall_now_ns() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos() as i128)
}

impl Default for Runtime {
    fn default() -> Self {
        Runtime::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /** An empty reservation against `rt`'s statement budget, for a cached test result. */
    fn held(rt: &Runtime) -> Reservation {
        Reservation::new(rt.memory())
    }

    #[test]
    fn prng_is_deterministic_from_seed() {
        let mut a = Runtime::new();
        let mut b = Runtime::new();
        let seq_a: Vec<i64> = (0..8).map(|_| a.random_i64()).collect();
        let seq_b: Vec<i64> = (0..8).map(|_| b.random_i64()).collect();
        assert_eq!(seq_a, seq_b, "same seed yields the same sequence");
    }

    #[test]
    fn prng_advances() {
        // Consecutive draws differ (a stuck PRNG would repeat). Not a randomness
        // proof, just a guard against a non-advancing state bug.
        let mut rt = Runtime::new();
        let first = rt.random_i64();
        let second = rt.random_i64();
        assert_ne!(first, second);
    }

    #[test]
    fn fill_random_fills_every_byte_including_partial_chunk() {
        // 13 bytes = one full 8-byte chunk + a 5-byte tail. Pin the EXACT bytes against
        // the PRNG sequence so the tail is contractually checked: a dropped tail (e.g.
        // switching `chunks_mut` to `chunks_exact_mut`) leaves bytes 8..13 zero and
        // fails here — the weaker "some byte is non-zero" check would not catch it,
        // since the first full chunk already supplies non-zero bytes.
        let mut rt = Runtime::new();
        let mut buf = [0u8; 13];
        rt.fill_random(&mut buf);

        // Independently derive the expected 13 bytes from two draws of a fresh runtime.
        // `random_i64().to_le_bytes()` is the same byte pattern `fill_random` copies
        // (`next_u64().to_le_bytes()`) — `as i64` only reinterprets the bits, it does
        // not change them.
        let mut reference = Runtime::new();
        let mut expected = Vec::with_capacity(16);
        expected.extend_from_slice(&reference.random_i64().to_le_bytes());
        expected.extend_from_slice(&reference.random_i64().to_le_bytes());
        assert_eq!(
            buf.as_slice(),
            &expected[..13],
            "every byte incl. the 5-byte tail"
        );
    }

    #[test]
    fn subquery_cache_insert_get_covers_every_variant() {
        let mut rt = Runtime::new();
        assert!(rt.cached_subquery(0).is_none(), "an empty cache is a miss");

        rt.cache_subquery(0, CachedSubquery::Scalar(Value::Int64(7)), held(&rt));
        rt.cache_subquery(1, CachedSubquery::Exists(true), held(&rt));
        rt.cache_subquery(
            2,
            CachedSubquery::InSet(Arc::new({
                let mut set = InSet::default();
                set.insert(Value::Int64(3));
                set
            })),
            held(&rt),
        );
        rt.cache_subquery(
            3,
            CachedSubquery::InRowSet(Arc::new(RowSet::Generic(HashSet::from([vec![
                Value::Int64(1),
                Value::Int64(2),
            ]])))),
            held(&rt),
        );

        match rt.cached_subquery(0) {
            Some(CachedSubquery::Scalar(Value::Int64(7))) => {}
            other => panic!("expected Scalar(7), got {other:?}"),
        }
        assert!(matches!(
            rt.cached_subquery(1),
            Some(CachedSubquery::Exists(true))
        ));
        match rt.cached_subquery(2) {
            Some(CachedSubquery::InSet(set)) => assert!(set.contains(&Value::Int64(3))),
            other => panic!("expected InSet, got {other:?}"),
        }
        match rt.cached_subquery(3) {
            Some(CachedSubquery::InRowSet(rows)) => {
                assert!(rows.contains(&[Value::Int64(1), Value::Int64(2)]));
            }
            other => panic!("expected InRowSet, got {other:?}"),
        }

        assert!(
            rt.cached_subquery(5).is_none(),
            "an id never inserted is still a miss"
        );
    }

    #[test]
    fn clear_subquery_cache_empties_both_maps_but_preserves_rng() {
        // A reference runtime advances its RNG identically so we can prove the clear
        // leaves the RNG stream untouched (not reseeded, not perturbed).
        let mut rt = Runtime::new();
        let mut reference = Runtime::new();
        assert_eq!(
            rt.random_i64(),
            reference.random_i64(),
            "same seed, first draw agrees"
        );

        // Seed both caches without advancing either runtime's RNG.
        rt.cache_subquery(0, CachedSubquery::Scalar(Value::Int64(1)), held(&rt));
        rt.cache_subquery(1, CachedSubquery::Exists(false), held(&rt));
        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(1)],
            CachedSubquery::Scalar(Value::Int64(9)),
            held(&rt),
        )
        .unwrap();
        assert!(rt.cached_subquery(0).is_some());
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(1)])
                .is_some()
        );

        rt.clear_subquery_cache();

        // The clear removes both kinds of cached subquery results.
        assert!(
            rt.cached_subquery(0).is_none(),
            "clear empties the uncorrelated subquery cache"
        );
        assert!(rt.cached_subquery(1).is_none());
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(1)])
                .is_none(),
            "clear empties the correlated subquery cache too"
        );
        // The RNG stream is unaffected: rt's next draw still matches the
        // reference that never cleared anything.
        assert_eq!(
            rt.random_i64(),
            reference.random_i64(),
            "RNG stream unaffected by clear"
        );
    }

    /**
     * A frame's single-column integer contents; `Value` has no `PartialEq`, so frames are
     * compared through this.
     */
    fn frame_ints(frame: &[Row]) -> Vec<i64> {
        frame
            .iter()
            .map(|r| match r.first() {
                Some(Value::Int64(i)) => *i,
                other => panic!("expected a single Integer column, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn recursive_frame_missing_is_an_error_not_a_panic() {
        // Reading the frontier with no active step is a malformed plan (a bare
        // RecursiveScan). It must surface an error, never panic.
        let rt = Runtime::new();
        assert!(rt.current_recursive_frame().is_err());
    }

    #[test]
    fn recursive_frame_push_returns_a_clone_and_pop_restores() {
        let mut rt = Runtime::new();
        let frame = vec![vec![Value::Int64(1)], vec![Value::Int64(2)]];
        rt.push_recursive_frame(frame.clone());

        let seen = rt.current_recursive_frame().expect("frame present");
        assert_eq!(
            frame_ints(&seen),
            vec![1, 2],
            "current frame is the pushed rows"
        );
        // A second read yields an independent clone (mutating one must not touch the
        // stack), so a RecursiveScan rebuilt mid-round always sees the same frontier.
        let mut seen2 = rt.current_recursive_frame().unwrap();
        seen2.clear();
        assert_eq!(
            frame_ints(&rt.current_recursive_frame().unwrap()),
            vec![1, 2],
            "reads are independent clones"
        );

        rt.pop_recursive_frame();
        assert!(
            rt.current_recursive_frame().is_err(),
            "pop clears the frame"
        );
    }

    #[test]
    fn correlated_cache_hit_and_miss_by_id_and_key() {
        let mut rt = Runtime::new();
        // A miss on an empty cache.
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(1)])
                .is_none(),
            "empty is a miss"
        );

        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(1)],
            CachedSubquery::Scalar(Value::Int64(10)),
            held(&rt),
        )
        .unwrap();
        // A hit on the exact (id, key).
        match rt.cached_correlated_subquery(0, &[Value::Int64(1)]) {
            Some(CachedSubquery::Scalar(Value::Int64(10))) => {}
            other => panic!("expected Scalar(10), got {other:?}"),
        }
        // Same id, DIFFERENT key -> miss (the key is part of the identity).
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(2)])
                .is_none(),
            "different key is a miss"
        );
        // Different id, same key -> miss (the id is part of the identity).
        assert!(
            rt.cached_correlated_subquery(1, &[Value::Int64(1)])
                .is_none(),
            "different id is a miss"
        );
        // A multi-column key is matched element-wise, in order.
        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(1), Value::string("g")],
            CachedSubquery::Exists(true),
            held(&rt),
        )
        .unwrap();
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(1), Value::string("g")])
                .is_some(),
            "multi-column key hits"
        );
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(1), Value::string("h")])
                .is_none(),
            "one differing key element is a miss"
        );
    }

    #[test]
    fn correlated_cache_cap_stops_new_keys_but_serves_and_updates_existing() {
        let mut rt = Runtime::new();
        // Fill exactly to capacity with distinct keys (id 0, key [Int(i)]).
        for i in 0..CORRELATED_CACHE_CAP as i64 {
            rt.cache_correlated_subquery(
                0,
                vec![Value::Int64(i)],
                CachedSubquery::Exists(true),
                held(&rt),
            )
            .unwrap();
        }
        assert_eq!(
            rt.correlated_cache_len(),
            CORRELATED_CACHE_CAP,
            "filled to the cap"
        );

        // A NEW key past the cap is DROPPED (no growth, no panic).
        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(CORRELATED_CACHE_CAP as i64)],
            CachedSubquery::Exists(false),
            held(&rt),
        )
        .unwrap();
        assert_eq!(
            rt.correlated_cache_len(),
            CORRELATED_CACHE_CAP,
            "a new key past the cap is dropped"
        );
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(CORRELATED_CACHE_CAP as i64)])
                .is_none(),
            "the dropped new key is a miss (caller re-runs the subquery)"
        );

        // An EXISTING key is still served...
        assert!(
            rt.cached_correlated_subquery(0, &[Value::Int64(0)])
                .is_some(),
            "existing key still served at cap"
        );
        // ...and can be UPDATED at the cap (updating a present key does not grow the map).
        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(0)],
            CachedSubquery::Scalar(Value::Int64(99)),
            held(&rt),
        )
        .unwrap();
        assert_eq!(
            rt.correlated_cache_len(),
            CORRELATED_CACHE_CAP,
            "updating a live key does not grow past the cap"
        );
        match rt.cached_correlated_subquery(0, &[Value::Int64(0)]) {
            Some(CachedSubquery::Scalar(Value::Int64(99))) => {}
            other => panic!("an existing key is updated in place at the cap, got {other:?}"),
        }
    }

    #[test]
    fn correlated_cache_key_is_value_exact() {
        // The correlation key is the exact value (no folding): Int64(2), Float64(2.0), and
        // String("2") are three DISTINCT cache keys, so the cache never relies on the
        // planner keeping one correlated column at one type to tell them apart.
        let mut rt = Runtime::new();
        rt.cache_correlated_subquery(
            0,
            vec![Value::Int64(2)],
            CachedSubquery::Scalar(Value::string("Int64")),
            held(&rt),
        )
        .unwrap();
        rt.cache_correlated_subquery(
            0,
            vec![Value::Float64(2.0)],
            CachedSubquery::Scalar(Value::string("Float64")),
            held(&rt),
        )
        .unwrap();
        rt.cache_correlated_subquery(
            0,
            vec![Value::string("2")],
            CachedSubquery::Scalar(Value::string("String")),
            held(&rt),
        )
        .unwrap();
        assert_eq!(
            rt.correlated_cache_len(),
            3,
            "Int64/Float64/String keys do not collide"
        );
        match rt.cached_correlated_subquery(0, &[Value::Int64(2)]) {
            Some(CachedSubquery::Scalar(v)) => assert_eq!(*v, Value::string("Int64")),
            other => panic!("Int64(2) key -> Int64, got {other:?}"),
        }
        match rt.cached_correlated_subquery(0, &[Value::Float64(2.0)]) {
            Some(CachedSubquery::Scalar(v)) => assert_eq!(*v, Value::string("Float64")),
            other => panic!("Float64(2.0) key -> Float64, got {other:?}"),
        }
    }

    #[test]
    fn forget_subqueries_drops_only_the_named_results() {
        // A recursive round drops the results of the subqueries that read the working
        // table; every other cached result stays for the rest of the statement.
        let mut rt = Runtime::new();
        rt.cache_subquery(0, CachedSubquery::Exists(true), held(&rt));
        rt.cache_subquery(1, CachedSubquery::Exists(false), held(&rt));
        rt.cache_subquery(2, CachedSubquery::Exists(true), held(&rt));
        rt.forget_subqueries(&[0, 2, 7]);
        assert!(rt.cached_subquery(0).is_none());
        assert!(matches!(
            rt.cached_subquery(1),
            Some(CachedSubquery::Exists(false))
        ));
        assert!(rt.cached_subquery(2).is_none());
    }

    #[test]
    fn recursive_frames_nest_as_a_stack() {
        // An inner recursive CTE pushes its own frame atop an outer one; the inner is
        // always on top, and popping it restores the outer frontier.
        let mut rt = Runtime::new();
        rt.push_recursive_frame(vec![vec![Value::Int64(10)]]);
        rt.push_recursive_frame(vec![vec![Value::Int64(20)]]);
        assert_eq!(
            frame_ints(&rt.current_recursive_frame().unwrap()),
            vec![20],
            "innermost frame on top"
        );
        rt.pop_recursive_frame();
        assert_eq!(
            frame_ints(&rt.current_recursive_frame().unwrap()),
            vec![10],
            "outer frame restored"
        );
        rt.pop_recursive_frame();
        assert!(rt.current_recursive_frame().is_err());
    }

    #[test]
    fn runtime_filter_registry_lifecycle_and_thread_safety() {
        use coordinator_plan::{RuntimeFilterConsumer, RuntimeFilterId};
        use coordinator_storage::{DEFAULT_RUNTIME_FILTER_MAX_BYTES, RuntimeFilterBuilder};

        let mut rt = Runtime::new();
        let registry = Arc::clone(rt.runtime_filters());

        let pending = registry.register(1, DataType::UInt64);
        assert!(pending.is_pending());
        assert!(
            registry
                .resolve_bindings(&[RuntimeFilterConsumer {
                    id: RuntimeFilterId(1),
                    column: 0,
                    key_type: DataType::UInt64,
                }])
                .is_empty(),
            "pending filters must be skipped when resolving scan bindings"
        );

        let mut builder = RuntimeFilterBuilder::new(
            DataType::UInt64,
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            rt.memory(),
        );
        builder.insert_u64(10);
        builder.insert_u64(20);
        registry.publish(Arc::new(builder.build(1)));

        registry.bypass(2, DataType::UInt64);
        let resolved = rt.resolve_runtime_filters(&[
            RuntimeFilterConsumer {
                id: RuntimeFilterId(1),
                column: 3,
                key_type: DataType::UInt64,
            },
            RuntimeFilterConsumer {
                id: RuntimeFilterId(2),
                column: 4,
                key_type: DataType::UInt64,
            },
            RuntimeFilterConsumer {
                id: RuntimeFilterId(99),
                column: 5,
                key_type: DataType::UInt64,
            },
        ]);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].column, 3);
        assert!(resolved[0].filter.is_ready());
        assert!(resolved[0].filter.may_contain_u64(10));
        assert!(!resolved[0].filter.may_contain_u64(999));

        // Concurrent readers across worker threads share the registry safely.
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let reg = Arc::clone(&registry);
                std::thread::spawn(move || {
                    let f = reg.get(1).expect("filter 1 present");
                    assert!(f.may_contain_u64(20));
                    assert!(!f.may_contain_u64(30));
                })
            })
            .collect();
        for handle in readers {
            handle.join().unwrap();
        }

        // Re-publishing under the same ID replaces the old filter (safe for loops/re-runs).
        let mut builder2 = RuntimeFilterBuilder::new(
            DataType::UInt64,
            DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            rt.memory(),
        );
        builder2.insert_u64(30);
        registry.publish(Arc::new(builder2.build(1)));
        let updated = registry.get(1).expect("updated filter 1");
        assert!(updated.may_contain_u64(30));
        assert!(!updated.may_contain_u64(10));

        // Disabled settings short-circuit resolution cleanly.
        let mut disabled = rt.query_settings().clone();
        disabled.enable_runtime_bloom_filters = false;
        rt.set_query_settings(disabled);
        assert!(
            rt.resolve_runtime_filters(&[RuntimeFilterConsumer {
                id: RuntimeFilterId(1),
                column: 3,
                key_type: DataType::UInt64,
            }])
            .is_empty()
        );

        // `reset_for_request` replaces the registry with an empty one.
        rt.reset_for_request(QuerySettings::default());
        assert!(rt.runtime_filters().get(1).is_none());
    }

    #[test]
    fn max_query_time_u64_max_does_not_panic() {
        let mut rt = Runtime::new();
        let settings = QuerySettings {
            max_query_time: u64::MAX,
            ..QuerySettings::default()
        };
        rt.set_query_settings(settings);
        rt.start_statement_memory();
        assert!(rt.check_deadline().is_ok());
    }
}
