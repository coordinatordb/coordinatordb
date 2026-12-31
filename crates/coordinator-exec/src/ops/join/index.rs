/*! Hash, packed, dense-grid, and integer join indexes shared across block join paths. */

use hashbrown::hash_map::Entry;
use hashbrown::{HashMap, HashTable};
use std::hash::{BuildHasher, Hash};
use std::mem::size_of;
use std::sync::{Arc, OnceLock, mpsc};

use coordinator_columns::{Block, Column};
use coordinator_expr::{EvalExpr, eval_block};
use coordinator_types::{Collation, DataType, Result, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, column_join_key};
use crate::memory::{MemoryTracker, Reservation};
use crate::runtime::Runtime;

use super::NO_OUTER;

pub(super) struct BlockProbe {
    pub(super) block: Block,
    pub(super) keys: Vec<Column>,
    pub(super) next_row: usize,
    pub(super) next_match: usize,
}

#[inline]
pub(super) fn integer_value(column: &Column, row: usize) -> Result<Option<u64>> {
    if column.buffer().is_some() {
        return Ok(if column.is_null(row) {
            None
        } else {
            column.as_u64(row)
        });
    }
    Ok(match column.value(row)? {
        Value::Null => None,
        Value::UInt64(value) => Some(value),
        Value::Int64(value) => Some(value as u64),
        _ => None,
    })
}

pub(super) fn eval_join_columns(
    rt: &mut Runtime,
    env: Env<'_>,
    keys: &[EvalExpr],
    types: &[DataType],
    block: &Block,
) -> Result<Vec<Column>> {
    keys.iter()
        .zip(types)
        .map(|(expr, ty)| {
            eval_block(
                expr,
                &ty.make_nullable_safe(),
                block,
                &mut EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                },
            )
        })
        .collect()
}

pub(super) fn block_join_key(
    columns: &[Column],
    row: usize,
    collations: &[Collation],
    out: &mut Vec<BlockKey>,
) -> bool {
    out.clear();
    for (position, column) in columns.iter().enumerate() {
        let Some(key) = column_join_key(
            column,
            row,
            collations
                .get(position)
                .copied()
                .unwrap_or(Collation::Binary),
        ) else {
            return false;
        };
        out.push(key);
    }
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum JoinField {
    Bytes,
    Integer,
    Float,
}

/** Pack a tuple using lengths for strings and fixed-width integers for numeric keys. */
#[inline]
pub(super) fn pack_join_key<'a>(
    keys: impl IntoIterator<Item = &'a Column>,
    fields: &[JoinField],
    row: usize,
    bytes: &mut Vec<u8>,
) -> Result<Option<u64>> {
    bytes.clear();
    for (column, &field) in keys.into_iter().zip(fields) {
        if column.is_null(row) {
            return Ok(None);
        }
        if field == JoinField::Bytes {
            let value = column.as_bytes(row).unwrap_or_default();
            bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
            bytes.extend_from_slice(value);
        } else if field == JoinField::Float {
            // Float joins use the same bitwise identity as column_join_key.
            let value = column.as_f64(row).expect("floating join key");
            bytes.extend_from_slice(&value.to_bits().to_le_bytes());
        } else {
            let value = crate::hash_table::u64_key(column, row)?;
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    Ok(Some(crate::hash_table::hash_value(bytes.as_slice())))
}

struct PackedJoinEntry {
    key: Box<[u8]>,
    hash: u64,
    first: usize,
    last: usize,
}

#[derive(Default)]
pub(super) struct PackedJoinBin {
    bytes: Vec<u8>,
    rows: Vec<(usize, usize, u64)>,
}

impl PackedJoinBin {
    #[inline]
    pub(super) fn push(&mut self, hash: u64, row: usize, key: &[u8]) {
        self.bytes.extend_from_slice(key);
        self.rows.push((self.bytes.len(), row, hash));
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes.capacity() + self.rows.capacity() * size_of::<(usize, usize, u64)>()
    }
}

/** A blocked Bloom filter uses two bits in a single cache line word per key. */
struct JoinKeyFilter {
    words: Vec<u64>,
    _held: Reservation,
}

impl JoinKeyFilter {
    fn position(&self, hash: u64) -> (usize, u64) {
        let word = (hash >> 24) as usize & (self.words.len() - 1);
        let bits = (1u64 << (hash & 63)) | (1u64 << ((hash >> 12) & 63));
        (word, bits)
    }

    fn may_contain(&self, hash: u64) -> bool {
        let (word, bits) = self.position(hash);
        self.words[word] & bits == bits
    }
}

pub(super) struct PackedJoinIndex {
    pub(super) fields: Arc<[JoinField]>,
    integer_bounds: Option<(usize, u64, u64)>,
    pub(super) pair: Option<DenseJoinPair>,
    grid: Option<DenseJoinGrid>,
    flat_pairs: Vec<HashTable<FlatPairEntry>>,
    shards: Vec<HashTable<PackedJoinEntry>>,
    filter: OnceLock<JoinKeyFilter>,
    _held: Vec<Reservation>,
}

struct FlatPairEntry {
    keys: [u64; 2],
    hash: u64,
    first: usize,
    last: usize,
}

/**
 * Direct 2D index for dense `(integer, integer)` composite keys.
 *
 * Keeps duplicate build rows chained through `links` in build order while avoiding
 * per-key hashing and heap allocations during both build and probe.
 */
struct DenseJoinGrid {
    low0: u64,
    span0: u64,
    low1: u64,
    span1: u64,
    slots: Vec<usize>,
}

impl DenseJoinGrid {
    fn build(
        bins: &[PackedJoinBin],
        links: &mut [usize],
        rt: &Runtime,
    ) -> Result<Option<(Self, Reservation)>> {
        const MAX_SLOTS: u64 = 1 << 23;
        let count: usize = bins.iter().map(|bin| bin.rows.len()).sum();
        if count == 0 {
            return Ok(None);
        }
        let decode = |key: &[u8]| {
            u64::from_le_bytes([
                key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
            ])
        };
        let mut low0 = u64::MAX;
        let mut high0 = 0u64;
        let mut low1 = u64::MAX;
        let mut high1 = 0u64;
        for bin in bins {
            rt.check_deadline()?;
            for pair in bin.bytes.as_chunks::<16>().0 {
                let k0 = decode(pair);
                let k1 = decode(&pair[8..]);
                low0 = low0.min(k0);
                high0 = high0.max(k0);
                low1 = low1.min(k1);
                high1 = high1.max(k1);
            }
        }
        let Some(span0) = high0.checked_sub(low0).and_then(|d| d.checked_add(1)) else {
            return Ok(None);
        };
        let Some(span1) = high1.checked_sub(low1).and_then(|d| d.checked_add(1)) else {
            return Ok(None);
        };
        let Some(area) = span0.checked_mul(span1) else {
            return Ok(None);
        };
        let budget = (count.saturating_mul(2).max(256) as u64).min(MAX_SLOTS);
        if area > budget {
            return Ok(None);
        }
        let len = area as usize;
        let mut held = Reservation::new(rt.memory());
        if held.grow((len * size_of::<usize>()) as u64).is_err() {
            return Ok(None);
        }
        let mut slots = vec![usize::MAX; len];
        let mut tails: HashMap<usize, usize> = HashMap::new();
        for bin in bins {
            rt.check_deadline()?;
            for (pair, &(_, row, _)) in bin.bytes.as_chunks::<16>().0.iter().zip(&bin.rows) {
                let index = ((decode(pair) - low0) * span1 + (decode(&pair[8..]) - low1)) as usize;
                let head = slots[index];
                if head == usize::MAX {
                    slots[index] = row;
                } else {
                    // All rows with identical keys share one hash bin in original build order.
                    let prev = tails.insert(index, row).unwrap_or(head);
                    links[prev] = row;
                }
            }
        }
        Ok(Some((
            Self {
                low0,
                span0,
                low1,
                span1,
                slots,
            },
            held,
        )))
    }

    #[inline]
    fn first(&self, k0: u64, k1: u64) -> usize {
        let i0 = k0.wrapping_sub(self.low0);
        let i1 = k1.wrapping_sub(self.low1);
        if i0 < self.span0 && i1 < self.span1 {
            self.slots[(i0 * self.span1 + i1) as usize]
        } else {
            usize::MAX
        }
    }
}

/** A dense unique integer component identifies at most one build row. Compare
 * the second component at that slot, retaining the packed key's exact bit identity. */
pub(super) struct DenseJoinPair {
    low: u64,
    slots: Vec<(u64, usize)>,
}

impl DenseJoinPair {
    fn build(bins: &[PackedJoinBin], rt: &Runtime) -> Result<Option<(Self, Reservation)>> {
        let count: usize = bins.iter().map(|bin| bin.rows.len()).sum();
        if count == 0 {
            return Ok(None);
        }
        let decode = |key: &[u8]| {
            u64::from_le_bytes([
                key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
            ])
        };
        let mut low = u64::MAX;
        let mut high = 0;
        for bin in bins {
            rt.check_deadline()?;
            for pair in bin.bytes.as_chunks::<16>().0 {
                let first = decode(pair);
                low = low.min(first);
                high = high.max(first);
            }
        }
        if high - low >= count.saturating_mul(2) as u64 {
            return Ok(None);
        }
        let len = (high - low) as usize + 1;
        let mut held = Reservation::new(rt.memory());
        if held.grow((len * size_of::<(u64, usize)>()) as u64).is_err() {
            return Ok(None);
        }
        let mut slots = vec![(0, usize::MAX); len];
        for bin in bins {
            rt.check_deadline()?;
            for (pair, &(_, row, _)) in bin.bytes.as_chunks::<16>().0.iter().zip(&bin.rows) {
                let slot = &mut slots[(decode(pair) - low) as usize];
                if slot.1 != usize::MAX {
                    return Ok(None);
                }
                *slot = (decode(&pair[8..]), row);
            }
        }
        Ok(Some((Self { low, slots }, held)))
    }

    #[inline]
    pub(super) fn first(&self, key: u64, other: u64) -> usize {
        self.slots
            .get(key.wrapping_sub(self.low) as usize)
            .filter(|(bits, _)| *bits == other)
            .map_or(usize::MAX, |entry| entry.1)
    }
}

impl PackedJoinIndex {
    pub(super) fn build(
        bins: Vec<PackedJoinBin>,
        fields: Arc<[JoinField]>,
        integer_bounds: Option<(usize, u64, u64)>,
        links: &mut [usize],
        rt: &Runtime,
    ) -> Result<Self> {
        if fields.as_ref() == [JoinField::Integer, JoinField::Integer]
            && let Some((grid, held)) = DenseJoinGrid::build(&bins, links, rt)?
        {
            return Ok(Self {
                fields,
                integer_bounds,
                pair: None,
                grid: Some(grid),
                flat_pairs: Vec::new(),
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: vec![held],
            });
        }
        if matches!(
            fields.as_ref(),
            [JoinField::Integer, JoinField::Float | JoinField::Integer]
        ) && let Some((pair, held)) = DenseJoinPair::build(&bins, rt)?
        {
            return Ok(Self {
                fields,
                integer_bounds,
                pair: Some(pair),
                grid: None,
                flat_pairs: Vec::new(),
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: vec![held],
            });
        }
        let workers = bins.len();
        if matches!(
            fields.as_ref(),
            [
                JoinField::Integer | JoinField::Float,
                JoinField::Integer | JoinField::Float
            ]
        ) {
            let jobs = bins
                .into_iter()
                .map(|bin| {
                    let check = rt.statement_check();
                    let memory = rt.memory().clone();
                    crate::pipeline::Processor::new(Vec::new(), move || {
                        let mut table: HashTable<FlatPairEntry> =
                            HashTable::with_capacity(bin.rows.len());
                        let mut duplicates = Vec::new();
                        let mut held = Reservation::batched(&memory);
                        for (index, (pair, &(_, row, hash))) in bin
                            .bytes
                            .as_chunks::<16>()
                            .0
                            .iter()
                            .zip(&bin.rows)
                            .enumerate()
                        {
                            if index % 1024 == 0 {
                                check.check()?;
                            }
                            let keys = [
                                u64::from_le_bytes([
                                    pair[0], pair[1], pair[2], pair[3], pair[4], pair[5], pair[6],
                                    pair[7],
                                ]),
                                u64::from_le_bytes([
                                    pair[8], pair[9], pair[10], pair[11], pair[12], pair[13],
                                    pair[14], pair[15],
                                ]),
                            ];
                            if let Some(entry) = table.find_mut(hash, |entry| entry.keys == keys) {
                                duplicates.push((entry.last, row));
                                entry.last = row;
                            } else {
                                held.grow(size_of::<FlatPairEntry>() as u64)?;
                                table.insert_unique(
                                    hash,
                                    FlatPairEntry {
                                        keys,
                                        hash,
                                        first: row,
                                        last: row,
                                    },
                                    |entry| entry.hash,
                                );
                            }
                        }
                        held.settle();
                        Ok((table, duplicates, held))
                    })
                })
                .collect();
            let mut flat_pairs = Vec::with_capacity(workers);
            let mut held = Vec::with_capacity(workers);
            for (table, duplicates, reservation) in crate::pipeline::run(workers, jobs)? {
                for (previous, row) in duplicates {
                    links[previous] = row;
                }
                flat_pairs.push(table);
                held.push(reservation);
            }
            return Ok(Self {
                fields,
                integer_bounds,
                pair: None,
                grid: None,
                flat_pairs,
                shards: Vec::new(),
                filter: OnceLock::new(),
                _held: held,
            });
        }
        let jobs = bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table: HashTable<PackedJoinEntry> = HashTable::new();
                    let mut duplicates = Vec::new();
                    let mut held = Reservation::batched(&memory);
                    let mut start = 0;
                    for (index, (end, row, hash)) in bin.rows.into_iter().enumerate() {
                        if index % 1024 == 0 {
                            check.check()?;
                        }
                        let key = &bin.bytes[start..end];
                        start = end;
                        if let Some(entry) = table.find_mut(hash, |entry| entry.key.as_ref() == key)
                        {
                            duplicates.push((entry.last, row));
                            entry.last = row;
                        } else {
                            held.grow(
                                (size_of::<PackedJoinEntry>() + size_of::<usize>() + key.len())
                                    as u64,
                            )?;
                            table.insert_unique(
                                hash,
                                PackedJoinEntry {
                                    key: key.into(),
                                    hash,
                                    first: row,
                                    last: row,
                                },
                                |entry| entry.hash,
                            );
                        }
                    }
                    held.settle();
                    Ok((table, duplicates, held))
                })
            })
            .collect();
        let mut shards = Vec::with_capacity(workers);
        let mut held = Vec::with_capacity(workers);
        for (table, duplicates, reservation) in crate::pipeline::run(workers, jobs)? {
            for (previous, row) in duplicates {
                links[previous] = row;
            }
            shards.push(table);
            held.push(reservation);
        }
        Ok(Self {
            fields,
            integer_bounds,
            pair: None,
            grid: None,
            flat_pairs: Vec::new(),
            shards,
            filter: OnceLock::new(),
            _held: held,
        })
    }

    /** Reject composite keys by their integer component before packing any string. */
    pub(super) fn probe<'a>(
        &self,
        columns: impl Iterator<Item = &'a Column> + Clone,
        row: usize,
        bytes: &mut Vec<u8>,
        filter: bool,
    ) -> Result<usize> {
        if self.grid.is_some() || self.pair.is_some() || !self.flat_pairs.is_empty() {
            let mut iter = columns;
            let c0 = iter.next().expect("first composite key");
            let c1 = iter.next().expect("second composite key");
            if c0.is_null(row) || c1.is_null(row) {
                return Ok(usize::MAX);
            }
            let read = |column: &Column, field: JoinField| -> Result<u64> {
                if field == JoinField::Float {
                    Ok(column.as_f64(row).expect("floating join key").to_bits())
                } else {
                    crate::hash_table::u64_key(column, row)
                }
            };
            let k0 = read(c0, self.fields[0])?;
            let k1 = read(c1, self.fields[1])?;
            if let Some(grid) = &self.grid {
                return Ok(grid.first(k0, k1));
            }
            if let Some(pair) = &self.pair {
                return Ok(pair.first(k0, k1));
            }
            let mut raw = [0u8; 16];
            raw[..8].copy_from_slice(&k0.to_le_bytes());
            raw[8..].copy_from_slice(&k1.to_le_bytes());
            let hash = crate::hash_table::hash_value(raw.as_slice());
            if filter
                && self
                    .filter
                    .get()
                    .is_some_and(|filter| !filter.may_contain(hash))
            {
                return Ok(usize::MAX);
            }
            return Ok(self.flat_pairs[hash as usize % self.flat_pairs.len()]
                .find(hash, |entry| entry.keys == [k0, k1])
                .map_or(usize::MAX, |entry| entry.first));
        }
        if let Some((position, low, high)) = self.integer_bounds {
            let column = columns.clone().nth(position).expect("integer join key");
            if integer_value(column, row)?.is_none_or(|value| value < low || value > high) {
                return Ok(usize::MAX);
            }
        }
        Ok(pack_join_key(columns, &self.fields, row, bytes)?
            .map_or(usize::MAX, |hash| self.first(hash, bytes, filter)))
    }

    /** Build the membership filter only after the probe sample finds enough misses. */
    pub(super) fn enable_filter(&self, rt: &Runtime) -> Result<bool> {
        if self.grid.is_some() || self.pair.is_some() {
            return Ok(false);
        }
        if self.filter.get().is_some() {
            return Ok(true);
        }
        let count = if !self.flat_pairs.is_empty() {
            self.flat_pairs.iter().map(HashTable::len).sum::<usize>()
        } else {
            self.shards.iter().map(HashTable::len).sum::<usize>()
        };
        let words = count.div_ceil(8).clamp(1, 1 << 18).next_power_of_two();
        let mut held = Reservation::new(rt.memory());
        if held.grow((words * size_of::<u64>()) as u64).is_err() {
            return Ok(false);
        }
        let mut filter = JoinKeyFilter {
            words: vec![0; words],
            _held: held,
        };
        if !self.flat_pairs.is_empty() {
            for (i, entry) in self.flat_pairs.iter().flat_map(HashTable::iter).enumerate() {
                if i % 4096 == 0 {
                    rt.check_deadline()?;
                }
                let (word, bits) = filter.position(entry.hash);
                filter.words[word] |= bits;
            }
        } else {
            for (i, entry) in self.shards.iter().flat_map(HashTable::iter).enumerate() {
                if i % 4096 == 0 {
                    rt.check_deadline()?;
                }
                let (word, bits) = filter.position(entry.hash);
                filter.words[word] |= bits;
            }
        }
        let _ = self.filter.set(filter);
        Ok(true)
    }

    pub(super) fn first(&self, hash: u64, key: &[u8], filter: bool) -> usize {
        if let Some(grid) = &self.grid {
            return grid.first(
                u64::from_le_bytes([
                    key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
                ]),
                u64::from_le_bytes([
                    key[8], key[9], key[10], key[11], key[12], key[13], key[14], key[15],
                ]),
            );
        }
        if let Some(pair) = &self.pair {
            return pair.first(
                u64::from_le_bytes([
                    key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
                ]),
                u64::from_le_bytes([
                    key[8], key[9], key[10], key[11], key[12], key[13], key[14], key[15],
                ]),
            );
        }
        if filter
            && self
                .filter
                .get()
                .is_some_and(|filter| !filter.may_contain(hash))
        {
            return usize::MAX;
        }
        if !self.flat_pairs.is_empty() {
            let keys = [
                u64::from_le_bytes([
                    key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
                ]),
                u64::from_le_bytes([
                    key[8], key[9], key[10], key[11], key[12], key[13], key[14], key[15],
                ]),
            ];
            return self.flat_pairs[hash as usize % self.flat_pairs.len()]
                .find(hash, |entry| entry.keys == keys)
                .map_or(usize::MAX, |entry| entry.first);
        }
        self.shards[hash as usize % self.shards.len()]
            .find(hash, |entry| entry.key.as_ref() == key)
            .map_or(usize::MAX, |entry| entry.first)
    }
}

pub(super) struct ProbeTask {
    pub(super) blocks: mpsc::Receiver<Result<Block>>,
    pub(super) finished: mpsc::Receiver<Result<()>>,
}

/** Hash partitions retain the original build-row positions for stable duplicate chains. */
pub(super) struct JoinIndex<K> {
    shards: Vec<HashMap<K, (usize, usize)>>,
    _held: Vec<Reservation>,
}

impl<K> Default for JoinIndex<K> {
    fn default() -> Self {
        Self {
            shards: Vec::new(),
            _held: Vec::new(),
        }
    }
}

#[inline]
fn shard_for<K: Hash + ?Sized>(key: &K, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    foldhash::fast::FixedState::default().hash_one(key) as usize % shards
}

impl<K: Eq + Hash> JoinIndex<K> {
    #[inline]
    pub(super) fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<&(usize, usize)>
    where
        K: std::borrow::Borrow<Q>,
    {
        self.shards.get(shard_for(key, self.shards.len()))?.get(key)
    }
}

#[inline]
pub(super) fn integer_bin(key: u64, mask: usize) -> usize {
    foldhash::fast::FixedState::default().hash_one(key) as usize & mask
}

/** Use a direct row address when integer keys occupy a compact range. */
pub(super) enum IntegerIndex {
    Hash(HashMap<u64, (usize, usize)>),
    Partitioned(JoinIndex<u64>),
    Dense {
        base: u64,
        heads: Vec<usize>,
        unique: bool,
    },
}

impl Default for IntegerIndex {
    fn default() -> Self {
        Self::Hash(HashMap::new())
    }
}

impl IntegerIndex {
    pub(super) fn signed_bounds(&self) -> Option<(u64, u64)> {
        let bounds = |keys: &mut dyn Iterator<Item = &u64>| {
            let first = *keys.next()? as i64;
            let (lo, hi) = keys.fold((first, first), |(lo, hi), &key| {
                (lo.min(key as i64), hi.max(key as i64))
            });
            Some((lo as u64, hi as u64))
        };
        match self {
            Self::Hash(table) => bounds(&mut table.keys()),
            Self::Partitioned(index) => {
                bounds(&mut index.shards.iter().flat_map(|shard| shard.keys()))
            }
            // A dense index cannot span the raw unsigned gap between opposite signs.
            Self::Dense { .. } => None,
        }
    }

    pub(super) fn probe_keys(&self) -> Option<Vec<u64>> {
        const MAX_PROBE_KEYS: usize = 1024;
        match self {
            Self::Hash(table) if table.len() <= MAX_PROBE_KEYS => {
                Some(table.keys().copied().collect())
            }
            Self::Partitioned(index)
                if index.shards.iter().map(HashMap::len).sum::<usize>() <= MAX_PROBE_KEYS =>
            {
                Some(
                    index
                        .shards
                        .iter()
                        .flat_map(|shard| shard.keys().copied())
                        .collect(),
                )
            }
            Self::Dense { base, heads, .. } if heads.len() <= 2 * MAX_PROBE_KEYS => {
                let keys: Vec<_> = heads
                    .iter()
                    .enumerate()
                    .filter(|(_, head)| **head != usize::MAX)
                    .take(MAX_PROBE_KEYS + 1)
                    .map(|(i, _)| base + i as u64)
                    .collect();
                (keys.len() <= MAX_PROBE_KEYS).then_some(keys)
            }
            _ => None,
        }
    }

    pub(super) fn build(
        table: HashMap<u64, (usize, usize)>,
        range: Option<(u64, u64)>,
        held: &mut Reservation,
    ) -> Self {
        if let Some((min, max)) = range
            && let Some(span) = max.checked_sub(min).and_then(|n| n.checked_add(1))
            && span <= (table.len() as u64).saturating_mul(2)
            && held.grow(span * size_of::<usize>() as u64).is_ok()
        {
            let mut heads = vec![usize::MAX; span as usize];
            let bytes = table.len() * size_of::<(u64, (usize, usize))>();
            let mut unique = true;
            for (key, (first, last)) in table {
                unique &= first == last;
                heads[(key - min) as usize] = first;
            }
            held.shrink(bytes as u64);
            return Self::Dense {
                base: min,
                heads,
                unique,
            };
        }
        Self::Hash(table)
    }

    /** Each worker owns its hash table. Duplicate links are applied in input order
     * and compact domains keep the same direct addressing used by the serial build. */
    pub(super) fn from_bins(
        bins: Vec<Vec<(u64, usize)>>,
        range: Option<(u64, u64)>,
        links: &mut [usize],
        held: &mut Reservation,
        staged: Reservation,
        workers: usize,
        rt: &Runtime,
    ) -> Result<Self> {
        let jobs = bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table = HashMap::<u64, (usize, usize)>::new();
                    let mut duplicates = Vec::new();
                    let mut table_memory = Reservation::new(&memory);
                    let mut link_memory = Reservation::new(&memory);
                    for chunk in bin.chunks(4096) {
                        check.check()?;
                        for &(key, row) in chunk {
                            match table.entry(key) {
                                Entry::Occupied(mut entry) => {
                                    duplicates.push((entry.get().1, row));
                                    entry.get_mut().1 = row;
                                }
                                Entry::Vacant(entry) => {
                                    entry.insert((row, row));
                                }
                            }
                        }
                        table_memory.grow(table.allocation_size() as u64 - table_memory.bytes())?;
                        let bytes = duplicates.capacity() * size_of::<(usize, usize)>();
                        link_memory.grow(bytes as u64 - link_memory.bytes())?;
                    }
                    Ok((table, duplicates, table_memory, link_memory))
                })
            })
            .collect();
        let mut index = JoinIndex::default();
        let mut entries = 0u64;
        let shards = crate::pipeline::run(workers, jobs)?;
        drop(staged);
        for (table, duplicates, memory, _link_memory) in shards {
            for chunk in duplicates.chunks(4096) {
                rt.check_deadline()?;
                for &(prev, next) in chunk {
                    links[prev] = next;
                }
            }
            entries += table.len() as u64;
            index.shards.push(table);
            index._held.push(memory);
        }
        if let Some((lo, hi)) = range
            && let Some(span) = hi.checked_sub(lo).and_then(|n| n.checked_add(1))
            && span <= entries.saturating_mul(2)
            && held.grow(span * size_of::<usize>() as u64).is_ok()
        {
            let mut heads = vec![usize::MAX; span as usize];
            let mut unique = true;
            for shard in index.shards {
                for (i, (key, (first, last))) in shard.into_iter().enumerate() {
                    if i % 4096 == 0 {
                        rt.check_deadline()?;
                    }
                    unique &= first == last;
                    heads[(key - lo) as usize] = first;
                }
            }
            return Ok(Self::Dense {
                base: lo,
                heads,
                unique,
            });
        }
        Ok(Self::Partitioned(index))
    }

    #[inline]
    pub(super) fn dense_head(base: u64, heads: &[usize], key: u64) -> usize {
        usize::try_from(key.wrapping_sub(base))
            .ok()
            .and_then(|index| heads.get(index))
            .copied()
            .unwrap_or(usize::MAX)
    }

    #[inline]
    pub(super) fn first(&self, key: u64) -> usize {
        match self {
            Self::Partitioned(index) => index.get(&key).map_or(usize::MAX, |entry| entry.0),
            Self::Hash(table) => table.get(&key).map_or(usize::MAX, |entry| entry.0),
            Self::Dense { base, heads, .. } => Self::dense_head(*base, heads, key),
        }
    }
}

pub(super) struct JoinIndexBuilder<K> {
    serial: HashMap<K, (usize, usize)>,
    bins: Vec<Vec<(K, usize, u64)>>,
    staged: Reservation,
}

impl<K: Eq + Hash + Send + 'static> JoinIndexBuilder<K> {
    pub(super) fn new(workers: usize, memory: &MemoryTracker) -> Self {
        Self {
            serial: HashMap::new(),
            bins: (0..workers)
                .filter(|_| workers > 1)
                .map(|_| Vec::new())
                .collect(),
            staged: Reservation::batched(memory),
        }
    }

    pub(super) fn insert(
        &mut self,
        key: K,
        row: usize,
        payload: u64,
        links: &mut [usize],
        held: &mut Reservation,
    ) -> Result<()> {
        if !self.bins.is_empty() {
            let shard = shard_for(&key, self.bins.len());
            self.staged.grow(
                (size_of::<(K, usize, u64)>() + size_of::<(usize, usize)>()) as u64 + payload,
            )?;
            self.bins[shard].push((key, row, payload));
            return Ok(());
        }
        match self.serial.entry(key) {
            Entry::Occupied(mut entry) => {
                links[entry.get().1] = row;
                entry.get_mut().1 = row;
            }
            Entry::Vacant(entry) => {
                held.grow(size_of::<(K, (usize, usize))>() as u64 + payload)?;
                entry.insert((row, row));
            }
        }
        Ok(())
    }

    pub(super) fn finish(self, links: &mut [usize], rt: &Runtime) -> Result<JoinIndex<K>> {
        if self.bins.is_empty() {
            return Ok(JoinIndex {
                shards: vec![self.serial],
                _held: Vec::new(),
            });
        }
        let workers = self.bins.len();
        let jobs = self
            .bins
            .into_iter()
            .map(|bin| {
                let check = rt.statement_check();
                let memory = rt.memory().clone();
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut table: HashMap<K, (usize, usize)> = HashMap::new();
                    let mut duplicates = Vec::new();
                    let mut held = Reservation::batched(&memory);
                    for (n, (key, row, payload)) in bin.into_iter().enumerate() {
                        if n % 1024 == 0 {
                            check.check()?;
                        }
                        match table.entry(key) {
                            Entry::Occupied(mut entry) => {
                                duplicates.push((entry.get().1, row));
                                entry.get_mut().1 = row;
                            }
                            Entry::Vacant(entry) => {
                                held.grow(size_of::<(K, (usize, usize))>() as u64 + payload)?;
                                entry.insert((row, row));
                            }
                        }
                    }
                    held.settle();
                    Ok((table, duplicates, held))
                })
            })
            .collect();
        let mut shards = Vec::new();
        let mut reservations = Vec::new();
        for (table, duplicates, held) in crate::pipeline::run(workers, jobs)? {
            for (from, to) in duplicates {
                links[from] = to;
            }
            shards.push(table);
            reservations.push(held);
        }
        Ok(JoinIndex {
            shards,
            _held: reservations,
        })
    }
}
