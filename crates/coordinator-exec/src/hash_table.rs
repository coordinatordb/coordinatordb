use std::hash::{BuildHasher, Hash};
use std::mem::size_of;

use bumpalo::Bump;
use coordinator_columns::{CodesView, Column, ColumnView, OffsetsView, RowSelection};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Value};
use foldhash::fast::FixedState;
use hashbrown::{HashMap, HashTable};

use crate::memory::Reservation;

const EMPTY: u32 = u32::MAX;

/**
 * Convert a group count into a valid `u32` group id strictly below [`EMPTY`] (`u32::MAX`),
 * preventing silent collisions with the empty sentinel or wrap-around to `0`.
 */
#[inline]
fn checked_group_id(id: usize) -> Result<u32> {
    if id < EMPTY as usize {
        Ok(id as u32)
    } else {
        Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            "GROUP BY exceeded maximum 32-bit group id capacity",
        ))
    }
}

/** Group ids assigned to the rows of one input block and the rows that created groups. */
pub(crate) struct KeyBatch {
    pub(crate) ids: Vec<u32>,
    pub(crate) created: Vec<usize>,
}

/** A compact group-key index selected from the bound key types. */
#[allow(clippy::large_enum_variant)]
pub(crate) enum GroupTable {
    Direct {
        values: Vec<u32>,
        null: Option<u32>,
        keys: Vec<u16>,
    },
    U64 {
        values: HashTable<(u64, u32)>,
        direct: Option<Vec<u32>>,
        time: Option<TimeIndex>,
        null: Option<u32>,
        keys: Vec<u64>,
        bound: Option<u64>,
        groups_at_last_bound: usize,
    },
    U128 {
        values: HashTable<(u128, u32)>,
        null: Option<u32>,
        keys: Vec<Option<(u128, u64)>>,
    },
    Bytes(BytesTable),
    NumericPair(NumericPairs),
    TextIntPair(TextIntPairs),
}

/**
 * Compact group table for a non-null `(String | FixedString, unsigned integer)` pair
 * (in either column order) under binary collation.
 *
 * Distinct string labels are interned once in `labels`, while pairs `(label_id, num)` are
 * packed into a single `u64` (`(label_id << 48) | num`) inside a flat `HashTable` whenever
 * `label_id < 65536` and `num < 2^48`, avoiding per-group bumpalo copies and byte hashing.
 * When `batch_limited` is used for `ORDER BY text ASC, num ASC LIMIT K`, a monotonically
 * tightening `(bound_label, bound_num)` prunes rows guaranteed to rank strictly past `K`.
 */
pub(crate) struct TextIntPairs {
    pub(crate) reversed: bool,
    unsigned_num: bool,
    labels: Vec<Box<[u8]>>,
    short_label_ids: HashMap<u128, u32, FixedState>,
    label_ids: HashMap<Box<[u8]>, u32, FixedState>,
    keys: Vec<(u32, u64)>,
    /** Compact L1-resident direct 2D grid (`GRID_NUMS x GRID_LABELS`) for low-cardinality
     * unsigned pairs such as `(day, event_type)` or `(hour, event_code)` — zero hashing per row. */
    grid: Option<(u64, Vec<u32>)>,
    packed: HashTable<(u64, u32)>,
    overflow: HashMap<(u32, u64), u32, FixedState>,
    bound: Option<(u32, u64)>,
    label_gt_bound: Vec<bool>,
    groups_at_last_bound: usize,
}

impl TextIntPairs {
    const GRID_LABELS: usize = 64;
    const GRID_NUMS: usize = 256;

    pub(crate) fn new(reversed: bool, unsigned_num: bool) -> Self {
        Self {
            reversed,
            unsigned_num,
            labels: Vec::new(),
            short_label_ids: HashMap::with_hasher(FixedState::default()),
            label_ids: HashMap::with_hasher(FixedState::default()),
            keys: Vec::new(),
            grid: None,
            packed: HashTable::new(),
            overflow: HashMap::with_hasher(FixedState::default()),
            bound: None,
            label_gt_bound: Vec::new(),
            groups_at_last_bound: 0,
        }
    }

    pub(crate) fn with_labels(reversed: bool, labels: Vec<Box<[u8]>>) -> Self {
        let mut table = Self::new(reversed, false);
        table.labels = labels;
        table
    }

    pub(crate) fn labels(&self) -> &[Box<[u8]>] {
        &self.labels
    }

    pub(crate) fn keys(&self) -> &[(u32, u64)] {
        &self.keys
    }

    pub(crate) fn reserve_groups(&mut self, additional: usize) {
        self.keys.reserve(additional);
        self.packed.reserve(additional, |&(k, _)| hash_value(k));
    }

    /** Current monotonic upper bound `(&[u8], u64)` if `batch_limited` pruned keys. */
    pub(crate) fn bound_key(&self) -> Option<(&[u8], u64)> {
        let (lid, num) = self.bound?;
        Some((self.labels[lid as usize].as_ref(), num))
    }

    /** Check whether group `group` strictly exceeds the local monotonic bound. */
    pub(crate) fn exceeds_bound(&self, group: usize) -> bool {
        let Some((bl, bn)) = self.bound else {
            return false;
        };
        let (lid, num) = self.keys[group];
        if self.reversed {
            num > bn
                || (num == bn
                    && self
                        .label_gt_bound
                        .get(lid as usize)
                        .copied()
                        .unwrap_or(false))
        } else {
            self.label_gt_bound
                .get(lid as usize)
                .copied()
                .unwrap_or(false)
                || (lid == bl && num > bn)
        }
    }

    #[inline]
    fn short_label_key(bytes: &[u8]) -> Option<u128> {
        if bytes.len() > 15 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[0] = bytes.len() as u8;
        buf[1..1 + bytes.len()].copy_from_slice(bytes);
        Some(u128::from_ne_bytes(buf))
    }

    #[inline]
    fn intern_label(&mut self, bytes: &[u8], pending: &mut u64) -> u32 {
        if let Some(key) = Self::short_label_key(bytes) {
            if let Some(&id) = self.short_label_ids.get(&key) {
                return id;
            }
            let id = self.labels.len() as u32;
            let boxed: Box<[u8]> = bytes.into();
            *pending +=
                (bytes.len() + size_of::<Box<[u8]>>() + size_of::<(u128, u32)>() + 1) as u64;
            if let Some((bl, _)) = self.bound {
                self.label_gt_bound
                    .push(bytes > self.labels[bl as usize].as_ref());
            }
            self.labels.push(boxed);
            self.short_label_ids.insert(key, id);
            return id;
        }
        if let Some(&id) = self.label_ids.get(bytes) {
            return id;
        }
        let id = self.labels.len() as u32;
        let boxed: Box<[u8]> = bytes.into();
        *pending += (bytes.len() * 2 + size_of::<Box<[u8]>>() * 2 + size_of::<u32>() + 1) as u64;
        if let Some((bl, _)) = self.bound {
            self.label_gt_bound
                .push(bytes > self.labels[bl as usize].as_ref());
        }
        self.labels.push(boxed.clone());
        self.label_ids.insert(boxed, id);
        id
    }

    /**
     * Intern `(lid, num)` where `lid` is already a valid index in `self.labels`.
     * Returns `(group_id, created)`.
     */
    #[inline]
    pub(crate) fn intern_pair_id(
        &mut self,
        lid: u32,
        num: u64,
        next: u32,
        pending: &mut u64,
    ) -> (u32, bool) {
        if self.unsigned_num
            && self.grid.is_none()
            && self.keys.is_empty()
            && (lid as usize) < Self::GRID_LABELS
        {
            let base = num.saturating_sub(32);
            let slots = Self::GRID_NUMS * Self::GRID_LABELS;
            *pending += (slots * size_of::<u32>()) as u64;
            self.grid = Some((base, vec![u32::MAX; slots]));
        }
        if (lid as usize) < Self::GRID_LABELS
            && let Some((base, ref mut grid)) = self.grid
            && let Some(off) = num.checked_sub(base)
            && (off as usize) < Self::GRID_NUMS
        {
            let slot = &mut grid[(off as usize) * Self::GRID_LABELS + (lid as usize)];
            if *slot != u32::MAX {
                return (*slot, false);
            }
            *slot = next;
            *pending += size_of::<(u32, u64)>() as u64;
            self.keys.push((lid, num));
            return (next, true);
        }
        if lid < 65_536 && num < (1u64 << 48) {
            let packed = (u64::from(lid) << 48) | num;
            let hash = hash_value(packed);
            if let Some(entry) = self.packed.find(hash, |&(k, _)| k == packed) {
                return (entry.1, false);
            }
            self.packed
                .insert_unique(hash, (packed, next), |&(k, _)| hash_value(k));
            *pending += (size_of::<(u64, u32)>() + 1 + size_of::<(u32, u64)>()) as u64;
        } else {
            match self.overflow.entry((lid, num)) {
                hashbrown::hash_map::Entry::Occupied(e) => return (*e.get(), false),
                hashbrown::hash_map::Entry::Vacant(e) => {
                    e.insert(next);
                    *pending +=
                        (size_of::<((u32, u64), u32)>() + 1 + size_of::<(u32, u64)>()) as u64;
                }
            }
        }
        self.keys.push((lid, num));
        (next, true)
    }

    /** Recompute the exact `limit`-th smallest observed `(label, num)` bound monotonically. */
    fn tighten_bound(&mut self, limit: usize) {
        if limit == 0 || self.keys.len() < limit {
            return;
        }
        let mut counts = vec![0usize; self.labels.len()];
        let old = self.bound;
        for &(lid, num) in &self.keys {
            if let Some((bl, bn)) = old
                && (self.label_gt_bound[lid as usize] || (lid == bl && num > bn))
            {
                continue;
            }
            counts[lid as usize] += 1;
        }
        let mut order: Vec<u32> = (0..self.labels.len() as u32).collect();
        order.sort_unstable_by(|&a, &b| self.labels[a as usize].cmp(&self.labels[b as usize]));
        let mut seen = 0usize;
        let mut chosen = None;
        for lid in order {
            let c = counts[lid as usize];
            if c == 0 {
                continue;
            }
            if seen + c >= limit {
                chosen = Some((lid, limit - seen));
                break;
            }
            seen += c;
        }
        let Some((cutoff_lid, need)) = chosen else {
            return;
        };
        let mut nums = Vec::with_capacity(counts[cutoff_lid as usize]);
        for &(lid, num) in &self.keys {
            if lid != cutoff_lid {
                continue;
            }
            if let Some((bl, bn)) = old
                && lid == bl
                && num > bn
            {
                continue;
            }
            nums.push(num);
        }
        if nums.len() < need {
            return;
        }
        let (_, nth, _) = nums.select_nth_unstable(need - 1);
        let new_num = *nth;
        let tighter = match old {
            None => true,
            Some((bl, bn)) => {
                let cmp = self.labels[cutoff_lid as usize].cmp(&self.labels[bl as usize]);
                cmp.is_lt() || (cmp.is_eq() && new_num < bn)
            }
        };
        if tighter {
            self.bound = Some((cutoff_lid, new_num));
            let bound_bytes = self.labels[cutoff_lid as usize].as_ref();
            self.label_gt_bound = self
                .labels
                .iter()
                .map(|label| label.as_ref() > bound_bytes)
                .collect();
        }
        self.groups_at_last_bound = self.keys.len();
    }

    /** Recompute the exact `limit`-th smallest observed `(num, label)` bound monotonically. */
    fn tighten_bound_reversed(&mut self, limit: usize) {
        if limit == 0 || self.keys.len() < limit {
            return;
        }
        let old = self.bound;
        let mut nums = Vec::with_capacity(self.keys.len());
        for &(lid, num) in &self.keys {
            if let Some((_, bn)) = old
                && (num > bn || (num == bn && self.label_gt_bound[lid as usize]))
            {
                continue;
            }
            nums.push(num);
        }
        if nums.len() < limit {
            return;
        }
        let (_, nth, _) = nums.select_nth_unstable(limit - 1);
        let cutoff_num = *nth;
        let mut lt_count = 0usize;
        let mut tie_lids = Vec::new();
        for &(lid, num) in &self.keys {
            if let Some((_, bn)) = old
                && (num > bn || (num == bn && self.label_gt_bound[lid as usize]))
            {
                continue;
            }
            if num < cutoff_num {
                lt_count += 1;
            } else if num == cutoff_num {
                tie_lids.push(lid);
            }
        }
        let need = limit.saturating_sub(lt_count);
        if need == 0 || tie_lids.len() < need {
            return;
        }
        let labels = &self.labels;
        let (_, &mut cutoff_lid, _) = tie_lids.select_nth_unstable_by(need - 1, |&a, &b| {
            labels[a as usize].cmp(&labels[b as usize])
        });
        let tighter = match old {
            None => true,
            Some((bl, bn)) => {
                cutoff_num < bn
                    || (cutoff_num == bn
                        && self.labels[cutoff_lid as usize] < self.labels[bl as usize])
            }
        };
        if tighter {
            self.bound = Some((cutoff_lid, cutoff_num));
            let bound_bytes = self.labels[cutoff_lid as usize].as_ref();
            self.label_gt_bound = self
                .labels
                .iter()
                .map(|label| label.as_ref() > bound_bytes)
                .collect();
        }
        self.groups_at_last_bound = self.keys.len();
    }

    /** Intern a block of `(text, int)` or `(int, text)` keys without row materialization. */
    fn batch(&mut self, keys: &[Column], next: usize, held: &mut Reservation) -> Result<KeyBatch> {
        let (batch, _) = self.batch_inner(keys, next, None, held)?;
        Ok(batch)
    }

    /**
     * Intern a block for `ORDER BY text ASC, num ASC LIMIT limit` (or `ORDER BY num ASC,
     * text ASC LIMIT limit` when `self.reversed`), skipping rows strictly past the current
     * monotonic `limit`-th bound. Returns `(batch, kept_rows)` where `kept_rows` is `Some`
     * when at least one row was skipped.
     */
    pub(crate) fn batch_limited(
        &mut self,
        keys: &[Column],
        next: usize,
        limit: usize,
        held: &mut Reservation,
    ) -> Result<(KeyBatch, Option<Vec<u32>>)> {
        self.batch_inner(keys, next, Some(limit), held)
    }

    fn batch_inner(
        &mut self,
        keys: &[Column],
        next: usize,
        limit: Option<usize>,
        held: &mut Reservation,
    ) -> Result<(KeyBatch, Option<Vec<u32>>)> {
        let text_col = &keys[usize::from(self.reversed)];
        let num_col = &keys[usize::from(!self.reversed)];
        let limit = limit.filter(|_| self.unsigned_num);
        let rows = text_col.len();
        let mut pending = 0u64;
        if let Some(limit) = limit
            && self.bound.is_none()
            && self.keys.len() >= limit
        {
            if self.reversed {
                self.tighten_bound_reversed(limit);
            } else {
                self.tighten_bound(limit);
            }
        }
        // When `reversed` with an active numeric bound, most rows are rejected by a single
        // `num > bn` check without ever touching `text_col`; skip eager full-block string
        // cycle interning in that case.
        let lazy_reversed_text = self.reversed && limit.is_some() && self.bound.is_some();
        let codes = if lazy_reversed_text {
            None
        } else {
            text_col.map_string_cycles(|_, bytes| Ok(self.intern_label(bytes, &mut pending)))?
        };
        enum NumSlice<'a> {
            DenseU64(&'a [u64]),
            IndexedU64(&'a [u64], &'a RowSelection),
            DenseU32(&'a [u32]),
            IndexedU32(&'a [u32], &'a RowSelection),
            DenseU16(&'a [u16]),
            IndexedU16(&'a [u16], &'a RowSelection),
            DenseU8(&'a [u8]),
            IndexedU8(&'a [u8], &'a RowSelection),
            DenseI64(&'a [i64]),
            IndexedI64(&'a [i64], &'a RowSelection),
            DenseI32(&'a [i32]),
            IndexedI32(&'a [i32], &'a RowSelection),
            DenseI16(&'a [i16]),
            IndexedI16(&'a [i16], &'a RowSelection),
            DenseI8(&'a [i8]),
            IndexedI8(&'a [i8], &'a RowSelection),
            DenseF64(&'a [f64]),
            IndexedF64(&'a [f64], &'a RowSelection),
            DenseF32(&'a [f32]),
            IndexedF32(&'a [f32], &'a RowSelection),
            Fallback,
        }
        let num_slice = match num_col.buffer() {
            Some((buffer, selection)) => match buffer.view().values {
                ColumnView::UInt64(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseU64(s),
                    None => NumSlice::IndexedU64(v, selection),
                },
                ColumnView::UInt32(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseU32(s),
                    None => NumSlice::IndexedU32(v, selection),
                },
                ColumnView::UInt16(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseU16(s),
                    None => NumSlice::IndexedU16(v, selection),
                },
                ColumnView::UInt8(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseU8(s),
                    None => NumSlice::IndexedU8(v, selection),
                },
                ColumnView::Int64(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseI64(s),
                    None => NumSlice::IndexedI64(v, selection),
                },
                ColumnView::Int32(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseI32(s),
                    None => NumSlice::IndexedI32(v, selection),
                },
                ColumnView::Int16(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseI16(s),
                    None => NumSlice::IndexedI16(v, selection),
                },
                ColumnView::Int8(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseI8(s),
                    None => NumSlice::IndexedI8(v, selection),
                },
                ColumnView::Float64(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseF64(s),
                    None => NumSlice::IndexedF64(v, selection),
                },
                ColumnView::Float32(v) => match selection.contiguous(v) {
                    Some(s) => NumSlice::DenseF32(s),
                    None => NumSlice::IndexedF32(v, selection),
                },
                _ => NumSlice::Fallback,
            },
            None => NumSlice::Fallback,
        };
        let mut dict_memo: Option<(Vec<u32>, _, _, _, _)> = None;
        let text_view = if codes.is_none() {
            if let Some((buffer, selection)) = text_col.buffer() {
                let view = buffer.view();
                if view.nulls.is_none()
                    && let ColumnView::Dictionary {
                        keys: ref dict_keys,
                        codes: dict_codes,
                        nullable: false,
                    } = view.values
                    && let ColumnView::Strings { ends, bytes } = **dict_keys
                {
                    let count = match ends {
                        OffsetsView::U32(e) => e.len(),
                        OffsetsView::U64(e) => e.len(),
                    };
                    dict_memo = Some((vec![u32::MAX; count], ends, bytes, dict_codes, selection));
                    None
                } else {
                    Some((view, selection))
                }
            } else {
                None
            }
        } else {
            None
        };
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(if self.bound.is_some() {
                rows / 16
            } else {
                rows
            }),
            created: Vec::new(),
        };
        let mut kept: Option<Vec<u32>> =
            self.bound.is_some().then(|| Vec::with_capacity(rows / 16));
        let active_bound = if limit.is_some() { self.bound } else { None };
        // Direct-mapped 256-slot L1 stack cache eliminates HashMap probes for low-cardinality
        // `(text, float)` and `(text, signed)` pairs without allocating heap tables.
        let use_l1_cache = !self.unsigned_num && active_bound.is_none();
        let mut cache_lid = [0u32; 256];
        let mut cache_num = [0u64; 256];
        let mut cache_id = [u32::MAX; 256];
        #[inline]
        fn canon_f64(v: f64) -> u64 {
            if v.is_nan() {
                f64::NAN.to_bits()
            } else {
                v.to_bits()
            }
        }
        for row in 0..rows {
            let num = match num_slice {
                NumSlice::DenseU64(s) => s[row],
                NumSlice::IndexedU64(v, sel) => v[sel.source_row(row)],
                NumSlice::DenseU32(s) => u64::from(s[row]),
                NumSlice::IndexedU32(v, sel) => u64::from(v[sel.source_row(row)]),
                NumSlice::DenseU16(s) => u64::from(s[row]),
                NumSlice::IndexedU16(v, sel) => u64::from(v[sel.source_row(row)]),
                NumSlice::DenseU8(s) => u64::from(s[row]),
                NumSlice::IndexedU8(v, sel) => u64::from(v[sel.source_row(row)]),
                NumSlice::DenseI64(s) => s[row] as u64,
                NumSlice::IndexedI64(v, sel) => v[sel.source_row(row)] as u64,
                NumSlice::DenseI32(s) => (s[row] as i64) as u64,
                NumSlice::IndexedI32(v, sel) => (v[sel.source_row(row)] as i64) as u64,
                NumSlice::DenseI16(s) => (s[row] as i64) as u64,
                NumSlice::IndexedI16(v, sel) => (v[sel.source_row(row)] as i64) as u64,
                NumSlice::DenseI8(s) => (s[row] as i64) as u64,
                NumSlice::IndexedI8(v, sel) => (v[sel.source_row(row)] as i64) as u64,
                NumSlice::DenseF64(s) => canon_f64(s[row]),
                NumSlice::IndexedF64(v, sel) => canon_f64(v[sel.source_row(row)]),
                NumSlice::DenseF32(s) => canon_f64(f64::from(s[row])),
                NumSlice::IndexedF32(v, sel) => canon_f64(f64::from(v[sel.source_row(row)])),
                NumSlice::Fallback => u64_key(num_col, row)?,
            };
            if self.reversed
                && let Some((_, bn)) = active_bound
                && num > bn
            {
                continue;
            }
            let lid = if let Some(codes) = &codes {
                codes[row]
            } else if let Some((memo, ends, bytes, dict_codes, selection)) = &mut dict_memo {
                let code = dict_codes.get(selection.source_row(row));
                let cached = memo[code];
                if cached != u32::MAX {
                    cached
                } else {
                    let start = if code == 0 { 0 } else { ends.end(code - 1) };
                    let id = self.intern_label(&bytes[start..ends.end(code)], &mut pending);
                    memo[code] = id;
                    id
                }
            } else if let Some((view, selection)) = &text_view {
                let bytes = view
                    .as_bytes(selection.source_row(row))
                    .expect("binary string group key");
                self.intern_label(bytes, &mut pending)
            } else {
                let bytes = text_col.as_bytes(row).expect("binary string group key");
                self.intern_label(bytes, &mut pending)
            };
            if let Some((bl, bn)) = active_bound {
                let exceeds = if self.reversed {
                    num == bn && self.label_gt_bound[lid as usize]
                } else {
                    self.label_gt_bound[lid as usize] || (lid == bl && num > bn)
                };
                if exceeds {
                    continue;
                }
            }
            if use_l1_cache {
                let slot = ((u64::from(lid).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    ^ num.wrapping_mul(0xbf58_476d_1ce4_e5b9))
                    >> 56) as usize;
                let cached = cache_id[slot];
                if cached != u32::MAX && cache_lid[slot] == lid && cache_num[slot] == num {
                    batch.ids.push(cached);
                    continue;
                }
                let next_id = checked_group_id(next + batch.created.len())?;
                let (id, created) = self.intern_pair_id(lid, num, next_id, &mut pending);
                if created {
                    batch.created.push(row);
                }
                cache_lid[slot] = lid;
                cache_num[slot] = num;
                cache_id[slot] = id;
                batch.ids.push(id);
                continue;
            }
            if let Some(kept_rows) = &mut kept {
                kept_rows.push(row as u32);
            }
            let next_id = checked_group_id(next + batch.created.len())?;
            let (id, created) = self.intern_pair_id(lid, num, next_id, &mut pending);
            if created {
                batch.created.push(row);
            }
            batch.ids.push(id);
        }
        if let Some(limit) = limit
            && self.keys.len() >= limit
            && (self.bound.is_none()
                || self.keys.len().saturating_sub(self.groups_at_last_bound) >= limit.max(256))
        {
            if self.reversed {
                self.tighten_bound_reversed(limit);
            } else {
                self.tighten_bound(limit);
            }
        }
        held.grow(pending)?;
        // If `kept` retained every row in order, callers can use the original block directly.
        let kept = kept.filter(|rows_vec| rows_vec.len() != rows);
        Ok((batch, kept))
    }

    /** Materialize a contiguous slice of group keys as columnar buffers. */
    pub(crate) fn result_columns(
        &self,
        types: &[DataType],
        range: std::ops::Range<usize>,
    ) -> Result<Vec<coordinator_columns::ColumnBuffer>> {
        use coordinator_columns::ColumnBuffer;
        let rows = &self.keys[range];
        let text_ty = &types[usize::from(self.reversed)];
        let num_ty = &types[usize::from(!self.reversed)];
        let mut text_out = ColumnBuffer::new(text_ty);
        text_out.reserve(rows.len());
        for &(lid, _) in rows {
            text_out.push_bytes(&self.labels[lid as usize])?;
        }
        let num_out = match num_ty {
            DataType::UInt64 => ColumnBuffer::from_u64(rows.iter().map(|&(_, n)| n).collect()),
            DataType::UInt32 => {
                ColumnBuffer::from_u32(num_ty, rows.iter().map(|&(_, n)| n as u32).collect())?
            }
            DataType::UInt16 => {
                ColumnBuffer::from_u16(num_ty, rows.iter().map(|&(_, n)| n as u16).collect())?
            }
            DataType::UInt8 => {
                ColumnBuffer::from_u8(num_ty, rows.iter().map(|&(_, n)| n as u8).collect())?
            }
            DataType::Int64 => {
                ColumnBuffer::from_i64(rows.iter().map(|&(_, n)| n as i64).collect())
            }
            DataType::Int32 => {
                ColumnBuffer::from_i32(rows.iter().map(|&(_, n)| n as i32).collect())
            }
            DataType::Int16 => {
                ColumnBuffer::from_i16(rows.iter().map(|&(_, n)| n as i16).collect())
            }
            DataType::Int8 => ColumnBuffer::from_i8(rows.iter().map(|&(_, n)| n as i8).collect()),
            DataType::Float64 => {
                ColumnBuffer::from_f64(rows.iter().map(|&(_, n)| f64::from_bits(n)).collect())
            }
            DataType::Float32 => ColumnBuffer::from_f32(
                rows.iter()
                    .map(|&(_, n)| f64::from_bits(n) as f32)
                    .collect(),
            ),
            DataType::Date => {
                ColumnBuffer::from_dates(rows.iter().map(|&(_, n)| n as u16).collect())
            }
            DataType::DateTime(zone) => ColumnBuffer::from_datetime(
                rows.iter().map(|&(_, n)| n as u32).collect(),
                zone.clone(),
            ),
            _ => {
                let mut out = ColumnBuffer::new(num_ty);
                out.reserve(rows.len());
                for &(_, n) in rows {
                    pair_number_field(num_ty, n).append(&mut out)?;
                }
                out
            }
        };
        Ok(if self.reversed {
            vec![num_out, text_out]
        } else {
            vec![text_out, num_out]
        })
    }
}

const PACKED_NUM_MASK: u64 = (1u64 << 48) - 1;

/** A short integer (`UInt16` / `Date`) and a wide `UInt64` identifier packed into a single
 * 8-byte `u64` (`(a << 48) | b`) whenever `b < 2^48`, with an optional `PairGrid` for
 * dense full-table rectangles and an overflow map for wide 64-bit keys `>= 2^48`. */
pub(crate) struct NumericPairs {
    pub(crate) reversed: bool,
    keys: Vec<u64>,
    overflow_keys: HashMap<u32, (u16, u64), FixedState>,
    packed: HashTable<(u64, u32)>,
    overflow: HashMap<(u16, u64), u32, FixedState>,
    dense: Option<PairGrid>,
}

pub(crate) struct PairGrid {
    pub(crate) base: (u64, u64),
    pub(crate) width: usize,
    pub(crate) height: usize,
    pub(crate) slots: Vec<u32>,
}

impl PairGrid {
    fn slot(&mut self, (a, b): (u64, u64)) -> Option<&mut u32> {
        let col = b.checked_sub(self.base.1)?;
        if col >= self.width as u64 {
            return None;
        }
        let row = a.checked_sub(self.base.0)?;
        if row >= self.height as u64 {
            return None;
        }
        self.slots.get_mut(row as usize * self.width + col as usize)
    }
}

impl NumericPairs {
    pub(crate) fn new(reversed: bool) -> Self {
        Self {
            reversed,
            keys: Vec::new(),
            overflow_keys: HashMap::with_hasher(FixedState::default()),
            packed: HashTable::new(),
            overflow: HashMap::with_hasher(FixedState::default()),
            dense: None,
        }
    }

    pub(crate) fn has_overflow(&self) -> bool {
        !self.overflow_keys.is_empty()
    }

    pub(crate) fn packed_keys(&self) -> &[u64] {
        &self.keys
    }

    pub(crate) fn reserve_groups(&mut self, additional: usize) {
        self.keys.reserve(additional);
        self.packed.reserve(additional, |&(k, _)| hash_value(k));
    }

    /** Reserve only the flat packed-key vector for hash-free merged outputs. */
    pub(crate) fn reserve_keys_only(&mut self, additional: usize) {
        self.keys.reserve(additional);
    }

    /** Append a unique 48-bit-wide packed key without populating the lookup hash table. */
    #[inline]
    pub(crate) fn append_packed_direct(&mut self, packed: u64) -> u32 {
        let id = self.keys.len() as u32;
        self.keys.push(packed);
        id
    }

    pub(crate) fn estimated_bytes(&self) -> u64 {
        let dense_bytes = self
            .dense
            .as_ref()
            .map_or(0, |grid| grid.slots.len() * size_of::<u32>());
        (self.keys.len() * size_of::<u64>()
            + self.packed.len() * size_of::<(u64, u32)>()
            + self.overflow.len() * size_of::<((u16, u64), u32)>()
            + self.overflow_keys.len() * size_of::<(u32, (u16, u64))>()
            + dense_bytes) as u64
    }

    #[inline]
    pub(crate) fn key_at(&self, group: usize) -> (u64, u64) {
        if !self.overflow_keys.is_empty()
            && let Some(&(a, b)) = self.overflow_keys.get(&(group as u32))
        {
            return (u64::from(a), b);
        }
        let packed = self.keys[group];
        (packed >> 48, packed & PACKED_NUM_MASK)
    }

    pub(crate) fn result_columns(
        &self,
        types: &[DataType],
        range: std::ops::Range<usize>,
    ) -> Result<Vec<coordinator_columns::ColumnBuffer>> {
        use coordinator_columns::ColumnBuffer;
        let build_col = |ty: &DataType, wide_side: bool| -> Result<ColumnBuffer> {
            let get = |g: usize| {
                let (a, b) = self.key_at(g);
                if wide_side { b } else { a }
            };
            match ty {
                DataType::UInt8 | DataType::Bool => {
                    ColumnBuffer::from_u8(ty, range.clone().map(|g| get(g) as u8).collect())
                }
                DataType::UInt16 => {
                    ColumnBuffer::from_u16(ty, range.clone().map(|g| get(g) as u16).collect())
                }
                DataType::Date => Ok(ColumnBuffer::from_dates(
                    range.clone().map(|g| get(g) as u16).collect(),
                )),
                DataType::UInt32 | DataType::IPv4 => {
                    ColumnBuffer::from_u32(ty, range.clone().map(|g| get(g) as u32).collect())
                }
                DataType::DateTime(zone) => Ok(ColumnBuffer::from_datetime(
                    range.clone().map(|g| get(g) as u32).collect(),
                    zone.clone(),
                )),
                DataType::UInt64 => Ok(ColumnBuffer::from_u64(range.clone().map(get).collect())),
                _ => {
                    let mut out = ColumnBuffer::new(ty);
                    out.reserve(range.len());
                    for g in range.clone() {
                        out.push_u64(get(g))?;
                    }
                    Ok(out)
                }
            }
        };
        let narrow = build_col(&types[usize::from(self.reversed)], false)?;
        let wide = build_col(&types[usize::from(!self.reversed)], true)?;
        Ok(if self.reversed {
            vec![wide, narrow]
        } else {
            vec![narrow, wide]
        })
    }

    pub(crate) fn covering_grid(&self) -> Option<&PairGrid> {
        self.dense
            .as_ref()
            .filter(|_| self.packed.is_empty() && self.overflow.is_empty())
    }

    pub(crate) fn into_grid(self) -> Option<PairGrid> {
        self.dense
    }

    pub(crate) fn append_result(&mut self, (a, b): (u64, u64)) {
        if b <= PACKED_NUM_MASK {
            self.keys.push((a << 48) | b);
        } else {
            let id = self.keys.len() as u32;
            self.keys.push(0);
            self.overflow_keys.insert(id, (a as u16, b));
        }
    }

    #[inline]
    fn intern_packed_hash(&mut self, packed: u64, next: u32, pending: &mut u64) -> (u32, bool) {
        let hash = hash_value(packed);
        if let Some(&(_, id)) = self.packed.find(hash, |&(k, _)| k == packed) {
            return (id, false);
        }
        self.packed
            .insert_unique(hash, (packed, next), |&(k, _)| hash_value(k));
        self.keys.push(packed);
        *pending += (size_of::<(u64, u32)>() + size_of::<u64>()) as u64;
        (next, true)
    }

    #[inline]
    pub(crate) fn intern_packed(
        &mut self,
        packed: u64,
        next: u32,
        pending: &mut u64,
    ) -> (u32, bool) {
        if self.dense.is_some() {
            return self.intern((packed >> 48, packed & PACKED_NUM_MASK), next, pending);
        }
        self.intern_packed_hash(packed, next, pending)
    }

    #[inline]
    fn intern(&mut self, (a, b): (u64, u64), next: u32, pending: &mut u64) -> (u32, bool) {
        if let Some(slot) = self.dense.as_mut().and_then(|grid| grid.slot((a, b))) {
            if *slot != EMPTY {
                return (*slot, false);
            }
            *slot = next;
            if b <= PACKED_NUM_MASK {
                self.keys.push((a << 48) | b);
                *pending += size_of::<u64>() as u64;
            } else {
                self.keys.push(0);
                self.overflow_keys.insert(next, (a as u16, b));
                *pending += (size_of::<u64>() + size_of::<(u32, (u16, u64))>()) as u64;
            }
            return (next, true);
        }
        if b <= PACKED_NUM_MASK {
            return self.intern_packed_hash((a << 48) | b, next, pending);
        }
        match self.overflow.entry((a as u16, b)) {
            hashbrown::hash_map::Entry::Occupied(e) => return (*e.get(), false),
            hashbrown::hash_map::Entry::Vacant(e) => {
                e.insert(next);
                self.keys.push(0);
                self.overflow_keys.insert(next, (a as u16, b));
                *pending += (size_of::<((u16, u64), u32)>()
                    + size_of::<u64>()
                    + size_of::<(u32, (u16, u64))>()) as u64;
            }
        }
        (next, true)
    }

    fn batch(&mut self, keys: &[Column], next: usize, held: &mut Reservation) -> Result<KeyBatch> {
        let narrow = &keys[usize::from(self.reversed)];
        let wide = &keys[usize::from(!self.reversed)];
        let rows = narrow.len();
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(rows),
            created: Vec::new(),
        };
        let mut pending = 0;
        let maybe_init_grid = |dense: &mut Option<PairGrid>,
                               held: &mut Reservation,
                               min_a: u16,
                               max_a: u16,
                               min_b: u64,
                               max_b: u64,
                               small_b: bool| {
            let (lo, hi) = if small_b && max_b < 64 {
                // Narrow second dimension (e.g. hour 0..23, minute 0..59, day_of_week):
                // pad `a` up to 512 slots so sorted date/day scans stay inside one L2-resident
                // direct grid across an entire year without falling back to hashing.
                let b_mask = if max_b < 32 { 31 } else { 63 };
                let a_lo = u64::from(min_a) & !7;
                let a_hi = (u64::from(max_a) | 7).max(a_lo + 511);
                ((a_lo, 0), (a_hi, b_mask))
            } else if small_b {
                let a_lo = u64::from(min_a) & !7;
                let a_hi = (u64::from(max_a) | 7).max(a_lo + 255);
                ((a_lo, 0), (a_hi, 255))
            } else {
                // Forward-align the short dimension (e.g. `Date`) so time-ordered morsels
                // use their grid headroom ahead of `min_a` rather than behind it.
                let a_lo = u64::from(min_a);
                let a_hi = u64::from(max_a).max(a_lo.saturating_add(3));
                ((a_lo, min_b & !255), (a_hi, max_b | 255))
            };
            if let Some(width) = (hi.1 - lo.1).checked_add(1)
                && let Some(area) = (hi.0 - lo.0 + 1).checked_mul(width)
                && area <= (rows.saturating_mul(128)).min(1 << 20) as u64
                && held.grow(area * size_of::<u32>() as u64).is_ok()
            {
                *dense = Some(PairGrid {
                    base: lo,
                    width: width as usize,
                    height: (hi.0 - lo.0 + 1) as usize,
                    slots: vec![EMPTY; area as usize],
                });
            }
        };
        macro_rules! run_pair_slices {
            ($a_vals:expr, $ar:expr, $b_vals:expr, $br:expr, $small_b:expr) => {{
                let a_vals = $a_vals;
                let b_vals = $b_vals;
                if let (Some(a), Some(b)) = ($ar.contiguous(a_vals), $br.contiguous(b_vals)) {
                    if next == 0 && rows >= 256 {
                        let (mut min_a, mut max_a) = (a[0] as u16, a[0] as u16);
                        let (mut min_b, mut max_b) = (u64::from(b[0]), u64::from(b[0]));
                        for (&av, &bv) in a.iter().zip(b) {
                            let av = av as u16;
                            let bv = u64::from(bv);
                            min_a = min_a.min(av);
                            max_a = max_a.max(av);
                            min_b = min_b.min(bv);
                            max_b = max_b.max(bv);
                        }
                        maybe_init_grid(
                            &mut self.dense,
                            held,
                            min_a,
                            max_a,
                            min_b,
                            max_b,
                            $small_b,
                        );
                    }
                    for (row, (&a, &b)) in a.iter().zip(b).enumerate() {
                        let next_id = checked_group_id(next + batch.created.len())?;
                        let (id, created) =
                            self.intern((u64::from(a), u64::from(b)), next_id, &mut pending);
                        if created {
                            batch.created.push(row);
                        }
                        batch.ids.push(id);
                    }
                } else {
                    if next == 0 && rows >= 256 {
                        let mut min_a = a_vals[$ar.source_row(0)] as u16;
                        let mut max_a = min_a;
                        let mut min_b = u64::from(b_vals[$br.source_row(0)]);
                        let mut max_b = min_b;
                        for row in 1..rows {
                            let av = a_vals[$ar.source_row(row)] as u16;
                            let bv = u64::from(b_vals[$br.source_row(row)]);
                            min_a = min_a.min(av);
                            max_a = max_a.max(av);
                            min_b = min_b.min(bv);
                            max_b = max_b.max(bv);
                        }
                        maybe_init_grid(
                            &mut self.dense,
                            held,
                            min_a,
                            max_a,
                            min_b,
                            max_b,
                            $small_b,
                        );
                    }
                    for row in 0..rows {
                        let av = a_vals[$ar.source_row(row)];
                        let bv = b_vals[$br.source_row(row)];
                        let next_id = checked_group_id(next + batch.created.len())?;
                        let (id, created) =
                            self.intern((u64::from(av), u64::from(bv)), next_id, &mut pending);
                        if created {
                            batch.created.push(row);
                        }
                        batch.ids.push(id);
                    }
                }
            }};
        }
        let mut handled = false;
        if let (Some((a_buf, ar)), Some((b_buf, br))) = (narrow.buffer(), wide.buffer())
            && a_buf.view().nulls.is_none()
            && b_buf.view().nulls.is_none()
        {
            match (a_buf.view().values, b_buf.view().values) {
                (ColumnView::UInt16(a_vals), ColumnView::UInt64(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt16(a_vals), ColumnView::UInt32(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt16(a_vals), ColumnView::UInt16(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt16(a_vals), ColumnView::UInt8(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, true);
                    handled = true;
                }
                (ColumnView::UInt8(a_vals), ColumnView::UInt64(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt8(a_vals), ColumnView::UInt32(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt8(a_vals), ColumnView::UInt16(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, false);
                    handled = true;
                }
                (ColumnView::UInt8(a_vals), ColumnView::UInt8(b_vals)) => {
                    run_pair_slices!(a_vals, ar, b_vals, br, true);
                    handled = true;
                }
                _ => {}
            }
        }
        if !handled {
            for row in 0..rows {
                let key = (
                    narrow.as_u64(row).expect("short numeric key"),
                    wide.as_u64(row).expect("wide numeric key"),
                );
                let next_id = checked_group_id(next + batch.created.len())?;
                let (id, created) = self.intern(key, next_id, &mut pending);
                if created {
                    batch.created.push(row);
                }
                batch.ids.push(id);
            }
        }
        held.grow(pending)?;
        Ok(batch)
    }
}

/** A bounded index for rounded timestamps. Discard shared low bits so consecutive
 * time buckets spread across slots. Verify the full key before using a group id.
 * Collisions stay in the ordinary hash table. */
#[derive(Default)]
pub(crate) struct TimeIndex {
    shift: u32,
    slots: Vec<(u32, u32)>,
}

impl TimeIndex {
    fn position(&self, key: u64) -> usize {
        ((key >> self.shift) as usize) & (self.slots.len() - 1)
    }

    pub(crate) fn active(&self) -> bool {
        !self.slots.is_empty()
    }

    fn lookup(&self, key: u64) -> Option<u32> {
        if !self.active() {
            return None;
        }
        let (stored, group) = self.slots[self.position(key)];
        (group != EMPTY && u64::from(stored) == key).then_some(group)
    }

    /** Intern an exact timestamp in its slot. A collision belongs to the hash table. */
    #[inline]
    fn intern(
        &mut self,
        timestamp: u32,
        next: usize,
        keys: &mut Vec<u64>,
        pending: &mut u64,
    ) -> Result<Option<(u32, bool)>> {
        let key = u64::from(timestamp);
        let position = self.position(key);
        let (stored, slot) = &mut self.slots[position];
        if *slot == EMPTY {
            let group = checked_group_id(next)?;
            *stored = timestamp;
            *slot = group;
            keys.push(key);
            *pending += size_of::<u64>() as u64;
            Ok(Some((group, true)))
        } else {
            Ok((*stored == timestamp).then_some((*slot, false)))
        }
    }
}

/** A group key and its saved hash, retained for a later two-level merge. */
#[derive(Clone, Copy)]
pub(crate) enum StoredGroupKey {
    Null,
    Direct {
        key: u64,
        hash: u64,
    },
    U64 {
        key: u64,
        hash: u64,
    },
    U128 {
        key: u128,
        hash: u64,
    },
    Bytes {
        offset: usize,
        len: usize,
        hash: u64,
    },
}

impl StoredGroupKey {
    pub(crate) fn partition(self) -> u8 {
        let hash = match self {
            Self::Null => 0,
            Self::Direct { hash, .. } | Self::U64 { hash, .. } | Self::U128 { hash, .. } => hash,
            Self::Bytes { hash, .. } => hash,
        };
        (hash >> 56) as u8
    }
}

#[derive(Clone, Copy)]
struct ByteKey {
    offset: usize,
    len: usize,
    group: u32,
}

pub(crate) struct BytesTable {
    arena: Bump,
    values: HashTable<ByteKey>,
    null: Option<u32>,
    keys: Vec<Option<(u64, ByteKey)>>,
    packed: bool,
    scratch: Vec<u8>,
    previous: Option<ByteKey>,
    types: Vec<DataType>,
    collations: Vec<Collation>,
    dictionaries: Vec<Option<HashMap<Box<[u8]>, u32>>>,
    coded_groups: HashMap<Box<[u8]>, u32>,
    pair_groups: HashMap<(u64, u64), u32>,
    /** Two inline label/group pairs per integer in a small dense range. */
    #[allow(clippy::type_complexity)]
    pair_slots: Option<(u64, Vec<[(u32, u32); 2]>)>,
    labels: HashMap<Box<[u8]>, u64>,
    pair_layout: Option<PairLayout>,
}

/** The canonical packed bytes fully describe a pair of non-null unsigned or string keys. */
#[derive(Clone, Copy)]
enum PairLayout {
    TextFirst,
    TextLast,
    Numbers,
}

impl PairLayout {
    fn for_types(types: &[DataType]) -> Option<Self> {
        let [first, second] = types else { return None };
        let unsigned = |t: &DataType| {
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
        match (
            first.remove_low_cardinality(),
            second.remove_low_cardinality(),
        ) {
            (DataType::String | DataType::FixedString(_), t) if unsigned(t) => {
                Some(Self::TextFirst)
            }
            (t, DataType::String | DataType::FixedString(_)) if unsigned(t) => Some(Self::TextLast),
            (x, y) if unsigned(x) && unsigned(y) => Some(Self::Numbers),
            _ => None,
        }
    }

    fn pack(self, text: &[u8], first: u64, second: u64, out: &mut Vec<u8>) {
        fn number(out: &mut Vec<u8>, v: u64) {
            out.push(0);
            out.extend_from_slice(&v.to_le_bytes());
        }
        fn string(out: &mut Vec<u8>, text: &[u8]) {
            number(out, text.len() as u64);
            out.extend_from_slice(text);
        }
        out.clear();
        match self {
            Self::TextFirst => {
                string(out, text);
                number(out, second);
            }
            Self::TextLast => {
                number(out, second);
                string(out, text);
            }
            Self::Numbers => {
                number(out, first);
                number(out, second);
            }
        }
    }

    fn fields(self, bytes: &[u8]) -> [PairField<'_>; 2] {
        let number = |at| {
            PairField::Number(u64::from_le_bytes(
                bytes[at..at + 8].try_into().expect("eight packed bytes"),
            ))
        };
        match self {
            Self::TextFirst => {
                let end = bytes.len() - 9;
                [PairField::Text(&bytes[9..end]), number(end + 1)]
            }
            Self::TextLast => [number(1), PairField::Text(&bytes[18..])],
            Self::Numbers => [number(1), number(10)],
        }
    }
}

pub(crate) enum PairField<'a> {
    Number(u64),
    Signed(i64),
    Float(f64),
    Text(&'a [u8]),
}

/** Decode a raw 64-bit numeric key stored in `TextIntPairs` according to its logical type. */
fn pair_number_field(ty: &DataType, raw: u64) -> PairField<'static> {
    match ty.base() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            PairField::Signed(raw as i64)
        }
        DataType::Float32 | DataType::Float64 => PairField::Float(f64::from_bits(raw)),
        _ => PairField::Number(raw),
    }
}

impl PairField<'_> {
    fn value(self) -> Value {
        match self {
            Self::Number(value) => Value::UInt64(value),
            Self::Signed(value) => Value::Int64(value),
            Self::Float(value) => Value::Float64(value),
            Self::Text(bytes) => Value::string(bytes),
        }
    }

    pub(crate) fn append(self, column: &mut coordinator_columns::ColumnBuffer) -> Result<()> {
        match self {
            Self::Number(value) => column.push_u64(value),
            Self::Signed(value) => column.push_i64(value),
            Self::Float(value) => column.push_f64(value),
            Self::Text(bytes) => column.push_bytes(bytes),
        }
    }
}

/** Map dense narrow keys to group ids without reinterpreting each value's type. */
fn intern_small_unsigned<T: Copy + Into<usize>>(
    values: &mut [u32],
    keys: &mut Vec<u16>,
    null: &mut Option<u32>,
    nulls: Option<&[u8]>,
    input: &[T],
    selection: &RowSelection,
    next_group: usize,
) -> Result<KeyBatch> {
    let rows = selection.len(input.len());
    let mut batch = KeyBatch {
        ids: Vec::with_capacity(rows),
        created: Vec::new(),
    };
    if !keys.is_empty()
        && let Some(input) = selection.contiguous(input)
    {
        // With an established dictionary the common case is a read-only gather.
        let id = |key: T| values.get(key.into()).copied().unwrap_or(EMPTY);
        if let Some(flags) = nulls {
            let flags = selection
                .contiguous(flags)
                .expect("null flags follow the key selection");
            let missing = null.unwrap_or(EMPTY);
            batch.ids.extend(
                input.iter().zip(flags).map(
                    |(&key, &flag)| {
                        if flag == 0 { id(key) } else { missing }
                    },
                ),
            );
        } else {
            batch.ids.extend(input.iter().copied().map(id));
        }
        if !batch.ids.contains(&EMPTY) {
            return Ok(batch);
        }
        batch.ids.clear();
    }
    for row in 0..rows {
        let source = selection.source_row(row);
        if nulls.is_some_and(|flags| flags[source] != 0) {
            let group = match *null {
                Some(group) => group,
                None => {
                    let group = checked_group_id(next_group + batch.created.len())?;
                    *null = Some(group);
                    keys.push(0);
                    batch.created.push(row);
                    group
                }
            };
            batch.ids.push(group);
            continue;
        }
        let key = input[source].into();
        let slot = values
            .get_mut(key)
            .ok_or_else(|| Error::internal("a direct group key exceeds its table"))?;
        if *slot == EMPTY {
            *slot = checked_group_id(next_group + batch.created.len())?;
            keys.push(key as u16);
            batch.created.push(row);
        }
        batch.ids.push(*slot);
    }
    Ok(batch)
}

impl GroupTable {
    /** Build a specialized table, or return `None` for the canonical generic-key path. */
    pub(crate) fn new(types: &[DataType], collations: &[Collation]) -> Option<Self> {
        if types.iter().zip(collations).any(|(ty, collation)| {
            *collation != Collation::Binary
                || matches!(
                    ty.remove_low_cardinality_recursive().remove_nullable(),
                    DataType::Array(_)
                        | DataType::Map(_)
                        | DataType::Tuple(_)
                        | DataType::Variant(_)
                        | DataType::Dynamic { .. }
                        | DataType::Json(_)
                        | DataType::Bitmap
                )
        }) {
            return None;
        }
        if types.is_empty() {
            return Some(Self::Direct {
                values: Vec::new(),
                null: None,
                keys: Vec::new(),
            });
        }
        if types.len() == 1 {
            let without_dictionary = types[0].remove_low_cardinality_recursive();
            let ty = without_dictionary.remove_nullable();
            let direct = match ty {
                DataType::Bool | DataType::UInt8 => Some(1usize << 8),
                DataType::UInt16 | DataType::Date => Some(1usize << 16),
                _ => None,
            };
            if let Some(size) = direct {
                return Some(Self::Direct {
                    values: vec![EMPTY; size],
                    null: None,
                    keys: Vec::new(),
                });
            }
            if is_string(ty) || matches!(ty, DataType::FixedString(_)) {
                return Some(Self::Bytes(BytesTable::new(
                    false,
                    types.to_vec(),
                    collations.to_vec(),
                )));
            }
            if is_u64_key(ty) {
                return Some(Self::U64 {
                    values: HashTable::new(),
                    direct: Some(Vec::new()),
                    time: matches!(ty, DataType::DateTime(_)).then(TimeIndex::default),
                    null: None,
                    keys: Vec::new(),
                    bound: None,
                    groups_at_last_bound: 0,
                });
            }
            if matches!(ty, DataType::UInt128 | DataType::Int128) {
                return Some(Self::U128 {
                    values: HashTable::new(),
                    null: None,
                    keys: Vec::new(),
                });
            }
        }
        if let [first, second] = types {
            let is_narrow =
                |t: &DataType| matches!(t, DataType::UInt8 | DataType::UInt16 | DataType::Date);
            let is_unsigned_wide = |t: &DataType| {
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
            if is_narrow(first) && is_unsigned_wide(second) {
                return Some(Self::NumericPair(NumericPairs::new(false)));
            }
            if is_unsigned_wide(first) && is_narrow(second) {
                return Some(Self::NumericPair(NumericPairs::new(true)));
            }
        }
        if let [first, second] = types {
            let scalar64 = |t: &DataType| {
                matches!(
                    t,
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Date
                        | DataType::DateTime(_)
                )
            };
            let unsigned = |t: &DataType| {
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
            match (
                first.remove_low_cardinality(),
                second.remove_low_cardinality(),
            ) {
                (DataType::String | DataType::FixedString(_), t) if scalar64(t) => {
                    return Some(Self::TextIntPair(TextIntPairs::new(false, unsigned(t))));
                }
                (t, DataType::String | DataType::FixedString(_)) if scalar64(t) => {
                    return Some(Self::TextIntPair(TextIntPairs::new(true, unsigned(t))));
                }
                _ => {}
            }
        }
        if types.iter().all(|ty| {
            let without_dictionary = ty.remove_low_cardinality_recursive();
            let ty = without_dictionary.remove_nullable();
            is_u64_key(ty)
                || matches!(ty, DataType::UInt128 | DataType::Int128)
                || is_string(ty)
                || matches!(ty, DataType::FixedString(_))
        }) {
            return Some(Self::Bytes(BytesTable::new(
                true,
                types.to_vec(),
                collations.to_vec(),
            )));
        }
        None
    }

    /** Intern one evaluated key column or a tuple of key columns without row materialization. */
    pub(crate) fn intern_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<KeyBatch> {
        let rows = columns.first().map_or(1, Column::len);
        if rows > 1 && !columns.is_empty() && columns.iter().all(|c| c.constant_value().is_some()) {
            let keys = columns
                .iter()
                .map(|column| column.slice(0..1))
                .collect::<Vec<_>>();
            let mut batch = self.intern_block(&keys, next_group, held)?;
            batch.ids.resize(rows, batch.ids[0]);
            return Ok(batch);
        }
        if let Self::NumericPair(table) = self {
            return table.batch(columns, next_group, held);
        }
        if let Self::TextIntPair(table) = self {
            return table.batch(columns, next_group, held);
        }
        if let Self::Bytes(table) = self {
            if table.packed {
                return table.intern_packed_block(columns, next_group, held);
            }
            let mut batch = KeyBatch {
                ids: Vec::new(),
                created: Vec::new(),
            };
            let mut pending = 0;
            if let Some(ids) = columns[0].map_string_cycles(|row, _| {
                table.intern(
                    columns,
                    row,
                    next_group + batch.created.len(),
                    &mut batch,
                    &mut pending,
                )
            })? {
                batch.ids = ids;
                held.grow(pending)?;
                return Ok(batch);
            }
            // Dictionary-encoded string columns (e.g. small-domain `concat(..., to_string(u))`)
            // intern each distinct dictionary entry at most once instead of hashing every row.
            if let Some((buffer, selection)) = columns[0].buffer()
                && let view = buffer.view()
                && view.nulls.is_none()
                && let ColumnView::Dictionary {
                    keys,
                    codes,
                    nullable: false,
                } = view.values
                && let ColumnView::Strings { ends, .. } = *keys
            {
                let count = match ends {
                    OffsetsView::U32(e) => e.len(),
                    OffsetsView::U64(e) => e.len(),
                };
                if count <= (rows / 4).max(256) {
                    let mut memo = vec![EMPTY; count];
                    batch.ids.reserve(rows);
                    for row in 0..rows {
                        let code = codes.get(selection.source_row(row));
                        let id = memo[code];
                        if id != EMPTY {
                            batch.ids.push(id);
                        } else {
                            let id = table.intern(
                                columns,
                                row,
                                next_group + batch.created.len(),
                                &mut batch,
                                &mut pending,
                            )?;
                            memo[code] = id;
                            batch.ids.push(id);
                        }
                    }
                    held.grow(pending)?;
                    return Ok(batch);
                }
            }
        }
        if let Self::Direct { values, keys, null } = self
            && let Some((buffer, selection)) = columns.first().and_then(Column::buffer)
        {
            let view = buffer.view();
            let batch = match view.values {
                ColumnView::UInt8(input) => Some(intern_small_unsigned(
                    values, keys, null, view.nulls, input, selection, next_group,
                )?),
                ColumnView::UInt16(input) => Some(intern_small_unsigned(
                    values, keys, null, view.nulls, input, selection, next_group,
                )?),
                _ => None,
            };
            if let Some(batch) = batch {
                held.grow((batch.created.len() * (size_of::<u32>() + size_of::<u16>())) as u64)?;
                return Ok(batch);
            }
        }
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(rows),
            created: Vec::new(),
        };
        let mut pending = 0u64;
        if let Self::U64 {
            values,
            direct,
            time,
            null,
            keys,
            ..
        } = self
            && let Some((buffer, selection)) = columns[0].buffer()
            && let view = buffer.view()
        {
            if columns[0].data_type() == &DataType::Int64
                && let ColumnView::Int64(input) = view.values
                && let Some(input) = selection.contiguous(input)
                && input.len() >= 64
                && input[..8].iter().all(|v| *v == input[0])
            {
                // Consecutive equal keys share the group chosen by the first row of the run.
                for run in input.chunk_by(|a, b| a == b) {
                    let row = batch.ids.len();
                    let key = run[0] as u64;
                    let next = next_group + batch.created.len();
                    let (group, created) = intern_u64(
                        values,
                        direct,
                        None,
                        *null,
                        keys,
                        key,
                        hash_value(key),
                        next,
                        &mut pending,
                    )?;
                    if created {
                        batch.created.push(row);
                    }
                    batch.ids.resize(row + run.len(), group);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
            if let Some(index) = time.as_mut()
                && keys.is_empty()
                && rows >= 512
                && held.limit() == 0
                && let ColumnView::UInt32(input) = view.values
                && let Some(input) = selection.contiguous(input)
                && u64::from(input[0]) >= DIRECT_U64_KEYS
            {
                let first = input[0];
                let differing = input
                    .iter()
                    .take(64)
                    .fold(0, |bits, &value| bits | (value ^ first));
                if differing != 0 {
                    index.shift = differing.trailing_zeros();
                    let mut slots = (rows.saturating_mul(8))
                        .clamp(1024, 65_536)
                        .next_power_of_two();
                    // Coarse time buckets often repeat on adjacent rows. Bound the
                    // working set by the observed span and spacing of the buckets.
                    // Later blocks and irregular timestamps retain the collision path.
                    let sample = &input[..64];
                    if sample.windows(2).filter(|pair| pair[0] == pair[1]).count()
                        >= sample.len() / 2
                        && let Some(spacing) = sample
                            .iter()
                            .map(|&v| v.abs_diff(first))
                            .filter(|&v| v > 0)
                            .min()
                    {
                        let low = *input.iter().min().expect("nonempty timestamp block");
                        let high = *input.iter().max().expect("nonempty timestamp block");
                        let buckets = ((high - low) / spacing) as usize + 1;
                        slots = slots.min(buckets.clamp(1024, 65_536).next_power_of_two());
                    }
                    held.grow((slots * size_of::<(u32, u32)>()) as u64)?;
                    index.slots = vec![(0, EMPTY); slots];
                    *direct = None;
                }
            }
            if let Some(index) = time.as_mut().filter(|index| index.active())
                && view.nulls.is_none()
                && let ColumnView::UInt32(input) = view.values
                && let Some(input) = selection.contiguous(input)
            {
                // Read the full timestamp and its group in one load. Only new keys
                // and slot collisions need a hash for insertion or lookup.
                for (row, &timestamp) in input.iter().enumerate() {
                    let key = u64::from(timestamp);
                    let next = next_group + batch.created.len();
                    let (group, created) =
                        match index.intern(timestamp, next, keys, &mut pending)? {
                            Some(entry) => entry,
                            None => intern_u64(
                                values,
                                direct,
                                None,
                                *null,
                                keys,
                                key,
                                hash_value(key),
                                next,
                                &mut pending,
                            )?,
                        };
                    if created {
                        batch.created.push(row);
                    }
                    batch.ids.push(group);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
            macro_rules! intern_unsigned {
                ($input:expr) => {{
                    if rows >= 512
                        && !keys.is_empty()
                        && let (Some(slots), Some(flags), Some(input)) =
                            (direct.as_ref(), view.nulls, selection.contiguous($input))
                        && let Some(flags) = selection.contiguous(flags)
                    {
                        // Reuse known group IDs without hashing nullable keys. New
                        // values still enter the table in their original row order.
                        let missing = null.unwrap_or(EMPTY);
                        let known = input.iter().zip(flags).all(|(&key, &flag)| {
                            let id = if flag != 0 {
                                missing
                            } else {
                                usize::try_from(u64::from(key))
                                    .ok()
                                    .and_then(|index| slots.get(index))
                                    .copied()
                                    .unwrap_or(EMPTY)
                            };
                            if id == EMPTY {
                                return false;
                            }
                            batch.ids.push(id);
                            true
                        });
                        if known {
                            return Ok(batch);
                        }
                        batch.ids.clear();
                    }
                    if let Some(slots) = direct.as_mut()
                        && view.nulls.is_none()
                        && rows >= 512
                    {
                        let input = $input;
                        let dense = selection.contiguous(input);
                        let maximum = match dense {
                            Some(slice) => {
                                u64::from(slice.iter().copied().max().expect("nonempty batch"))
                            }
                            None => {
                                // Gather filtered keys once. An empty ID marks a key whose
                                // slot must be grown or initialized in first-occurrence order.
                                let mut outside = 0;
                                batch.ids.extend((0..rows).map(|row| {
                                    let key = u64::from(input[selection.source_row(row)]);
                                    if key < slots.len() as u64 {
                                        slots[key as usize]
                                    } else {
                                        outside = outside.max(key);
                                        EMPTY
                                    }
                                }));
                                outside
                            }
                        };
                        let needed = (maximum as usize).saturating_add(1);
                        if maximum < DIRECT_U64_KEYS
                            && (slots.len() >= needed || allow_direct_u64(needed, keys.len(), rows))
                        {
                            if slots.len() < needed {
                                held.grow(((needed - slots.len()) * size_of::<u32>()) as u64)?;
                                slots.resize(needed, EMPTY);
                            }
                            // Gather existing group IDs in one pass. Only previously unseen
                            // keys need a mutable slot and an entry in first-occurrence order.
                            if let Some(slice) = dense {
                                batch
                                    .ids
                                    .extend(slice.iter().map(|&key| slots[key as usize]));
                            }
                            if batch.ids.contains(&EMPTY) {
                                for (row, id) in batch.ids.iter_mut().enumerate() {
                                    if *id != EMPTY {
                                        continue;
                                    }
                                    let key = u64::from(input[selection.source_row(row)]);
                                    let slot = &mut slots[key as usize];
                                    if *slot == EMPTY {
                                        *slot = checked_group_id(next_group + batch.created.len())?;
                                        keys.push(key);
                                        batch.created.push(row);
                                    }
                                    *id = *slot;
                                }
                            }
                            held.grow((batch.created.len() * size_of::<u64>()) as u64)?;
                            return Ok(batch);
                        }
                        batch.ids.clear();
                    }
                    let mut previous = None;
                    for row in 0..rows {
                        let source = selection.source_row(row);
                        let next = next_group + batch.created.len();
                        let group = if view.nulls.is_some_and(|flags| flags[source] != 0) {
                            intern_null(null, keys, 0, next, row, &mut batch, &mut pending)?
                        } else {
                            let key = u64::from($input[source]);
                            if let Some((last, group)) = previous
                                && last == key
                            {
                                group
                            } else {
                                let (id, created) = intern_u64(
                                    values,
                                    direct,
                                    time.as_mut(),
                                    *null,
                                    keys,
                                    key,
                                    hash_value(key),
                                    next,
                                    &mut pending,
                                )?;
                                if created {
                                    batch.created.push(row);
                                }
                                previous = Some((key, id));
                                id
                            }
                        };
                        batch.ids.push(group);
                    }
                    held.grow(pending)?;
                    return Ok(batch);
                }};
            }
            macro_rules! intern_signed {
                ($input:expr) => {{
                    if let Some(slots) = direct.as_mut()
                        && view.nulls.is_none()
                        && rows >= 512
                    {
                        let input = $input;
                        let dense = selection.contiguous(input);
                        let mut maximum = 0u64;
                        let mut any_negative = false;
                        match dense {
                            Some(slice) => {
                                for &raw in slice {
                                    let v = raw as i64;
                                    if v < 0 {
                                        any_negative = true;
                                        break;
                                    }
                                    maximum = maximum.max(v as u64);
                                }
                            }
                            None => {
                                for row in 0..rows {
                                    let v = input[selection.source_row(row)] as i64;
                                    if v < 0 {
                                        any_negative = true;
                                        break;
                                    }
                                    let key = v as u64;
                                    if key < slots.len() as u64 {
                                        batch.ids.push(slots[key as usize]);
                                    } else {
                                        maximum = maximum.max(key);
                                        batch.ids.push(EMPTY);
                                    }
                                }
                            }
                        }
                        if !any_negative {
                            let needed = (maximum as usize).saturating_add(1);
                            if maximum < DIRECT_U64_KEYS
                                && (slots.len() >= needed
                                    || allow_direct_u64(needed, keys.len(), rows))
                            {
                                if slots.len() < needed {
                                    held.grow(((needed - slots.len()) * size_of::<u32>()) as u64)?;
                                    slots.resize(needed, EMPTY);
                                }
                                if let Some(slice) = dense {
                                    batch.ids.extend(
                                        slice.iter().map(|&raw| slots[(raw as i64) as usize]),
                                    );
                                }
                                if batch.ids.contains(&EMPTY) {
                                    for (row, id) in batch.ids.iter_mut().enumerate() {
                                        if *id != EMPTY {
                                            continue;
                                        }
                                        let key = (input[selection.source_row(row)] as i64) as u64;
                                        let slot = &mut slots[key as usize];
                                        if *slot == EMPTY {
                                            *slot =
                                                checked_group_id(next_group + batch.created.len())?;
                                            keys.push(key);
                                            batch.created.push(row);
                                        }
                                        *id = *slot;
                                    }
                                }
                                held.grow((batch.created.len() * size_of::<u64>()) as u64)?;
                                return Ok(batch);
                            }
                        }
                        batch.ids.clear();
                    }
                    let mut previous = None;
                    for row in 0..rows {
                        let source = selection.source_row(row);
                        let next = next_group + batch.created.len();
                        let group = if view.nulls.is_some_and(|flags| flags[source] != 0) {
                            intern_null(null, keys, 0, next, row, &mut batch, &mut pending)?
                        } else {
                            let key = ($input[source] as i64) as u64;
                            if let Some((last, group)) = previous
                                && last == key
                            {
                                group
                            } else {
                                let (id, created) = intern_u64(
                                    values,
                                    direct,
                                    time.as_mut(),
                                    *null,
                                    keys,
                                    key,
                                    hash_value(key),
                                    next,
                                    &mut pending,
                                )?;
                                if created {
                                    batch.created.push(row);
                                }
                                previous = Some((key, id));
                                id
                            }
                        };
                        batch.ids.push(group);
                    }
                    held.grow(pending)?;
                    return Ok(batch);
                }};
            }
            macro_rules! intern_float {
                ($input:expr) => {{
                    // Direct-mapped 64-slot L1 cache avoids HashTable probing for low-cardinality
                    // bucketed floats (e.g. `GROUP BY floor(value / 50)`).
                    let mut cache_key = [0u64; 64];
                    let mut cache_id = [EMPTY; 64];
                    for row in 0..rows {
                        let source = selection.source_row(row);
                        let next = next_group + batch.created.len();
                        let group = if view.nulls.is_some_and(|nulls| nulls[source] != 0) {
                            intern_null(null, keys, 0, next, row, &mut batch, &mut pending)?
                        } else {
                            let v = f64::from($input[source]);
                            let key = if v.is_nan() {
                                f64::NAN.to_bits()
                            } else {
                                v.to_bits()
                            };
                            let slot = (key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize;
                            let cached = cache_id[slot];
                            if cached != EMPTY && cache_key[slot] == key {
                                cached
                            } else {
                                let (id, created) = intern_u64(
                                    values,
                                    direct,
                                    time.as_mut(),
                                    *null,
                                    keys,
                                    key,
                                    hash_value(key),
                                    next,
                                    &mut pending,
                                )?;
                                if created {
                                    batch.created.push(row);
                                }
                                cache_key[slot] = key;
                                cache_id[slot] = id;
                                id
                            }
                        };
                        batch.ids.push(group);
                    }
                    held.grow(pending)?;
                    return Ok(batch);
                }};
            }
            match view.values {
                ColumnView::UInt64(input) => intern_unsigned!(input),
                ColumnView::UInt32(input) => intern_unsigned!(input),
                ColumnView::Int8(input) => intern_signed!(input),
                ColumnView::Int16(input) => intern_signed!(input),
                ColumnView::Int32(input) => intern_signed!(input),
                ColumnView::Int64(input) => intern_signed!(input),
                ColumnView::Float64(input) => intern_float!(input),
                ColumnView::Float32(input) => intern_float!(input),
                _ => {}
            }
        }
        for row in 0..rows {
            let next = next_group + batch.created.len();
            let group = match self {
                Self::Direct { values, null, keys } => {
                    let column = columns
                        .first()
                        .ok_or_else(|| Error::internal("a direct group table has no key column"))?;
                    if column.is_null(row) {
                        intern_null(null, keys, 0, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = column.as_u64(row).ok_or_else(|| {
                            Error::internal("a direct group key is not an unsigned integer")
                        })? as usize;
                        let slot = values.get_mut(key).ok_or_else(|| {
                            Error::internal("a direct group key exceeds its table")
                        })?;
                        if *slot == EMPTY {
                            let group = checked_group_id(next)?;
                            pending += (size_of::<u32>() + size_of::<u16>()) as u64;
                            *slot = group;
                            keys.push(key as u16);
                            batch.created.push(row);
                        }
                        *slot
                    }
                }
                Self::U64 {
                    values,
                    direct,
                    time,
                    null,
                    keys,
                    ..
                } => {
                    let column = &columns[0];
                    if column.is_null(row) {
                        intern_null(null, keys, 0, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = u64_key(column, row)?;
                        let (group, created) = intern_u64(
                            values,
                            direct,
                            time.as_mut(),
                            *null,
                            keys,
                            key,
                            hash_value(key),
                            next,
                            &mut pending,
                        )?;
                        if created {
                            batch.created.push(row);
                        }
                        group
                    }
                }
                Self::U128 { values, null, keys } => {
                    let column = &columns[0];
                    if column.is_null(row) {
                        intern_null(null, keys, None, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = u128_key(column, row)?;
                        let hash = hash_value(key);
                        if let Some(entry) = values.find(hash, |(candidate, _)| *candidate == key) {
                            entry.1
                        } else {
                            let group = checked_group_id(next)?;
                            pending += (size_of::<(u128, u32)>()
                                + size_of::<usize>()
                                + size_of::<Option<(u128, u64)>>())
                                as u64;
                            values.insert_unique(hash, (key, group), |(key, _)| hash_value(*key));
                            keys.push(Some((key, hash)));
                            batch.created.push(row);
                            group
                        }
                    }
                }
                Self::NumericPair(_) => unreachable!("handled by the numeric pair batch"),
                Self::TextIntPair(_) => unreachable!("handled by the text-int pair batch"),
                Self::Bytes(table) => table.intern(columns, row, next, &mut batch, &mut pending)?,
            };
            batch.ids.push(group);
        }
        held.grow(pending)?;
        Ok(batch)
    }

    /** Return the monotonically tightened ascending `u64` upper bound if `batch_limited_u64` pruned keys. */
    pub(crate) fn bound_u64(&self) -> Option<u64> {
        match self {
            Self::U64 { bound, .. } => *bound,
            _ => None,
        }
    }

    /**
     * Intern non-null unsigned integer keys with worker-side monotonic `ORDER BY key ASC LIMIT K`
     * pruning. Rows strictly exceeding the local K-th smallest distinct key are dropped before
     * allocating group state or evaluating aggregate arguments.
     */
    pub(crate) fn batch_limited_u64(
        &mut self,
        column: &Column,
        next_group: usize,
        limit: usize,
        held: &mut Reservation,
    ) -> Result<Option<(KeyBatch, Option<Vec<u32>>)>> {
        if limit == 0 {
            return Ok(None);
        }
        let Self::U64 {
            values,
            direct,
            time,
            null,
            keys,
            bound,
            groups_at_last_bound,
        } = self
        else {
            return Ok(None);
        };
        if null.is_some() {
            return Ok(None);
        }
        let Some((buffer, selection)) = column.buffer() else {
            return Ok(None);
        };
        let view = buffer.view();
        if view.nulls.is_some() {
            return Ok(None);
        }
        let rows = column.len();
        macro_rules! run_limited {
            ($slice:expr) => {{
                let dense = selection.contiguous($slice);
                if bound.is_none() && rows > limit {
                    let mut sample: Vec<u64> = match dense {
                        Some(s) => s.iter().map(|&v| u64::from(v)).collect(),
                        None => (0..rows)
                            .map(|r| u64::from($slice[selection.source_row(r)]))
                            .collect(),
                    };
                    sample.sort_unstable();
                    sample.dedup();
                    if sample.len() >= limit {
                        *bound = Some(sample[limit - 1]);
                    }
                }
                let mut pending = 0u64;
                let (batch, kept_rows) = if let Some(b) = *bound {
                    let mut batch = KeyBatch {
                        ids: Vec::new(),
                        created: Vec::new(),
                    };
                    let mut kept = Vec::new();
                    if let Some(s) = dense {
                        for (row, &raw) in s.iter().enumerate() {
                            let key = u64::from(raw);
                            if key > b {
                                continue;
                            }
                            let next = next_group + batch.created.len();
                            let (id, created) = intern_u64(
                                values,
                                direct,
                                time.as_mut(),
                                *null,
                                keys,
                                key,
                                hash_value(key),
                                next,
                                &mut pending,
                            )?;
                            if created {
                                batch.created.push(row);
                            }
                            batch.ids.push(id);
                            kept.push(row as u32);
                        }
                    } else {
                        for row in 0..rows {
                            let key = u64::from($slice[selection.source_row(row)]);
                            if key > b {
                                continue;
                            }
                            let next = next_group + batch.created.len();
                            let (id, created) = intern_u64(
                                values,
                                direct,
                                time.as_mut(),
                                *null,
                                keys,
                                key,
                                hash_value(key),
                                next,
                                &mut pending,
                            )?;
                            if created {
                                batch.created.push(row);
                            }
                            batch.ids.push(id);
                            kept.push(row as u32);
                        }
                    }
                    (batch, Some(kept))
                } else {
                    let mut batch = KeyBatch {
                        ids: Vec::with_capacity(rows),
                        created: Vec::new(),
                    };
                    for row in 0..rows {
                        let key = u64::from($slice[selection.source_row(row)]);
                        let next = next_group + batch.created.len();
                        let (id, created) = intern_u64(
                            values,
                            direct,
                            time.as_mut(),
                            *null,
                            keys,
                            key,
                            hash_value(key),
                            next,
                            &mut pending,
                        )?;
                        if created {
                            batch.created.push(row);
                        }
                        batch.ids.push(id);
                    }
                    (batch, None)
                };
                held.grow(pending)?;
                if keys.len() >= limit
                    && (bound.is_none() || keys.len() >= *groups_at_last_bound + limit.max(64))
                {
                    let mut copy = keys.clone();
                    let (_, kth, _) = copy.select_nth_unstable(limit - 1);
                    let kth = *kth;
                    *bound = Some(bound.map_or(kth, |prev| prev.min(kth)));
                    *groups_at_last_bound = keys.len();
                }
                return Ok(Some((batch, kept_rows)));
            }};
        }
        match view.values {
            ColumnView::UInt64(s) => run_limited!(s),
            ColumnView::UInt32(s) => run_limited!(s),
            ColumnView::UInt16(s) => run_limited!(s),
            ColumnView::UInt8(s) => run_limited!(s),
            _ => Ok(None),
        }
    }

    /** The group table owns complete keys for these layouts until the result is read. */
    /** Number of interned groups when backed by `GroupTable::U64`. */
    pub(crate) fn u64_count(&self) -> Option<usize> {
        match self {
            Self::U64 { keys, .. } => Some(keys.len()),
            _ => None,
        }
    }

    /** Borrow the stored `u64` keys and optional null group id when backed by `GroupTable::U64`. */
    pub(crate) fn u64_keys(&self) -> Option<(&[u64], Option<u32>)> {
        match self {
            Self::U64 { keys, null, .. } => Some((keys.as_slice(), *null)),
            _ => None,
        }
    }

    pub(crate) fn direct_count(&self) -> Option<usize> {
        match self {
            Self::Direct { values, keys, .. } if !values.is_empty() => Some(keys.len()),
            _ => None,
        }
    }

    pub(crate) fn direct_keys(&self) -> Option<(&[u16], Option<u32>)> {
        match self {
            Self::Direct { values, keys, null } if !values.is_empty() => {
                Some((keys.as_slice(), *null))
            }
            _ => None,
        }
    }

    pub(crate) fn packed_pair_count(&self) -> Option<usize> {
        match self {
            Self::NumericPair(table) => Some(table.keys.len()),
            Self::TextIntPair(table) => Some(table.keys.len()),
            Self::Bytes(table) if table.pair_layout.is_some() => Some(table.keys.len()),
            _ => None,
        }
    }

    pub(crate) fn packed_pair_values(
        &self,
        types: &[DataType],
        group: usize,
    ) -> Option<Vec<Value>> {
        Some(
            self.packed_pair_fields(types, group)?
                .into_iter()
                .map(PairField::value)
                .collect(),
        )
    }

    pub(crate) fn packed_pair_fields(
        &self,
        types: &[DataType],
        group: usize,
    ) -> Option<[PairField<'_>; 2]> {
        if let Self::NumericPair(table) = self {
            let (a, b) = table.key_at(group);
            let (a, b) = if table.reversed { (b, a) } else { (a, b) };
            return Some([PairField::Number(a), PairField::Number(b)]);
        }
        if let Self::TextIntPair(table) = self {
            let (lid, num) = table.keys[group];
            let text = PairField::Text(&table.labels[lid as usize]);
            let num_ty = &types[usize::from(!table.reversed)];
            let number = pair_number_field(num_ty, num);
            return Some(if table.reversed {
                [number, text]
            } else {
                [text, number]
            });
        }
        let Self::Bytes(table) = self else {
            return None;
        };
        let layout = table.pair_layout?;
        let (_, record) = table.keys[group].expect("non-null packed pair");
        // SAFETY: the arena that owns the key is borrowed for the duration of decoding.
        Some(layout.fields(unsafe { table.key_bytes(record) }))
    }

    /** Resolve a previously seen numeric key without rebuilding its stored hash. */
    pub(crate) fn indexed_group(&self, key: u64) -> Option<u32> {
        let Self::U64 { direct, time, .. } = self else {
            return None;
        };
        if let Some(index) = time
            && index.active()
        {
            return index.lookup(key);
        }
        direct
            .as_ref()?
            .get(usize::try_from(key).ok()?)
            .copied()
            .filter(|&id| id != EMPTY)
    }

    /** Read a saved canonical key without rebuilding its scalar values. */
    pub(crate) fn stored_key(&self, group: usize) -> StoredGroupKey {
        match self {
            Self::NumericPair(table) => {
                let (a, b) = table.key_at(group);
                let key = (u128::from(a) << 64) | u128::from(b);
                StoredGroupKey::U128 {
                    key,
                    hash: hash_value(key),
                }
            }
            Self::TextIntPair(_) => {
                unreachable!("TextIntPair partials merge via merge_text_int_groups")
            }
            Self::Direct { keys, null, .. } => {
                if *null == Some(group as u32) {
                    StoredGroupKey::Null
                } else {
                    let key = u64::from(keys[group]);
                    StoredGroupKey::Direct {
                        key,
                        hash: hash_value(key),
                    }
                }
            }
            Self::U64 { keys, null, .. } => {
                if *null == Some(group as u32) {
                    StoredGroupKey::Null
                } else {
                    let key = keys[group];
                    StoredGroupKey::U64 {
                        key,
                        hash: hash_value(key),
                    }
                }
            }
            Self::U128 { keys, .. } => match keys[group] {
                Some((key, hash)) => StoredGroupKey::U128 { key, hash },
                None => StoredGroupKey::Null,
            },
            Self::Bytes(table) => match table.keys[group] {
                Some((hash, key)) => StoredGroupKey::Bytes {
                    offset: key.offset,
                    len: key.len,
                    hash,
                },
                None => StoredGroupKey::Null,
            },
        }
    }

    pub(crate) fn stored_keys(&self, groups: usize) -> Vec<StoredGroupKey> {
        (0..groups).map(|group| self.stored_key(group)).collect()
    }

    /**
     * Release hash/direct/time index buffers that are no longer needed once [`Self::stored_keys`]
     * has extracted self-contained integer keys, returning the exact tracked bytes freed.
     */
    pub(crate) fn release_after_stored_keys(&mut self) -> u64 {
        match self {
            Self::U64 {
                values,
                direct,
                time,
                keys,
                ..
            } => {
                let mut freed = (values.len() * (size_of::<(u64, u32)>() + size_of::<usize>()))
                    as u64
                    + (keys.len() * size_of::<u64>()) as u64;
                *values = HashTable::new();
                if let Some(slots) = direct.take() {
                    freed += (slots.len() * size_of::<u32>()) as u64;
                }
                if let Some(index) = time.take() {
                    freed += (index.slots.len() * size_of::<(u32, u32)>()) as u64;
                }
                *keys = Vec::new();
                freed
            }
            Self::Direct { values, keys, .. } => {
                let freed =
                    (values.len() * size_of::<u32>() + keys.len() * size_of::<u16>()) as u64;
                *values = Vec::new();
                *keys = Vec::new();
                freed
            }
            Self::U128 { values, keys, .. } => {
                let freed = (values.len() * (size_of::<(u128, u32)>() + size_of::<usize>())
                    + keys.len() * size_of::<Option<(u128, u64)>>())
                    as u64;
                *values = HashTable::new();
                *keys = Vec::new();
                freed
            }
            Self::NumericPair(table) => {
                let freed = table.estimated_bytes();
                table.packed = HashTable::new();
                table.overflow.clear();
                table.overflow.shrink_to_fit();
                table.keys = Vec::new();
                table.overflow_keys.clear();
                table.overflow_keys.shrink_to_fit();
                table.dense = None;
                freed
            }
            _ => 0,
        }
    }

    /** Insert a previously serialized key using its saved hash. */
    pub(crate) fn intern_stored(
        &mut self,
        stored: &StoredGroupKey,
        next: usize,
        pending: &mut u64,
    ) -> Result<(u32, bool)> {
        match (self, stored) {
            (Self::NumericPair(table), StoredGroupKey::U128 { key, .. }) => {
                let next_id = checked_group_id(next)?;
                Ok(table.intern(((key >> 64) as u64, *key as u64), next_id, pending))
            }
            (Self::Direct { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, 0, next, pending)
            }
            (Self::U64 { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, 0, next, pending)
            }
            (Self::U128 { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, None, next, pending)
            }
            (Self::Bytes(table), StoredGroupKey::Null) => {
                merge_null(&mut table.null, &mut table.keys, None, next, pending)
            }
            (Self::Direct { values, keys, .. }, StoredGroupKey::Direct { key, .. }) => {
                let slot = values.get_mut(*key as usize).ok_or_else(|| {
                    Error::internal("a stored direct group key exceeds its table")
                })?;
                if *slot != EMPTY {
                    return Ok((*slot, false));
                }
                let group = checked_group_id(next)?;
                *pending += (size_of::<u32>() + size_of::<u16>()) as u64;
                *slot = group;
                keys.push(*key as u16);
                Ok((group, true))
            }
            (
                Self::U64 {
                    values,
                    direct,
                    time,
                    null,
                    keys,
                    ..
                },
                StoredGroupKey::U64 { key, hash },
            ) => {
                let (group, created) = intern_u64(
                    values,
                    direct,
                    time.as_mut(),
                    *null,
                    keys,
                    *key,
                    *hash,
                    next,
                    pending,
                )?;
                Ok((group, created))
            }
            (Self::U128 { values, keys, .. }, StoredGroupKey::U128 { key, hash }) => {
                if let Some(entry) = values.find(*hash, |(candidate, _)| candidate == key) {
                    return Ok((entry.1, false));
                }
                let group = checked_group_id(next)?;
                *pending += (size_of::<(u128, u32)>()
                    + size_of::<usize>()
                    + size_of::<Option<(u128, u64)>>()) as u64;
                values.insert_unique(*hash, (*key, group), |(key, _)| hash_value(*key));
                keys.push(Some((*key, *hash)));
                Ok((group, true))
            }
            (Self::Bytes(table), StoredGroupKey::Bytes { offset, len, hash }) => {
                // Local pair tables use their two-word index. A partial reused as a
                // merge destination needs a canonical byte index for its existing groups.
                if table.pair_layout.is_some() && table.values.is_empty() && !table.keys.is_empty()
                {
                    *pending +=
                        (table.keys.len() * (size_of::<ByteKey>() + size_of::<usize>())) as u64;
                    table.values.reserve(table.keys.len(), |record| {
                        // SAFETY: `record` points to a slice allocated in `table.arena`, which
                        // remains live and immutable for the lifetime of `table`.
                        let bytes = unsafe {
                            std::slice::from_raw_parts(record.offset as *const u8, record.len)
                        };
                        hash_bytes(bytes)
                    });
                    for &(saved, record) in table.keys.iter().flatten() {
                        table.values.insert_unique(saved, record, |r| {
                            // SAFETY: `r` points to a slice allocated in `table.arena`, which
                            // remains live and immutable for the lifetime of `table`.
                            let bytes =
                                unsafe { std::slice::from_raw_parts(r.offset as *const u8, r.len) };
                            hash_bytes(bytes)
                        });
                    }
                }
                // SAFETY: `StoredGroupKey::Bytes` references bytes owned by the source table's
                // bump arena, which outlives this merge call.
                let key = unsafe { std::slice::from_raw_parts(*offset as *const u8, *len) };
                if let Some(found) = table.values.find(*hash, |candidate| {
                    // SAFETY: `candidate` was allocated in `table.arena` and remains live.
                    let bytes = unsafe { table.key_bytes(*candidate) };
                    bytes == key
                }) {
                    return Ok((found.group, false));
                }
                let group = checked_group_id(next)?;
                *pending += (*len
                    + size_of::<ByteKey>()
                    + size_of::<usize>()
                    + size_of::<Option<(u64, ByteKey)>>()) as u64;
                let stored = table.arena.alloc_slice_copy(key);
                let record = ByteKey {
                    offset: stored.as_ptr() as usize,
                    len: stored.len(),
                    group,
                };
                table.values.insert_unique(*hash, record, |record| {
                    // SAFETY: `record` points to a slice allocated in `table.arena`, which remains
                    // live and immutable for the lifetime of `table`.
                    let bytes = unsafe {
                        std::slice::from_raw_parts(record.offset as *const u8, record.len)
                    };
                    hash_bytes(bytes)
                });
                table.keys.push(Some((*hash, record)));
                Ok((group, true))
            }
            _ => Err(Error::internal("stored group key does not match its table")),
        }
    }
}

const DIRECT_U64_SMALL: u64 = 1 << 17;
const DIRECT_U64_KEYS: u64 = 1 << 24;

/** Allow unconditional direct indexing up to 512 KiB; above that require at least 12.5% density. */
#[inline]
fn allow_direct_u64(needed: usize, existing_groups: usize, batch_rows: usize) -> bool {
    if (needed as u64) <= DIRECT_U64_SMALL {
        return true;
    }
    (needed as u64) <= DIRECT_U64_KEYS
        && existing_groups.saturating_add(batch_rows).saturating_mul(8) >= needed
}

#[allow(clippy::too_many_arguments)]
fn intern_u64(
    values: &mut HashTable<(u64, u32)>,
    direct: &mut Option<Vec<u32>>,
    time: Option<&mut TimeIndex>,
    null: Option<u32>,
    keys: &mut Vec<u64>,
    key: u64,
    hash: u64,
    next: usize,
    pending: &mut u64,
) -> Result<(u32, bool)> {
    if let Some(index) = time
        && index.active()
        && let Ok(timestamp) = u32::try_from(key)
        && let Some(entry) = index.intern(timestamp, next, keys, pending)?
    {
        return Ok(entry);
    }
    if let Some(slots) = direct.as_mut()
        && key < DIRECT_U64_KEYS
        && (slots.len() > key as usize || allow_direct_u64(key as usize + 1, keys.len(), 1))
    {
        let position = key as usize;
        if slots.len() <= position {
            *pending += ((position + 1 - slots.len()) * size_of::<u32>()) as u64;
            slots.resize(position + 1, EMPTY);
        }
        if slots[position] != EMPTY {
            return Ok((slots[position], false));
        }
        let group = checked_group_id(next)?;
        slots[position] = group;
        *pending += (size_of::<usize>() + size_of::<u64>()) as u64;
        keys.push(key);
        return Ok((group, true));
    }
    if let Some(slots) = direct.take() {
        drop(slots);
        for (group, &stored_key) in keys.iter().enumerate() {
            if null == Some(group as u32) {
                continue;
            }
            let group_id = checked_group_id(group)?;
            *pending += (size_of::<(u64, u32)>() + size_of::<usize>()) as u64;
            values.insert_unique(hash_value(stored_key), (stored_key, group_id), |(k, _)| {
                hash_value(*k)
            });
        }
    }
    if let Some(entry) = values.find(hash, |(candidate, _)| *candidate == key) {
        return Ok((entry.1, false));
    }
    let group = checked_group_id(next)?;
    *pending += (size_of::<(u64, u32)>() + size_of::<usize>() + size_of::<u64>()) as u64;
    values.insert_unique(hash, (key, group), |(key, _)| hash_value(*key));
    keys.push(key);
    Ok((group, true))
}

fn merge_null<T>(
    null: &mut Option<u32>,
    keys: &mut Vec<T>,
    key: T,
    next: usize,
    pending: &mut u64,
) -> Result<(u32, bool)> {
    if let Some(group) = *null {
        return Ok((group, false));
    }
    let group = checked_group_id(next)?;
    *pending += (size_of::<u32>() + size_of::<T>()) as u64;
    *null = Some(group);
    keys.push(key);
    Ok((group, true))
}

fn intern_null<T>(
    null: &mut Option<u32>,
    keys: &mut Vec<T>,
    key: T,
    next: usize,
    row: usize,
    batch: &mut KeyBatch,
    pending: &mut u64,
) -> Result<u32> {
    if let Some(group) = *null {
        return Ok(group);
    }
    let group = checked_group_id(next)?;
    *pending += (size_of::<u32>() + size_of::<T>()) as u64;
    *null = Some(group);
    keys.push(key);
    batch.created.push(row);
    Ok(group)
}

impl BytesTable {
    fn new(packed: bool, types: Vec<DataType>, collations: Vec<Collation>) -> Self {
        let dictionaries = types
            .iter()
            .map(|ty| {
                (packed
                    && matches!(ty.remove_nullable(), DataType::LowCardinality(inner)
                if matches!(inner.remove_nullable(), DataType::String)))
                .then(HashMap::new)
            })
            .collect();
        Self {
            arena: Bump::new(),
            values: HashTable::new(),
            null: None,
            keys: Vec::new(),
            packed,
            scratch: Vec::new(),
            previous: None,
            pair_layout: PairLayout::for_types(&types),
            types,
            collations,
            dictionaries,
            coded_groups: HashMap::new(),
            pair_groups: HashMap::new(),
            pair_slots: None,
            labels: HashMap::new(),
        }
    }

    fn intern(
        &mut self,
        columns: &[Column],
        row: usize,
        next: usize,
        batch: &mut KeyBatch,
        pending: &mut u64,
    ) -> Result<u32> {
        if !self.packed && columns[0].is_null(row) {
            return intern_null(
                &mut self.null,
                &mut self.keys,
                None,
                next,
                row,
                batch,
                pending,
            );
        }
        let borrowed;
        let key: &[u8] = if self.packed {
            self.scratch.clear();
            pack_row(
                columns,
                row,
                &self.types,
                &self.collations,
                &mut self.scratch,
            )?;
            &self.scratch
        } else {
            borrowed = columns[0]
                .as_bytes(row)
                .ok_or_else(|| Error::internal("a string group key has no bytes"))?;
            borrowed
        };
        if let Some(previous) = self.previous {
            // SAFETY: `previous` was allocated in `self.arena` and remains live.
            if unsafe { self.key_bytes(previous) } == key {
                return Ok(previous.group);
            }
        }
        let hash = hash_bytes(key);
        if let Some(found) = self.values.find(hash, |candidate| {
            // SAFETY: `candidate` was allocated in `self.arena` and remains live.
            let bytes = unsafe { self.key_bytes(*candidate) };
            bytes == key
        }) {
            self.previous = Some(*found);
            return Ok(found.group);
        }
        let group = checked_group_id(next)?;
        *pending += (key.len()
            + size_of::<ByteKey>()
            + size_of::<usize>()
            + size_of::<Option<(u64, ByteKey)>>()) as u64;
        let stored = self.arena.alloc_slice_copy(key);
        let record = ByteKey {
            offset: stored.as_ptr() as usize,
            len: stored.len(),
            group,
        };
        self.values.insert_unique(hash, record, |record| {
            // SAFETY: `record` points to a slice allocated in `self.arena`, which remains live and
            // immutable for the lifetime of `self`.
            let bytes =
                unsafe { std::slice::from_raw_parts(record.offset as *const u8, record.len) };
            hash_bytes(bytes)
        });
        self.keys.push(Some((hash, record)));
        self.previous = Some(record);
        batch.created.push(row);
        Ok(group)
    }

    /**
     * Serialize every packed key of a block into one contiguous allocation, then intern
     * its slices. Only newly created groups are copied into the long-lived arena.
     */
    fn intern_packed_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<KeyBatch> {
        if let Some(batch) = self.intern_pair(columns, next_group, held)? {
            return Ok(batch);
        }
        if let Some(batch) = self.intern_string_pairs(columns, next_group, held)? {
            return Ok(batch);
        }
        if let Some(batch) = self.intern_dictionary_block(columns, next_group, held)? {
            return Ok(batch);
        }
        let rows = columns.first().map_or(1, Column::len);
        let mut offsets = Vec::with_capacity(rows + 1);
        let mut total = 0usize;
        offsets.push(0);
        for row in 0..rows {
            total = total
                .checked_add(packed_row_size(columns, row, &self.types)?)
                .ok_or_else(|| Error::internal("packed group keys exceed addressable memory"))?;
            offsets.push(total);
        }
        let temporary_bytes = total
            .checked_add(rows.saturating_mul(size_of::<usize>()))
            .ok_or_else(|| Error::internal("packed group key metadata exceeds memory"))?;
        held.grow(temporary_bytes as u64)?;
        let result = (|| {
            let mut packed = vec![0u8; total];
            for row in 0..rows {
                let mut position = offsets[row];
                pack_row_with(columns, row, &self.types, |part| {
                    let end = position + part.len();
                    packed[position..end].copy_from_slice(part);
                    position = end;
                })?;
                debug_assert_eq!(position, offsets[row + 1]);
            }

            let mut batch = KeyBatch {
                ids: Vec::with_capacity(rows),
                created: Vec::new(),
            };
            let mut pending = 0u64;
            for row in 0..rows {
                let key = &packed[offsets[row]..offsets[row + 1]];
                let hash = hash_bytes(key);
                let next = next_group + batch.created.len();
                let group = if let Some(found) = self.values.find(hash, |candidate| {
                    // SAFETY: `candidate` was allocated in `self.arena` and remains live.
                    let bytes = unsafe { self.key_bytes(*candidate) };
                    bytes == key
                }) {
                    found.group
                } else {
                    let group = checked_group_id(next)?;
                    pending += (key.len()
                        + size_of::<ByteKey>()
                        + size_of::<usize>()
                        + size_of::<Option<(u64, ByteKey)>>())
                        as u64;
                    let stored = self.arena.alloc_slice_copy(key);
                    let record = ByteKey {
                        offset: stored.as_ptr() as usize,
                        len: stored.len(),
                        group,
                    };
                    self.values.insert_unique(hash, record, |record| {
                        // SAFETY: `record` points to a slice allocated in `self.arena`, which
                        // remains live and immutable for the lifetime of `self`.
                        let bytes = unsafe {
                            std::slice::from_raw_parts(record.offset as *const u8, record.len)
                        };
                        hash_bytes(bytes)
                    });
                    self.keys.push(Some((hash, record)));
                    batch.created.push(row);
                    group
                };
                batch.ids.push(group);
            }
            held.grow(pending)?;
            Ok(batch)
        })();
        held.shrink(temporary_bytes as u64);
        result
    }

    /** Reuse the id of a repeated binary string pair within one block. Slots borrow
     * the input bytes and compare both strings on a hit, so a collision only replaces a slot. */
    fn intern_string_pairs(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let [left, right] = columns else {
            return Ok(None);
        };
        if self.types != [DataType::String, DataType::String] || left.len() < 256 {
            return Ok(None);
        }
        let gathered = |column: &Column| {
            column.buffer().is_some_and(|(buffer, selection)|
        matches!(selection, RowSelection::Indices(ids) if buffer.len() <= ids.len() / 4))
        };
        if (gathered(left) || gathered(right))
            && [left, right].iter().all(|c| {
                gathered(c) || c.buffer().is_some_and(|(b, _)| b.string_cycles().is_some())
            })
        {
            // Codes are local to this block. Only a pair's first occurrence
            // needs a lookup by its actual bytes in the persistent group table.
            let scratch = (left.len() * 2 * size_of::<u32>()) as u64;
            held.grow(scratch)?;
            let codes = |column: &Column| {
                let mut count = 0usize;
                let ids = column.map_string_cycles(|_, _| {
                    let id = count as u32;
                    count += 1;
                    Ok(id)
                })?;
                Ok::<_, Error>((ids, count))
            };
            if let (Some(a), na) = codes(left)?
                && let (Some(b), nb) = codes(right)?
                && let Some(size) = na.checked_mul(nb)
                && size <= left.len().min(65_536)
            {
                let slot_bytes = (size * size_of::<u32>()) as u64;
                held.grow(slot_bytes)?;
                let mut slots = vec![EMPTY; size];
                let mut batch = KeyBatch {
                    ids: Vec::with_capacity(a.len()),
                    created: Vec::new(),
                };
                let mut pending = 0;
                for (row, (a, b)) in a.into_iter().zip(b).enumerate() {
                    let slot = &mut slots[a as usize * nb + b as usize];
                    if *slot == EMPTY {
                        *slot = self.intern(
                            columns,
                            row,
                            next_group + batch.created.len(),
                            &mut batch,
                            &mut pending,
                        )?;
                    }
                    batch.ids.push(*slot);
                }
                held.shrink(scratch + slot_bytes);
                held.grow(pending)?;
                return Ok(Some(batch));
            }
            held.shrink(scratch);
        }

        // Equal phase ids refer to the same bytes within one input block, including
        // after a join has gathered arbitrary rows from the underlying column.
        if [left, right].iter().all(|column| {
            column
                .buffer()
                .is_some_and(|(buffer, _)| buffer.string_cycles().is_some())
        }) {
            let reservation = left.len().saturating_mul(2 * size_of::<usize>()) as u64;
            held.grow(reservation)?;
            let result = (|| {
                let Some(left_ids) = left.map_string_cycles(|row, _| Ok(row))? else {
                    return Ok(None);
                };
                let Some(right_ids) = right.map_string_cycles(|row, _| Ok(row))? else {
                    return Ok(None);
                };
                self.intern_repeated_pairs(
                    columns,
                    next_group,
                    held,
                    left_ids.iter().copied().zip(right_ids.iter().copied()),
                )
                .map(Some)
            })();
            held.shrink(reservation);
            if let Some(batch) = result? {
                return Ok(Some(batch));
            }
        }
        let left_text = left.string_reader();
        let right_text = right.string_reader();
        let pair = |i| {
            (
                left_text(i).expect("non-null String key"),
                right_text(i).expect("non-null String key"),
            )
        };
        let first = pair(0);
        if !(1..65).any(|i| pair(i) == first) {
            return Ok(None);
        }
        self.intern_repeated_pairs(columns, next_group, held, (0..left.len()).map(&pair))
            .map(Some)
    }

    fn intern_repeated_pairs<K: Copy + Eq + Hash>(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
        keys: impl ExactSizeIterator<Item = K> + Clone,
    ) -> Result<KeyBatch> {
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(keys.len()),
            created: Vec::new(),
        };
        let mut pending = 0;
        // Joined labels can repeat the same short sequence across a whole block.
        // Verify every pair before interning its first cycle. A differing pair
        // leaves the persistent table untouched and uses the regular cache below.
        let mut probe = keys.clone();
        if let Some(first) = probe.next()
            && let Some(period) = probe.take(64).position(|key| key == first).map(|i| i + 1)
            && period <= keys.len() / 4
        {
            let pattern = keys.clone().take(period).collect::<Vec<_>>();
            if keys
                .clone()
                .skip(period)
                .zip(pattern.iter().cycle())
                .all(|(key, phase)| key == *phase)
            {
                for row in 0..period {
                    let next = next_group + batch.created.len();
                    let group = self.intern(columns, row, next, &mut batch, &mut pending)?;
                    batch.ids.push(group);
                }
                while batch.ids.len() < keys.len() {
                    let count = batch.ids.len().min(keys.len() - batch.ids.len());
                    batch.ids.extend_from_within(..count);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
        }
        let mut slots = [None; 64];
        for (row, key) in keys.enumerate() {
            let slot = &mut slots[hash_value(key) as usize % 64];
            let group = match *slot {
                Some((old, group)) if old == key => group,
                _ => {
                    let next = next_group + batch.created.len();
                    let group = self.intern(columns, row, next, &mut batch, &mut pending)?;
                    *slot = Some((key, group));
                    group
                }
            };
            batch.ids.push(group);
        }
        held.grow(pending)?;
        Ok(batch)
    }

    /** Repeated pairs can be compared as two machine words. Keep the canonical
     * bytes of each new group so parallel merges share the normal representation. */
    fn intern_pair(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let [a, b] = columns else {
            return Ok(None);
        };
        let Some(layout) = self.pair_layout else {
            return Ok(None);
        };
        if !self.values.is_empty() {
            return Ok(None);
        }
        let (first, second, text) = match layout {
            PairLayout::TextFirst => (a, b, true),
            PairLayout::TextLast => (b, a, true),
            PairLayout::Numbers => (a, b, false),
        };
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(a.len()),
            created: Vec::new(),
        };
        let mut pending = 0;
        let mut label_id = |label: &[u8]| {
            if let Some(&id) = self.labels.get(label) {
                return id;
            }
            let id = self.labels.len() as u64;
            pending += (label.len() + size_of::<(Box<[u8]>, u64)>() + 1) as u64;
            self.labels.insert(label.into(), id);
            id
        };
        let codes = if text {
            first.map_string_cycles(|_, bytes| Ok(label_id(bytes)))?
        } else {
            None
        };
        if let Some(codes) = &codes {
            held.grow((codes.len() * size_of::<u64>()) as u64)?;
        }
        let dense = second.buffer().and_then(|(buffer, selection)| {
            let ColumnView::UInt64(values) = buffer.view().values else {
                return None;
            };
            match selection {
                RowSelection::All => Some(values),
                RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
                _ => None,
            }
        });
        fn u32_view(column: &Column) -> Option<(&[u32], &RowSelection)> {
            let (buffer, selection) = column.buffer()?;
            match buffer.view().values {
                ColumnView::UInt32(values) => Some((values, selection)),
                _ => None,
            }
        }
        let first_u32 = u32_view(first);
        let second_u32 = u32_view(second);
        if next_group == 0 && self.pair_slots.is_none() && a.len() >= 256 {
            let bounds = if text {
                dense.and_then(|v| Some((*v.iter().min()?, *v.iter().max()?)))
            } else {
                // A small sampled range pays for direct slots even on a gather.
                // Later keys outside it and collisions use the existing pair table.
                second_u32.and_then(|(v, selection)| {
                    let (lo, hi) = (0..64)
                        .map(|i| v[selection.source_row(i)])
                        .fold((u32::MAX, 0), |(lo, hi), n| (lo.min(n), hi.max(n)));
                    (hi - lo < 256).then_some((u64::from(lo), u64::from(hi)))
                })
            };
            if let Some((min, max)) = bounds
                && max - min < (a.len() * 2).min(262_144) as u64
            {
                let span = (max - min) as usize + 1;
                held.grow((span * size_of::<[(u32, u32); 2]>()) as u64)?;
                self.pair_slots = Some((min, vec![[(0, EMPTY); 2]; span]));
            }
        }
        let mut key_bytes = 0;
        for row in 0..a.len() {
            let first_id = if let Some(ids) = &codes {
                ids[row]
            } else if text {
                label_id(first.as_bytes(row).expect("binary group key"))
            } else if let Some((values, rows)) = first_u32 {
                u64::from(values[rows.source_row(row)])
            } else {
                first.as_u64(row).expect("unsigned group key")
            };
            let number = match (dense, second_u32) {
                (Some(values), _) => values[row],
                (_, Some((values, rows))) => u64::from(values[rows.source_row(row)]),
                _ => second.as_u64(row).expect("unsigned group key"),
            };
            let slots = self
                .pair_slots
                .as_mut()
                .and_then(|(base, slots)| slots.get_mut(number.wrapping_sub(*base) as usize));
            let mut free = None;
            if let Some(slots) = slots
                && let Ok(label) = u32::try_from(first_id)
            {
                if let Some(&(_, group)) = slots
                    .iter()
                    .find(|&&(key, group)| group != EMPTY && key == label)
                {
                    batch.ids.push(group);
                    continue;
                }
                free = slots.iter_mut().find(|(_, group)| *group == EMPTY);
            }
            // A pair mapped to a direct slot never resides in the overflow table.
            let key = (first_id, number);
            if free.is_none()
                && let Some(&group) = self.pair_groups.get(&key)
            {
                batch.ids.push(group);
                continue;
            }
            let group = checked_group_id(next_group + batch.created.len())?;
            if let Some(slot) = free {
                *slot = (first_id as u32, group);
            } else {
                self.pair_groups.insert(key, group);
                key_bytes += (size_of::<((u64, u64), u32)>() + 1) as u64;
            }
            let label = if text {
                first.as_bytes(row).expect("binary group key")
            } else {
                &[]
            };
            layout.pack(label, first_id, number, &mut self.scratch);
            let hash = hash_bytes(&self.scratch);
            let bytes = self.arena.alloc_slice_copy(&self.scratch);
            self.keys.push(Some((
                hash,
                ByteKey {
                    group,
                    offset: bytes.as_ptr() as usize,
                    len: bytes.len(),
                },
            )));
            key_bytes += (size_of::<Option<(u64, ByteKey)>>() + bytes.len()) as u64;
            batch.created.push(row);
            batch.ids.push(group);
        }
        held.grow(pending + key_bytes)?;
        if let Some(codes) = &codes {
            held.shrink((codes.len() * size_of::<u64>()) as u64);
        }
        Ok(Some(batch))
    }

    /** Keep canonical keys for fallback and parallel merge. Code tuples cache their group ids. */
    fn intern_dictionary_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let rows = columns[0].len();
        if rows < 256
            || self.coded_groups.len() >= 65_536
            || !self.dictionaries.iter().any(Option::is_some)
        {
            return Ok(None);
        }
        let mut local = Vec::with_capacity(columns.len());
        for (column, dictionary) in columns.iter().zip(&self.dictionaries) {
            if dictionary.is_none() {
                local.push(None);
                continue;
            }
            let Some((buffer, selection)) = column.buffer() else {
                return Ok(None);
            };
            let view = buffer.view();
            let ColumnView::Dictionary {
                keys,
                codes,
                nullable,
            } = view.values
            else {
                return Ok(None);
            };
            let ColumnView::Strings { ends, bytes } = *keys else {
                return Ok(None);
            };
            let count = match ends {
                OffsetsView::U32(ends) => ends.len(),
                OffsetsView::U64(ends) => ends.len(),
            };
            if count > (rows / 16).min(1024)
                || bytes.len() > 256 * 1024
                || dictionary.as_ref().is_none_or(|d| d.len() + count > 4096)
            {
                return Ok(None);
            }
            local.push(Some((
                ends, bytes, count, codes, nullable, view.nulls, selection,
            )));
        }

        let mut maps = Vec::with_capacity(local.len());
        for (entry, dictionary) in local.into_iter().zip(&mut self.dictionaries) {
            let Some((ends, bytes, count, codes, nullable, nulls, selection)) = entry else {
                maps.push(None);
                continue;
            };
            let Some(dictionary) = dictionary.as_mut() else {
                return Ok(None);
            };
            let mut ids = Vec::with_capacity(count);
            let mut start = 0;
            for code in 0..count {
                let end = ends.end(code);
                let key = &bytes[start..end];
                start = end;
                let id = if nullable && code == 0 {
                    0
                } else if let Some(&id) = dictionary.get(key) {
                    id
                } else {
                    let id = dictionary.len() as u32 + 1;
                    held.grow((key.len() + size_of::<(Box<[u8]>, u32)>()) as u64)?;
                    dictionary.insert(key.into(), id);
                    id
                };
                ids.push(id);
            }
            maps.push(Some(DictionaryCodes {
                ids,
                codes,
                selection,
                nulls,
            }));
        }
        let mut key = Vec::new();
        let mut sample = hashbrown::HashSet::new();
        for row in (0..rows).step_by(rows.div_ceil(128)) {
            pack_coded_group(columns, &self.types, &maps, row, &mut key)?;
            sample.insert(hash_bytes(&key));
        }
        if sample.len() > 64 {
            return Ok(None);
        }
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(rows),
            created: Vec::new(),
        };
        let mut pending = 0;
        for row in 0..rows {
            pack_coded_group(columns, &self.types, &maps, row, &mut key)?;
            let id = if let Some(&id) = self.coded_groups.get(key.as_slice()) {
                id
            } else {
                let next = next_group + batch.created.len();
                let id = self.intern(columns, row, next, &mut batch, &mut pending)?;
                if self.coded_groups.len() < 65_536 {
                    pending += (key.len() + size_of::<(Box<[u8]>, u32)>()) as u64;
                    self.coded_groups.insert(key.as_slice().into(), id);
                }
                id
            };
            batch.ids.push(id);
        }
        held.grow(pending)?;
        Ok(Some(batch))
    }

    /** The bump allocations remain at stable addresses when the table itself moves. */
    unsafe fn key_bytes(&self, key: ByteKey) -> &[u8] {
        // SAFETY: Caller guarantees `key` was created by `self.arena.alloc_slice_copy`, so the
        // pointer and length remain valid and immutable for `&self`.
        unsafe { std::slice::from_raw_parts(key.offset as *const u8, key.len) }
    }
}

struct DictionaryCodes<'a> {
    ids: Vec<u32>,
    codes: CodesView<'a>,
    selection: &'a RowSelection,
    nulls: Option<&'a [u8]>,
}

fn pack_coded_group(
    columns: &[Column],
    types: &[DataType],
    maps: &[Option<DictionaryCodes<'_>>],
    row: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    out.clear();
    for ((column, ty), map) in columns.iter().zip(types).zip(maps) {
        if let Some(map) = map {
            let source = map.selection.source_row(row);
            let id = if map.nulls.is_some_and(|nulls| nulls[source] != 0) {
                0
            } else {
                map.ids[map.codes.get(source)]
            };
            out.extend_from_slice(&id.to_le_bytes());
        } else {
            pack_component(column, row, ty, &mut |part| out.extend_from_slice(part))?;
        }
    }
    Ok(())
}

fn is_string(ty: &DataType) -> bool {
    matches!(ty, DataType::String)
}

fn is_u64_key(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::BFloat16
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_)
            | DataType::IPv4
    )
}

pub(crate) fn u64_key(column: &Column, row: usize) -> Result<u64> {
    let ty = column.data_type().base();
    Ok(match ty {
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
        | DataType::Enum16(_) => column.as_i64(row).ok_or_else(|| {
            Error::internal("a signed group key does not expose its integer value")
        })? as u64,
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            let value = column
                .as_f64(row)
                .ok_or_else(|| Error::internal("a floating group key does not expose its value"))?;
            if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            }
        }
        _ => column.as_u64(row).ok_or_else(|| {
            Error::internal("a group key does not expose its unsigned integer value")
        })?,
    })
}

fn u128_key(column: &Column, row: usize) -> Result<u128> {
    if let Some((buffer, selection)) = column.buffer() {
        let source = selection.source_row(row);
        return match buffer.view().values {
            ColumnView::UInt128(values) => Ok(values[source]),
            ColumnView::Int128(values) => Ok(values[source] as u128),
            _ => Err(Error::internal("a wide group key has no wide typed buffer")),
        };
    }
    match column.value(row)? {
        value @ Value::UInt128(_) => value
            .as_u128()
            .ok_or_else(|| Error::internal("a wide unsigned group key has no wide value")),
        value @ Value::Int128(_) => value
            .as_i128()
            .map(|value| value as u128)
            .ok_or_else(|| Error::internal("a wide signed group key has no wide value")),
        _ => Err(Error::internal("a wide group key has no wide value")),
    }
}

fn packed_row_size(columns: &[Column], row: usize, types: &[DataType]) -> Result<usize> {
    let mut size = 0usize;
    for (column, ty) in columns.iter().zip(types) {
        size += 1;
        if column.is_null(row) {
            continue;
        }
        let base = ty.base();
        size += if is_string(base) || matches!(base, DataType::FixedString(_)) {
            size_of::<u64>()
                + column
                    .as_bytes(row)
                    .ok_or_else(|| Error::internal("a packed string key has no bytes"))?
                    .len()
        } else if matches!(base, DataType::UInt128 | DataType::Int128) {
            size_of::<u128>()
        } else {
            size_of::<u64>()
        };
    }
    Ok(size)
}

fn pack_row(
    columns: &[Column],
    row: usize,
    types: &[DataType],
    _collations: &[Collation],
    out: &mut Vec<u8>,
) -> Result<()> {
    pack_row_with(columns, row, types, |part| out.extend_from_slice(part))
}

fn pack_row_with(
    columns: &[Column],
    row: usize,
    types: &[DataType],
    mut write: impl FnMut(&[u8]),
) -> Result<()> {
    for (column, ty) in columns.iter().zip(types) {
        pack_component(column, row, ty, &mut write)?;
    }
    Ok(())
}

fn pack_component(
    column: &Column,
    row: usize,
    ty: &DataType,
    write: &mut impl FnMut(&[u8]),
) -> Result<()> {
    let null = column.is_null(row);
    write(&[u8::from(null)]);
    if null {
        return Ok(());
    }
    let base = ty.base();
    if is_string(base) || matches!(base, DataType::FixedString(_)) {
        let bytes = column
            .as_bytes(row)
            .ok_or_else(|| Error::internal("a packed string key has no bytes"))?;
        write(&(bytes.len() as u64).to_le_bytes());
        write(bytes);
    } else if matches!(base, DataType::UInt128 | DataType::Int128) {
        write(&u128_key(column, row)?.to_le_bytes());
    } else {
        write(&u64_key(column, row)?.to_le_bytes());
    }
    Ok(())
}

pub(crate) fn hash_value(value: impl Hash) -> u64 {
    FixedState::default().hash_one(&value)
}

fn hash_bytes(value: &[u8]) -> u64 {
    hash_value(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use coordinator_columns::{Column, ColumnBuffer};
    use coordinator_memory::MemoryTracker;

    fn make_col(ty: &DataType, vals: Vec<Value>) -> Column {
        let mut buf = ColumnBuffer::new(ty);
        for v in vals {
            buf.push(v).expect("push test value");
        }
        Column::new(Arc::new(buf))
    }

    #[test]
    fn text_int_pair_decodes_signed_float_and_low_cardinality_keys() {
        let mem = MemoryTracker::new(0);
        let mut held = Reservation::new(&mem);

        // (String, Float64) — previously failed on PairField::append and corrupted packed_pair_values.
        let types = vec![DataType::String, DataType::Float64];
        let mut table =
            GroupTable::new(&types, &[Collation::Binary, Collation::Binary]).expect("TextIntPair");
        assert!(matches!(table, GroupTable::TextIntPair(_)));
        let cols = vec![
            make_col(&types[0], vec![Value::string("a"), Value::string("b")]),
            make_col(&types[1], vec![Value::Float64(-1.5), Value::Float64(2.25)]),
        ];
        let batch = table.intern_block(&cols, 0, &mut held).unwrap();
        assert_eq!(batch.ids, vec![0, 1]);
        assert_eq!(
            table.packed_pair_values(&types, 0),
            Some(vec![Value::string("a"), Value::Float64(-1.5)])
        );
        let mut bufs = vec![ColumnBuffer::new(&types[0]), ColumnBuffer::new(&types[1])];
        for g in 0..2 {
            for (field, buf) in table
                .packed_pair_fields(&types, g)
                .unwrap()
                .into_iter()
                .zip(&mut bufs)
            {
                field.append(buf).unwrap();
            }
        }
        assert_eq!(bufs[1].value(0).unwrap(), Value::Float64(-1.5));
        assert_eq!(bufs[1].value(1).unwrap(), Value::Float64(2.25));

        // (Int32, String) reversed — previously returned Value::UInt64(u64::MAX - 4) for -5.
        let rev_types = vec![DataType::Int32, DataType::String];
        let mut rev_table = GroupTable::new(&rev_types, &[Collation::Binary, Collation::Binary])
            .expect("TextIntPair");
        assert!(matches!(rev_table, GroupTable::TextIntPair(_)));
        let rev_cols = vec![
            make_col(&rev_types[0], vec![Value::Int64(-5), Value::Int64(42)]),
            make_col(&rev_types[1], vec![Value::string("x"), Value::string("y")]),
        ];
        rev_table.intern_block(&rev_cols, 0, &mut held).unwrap();
        assert_eq!(
            rev_table.packed_pair_values(&rev_types, 0),
            Some(vec![Value::Int64(-5), Value::string("x")])
        );

        // (LowCardinality(String), LowCardinality(Int64)) — previously failed in result_columns.
        let lc_int_types = vec![
            DataType::LowCardinality(Arc::new(DataType::String)),
            DataType::LowCardinality(Arc::new(DataType::Int64)),
        ];
        let mut lc_int_table =
            GroupTable::new(&lc_int_types, &[Collation::Binary, Collation::Binary])
                .expect("TextIntPair");
        assert!(matches!(lc_int_table, GroupTable::TextIntPair(_)));
        let lc_int_cols = vec![
            make_col(&lc_int_types[0], vec![Value::string("k")]),
            make_col(&lc_int_types[1], vec![Value::Int64(-99)]),
        ];
        lc_int_table
            .intern_block(&lc_int_cols, 0, &mut held)
            .unwrap();
        let GroupTable::TextIntPair(ref inner) = lc_int_table else {
            unreachable!()
        };
        let out_cols = inner.result_columns(&lc_int_types, 0..1).unwrap();
        assert_eq!(out_cols[0].value(0).unwrap(), Value::string("k"));
        assert_eq!(out_cols[1].value(0).unwrap(), Value::Int64(-99));

        // (LowCardinality(Float32), String) — previously failed in result_columns and append.
        let lc_f32_types = vec![
            DataType::LowCardinality(Arc::new(DataType::Float32)),
            DataType::String,
        ];
        let mut lc_f32_table =
            GroupTable::new(&lc_f32_types, &[Collation::Binary, Collation::Binary])
                .expect("TextIntPair");
        assert!(matches!(lc_f32_table, GroupTable::TextIntPair(_)));
        let lc_f32_cols = vec![
            make_col(&lc_f32_types[0], vec![Value::Float64(-3.25)]),
            make_col(&lc_f32_types[1], vec![Value::string("z")]),
        ];
        lc_f32_table
            .intern_block(&lc_f32_cols, 0, &mut held)
            .unwrap();
        assert_eq!(
            lc_f32_table.packed_pair_values(&lc_f32_types, 0),
            Some(vec![Value::Float64(-3.25), Value::string("z")])
        );
        let GroupTable::TextIntPair(ref inner) = lc_f32_table else {
            unreachable!()
        };
        let out_cols = inner.result_columns(&lc_f32_types, 0..1).unwrap();
        assert_eq!(out_cols[0].value(0).unwrap(), Value::Float64(-3.25));
        assert_eq!(out_cols[1].value(0).unwrap(), Value::string("z"));
    }
}
