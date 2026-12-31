/*!
 * Primary-key range bounds, part-level range checks, skipping-index / projection pruning,
 * and batched granule selection ([`OwnedRange`], [`Pruning`], [`GranuleBatches`]).
 */

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::Range;

use coordinator_catalog::TableDef;
use coordinator_storage::{IndexFilter, KeyRange, ScanMetrics};
use coordinator_types::{DataType, Result, Value};
use roaring::RoaringTreemap;

use crate::key::{Key, compare_keys};
use crate::mask::removed_in;
use crate::observer::Observer;
use crate::part::reader::{PartReader, ReadWindow};
use crate::parts::PartEntry;

use super::metrics::{record_index_pruning, record_projection_used};

/** One end of a key range, owned by the cursor: the leading primary key values. */
#[derive(Debug, Clone)]
pub(super) struct Bound {
    pub(super) values: Vec<Value>,
    pub(super) inclusive: bool,
}

/** A key range the cursor keeps: either end open when `None`. */
#[derive(Debug, Clone)]
pub struct OwnedRange {
    pub(super) low: Option<Bound>,
    pub(super) high: Option<Bound>,
}

impl OwnedRange {
    /**
     * The range `range` over the leading `primary_len` columns of the key: a bound over
     * more columns than the primary key holds is cut to the primary key and made
     * inclusive, which widens the range (the scan may return more, never fewer, rows).
     */
    pub fn of(range: &KeyRange<'_>, primary_len: usize) -> OwnedRange {
        let bound = |prefix: Option<coordinator_storage::KeyPrefix<'_>>| {
            prefix.map(|p| {
                let cut = p.values.len() > primary_len;
                Bound {
                    values: p.values[..p.values.len().min(primary_len)].to_vec(),
                    inclusive: p.inclusive || cut,
                }
            })
        };
        OwnedRange {
            low: bound(range.low),
            high: bound(range.high),
        }
    }

    /** Whether every key from `first` to `last` (inclusive) lies below the range. */
    pub(crate) fn wholly_below(&self, types: &[DataType], last: &[Value]) -> bool {
        self.low
            .as_ref()
            .is_some_and(|low| match compare_keys(types, last, &low.values) {
                Ordering::Less => true,
                Ordering::Equal => !low.inclusive,
                Ordering::Greater => false,
            })
    }

    /** Whether every key from `first` on lies above the range. */
    pub(crate) fn wholly_above(&self, types: &[DataType], first: &[Value]) -> bool {
        self.high
            .as_ref()
            .is_some_and(|high| match compare_keys(types, first, &high.values) {
                Ordering::Greater => true,
                Ordering::Equal => !high.inclusive,
                Ordering::Less => false,
            })
    }

    /** Whether the keys from `first` to `last` may hold a key in the range. */
    pub(crate) fn may_hold(&self, types: &[DataType], first: &[Value], last: &[Value]) -> bool {
        !self.wholly_below(types, last) && !self.wholly_above(types, first)
    }
}

/** The constrained primary-key width of a single inclusive point range. */
pub(super) fn exact_point_width(ranges: &[OwnedRange]) -> Option<usize> {
    let [range] = ranges else { return None };
    let (low, high) = (range.low.as_ref()?, range.high.as_ref()?);
    (low.inclusive && high.inclusive && low.values == high.values).then_some(low.values.len())
}

/**
 * The granules of a part that may hold a key in one of `ranges`, as ascending, disjoint
 * ranges of granule numbers. Granule `g` holds the keys from its first, `index[g]`, to the
 * first of the next granule (a key equal to it may end granule `g`), the last granule to
 * the part's greatest key, `max_key`. Both ends are monotone in `g`, so each range is two
 * binary searches for a key condition that
 * is one range.
 *
 * # Arguments
 *
 * * `types` - The primary key's types.
 * * `index` - The part's primary index: `granules` keys of `types.len()` values each.
 */
pub(super) fn select_granules<'a>(
    types: &[DataType],
    index: &[Value],
    max_key: &[Value],
    granules: u64,
    ranges: impl IntoIterator<Item = &'a OwnedRange>,
) -> Vec<Range<u64>> {
    let width = types.len();
    let first = |g: u64| &index[g as usize * width..(g as usize + 1) * width];
    let last = |g: u64| {
        if g + 1 < granules {
            first(g + 1)
        } else {
            max_key
        }
    };
    let mut selected: Vec<Range<u64>> = Vec::new();
    for range in ranges {
        let start = partition_point(granules, |g| range.wholly_below(types, last(g)));
        let end = partition_point(granules, |g| !range.wholly_above(types, first(g)));
        if start < end {
            selected.push(start..end);
        }
    }
    merge_ranges(selected)
}

fn merge_ranges(mut selected: Vec<Range<u64>>) -> Vec<Range<u64>> {
    selected.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(selected.len());
    for range in selected {
        match merged.last_mut() {
            Some(previous) if range.start <= previous.end => {
                previous.end = previous.end.max(range.end)
            }
            _ => merged.push(range),
        }
    }
    merged
}

/** The first `g` in `0..n` for which `before(g)` is false; `before` holds for a prefix. */
pub(super) fn partition_point(n: u64, before: impl Fn(u64) -> bool) -> u64 {
    let (mut low, mut high) = (0, n);
    while low < high {
        let mid = low + (high - low) / 2;
        if before(mid) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

pub(crate) fn row_granule_ranges(
    rows: &RoaringTreemap,
    layout: crate::part::meta::GranuleMap<'_>,
) -> Vec<Range<u64>> {
    let mut ranges: Vec<Range<u64>> = Vec::new();
    let mut addresses = rows.iter();
    while let Some(address) = addresses.next() {
        let granule = layout.granule(address);
        addresses.advance_to(layout.first(granule + 1));
        if let Some(last) = ranges.last_mut()
            && last.end == granule
        {
            last.end = granule + 1;
            continue;
        }
        ranges.push(granule..granule + 1);
    }
    ranges
}

pub(super) fn selected_left(
    selected: &RoaringTreemap,
    mask: Option<&RoaringTreemap>,
    first: u64,
    rows: u64,
) -> u64 {
    let mut candidates = selected.iter();
    candidates.advance_to(first);
    candidates
        .take_while(|row| *row < first + rows)
        .filter(|row| mask.is_none_or(|mask| !mask.contains(*row)))
        .count() as u64
}

/**
 * Whether `part` has a row left, and may hold a row of `ranges` by its least and greatest
 * keys (any part may without ranges).
 */
pub(crate) fn may_hold(key: &Key, ranges: &[OwnedRange], part: &PartEntry) -> bool {
    let types = key.primary_types();
    !part.is_empty()
        && (ranges.is_empty()
            || types.is_empty()
            || ranges
                .iter()
                .any(|r| r.may_hold(types, &part.min_key, &part.max_key)))
}

/**
 * The granules of `part` a scan of `table` reads (every one without key `ranges`), less
 * those whose every row `mask` removes, told to the observer.
 *
 * # Errors
 *
 * The errors of reading the part's primary index.
 */
pub(crate) fn granules_of(
    table: &TableDef,
    key: &Key,
    observer: Option<&dyn Observer>,
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
    part: &PartEntry,
    mask: Option<&RoaringTreemap>,
) -> Result<Vec<u64>> {
    let mut selected: Vec<_> = primary_ranges(key, ranges, reader, part)?
        .into_iter()
        .flatten()
        .collect();
    let pruning = Pruning {
        table,
        key,
        projections: false,
        reader,
        mask,
    };
    pruning.retain_visible(&mut selected);
    if let Some(observer) = observer {
        observer.granules_selected(&table.name, selected.len() as u64);
    }
    Ok(selected)
}

/** Candidates from the primary key; a morsel can supply its preselected physical range. */
pub(crate) fn primary_ranges(
    key: &Key,
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
    part: &PartEntry,
) -> Result<Vec<Range<u64>>> {
    let types = key.primary_types();
    if ranges.is_empty() || types.is_empty() {
        return Ok(std::iter::once(0..part.marks).collect());
    }
    matching_primary_ranges(types, ranges, reader)
}

fn matching_primary_ranges(
    types: &[DataType],
    ranges: &[OwnedRange],
    reader: &PartReader<'_>,
) -> Result<Vec<Range<u64>>> {
    let meta = reader.meta();
    if ranges.is_empty() || meta.granules == 0 {
        return Ok(Vec::new());
    }
    let pages = &meta.primary_pages;
    if !pages.is_empty() {
        let mut selected = Vec::new();
        let mut boundaries = BTreeMap::<usize, Vec<&OwnedRange>>::new();
        for range in ranges {
            let start = pages
                .partition_point(|p| range.wholly_below(types, &p.first))
                .saturating_sub(1);
            let end = pages.partition_point(|p| !range.wholly_above(types, &p.first));
            if start >= end {
                continue;
            }
            // Interior pages are entirely in range. Share boundary reads among key ranges.
            boundaries.entry(start).or_default().push(range);
            if end > start + 1 {
                if end > start + 2 {
                    selected.push(pages[start + 1].granule..pages[end - 1].granule);
                }
                boundaries.entry(end - 1).or_default().push(range);
            }
        }
        for (page, ranges) in boundaries {
            let first = pages[page].granule;
            let count = pages.get(page + 1).map_or(meta.granules, |p| p.granule) - first;
            let keys = reader.primary_page(page, types)?;
            let last = pages
                .get(page + 1)
                .map_or(meta.max_key.as_slice(), |p| p.first.as_slice());
            selected.extend(
                select_granules(types, &keys, last, count, ranges)
                    .into_iter()
                    .map(|r| first + r.start..first + r.end),
            );
        }
        return Ok(merge_ranges(selected));
    }
    let index = reader.primary_index(types)?;
    Ok(select_granules(
        types,
        &index,
        &meta.max_key,
        meta.granules,
        ranges.iter(),
    ))
}

pub(crate) struct Pruning<'a, 'f> {
    pub table: &'a TableDef,
    pub key: &'a Key,
    pub projections: bool,
    pub reader: &'a PartReader<'f>,
    pub mask: Option<&'a RoaringTreemap>,
}

impl Pruning<'_, '_> {
    fn retain_visible(&self, selected: &mut Vec<u64>) {
        if let Some(mask) = self.mask {
            let layout = self.reader.meta().layout();
            selected.retain(|&g| {
                let rows = self.reader.granule_rows(g) as u64;
                removed_in(mask, layout.first(g), rows) < rows
            });
        }
    }

    fn apply(&self, filter: &IndexFilter, selected: &mut Vec<u64>) -> Result<bool> {
        match filter {
            IndexFilter::Ordered { projection, ranges } => {
                if selected.is_empty() {
                    return Ok(false);
                }
                if let Some(id) = projection {
                    if !self.projections {
                        return Ok(false);
                    }
                    let applied = crate::part::projection::prune_granules(
                        self.reader,
                        self.table,
                        *id,
                        ranges,
                        selected,
                    );
                    if applied {
                        record_projection_used(self.reader.metrics(), self.table, *id);
                    }
                    return Ok(applied);
                }
                let types = self.key.primary_types();
                if types.is_empty() {
                    return Ok(false);
                }
                let ranges: Vec<_> = ranges
                    .iter()
                    .map(|range| OwnedRange::of(&range.borrowed(), types.len()))
                    .collect();
                let Ok(spans) = matching_primary_ranges(types, &ranges, self.reader) else {
                    return Ok(false);
                };
                let mut spans = spans.iter().peekable();
                selected.retain(|granule| {
                    while spans.peek().is_some_and(|span| span.end <= *granule) {
                        spans.next();
                    }
                    spans.peek().is_some_and(|span| span.contains(granule))
                });
                Ok(true)
            }
            IndexFilter::Probe { id, predicate } => {
                let Some(index) = self.table.skipping_indexes().iter().find(|i| i.id == *id) else {
                    return Ok(false);
                };
                crate::part::skipping::prune(
                    self.reader,
                    index,
                    predicate,
                    self.table.storage.metadata_revision,
                    selected,
                )
            }
            IndexFilter::Union { left, right } => {
                let mut lhs = selected.clone();
                for filter in left {
                    self.apply(filter, &mut lhs)?;
                }
                // Every granule admitted by the left side already belongs to the union.
                // In particular, a missing left index cannot authorize pruning by the right.
                if lhs.len() == selected.len() {
                    return Ok(false);
                }
                let mut kept = lhs.iter().peekable();
                let mut rhs: Vec<_> = selected
                    .iter()
                    .filter(|g| kept.next_if_eq(g).is_none())
                    .copied()
                    .collect();
                let mut applied = false;
                for filter in right {
                    applied |= self.apply(filter, &mut rhs)?;
                }
                if !applied {
                    return Ok(false);
                }
                let mut left = lhs.iter().peekable();
                let mut right = rhs.iter().peekable();
                selected
                    .retain(|g| left.next_if_eq(&g).is_some() || right.next_if_eq(&g).is_some());
                Ok(true)
            }
        }
    }
}

/** Bound transient selection memory independently of the size of a part or parallel task. */
const BATCH_GRANULES: usize = 1024;

pub(crate) struct GranuleBatches {
    pub(super) reverse: bool,
    candidates: std::iter::Flatten<std::vec::IntoIter<Range<u64>>>,
    pub(super) selected: Vec<u64>,
    pub(super) next: usize,
    pub(super) selective: bool,
}

impl GranuleBatches {
    pub fn for_part(
        key: &Key,
        ranges: &[OwnedRange],
        reader: &PartReader<'_>,
        part: &PartEntry,
        chosen: Option<Vec<Range<u64>>>,
    ) -> Result<Self> {
        Ok(Self::for_part_counted(key, ranges, reader, part, chosen)?.0)
    }

    pub(crate) fn for_part_counted(
        key: &Key,
        ranges: &[OwnedRange],
        reader: &PartReader<'_>,
        part: &PartEntry,
        chosen: Option<Vec<Range<u64>>>,
    ) -> Result<(Self, u64)> {
        let ranges = match chosen {
            Some(ranges) => ranges,
            None => primary_ranges(key, ranges, reader, part)?,
        };
        let count = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        Ok((
            Self {
                reverse: false,
                candidates: ranges.into_iter().flatten(),
                selected: Vec::new(),
                next: 0,
                selective: false,
            },
            count,
        ))
    }

    pub(super) fn read_window(&self, granule: u64) -> Option<ReadWindow> {
        if !self.selective {
            return None;
        }
        if self.reverse || self.next == 0 || self.selected[self.next - 1] != granule {
            return Some(ReadWindow {
                end: granule + 1,
                next: None,
            });
        }
        let count = |first: u64, rest: &[u64]| {
            partition_point(rest.len() as u64, |i| rest[i as usize] == first + i)
        };
        let remaining = &self.selected[self.next..];
        let tail = count(granule + 1, remaining);
        let remaining = &remaining[tail as usize..];
        Some(ReadWindow {
            end: granule + 1 + tail,
            next: remaining
                .first()
                .map(|&first| (first, first + count(first, remaining))),
        })
    }

    /** Load the next nonempty batch. EXPLAIN also visits rejected batches to count each step. */
    pub fn refill(
        &mut self,
        pruning: &Pruning<'_, '_>,
        filters: &[IndexFilter],
        observer: Option<&dyn Observer>,
        mut record: impl FnMut(usize, bool, u64, u64),
    ) -> Result<bool> {
        loop {
            self.next = 0;
            self.selected.clear();
            if self.reverse {
                self.selected
                    .extend(self.candidates.by_ref().rev().take(BATCH_GRANULES));
                self.selected.reverse();
            } else {
                self.selected
                    .extend(self.candidates.by_ref().take(BATCH_GRANULES));
            }
            if self.selected.is_empty() {
                return Ok(false);
            }
            pruning.retain_visible(&mut self.selected);
            for (at, filter) in filters.iter().enumerate() {
                let before = self.selected.len() as u64;
                let applied = pruning.apply(filter, &mut self.selected)?;
                record(at, applied, before, self.selected.len() as u64);
            }
            if let Some(observer) = observer {
                observer.granules_selected(&pruning.table.name, self.selected.len() as u64);
            }
            if !self.selected.is_empty() {
                if self.reverse {
                    self.selected.reverse();
                }
                return Ok(true);
            }
        }
    }

    pub(super) fn next(
        &mut self,
        pruning: &Pruning<'_, '_>,
        filters: &[IndexFilter],
        observer: Option<&dyn Observer>,
        metrics: Option<&ScanMetrics>,
        explicit_indexes: usize,
    ) -> Result<Option<u64>> {
        if self.next == self.selected.len()
            && !self.refill(pruning, filters, observer, |at, _, before, after| {
                record_index_pruning(metrics, explicit_indexes, at, before, after);
            })?
        {
            return Ok(None);
        }
        let granule = self.selected[self.next];
        self.next += 1;
        Ok(Some(granule))
    }
}
