/*!
 * Partition / order / peer-group machinery for the window operator.
 *
 * One [`Partition`] holds one window partition's input ROW INDICES in window order
 * (never a copy of a row) together with each ordered row's evaluated `ORDER BY` key
 * values, and it precomputes the PEER GROUPS — maximal runs of rows whose `ORDER BY`
 * keys compare `Equal`. The frame engine ([`super::frame`]) and the ranking
 * ([`super::ranking`]) and navigation ([`super::navigation`]) window kinds are all
 * expressed against this one abstraction, so the definition of "peer" (and of "no
 * `ORDER BY` ⇒ one peer group over the whole partition") lives here once and cannot
 * drift between them.
 *
 * # Internal API (the frame engine, ranking, and navigation kinds bind against this)
 *
 * Construct with [`Partition::new`], passing `(input_index, order_key_values)` pairs
 * for every row of one partition plus the window `ORDER BY` keys; it STABLE-sorts the
 * pairs by [`compare_sort_keys`] (so equal-key rows keep input order within a group)
 * and derives the peer groups. Then:
 *
 * * [`Partition::len`] / [`Partition::is_empty`] — ordered row count.
 * * [`Partition::input_index`]`(pos)` — the input row index at ordered position `pos`.
 * * [`Partition::order_key`]`(pos)` — that row's `ORDER BY` key values (for RANGE
 *   bounds and peer detection).
 * * [`Partition::peer_bounds`]`(pos)` — the half-open `[lo, hi)` range in ordered
 *   space of the peer group containing `pos`. No `ORDER BY` ⇒ the whole partition is
 *   one peer group.
 * * [`Partition::group_index`]`(pos)` / [`Partition::group_bounds`]`(g)` /
 *   [`Partition::num_groups`] — peer groups addressed by index, in window order, for
 *   the GROUPS frame type (counting peer groups relative to the current group).
 *
 * COLLATION: `PARTITION BY` grouping is the *caller's* concern (it keys partitions under
 * each key's §7.1 collation via `WindowFunc.partition_collations` before handing rows
 * here already grouped into a partition), so this module only orders WITHIN a partition —
 * and that window `ORDER BY` DOES honor each `SortKey.collation` through
 * [`compare_sort_keys`].
 */

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::SortKey;
use coordinator_types::Value;

#[cfg(test)]
use crate::keys::cell_key;
use crate::keys::{BlockKey, compare_key_lists};

/** Level of peer-group metadata required by the window function(s) sharing a layout. */
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum PeerMode {
    /** Functions that only depend on row positions (`ROW_NUMBER`, `NTILE`, `LAG`, `LEAD`). */
    Skip,
    /** Ranking functions that iterate peer groups sequentially (`RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`). */
    BoundsOnly,
    /** Frames (`RANGE`/`GROUPS`) that query `group_index(pos)` per row. */
    Full,
}

/** Shared numeric sort-key backing that can be read across worker threads without copying. */
pub(super) enum NumericKeySource {
    Owned(Vec<u64>),
    UInt8(Column),
    UInt16(Column),
    UInt32(Column),
    UInt64(Column),
    Int64(Column),
    Float64 {
        column: Column,
        desc: bool,
        nan: u64,
    },
}

#[inline]
fn encode_f64_order(v: f64, desc: bool, nan: u64) -> u64 {
    const SIGN: u64 = 1 << 63;
    let bits = v.to_bits();
    let magnitude = bits & !SIGN;
    let ordered = bits ^ (((bits as i64 >> 63) as u64) | SIGN);
    let raw = if magnitude == 0 {
        SIGN
    } else if magnitude > f64::INFINITY.to_bits() {
        nan
    } else {
        ordered
    };
    if desc { !raw } else { raw }
}

impl NumericKeySource {
    /** Read the normalized `u64` sort key for input `row` (already direction-adjusted for `Float64`). */
    #[inline]
    pub(super) fn get(&self, row: usize) -> u64 {
        match self {
            Self::Owned(values) => values[row],
            Self::UInt8(column) => {
                let (buffer, selection) = column.buffer().expect("validated dense UInt8 key");
                let ColumnView::UInt8(values) = buffer.view().values else {
                    unreachable!("validated dense UInt8 key");
                };
                u64::from(selection.contiguous(values).expect("contiguous UInt8")[row])
            }
            Self::UInt16(column) => {
                let (buffer, selection) = column.buffer().expect("validated dense UInt16 key");
                let ColumnView::UInt16(values) = buffer.view().values else {
                    unreachable!("validated dense UInt16 key");
                };
                u64::from(selection.contiguous(values).expect("contiguous UInt16")[row])
            }
            Self::UInt32(column) => {
                let (buffer, selection) = column.buffer().expect("validated dense UInt32 key");
                let ColumnView::UInt32(values) = buffer.view().values else {
                    unreachable!("validated dense UInt32 key");
                };
                u64::from(selection.contiguous(values).expect("contiguous UInt32")[row])
            }
            Self::UInt64(column) => {
                let (buffer, selection) = column.buffer().expect("validated dense UInt64 key");
                let ColumnView::UInt64(values) = buffer.view().values else {
                    unreachable!("validated dense UInt64 key");
                };
                selection.contiguous(values).expect("contiguous UInt64")[row]
            }
            Self::Int64(column) => {
                let (buffer, selection) = column.buffer().expect("validated dense Int64 key");
                let ColumnView::Int64(values) = buffer.view().values else {
                    unreachable!("validated dense Int64 key");
                };
                (selection.contiguous(values).expect("contiguous Int64")[row] as u64) ^ (1u64 << 63)
            }
            Self::Float64 { column, desc, nan } => {
                let (buffer, selection) = column.buffer().expect("validated dense Float64 key");
                let ColumnView::Float64(values) = buffer.view().values else {
                    unreachable!("validated dense Float64 key");
                };
                let v = selection.contiguous(values).expect("contiguous Float64")[row];
                encode_f64_order(v, *desc, *nan)
            }
        }
    }

    /** Check whether the entire column is strictly monotone in input order (implies unique peers). */
    pub(super) fn is_strictly_monotone(&self, desc: bool) -> bool {
        fn check_slice<T: PartialOrd + Copy>(values: &[T], desc: bool) -> bool {
            let ordered = |left: &[T], right: &[T]| {
                if desc {
                    left.iter().zip(right).fold(true, |ok, (a, b)| ok & (a > b))
                } else {
                    left.iter().zip(right).fold(true, |ok, (a, b)| ok & (a < b))
                }
            };
            values[..values.len().saturating_sub(1)]
                .chunks(64)
                .zip(values.get(1..).unwrap_or_default().chunks(64))
                .all(|(left, right)| ordered(left, right))
        }
        match self {
            Self::Owned(values) => check_slice(values, desc),
            Self::UInt8(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt8");
                let ColumnView::UInt8(values) = buffer.view().values else {
                    unreachable!();
                };
                check_slice(selection.contiguous(values).expect("contiguous"), desc)
            }
            Self::UInt16(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt16");
                let ColumnView::UInt16(values) = buffer.view().values else {
                    unreachable!();
                };
                check_slice(selection.contiguous(values).expect("contiguous"), desc)
            }
            Self::UInt32(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt32");
                let ColumnView::UInt32(values) = buffer.view().values else {
                    unreachable!();
                };
                check_slice(selection.contiguous(values).expect("contiguous"), desc)
            }
            Self::UInt64(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt64");
                let ColumnView::UInt64(values) = buffer.view().values else {
                    unreachable!();
                };
                check_slice(selection.contiguous(values).expect("contiguous"), desc)
            }
            Self::Int64(column) => {
                let (buffer, selection) = column.buffer().expect("validated Int64");
                let ColumnView::Int64(values) = buffer.view().values else {
                    unreachable!();
                };
                check_slice(selection.contiguous(values).expect("contiguous"), desc)
            }
            Self::Float64 {
                column,
                desc: fdesc,
                nan,
            } => {
                let (buffer, selection) = column.buffer().expect("validated Float64");
                let ColumnView::Float64(values) = buffer.view().values else {
                    unreachable!();
                };
                let slice = selection.contiguous(values).expect("contiguous");
                let eff_desc = desc ^ *fdesc;
                if slice.len() <= 1 {
                    return true;
                }
                let mut prev = encode_f64_order(slice[0], *fdesc, *nan);
                for &v in &slice[1..] {
                    let cur = encode_f64_order(v, *fdesc, *nan);
                    let ok = if eff_desc && !*fdesc {
                        prev > cur
                    } else {
                        prev < cur
                    };
                    if !ok {
                        return false;
                    }
                    prev = cur;
                }
                true
            }
        }
    }

    /** Extract `(sort_key, row)` pairs for `ordered` using a single slice dispatch. */
    fn fill_pairs(&self, ordered: &[u32], desc: bool, out: &mut Vec<(u64, u32)>) {
        let mask = if desc { u64::MAX } else { 0 };
        macro_rules! push_unsigned {
            ($slice:expr) => {
                for &row in ordered {
                    out.push((u64::from($slice[row as usize]) ^ mask, row));
                }
            };
        }
        match self {
            Self::Owned(values) => {
                for &row in ordered {
                    out.push((values[row as usize] ^ mask, row));
                }
            }
            Self::UInt8(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt8");
                let ColumnView::UInt8(values) = buffer.view().values else {
                    unreachable!();
                };
                push_unsigned!(selection.contiguous(values).expect("contiguous"));
            }
            Self::UInt16(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt16");
                let ColumnView::UInt16(values) = buffer.view().values else {
                    unreachable!();
                };
                push_unsigned!(selection.contiguous(values).expect("contiguous"));
            }
            Self::UInt32(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt32");
                let ColumnView::UInt32(values) = buffer.view().values else {
                    unreachable!();
                };
                push_unsigned!(selection.contiguous(values).expect("contiguous"));
            }
            Self::UInt64(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt64");
                let ColumnView::UInt64(values) = buffer.view().values else {
                    unreachable!();
                };
                push_unsigned!(selection.contiguous(values).expect("contiguous"));
            }
            Self::Int64(column) => {
                let (buffer, selection) = column.buffer().expect("validated Int64");
                let ColumnView::Int64(values) = buffer.view().values else {
                    unreachable!();
                };
                let slice = selection.contiguous(values).expect("contiguous");
                for &row in ordered {
                    let k = ((slice[row as usize] as u64) ^ (1u64 << 63)) ^ mask;
                    out.push((k, row));
                }
            }
            Self::Float64 {
                column,
                desc: fdesc,
                nan,
            } => {
                let (buffer, selection) = column.buffer().expect("validated Float64");
                let ColumnView::Float64(values) = buffer.view().values else {
                    unreachable!();
                };
                let slice = selection.contiguous(values).expect("contiguous");
                for &row in ordered {
                    let k = encode_f64_order(slice[row as usize], *fdesc, *nan) ^ mask;
                    out.push((k, row));
                }
            }
        }
    }

    /** Check whether `ordered` is already non-decreasing under `(self, desc)`. */
    fn is_ordered(&self, ordered: &[u32], desc: bool) -> bool {
        macro_rules! check {
            ($slice:expr) => {
                if desc {
                    ordered
                        .windows(2)
                        .all(|w| $slice[w[0] as usize] >= $slice[w[1] as usize])
                } else {
                    ordered
                        .windows(2)
                        .all(|w| $slice[w[0] as usize] <= $slice[w[1] as usize])
                }
            };
        }
        match self {
            Self::Owned(values) => check!(values),
            Self::UInt8(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt8");
                let ColumnView::UInt8(values) = buffer.view().values else {
                    unreachable!();
                };
                check!(selection.contiguous(values).expect("contiguous"))
            }
            Self::UInt16(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt16");
                let ColumnView::UInt16(values) = buffer.view().values else {
                    unreachable!();
                };
                check!(selection.contiguous(values).expect("contiguous"))
            }
            Self::UInt32(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt32");
                let ColumnView::UInt32(values) = buffer.view().values else {
                    unreachable!();
                };
                check!(selection.contiguous(values).expect("contiguous"))
            }
            Self::UInt64(column) => {
                let (buffer, selection) = column.buffer().expect("validated UInt64");
                let ColumnView::UInt64(values) = buffer.view().values else {
                    unreachable!();
                };
                check!(selection.contiguous(values).expect("contiguous"))
            }
            Self::Int64(column) => {
                let (buffer, selection) = column.buffer().expect("validated Int64");
                let ColumnView::Int64(values) = buffer.view().values else {
                    unreachable!();
                };
                check!(selection.contiguous(values).expect("contiguous"))
            }
            Self::Float64 {
                column,
                desc: fdesc,
                nan,
            } => {
                let (buffer, selection) = column.buffer().expect("validated Float64");
                let ColumnView::Float64(values) = buffer.view().values else {
                    unreachable!();
                };
                let slice = selection.contiguous(values).expect("contiguous");
                let mask = if desc { u64::MAX } else { 0 };
                ordered.windows(2).all(|w| {
                    let a = encode_f64_order(slice[w[0] as usize], *fdesc, *nan) ^ mask;
                    let b = encode_f64_order(slice[w[1] as usize], *fdesc, *nan) ^ mask;
                    a <= b
                })
            }
        }
    }
}

/**
 * One window partition's rows in window order, with precomputed peer groups.
 *
 * Holds only row INDICES (`u32`) and the (small, query-bounded) `ORDER BY` key values —
 * never a copied input row. Peer groups are computed once at construction and addressed
 * both by containing position ([`Partition::peer_bounds`]) and by group index
 * ([`Partition::group_bounds`]).
 */
pub(crate) struct Partition {
    /** Input row indices in window (`ORDER BY`) order. */
    ordered: Vec<u32>,
    /**
     * `order_vals[pos]` = the evaluated `ORDER BY` key values for ordered position
     * `pos` (one per `ORDER BY` term; empty when there is no `ORDER BY`).
     */
    order_vals: Vec<Vec<BlockKey>>,
    first_numeric: Option<Arc<Column>>,
    peers: Peers,
}

enum Peers {
    All,
    Unique,
    /** Group start offsets only (`4` bytes/group); `group_index` falls back to binary search. */
    Starts(Vec<u32>),
    /** Group start offsets plus O(1) `group_of` lookup for `GROUPS`/`RANGE` frames. */
    Runs {
        starts: Vec<u32>,
        group_of: Vec<u32>,
    },
}

impl Partition {
    #[cfg(test)]
    pub(crate) fn new(rows: Vec<(usize, Vec<Value>)>, keys: &[SortKey]) -> Partition {
        Self::from_block_keys(
            rows.into_iter()
                .map(|(row, values)| {
                    (
                        row as u32,
                        values.into_iter().map(value_key).collect::<Vec<_>>(),
                    )
                })
                .collect(),
            keys,
        )
    }

    pub(crate) fn from_block_keys(
        mut rows: Vec<(u32, Vec<BlockKey>)>,
        keys: &[SortKey],
    ) -> Partition {
        // `slice::sort_by` is a STABLE sort, which is required so that rows with equal
        // `ORDER BY` keys (peers) retain their input order within the group — the
        // over the default frame) is compared against.
        rows.sort_by(|a, b| compare_key_lists(&a.1, &b.1, keys));

        let n = rows.len();
        let mut ordered = Vec::with_capacity(n);
        let mut order_vals = Vec::with_capacity(n);
        for (idx, key_vals) in rows {
            ordered.push(idx);
            order_vals.push(key_vals);
        }

        let peers = Self::peers(n, PeerMode::Full, |a, b| {
            compare_key_lists(&order_vals[a], &order_vals[b], keys).is_eq()
        });
        Partition {
            ordered,
            order_vals,
            first_numeric: None,
            peers,
        }
    }

    /** Exact heap memory owned by this partition's index and peer-group arrays. */
    pub(super) fn allocated_bytes(&self) -> u64 {
        let mut bytes = (self.ordered.capacity() * size_of::<u32>()) as u64;
        bytes += (self.order_vals.capacity() * size_of::<Vec<BlockKey>>()) as u64;
        for row in &self.order_vals {
            bytes += (row.capacity() * size_of::<BlockKey>()) as u64;
            for key in row {
                bytes += key.bytes().saturating_sub(size_of::<BlockKey>() as u64);
            }
        }
        match &self.peers {
            Peers::Starts(starts) => {
                bytes += (starts.capacity() * size_of::<u32>()) as u64;
            }
            Peers::Runs { starts, group_of } => {
                bytes += (starts.capacity() * size_of::<u32>()
                    + group_of.capacity() * size_of::<u32>()) as u64;
            }
            Peers::All | Peers::Unique => {}
        }
        bytes
    }

    /** Sort indices against shared key columns. Equal keys retain input order. */
    pub(super) fn from_numeric(
        mut ordered: Vec<u32>,
        keys: &[(NumericKeySource, bool)],
        unique_order: bool,
        ordered_tail: bool,
        peer_mode: PeerMode,
        first_numeric: Option<Arc<Column>>,
    ) -> Self {
        if unique_order {
            return Self {
                ordered,
                order_vals: Vec::new(),
                first_numeric,
                peers: Peers::Unique,
            };
        }
        if keys.is_empty() {
            return Self {
                ordered,
                order_vals: Vec::new(),
                first_numeric,
                peers: Peers::All,
            };
        }
        if ordered.len() <= 1 {
            return Self {
                ordered,
                order_vals: Vec::new(),
                first_numeric,
                peers: Peers::Unique,
            };
        }
        let need_peers = !ordered_tail && peer_mode != PeerMode::Skip;
        // Single-key fast path: materialize cache-local `(key, row)` pairs so quicksort
        // and peer detection scan sequentially instead of chasing random indices in `values`.
        if let [(source, desc)] = keys {
            if source.is_ordered(&ordered, *desc) {
                let peers = if !need_peers {
                    Peers::Unique
                } else {
                    Self::peers(ordered.len(), peer_mode, |a, b| {
                        source.get(ordered[a] as usize) == source.get(ordered[b] as usize)
                    })
                };
                return Self {
                    ordered,
                    order_vals: Vec::new(),
                    first_numeric,
                    peers,
                };
            }
            let mut pairs = Vec::with_capacity(ordered.len());
            source.fill_pairs(&ordered, *desc, &mut pairs);
            pairs.sort_unstable();
            for (dst, &(_, row)) in ordered.iter_mut().zip(&pairs) {
                *dst = row;
            }
            let peers = if !need_peers {
                Peers::Unique
            } else {
                Self::peers(pairs.len(), peer_mode, |a, b| pairs[a].0 == pairs[b].0)
            };
            return Self {
                ordered,
                order_vals: Vec::new(),
                first_numeric,
                peers,
            };
        }
        // Two-key fast path: keep both sort keys inline in cache-local tuples.
        if let [(s0, d0), (s1, d1)] = keys {
            let mut p0 = Vec::with_capacity(ordered.len());
            s0.fill_pairs(&ordered, *d0, &mut p0);
            let mut p1 = Vec::with_capacity(ordered.len());
            s1.fill_pairs(&ordered, *d1, &mut p1);
            let mut triples: Vec<(u64, u64, u32)> = p0
                .into_iter()
                .zip(p1)
                .map(|((k0, row), (k1, _))| (k0, k1, row))
                .collect();
            if !triples.is_sorted_by(|a, b| (a.0, a.1) <= (b.0, b.1)) {
                triples.sort_unstable();
            }
            for (dst, &(_, _, row)) in ordered.iter_mut().zip(&triples) {
                *dst = row;
            }
            let peers = if !need_peers {
                Peers::Unique
            } else {
                Self::peers(triples.len(), peer_mode, |a, b| {
                    triples[a].0 == triples[b].0 && triples[a].1 == triples[b].1
                })
            };
            return Self {
                ordered,
                order_vals: Vec::new(),
                first_numeric,
                peers,
            };
        }
        let compare = |a: u32, b: u32| {
            let (a, b) = (a as usize, b as usize);
            for (source, desc) in keys {
                let cmp = source.get(a).cmp(&source.get(b));
                if !cmp.is_eq() {
                    return if *desc { cmp.reverse() } else { cmp };
                }
            }
            Ordering::Equal
        };
        if !ordered.is_sorted_by(|a, b| !compare(*a, *b).is_gt()) {
            ordered.sort_unstable_by(|a, b| compare(*a, *b).then_with(|| a.cmp(b)));
        }
        let peers = if !need_peers {
            Peers::Unique
        } else {
            Self::peers(ordered.len(), peer_mode, |a, b| {
                compare(ordered[a], ordered[b]).is_eq()
            })
        };
        Self {
            ordered,
            order_vals: Vec::new(),
            first_numeric,
            peers,
        }
    }

    fn peers(n: usize, mode: PeerMode, equal: impl Fn(usize, usize) -> bool) -> Peers {
        if mode == PeerMode::Skip {
            return Peers::Unique;
        }
        if !(1..n).any(|i| equal(i - 1, i)) {
            return Peers::Unique;
        }
        if (1..n).all(|i| equal(i - 1, i)) {
            return Peers::All;
        }
        if mode == PeerMode::BoundsOnly {
            let mut starts = Vec::new();
            starts.push(0u32);
            for i in 1..n {
                if !equal(i - 1, i) {
                    starts.push(i as u32);
                }
            }
            return Peers::Starts(starts);
        }
        let mut starts = Vec::new();
        let mut group_of = vec![0u32; n];
        let mut start = 0;
        for end in 1..=n {
            if end == n || !equal(end - 1, end) {
                let gid = starts.len() as u32;
                group_of[start..end].fill(gid);
                starts.push(start as u32);
                start = end;
            }
        }
        Peers::Runs { starts, group_of }
    }

    pub(super) fn range_order(&self, pos: usize) -> Option<super::frame::RangeValue> {
        if let Some(column) = &self.first_numeric {
            // Offset RANGE frames use the SQL value, including its original sign and scale.
            let row = self.ordered[pos] as usize;
            if column.is_null(row) {
                return None;
            }
            match column.data_type().remove_nullable() {
                coordinator_types::DataType::Float64 => column
                    .as_f64(row)
                    .filter(|v| !v.is_nan())
                    .map(super::frame::RangeValue::Float),
                coordinator_types::DataType::Int64 => column
                    .as_i64(row)
                    .map(|v| super::frame::RangeValue::Int(i128::from(v))),
                _ => column
                    .as_u64(row)
                    .map(|v| super::frame::RangeValue::Int(i128::from(v))),
            }
        } else {
            self.order_vals
                .get(pos)?
                .first()
                .and_then(super::frame::range_key)
        }
    }

    /** Both endpoints of an integer RANGE ending at the current peer group move
     * only forward. Compute all counts with a single exact `i128` sweep through the partition. */
    pub(super) fn preceding_counts(&self, offset: &Value, desc: bool, counts: &mut [u64]) -> bool {
        let Some((buffer, selection)) = self.first_numeric.as_ref().and_then(|c| c.buffer()) else {
            return false;
        };
        let view = buffer.view();
        if view.nulls.is_some() {
            return false;
        }
        let Some(offset) = super::frame::preceding_offset_i128(offset) else {
            return false;
        };
        fn sweep(
            part: &Partition,
            offset: i128,
            desc: bool,
            counts: &mut [u64],
            read: impl Fn(usize) -> i128,
        ) {
            let Some(&first) = part.ordered.first() else {
                return;
            };
            let mut lo = 0;
            let mut lower = read(first as usize);
            let mut group = |start: usize, end: usize| {
                let value = read(part.ordered[start] as usize);
                let threshold = if desc {
                    value.saturating_add(offset)
                } else {
                    value.saturating_sub(offset)
                };
                while lo < start
                    && (if desc {
                        lower > threshold
                    } else {
                        lower < threshold
                    })
                {
                    lo += 1;
                    lower = read(part.ordered[lo] as usize);
                }
                for &row in &part.ordered[start..end] {
                    counts[row as usize] = (end - lo) as u64;
                }
            };
            match &part.peers {
                Peers::Unique => (0..part.len()).for_each(|i| group(i, i + 1)),
                Peers::All => group(0, part.len()),
                Peers::Starts(starts) | Peers::Runs { starts, .. } => {
                    let n = part.len();
                    for (g, &lo) in starts.iter().enumerate() {
                        let hi = starts.get(g + 1).map_or(n, |&s| s as usize);
                        group(lo as usize, hi);
                    }
                }
            }
        }
        // Resolve the physical selection once for dense columns. The sweep reads
        // each lower endpoint only when the frame advances past the previous one.
        macro_rules! count {
            ($values:expr) => {
                if let Some(values) = selection.contiguous($values) {
                    sweep(self, offset, desc, counts, |row| i128::from(values[row]));
                } else {
                    sweep(self, offset, desc, counts, |row| {
                        i128::from($values[selection.source_row(row)])
                    });
                }
            };
        }
        match view.values {
            coordinator_columns::ColumnView::UInt32(values) => count!(values),
            coordinator_columns::ColumnView::UInt64(values) => count!(values),
            coordinator_columns::ColumnView::Int64(values) => count!(values),
            _ => return false,
        }
        true
    }

    /** Number of rows in the partition. */
    pub(crate) fn len(&self) -> usize {
        self.ordered.len()
    }

    /**
     * Whether the partition has no rows. (Paired with [`Partition::len`] for the
     * `clippy::len_without_is_empty` lint; only the unit tests call it, hence
     * `allow(dead_code)`.)
     */
    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.ordered.is_empty()
    }

    /**
     * The input row index at ordered position `pos`.
     *
     * # Panics
     *
     * Panics if `pos >= len()` (a caller bug); every caller iterates `0..len()` or a
     * frame's positions, which are all `< len()`.
     */
    pub(crate) fn input_index(&self, pos: usize) -> usize {
        self.ordered[pos] as usize
    }

    /**
     * The `ORDER BY` key values at ordered position `pos` (empty with no `ORDER BY`).
     *
     * # Panics
     *
     * Panics if `pos >= len()`.
     */
    #[cfg(test)]
    pub(crate) fn order_key(&self, pos: usize) -> &[BlockKey] {
        &self.order_vals[pos]
    }

    /**
     * The half-open `[lo, hi)` ordered-position range of the peer group containing
     * `pos`. With no `ORDER BY` this is `[0, len())` — the whole partition.
     *
     * # Panics
     *
     * Panics if `pos >= len()`, which includes every `pos` of an empty partition.
     */
    pub(crate) fn peer_bounds(&self, pos: usize) -> (usize, usize) {
        self.group_bounds(self.group_index(pos))
    }

    /**
     * The peer-group index (in window order) of ordered position `pos`.
     *
     * # Panics
     *
     * Panics if `pos >= len()`.
     */
    pub(crate) fn group_index(&self, pos: usize) -> usize {
        match &self.peers {
            Peers::Unique => pos,
            Peers::All => 0,
            Peers::Starts(starts) => starts
                .partition_point(|&start| (start as usize) <= pos)
                .saturating_sub(1),
            Peers::Runs { group_of, .. } => group_of[pos] as usize,
        }
    }

    /**
     * The half-open `[lo, hi)` ordered-position range of peer group `g`.
     *
     * # Panics
     *
     * Panics if `g >= num_groups()`.
     */
    pub(crate) fn group_bounds(&self, g: usize) -> (usize, usize) {
        match &self.peers {
            Peers::Unique => (g, g + 1),
            Peers::All => (0, self.len()),
            Peers::Starts(starts) | Peers::Runs { starts, .. } => {
                let lo = starts[g] as usize;
                let hi = starts
                    .get(g + 1)
                    .map_or(self.ordered.len(), |&s| s as usize);
                (lo, hi)
            }
        }
    }

    /** The number of peer groups (≥ 1 for a non-empty partition; 0 when empty). */
    pub(crate) fn num_groups(&self) -> usize {
        match &self.peers {
            Peers::Unique => self.len(),
            Peers::All => usize::from(!self.is_empty()),
            Peers::Starts(starts) | Peers::Runs { starts, .. } => starts.len(),
        }
    }
}

#[cfg(test)]
fn value_key(value: Value) -> BlockKey {
    match value {
        Value::Null => BlockKey::Null,
        Value::UInt64(value) => BlockKey::Unsigned(value),
        Value::Int64(value) => BlockKey::Signed(value),
        Value::Float64(value) => BlockKey::Float(if value.is_nan() {
            f64::NAN.to_bits()
        } else {
            value.to_bits()
        }),
        Value::String(value) => BlockKey::String(value),
        value => BlockKey::Value(cell_key(&value, coordinator_types::Collation::Binary)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::Collation;

    /**
     * An ascending `SortKey` over one column (the comparator reads the precomputed key
     * values, so the `expr` is a placeholder).
     */
    fn asc() -> SortKey {
        SortKey {
            expr: coordinator_expr::EvalExpr::Column(0),
            ty: coordinator_types::DataType::Nullable(std::sync::Arc::new(
                coordinator_types::DataType::Int64,
            )),
            desc: false,
            nulls_first: None,
            collation: Collation::Binary,
        }
    }

    /** A descending `SortKey` over one column; the `expr` is a placeholder, as in [`asc`]. */
    fn desc() -> SortKey {
        SortKey {
            expr: coordinator_expr::EvalExpr::Column(0),
            ty: coordinator_types::DataType::Nullable(std::sync::Arc::new(
                coordinator_types::DataType::Int64,
            )),
            desc: true,
            nulls_first: None,
            collation: Collation::Binary,
        }
    }

    /** Shorthand for an INTEGER key value. */
    fn i(n: i64) -> Value {
        Value::Int64(n)
    }

    #[test]
    fn no_order_by_is_one_peer_group_in_input_order() {
        // No ORDER BY keys: the stable sort is the identity, and the whole partition is
        // one peer group. `ordered` keeps the input indices in their given order.
        let rows = vec![(5, vec![]), (2, vec![]), (9, vec![])];
        let p = Partition::new(rows, &[]);
        assert_eq!(p.len(), 3);
        assert_eq!(
            (p.input_index(0), p.input_index(1), p.input_index(2)),
            (5, 2, 9)
        );
        assert_eq!(p.num_groups(), 1);
        assert_eq!(p.peer_bounds(0), (0, 3));
        assert_eq!(p.peer_bounds(2), (0, 3));
    }

    #[test]
    fn empty_partition_has_no_groups() {
        let p = Partition::new(Vec::new(), &[asc()]);
        assert!(p.is_empty());
        assert_eq!(p.len(), 0);
        assert_eq!(p.num_groups(), 0);
    }

    #[test]
    fn stable_sort_orders_by_key_and_keeps_input_order_within_peers() {
        // Input (index, key): (0,20),(1,10),(2,20),(3,10). Sorted asc by key:
        // key10 rows keep input order (1 then 3), key20 rows keep input order (0 then 2).
        let rows = vec![
            (0, vec![i(20)]),
            (1, vec![i(10)]),
            (2, vec![i(20)]),
            (3, vec![i(10)]),
        ];
        let p = Partition::new(rows, &[asc()]);
        assert_eq!(
            (0..p.len())
                .map(|pos| p.input_index(pos))
                .collect::<Vec<_>>(),
            vec![1, 3, 0, 2],
        );
        // Two peer groups: [0,2) = the key-10 rows, [2,4) = the key-20 rows.
        assert_eq!(p.num_groups(), 2);
        assert_eq!(p.group_bounds(0), (0, 2));
        assert_eq!(p.group_bounds(1), (2, 4));
        assert_eq!(p.peer_bounds(0), (0, 2));
        assert_eq!(p.peer_bounds(3), (2, 4));
        assert_eq!(p.group_index(3), 1);
    }

    #[test]
    fn desc_order_reverses_groups() {
        let rows = vec![
            (0, vec![i(1)]),
            (1, vec![i(2)]),
            (2, vec![i(2)]),
            (3, vec![i(3)]),
        ];
        let p = Partition::new(rows, &[desc()]);
        // Sorted desc: 3, then the two 2s (input order 1,2), then 1.
        assert_eq!(
            (0..p.len())
                .map(|pos| p.input_index(pos))
                .collect::<Vec<_>>(),
            vec![3, 1, 2, 0],
        );
        assert_eq!(p.num_groups(), 3);
        assert_eq!(p.group_bounds(1), (1, 3)); // the peer group of the two 2s
        assert_eq!(p.peer_bounds(1), (1, 3));
        assert_eq!(p.peer_bounds(2), (1, 3));
    }

    #[test]
    fn peer_groups_cover_every_position_contiguously() {
        // A standing invariant: groups tile [0, len) with no gaps/overlaps, and
        // group_of agrees with group_bounds for every position.
        let rows = vec![
            (0, vec![i(1)]),
            (1, vec![i(1)]),
            (2, vec![i(2)]),
            (3, vec![i(3)]),
            (4, vec![i(3)]),
        ];
        let p = Partition::new(rows, &[asc()]);
        let mut expected_lo = 0;
        for g in 0..p.num_groups() {
            let (lo, hi) = p.group_bounds(g);
            assert_eq!(lo, expected_lo, "groups must be contiguous");
            assert!(hi > lo, "a group is non-empty");
            for pos in lo..hi {
                assert_eq!(p.group_index(pos), g);
                assert_eq!(p.peer_bounds(pos), (lo, hi));
            }
            expected_lo = hi;
        }
        assert_eq!(expected_lo, p.len(), "groups tile the whole partition");
    }

    #[test]
    fn order_key_is_readable_per_position() {
        let rows = vec![(0, vec![i(30)]), (1, vec![i(10)])];
        let p = Partition::new(rows, &[asc()]);
        assert!(matches!(p.order_key(0), [BlockKey::Signed(10)]));
        assert!(matches!(p.order_key(1), [BlockKey::Signed(30)]));
    }

    #[test]
    fn preceding_counts_stays_exact_above_2_pow_53() {
        use coordinator_columns::ColumnBuffer;
        let col = Arc::new(Column::new(Arc::new(ColumnBuffer::from_i64(vec![
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_007_199_254_740_994,
        ]))));
        let p = Partition::from_numeric(
            vec![0, 1, 2],
            &[(NumericKeySource::Int64(col.as_ref().clone()), false)],
            true,
            false,
            PeerMode::Full,
            Some(col),
        );
        let mut counts = vec![0u64; 3];
        assert!(p.preceding_counts(&Value::Int64(1), false, &mut counts));
        assert_eq!(counts, vec![1, 2, 2]);
        assert!(p.preceding_counts(&Value::Int64(0), false, &mut counts));
        assert_eq!(counts, vec![1, 1, 1]);
    }
}
