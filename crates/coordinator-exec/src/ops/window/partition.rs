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

use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_columns::Column;
use coordinator_expr::SortKey;
#[cfg(test)]
use coordinator_types::Value;

#[cfg(test)]
use crate::keys::cell_key;
use crate::keys::{BlockKey, compare_key_lists};

/**
 * One window partition's rows in window order, with precomputed peer groups.
 *
 * Holds only row INDICES and the (small, query-bounded) `ORDER BY` key values — never
 * a copied input row. Peer groups are computed once at construction and addressed both
 * by containing position ([`Partition::peer_bounds`]) and by group index
 * ([`Partition::group_bounds`]).
 */
pub(crate) struct Partition {
    /** Input row indices in window (`ORDER BY`) order. */
    ordered: Vec<usize>,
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
    Runs {
        bounds: Vec<(usize, usize)>,
        group_of: Vec<usize>,
    },
}

impl Partition {
    #[cfg(test)]
    pub(crate) fn new(rows: Vec<(usize, Vec<Value>)>, keys: &[SortKey]) -> Partition {
        Self::from_block_keys(
            rows.into_iter()
                .map(|(row, values)| (row, values.into_iter().map(value_key).collect::<Vec<_>>()))
                .collect(),
            keys,
        )
    }

    pub(crate) fn from_block_keys(
        mut rows: Vec<(usize, Vec<BlockKey>)>,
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

        let peers = Self::peers(n, |a, b| {
            compare_key_lists(&order_vals[a], &order_vals[b], keys).is_eq()
        });
        Partition {
            ordered,
            order_vals,
            first_numeric: None,
            peers,
        }
    }

    /** Sort indices against shared key columns. Equal keys retain input order. */
    pub(super) fn from_numeric(
        mut ordered: Vec<usize>,
        keys: &[(Cow<'_, [u64]>, bool)],
        unique_order: bool,
        ordered_tail: bool,
        first_numeric: Option<Arc<Column>>,
    ) -> Self {
        let compare = |a: usize, b: usize| {
            for (values, desc) in keys {
                let cmp = values[a].cmp(&values[b]);
                if !cmp.is_eq() {
                    return if *desc { cmp.reverse() } else { cmp };
                }
            }
            Ordering::Equal
        };
        if ordered_tail && let [(values, desc)] = keys {
            if !ordered.is_sorted_by(|&a, &b| {
                if *desc {
                    values[a] >= values[b]
                } else {
                    values[a] <= values[b]
                }
            }) {
                if usize::BITS == 64
                    && values.len() <= u32::MAX as usize
                    && first_numeric.as_ref().is_some_and(|column| {
                        matches!(
                            column.data_type(),
                            coordinator_types::DataType::DateTime(_)
                                | coordinator_types::DataType::UInt32
                        )
                    })
                {
                    // The timestamp and original row index fit in one word. Sort
                    // those words in place, retaining physical row order on ties.
                    for row in &mut ordered {
                        let key = values[*row] as u32;
                        let key = if *desc { !key } else { key };
                        *row = ((u64::from(key) << 32) | *row as u64) as usize;
                    }
                    ordered.sort_unstable();
                    for row in &mut ordered {
                        *row = *row as u32 as usize;
                    }
                } else {
                    ordered.sort_unstable_by_key(|&row| {
                        (if *desc { !values[row] } else { values[row] }, row)
                    });
                }
            }
        } else if !unique_order && !ordered.is_sorted_by(|a, b| !compare(*a, *b).is_gt()) {
            ordered.sort_unstable_by(|a, b| compare(*a, *b).then_with(|| a.cmp(b)));
        }
        let peers = if unique_order || ordered_tail {
            Peers::Unique
        } else if keys.is_empty() {
            Peers::All
        } else {
            Self::peers(ordered.len(), |a, b| {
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

    fn peers(n: usize, equal: impl Fn(usize, usize) -> bool) -> Peers {
        if !(1..n).any(|i| equal(i - 1, i)) {
            return Peers::Unique;
        }
        if (1..n).all(|i| equal(i - 1, i)) {
            return Peers::All;
        }
        let mut groups = Vec::new();
        let mut group_of = vec![0; n];
        let mut start = 0;
        for end in 1..=n {
            if end == n || !equal(end - 1, end) {
                group_of[start..end].fill(groups.len());
                groups.push((start, end));
                start = end;
            }
        }
        Peers::Runs {
            bounds: groups,
            group_of,
        }
    }

    pub(super) fn numeric_order(&self, pos: usize) -> Option<f64> {
        if let Some(column) = &self.first_numeric {
            // Offset RANGE frames use the SQL value, including its original sign and scale.
            let row = self.ordered[pos];
            if column.is_null(row) {
                return None;
            }
            match column.data_type().remove_nullable() {
                coordinator_types::DataType::Float64 => column.as_f64(row).filter(|v| !v.is_nan()),
                coordinator_types::DataType::Int64 => column.as_i64(row).map(|v| v as f64),
                _ => column.as_u64(row).map(|v| v as f64),
            }
        } else {
            self.order_vals
                .get(pos)?
                .first()
                .and_then(super::frame::numeric_key)
        }
    }

    /** Both endpoints of an integer RANGE ending at the current peer group move
     * only forward. Compute all counts with a single sweep through the partition. */
    pub(super) fn preceding_counts(&self, offset: f64, desc: bool, counts: &mut [u64]) -> bool {
        let Some((buffer, selection)) = self.first_numeric.as_ref().and_then(|c| c.buffer()) else {
            return false;
        };
        let view = buffer.view();
        if view.nulls.is_some() || !offset.is_finite() {
            return false;
        }
        fn sweep(
            part: &Partition,
            offset: f64,
            desc: bool,
            counts: &mut [u64],
            read: impl Fn(usize) -> f64,
        ) {
            let Some(&first) = part.ordered.first() else {
                return;
            };
            let mut lo = 0;
            let mut lower = read(first);
            let mut group = |start: usize, end: usize| {
                let value = read(part.ordered[start]);
                let threshold = if desc { value + offset } else { value - offset };
                while lo < start
                    && (if desc {
                        lower > threshold
                    } else {
                        lower < threshold
                    })
                {
                    lo += 1;
                    lower = read(part.ordered[lo]);
                }
                for &row in &part.ordered[start..end] {
                    counts[row] = (end - lo) as u64;
                }
            };
            match &part.peers {
                Peers::Unique => (0..part.len()).for_each(|i| group(i, i + 1)),
                Peers::All => group(0, part.len()),
                Peers::Runs { bounds, .. } => bounds.iter().for_each(|&(lo, hi)| group(lo, hi)),
            }
        }
        // Resolve the physical selection once for dense columns. The sweep reads
        // each lower endpoint only when the frame advances past the previous one.
        macro_rules! count {
            ($values:expr) => {
                if let Some(values) = selection.contiguous($values) {
                    sweep(self, offset, desc, counts, |row| values[row] as f64);
                } else {
                    sweep(self, offset, desc, counts, |row| {
                        $values[selection.source_row(row)] as f64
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
        self.ordered[pos]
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
            Peers::Runs { group_of, .. } => group_of[pos],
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
            Peers::Runs { bounds, .. } => bounds[g],
        }
    }

    /** The number of peer groups (≥ 1 for a non-empty partition; 0 when empty). */
    pub(crate) fn num_groups(&self) -> usize {
        match &self.peers {
            Peers::Unique => self.len(),
            Peers::All => usize::from(!self.is_empty()),
            Peers::Runs { bounds, .. } => bounds.len(),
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
}
