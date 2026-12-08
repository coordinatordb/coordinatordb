/*!
 * `SetOp` — the compound set operators `UNION ALL`, `UNION DISTINCT`,
 * `INTERSECT [ALL | DISTINCT]`, and `EXCEPT [ALL | DISTINCT]`, as the engine defines
 * them, as pull-based streaming [`RowCursor`]s over two
 * same-width inputs (per the plan convention the two children have equal width and
 * the output is that width; result column *names* come from the left and are the
 * planner's job, so this operator only produces rows).
 *
 * ## Row equality (the matching contract)
 * Every operator except `UNION ALL` compares rows. Two rows are the "same row" when
 * their [`row_key`] under `column_collations` is equal. Both inputs
 * were converted to the one `column_types` the planner unified, so the key compares
 * values of one type: it folds text under each column's collation, keys every NaN as
 * one value and keeps `0.0` and `-0.0` apart (as the engine's set operators do), and
 * treats `NULL` as a normal self-equal value. That last point is why compound-select
 * dedup unions two `NULL` rows into one, *unlike* SQL `=` where `NULL = NULL` is not
 * true, so this operator never special-cases `NULL`.
 *
 * ## Streaming vs. materialization (the performance contract)
 * * `UNION ALL` concatenates and buffers **nothing** — it streams every left row,
 *   then every right row.
 * * `UNION DISTINCT` streams the same concatenation but keeps a set of the row keys it
 *   has already emitted (bounded by the result cardinality), so each distinct row is
 *   emitted once, left-first.
 * * `INTERSECT` / `EXCEPT` are asymmetric: they must know the whole RIGHT input
 *   before deciding any left row, so on the first pull they drain the right child
 *   once (the one required materialization, bounded by the right cardinality) and then
 *   stream the LEFT, keeping its order. Neither ever materializes the left, and no
 *   operator here materializes both inputs.
 *   * The `ALL` forms (the default) count each right row: a left row
 *     equal to a right row not matched yet matches it, so `INTERSECT ALL` keeps it and
 *     `EXCEPT ALL` drops it. `[1, 2, 1] EXCEPT ALL [1]` is `2, 1`, and
 *     `[2, 1, 2, 1] INTERSECT ALL [1, 2]` is `2, 1`.
 *   * The `DISTINCT` forms keep a set of the right keys and a second set of the keys
 *     they emitted, so each left row the operator keeps comes once, at its first
 *     appearance.
 *
 * The keys the operators keep are counted against the statement's memory budget; past it
 * the cursor fails with `QUERY_MEMORY_LIMIT_EXCEEDED`.
 */

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_plan::{SetOp, SetOpKind};
use coordinator_types::{Collation, DataType, Result, Row, Value};

use super::parallel::{DistinctKeys, TextIntegerKeys};
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, column_key, row_key};
use crate::memory::{Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

/** Avoid starting a parallel exchange for a small shared scan. */
pub(super) fn shared_scan<'a>(
    node: &'a coordinator_plan::PlanNode,
    env: Env<'_>,
) -> Result<&'a coordinator_plan::PlanNode> {
    use coordinator_plan::PlanNode;
    let PlanNode::Parallel { input: serial } = node else {
        return Ok(node);
    };
    let PlanNode::Project { input, .. } = serial.as_ref() else {
        return Ok(node);
    };
    let PlanNode::SortingKeyScan(scan) = input.as_ref() else {
        return Ok(node);
    };
    let def = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let table = env.storage.table(env.catalog, scan.db, def)?;
    Ok(
        if table
            .total_rows(env.storage.read(scan.db)?)?
            .is_some_and(|rows| rows < 4 * 65_536)
        {
            serial
        } else {
            node
        },
    )
}

/**
 * Build the streaming cursor for a `SetOp` node. Both children are built eagerly
 * (building needs no [`Runtime`]); the right-side drain that `INTERSECT`/`EXCEPT`
 * require happens lazily on the first pull, where the `rt` needed to drive a child
 * is available.
 *
 * Both children receive the same `outer`; neither prefixes it again (the leaves below
 * them already do).
 *
 * # Errors
 *
 * Propagates a child's build error unchanged.
 */
pub(crate) fn set_op<'e>(
    s: &'e SetOp,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&s.left, env, outer)?;
    let right = build_cursor(&s.right, env, outer)?;
    let collations: &[Collation] = &s.column_collations;

    // Each arm's `Box<Concrete>` unsizes to the function's `Box<dyn RowCursor>` return
    // type at the `Ok(..)` coercion site.
    match s.op {
        // UNION ALL: concatenate, keep every duplicate (`seen == None`).
        SetOpKind::UnionAll => Ok(Box::new(ConcatCursor {
            left,
            right,
            left_done: false,
            seen: None,
            collations,
            held: None,
        })),
        // UNION DISTINCT: concatenate, emit each distinct row once (dedup on the emitted set).
        SetOpKind::UnionDistinct => Ok(Box::new(ConcatCursor {
            left,
            right,
            left_done: false,
            seen: Some(HashSet::new()),
            collations,
            held: None,
        })),
        // INTERSECT ALL: left rows that each match a right row not matched yet.
        SetOpKind::IntersectAll => Ok(Box::new(CountCursor {
            left,
            right: Some(right),
            collations,
            right_counts: HashMap::new(),
            keep_matched: true,
            held: None,
        })),
        // EXCEPT ALL: left rows left over once each right row removed one equal to it.
        SetOpKind::ExceptAll => Ok(Box::new(CountCursor {
            left,
            right: Some(right),
            collations,
            right_counts: HashMap::new(),
            keep_matched: false,
            held: None,
        })),
        // INTERSECT DISTINCT: distinct left rows whose key is ALSO in the right.
        SetOpKind::IntersectDistinct => Ok(Box::new(ExistsCursor {
            left,
            right: Some(right),
            collations,
            right_keys: HashSet::new(),
            emitted: HashSet::new(),
            keep_present: true,
            held: None,
        })),
        // EXCEPT DISTINCT: distinct left rows whose key is NOT in the right.
        SetOpKind::ExceptDistinct => Ok(Box::new(ExistsCursor {
            left,
            right: Some(right),
            collations,
            right_keys: HashSet::new(),
            emitted: HashSet::new(),
            keep_present: false,
            held: None,
        })),
    }
}

/**
 * `UNION ALL` / `UNION DISTINCT`: emit every left row, then every right row. When `seen`
 * is `Some`, a row is emitted only the first time its key appears (`UNION DISTINCT`);
 * when `None`, every row is emitted (`UNION ALL`, zero buffering).
 */
struct ConcatCursor<'e> {
    /** The left input, drained first. */
    left: Box<dyn RowCursor + 'e>,
    /** The right input, pulled once the left is exhausted. */
    right: Box<dyn RowCursor + 'e>,
    /**
     * Once the left child is exhausted we switch to pulling the right. Latched so we
     * never re-pull the (already exhausted) left.
     */
    left_done: bool,
    /** The emitted-row keys for `UNION DISTINCT`; `None` for `UNION ALL` (no buffer). */
    seen: Option<HashSet<Vec<CellKey>>>,
    /** Per-column collations the dedup key folds text under. */
    collations: &'e [Collation],
    /** The memory `seen` takes against the statement's budget; made on the first key kept. */
    held: Option<Reservation>,
}

impl ConcatCursor<'_> {
    /**
     * The next raw row of the concatenation `left ++ right`: pull the left until it
     * is exhausted (latching `left_done`), then the right. `None` only when both are
     * exhausted.
     *
     * # Errors
     *
     * Propagates the pulled child's error unchanged.
     */
    fn next_concat(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.left_done {
            if let Some(row) = self.left.next_row(rt)? {
                return Ok(Some(row));
            }
            self.left_done = true;
        }
        self.right.next_row(rt)
    }
}

impl RowCursor for ConcatCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        while let Some(row) = self.next_concat(rt)? {
            match &mut self.seen {
                // UNION ALL: pass everything straight through.
                None => return Ok(Some(row)),
                // UNION DISTINCT: emit only the first occurrence of each row key.
                Some(seen) => {
                    let key = row_key(&row, self.collations);
                    let bytes = row_bytes(&key);
                    if seen.insert(key) {
                        self.held
                            .get_or_insert_with(|| Reservation::new(rt.memory()))
                            .grow(bytes)?;
                        return Ok(Some(row));
                    }
                }
            }
        }
        Ok(None)
    }
}

/**
 * `INTERSECT ALL` / `EXCEPT ALL`: the left rows, each matched against the right rows
 * equal to it that no earlier left row matched. `keep_matched` selects the operator —
 * `true` keeps the matched rows (`INTERSECT ALL`), `false` the others (`EXCEPT ALL`).
 */
struct CountCursor<'e> {
    /** The left input, streamed and filtered; never materialized. */
    left: Box<dyn RowCursor + 'e>,
    /**
     * The right child, drained into `right_counts` on the first pull and then dropped.
     * `None` once drained; that also serves as the "already initialized" flag.
     */
    right: Option<Box<dyn RowCursor + 'e>>,
    /** Per-column collations the keys fold text under. */
    collations: &'e [Collation],
    /**
     * How many right rows of each key no left row has matched yet — the one required
     * materialization, bounded by the right cardinality. A key leaves the map when its
     * count reaches zero.
     */
    right_counts: HashMap<Vec<CellKey>, u64>,
    /** `true` for `INTERSECT ALL` (keep matched rows), `false` for `EXCEPT ALL`. */
    keep_matched: bool,
    /** The memory `right_counts` takes against the statement's budget, from the first pull. */
    held: Option<Reservation>,
}

impl RowCursor for CountCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        // First pull: count the whole right child's keys, then drop it.
        if let Some(mut right) = self.right.take() {
            let held = self.held.insert(Reservation::new(rt.memory()));
            while let Some(row) = right.next_row(rt)? {
                let key = row_key(&row, self.collations);
                let bytes = row_bytes(&key) + size_of::<u64>() as u64;
                let count = self.right_counts.entry(key).or_insert(0);
                if *count == 0 {
                    held.grow(bytes)?;
                }
                *count += 1;
            }
        }
        while let Some(row) = self.left.next_row(rt)? {
            let key = row_key(&row, self.collations);
            let matched = match self.right_counts.get_mut(&key) {
                Some(count) => {
                    *count -= 1;
                    if *count == 0 {
                        self.right_counts.remove(&key);
                    }
                    true
                }
                None => false,
            };
            if matched == self.keep_matched {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

/**
 * `INTERSECT DISTINCT` / `EXCEPT DISTINCT`: distinct left rows filtered by membership in
 * the right input's key set. `keep_present` selects the operator — `true` keeps rows
 * present in the right (`INTERSECT DISTINCT`), `false` keeps rows absent from it
 * (`EXCEPT DISTINCT`).
 */
struct ExistsCursor<'e> {
    /** The left input, streamed and filtered; never materialized. */
    left: Box<dyn RowCursor + 'e>,
    /**
     * The right child, drained into `right_keys` on the first pull and then dropped
     * (freeing any buffers it held). `None` once drained; that also serves as the
     * "already initialized" flag.
     */
    right: Option<Box<dyn RowCursor + 'e>>,
    /** Per-column collations both key sets fold text under. */
    collations: &'e [Collation],
    /**
     * Keys of every right row — the one required materialization, bounded by the
     * right cardinality. Built on the first pull.
     */
    right_keys: HashSet<Vec<CellKey>>,
    /**
     * Keys already emitted, so each surviving row is emitted once. Bounded by the result
     * cardinality.
     */
    emitted: HashSet<Vec<CellKey>>,
    /** `true` for `INTERSECT DISTINCT` (keep rows found in the right), `false` for `EXCEPT DISTINCT`. */
    keep_present: bool,
    /** The memory both key sets take against the statement's budget, from the first pull. */
    held: Option<Reservation>,
}

impl RowCursor for ExistsCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        // First pull: drain the whole right child into the key set, then drop it.
        if let Some(mut right) = self.right.take() {
            let held = self.held.insert(Reservation::new(rt.memory()));
            while let Some(row) = right.next_row(rt)? {
                let key = row_key(&row, self.collations);
                let bytes = row_bytes(&key);
                if self.right_keys.insert(key) {
                    held.grow(bytes)?;
                }
            }
        }
        // Stream the left, emitting each not-yet-emitted row whose right-membership
        // matches `keep_present`. `contains(&key)` releases its borrow before
        // `insert(key)` consumes the key.
        while let Some(row) = self.left.next_row(rt)? {
            let key = row_key(&row, self.collations);
            let bytes = row_bytes(&key);
            if self.right_keys.contains(&key) == self.keep_present && self.emitted.insert(key) {
                if let Some(held) = &mut self.held {
                    held.grow(bytes)?;
                }
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

/** Scan compatible arms together. Emit distinct keys in the same first-occurrence
 * order as the two independent inputs. */
pub(super) fn shared_set(
    input: Box<dyn BlockCursor + '_>,
    split: usize,
    op: SetOpKind,
) -> Box<dyn BlockCursor + '_> {
    Box::new(SharedSet {
        input,
        split,
        op,
        schema: Arc::new(BlockSchema::new(vec![DataType::UInt64])),
        left: DistinctKeys::new(&[DataType::UInt64]),
        right: DistinctKeys::new(&[DataType::UInt64]),
        pending: Vec::new(),
        position: 0,
        held: None,
        done: false,
    })
}

struct SharedSet<'e> {
    input: Box<dyn BlockCursor + 'e>,
    split: usize,
    op: SetOpKind,
    schema: Arc<BlockSchema>,
    left: DistinctKeys,
    right: DistinctKeys,
    pending: Vec<u64>,
    position: usize,
    held: Option<Reservation>,
    done: bool,
}

enum SetMask<'a> {
    Bytes(&'a [u8]),
    Column(&'a Column),
}

impl<'a> SetMask<'a> {
    /** Visit matching keys in visible row order, borrowing a dense key slice when possible. */
    fn visit_keys(
        keys: &Column,
        predicates: &[Option<Column>],
        mut visit: impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        let native = keys
            .buffer()
            .and_then(|(buffer, selection)| match buffer.view().values {
                ColumnView::UInt64(values) => selection.contiguous(values),
                _ => None,
            });
        let masks = SetMask::from_columns(predicates);
        SetMask::for_matches(&masks, keys.len(), |row| {
            let key = match native {
                Some(values) => values[row],
                None => keys.as_u64(row).expect("unsigned set key"),
            };
            visit(row, key)
        })
    }

    fn from_columns(columns: &'a [Option<Column>]) -> Vec<Self> {
        columns
            .iter()
            .map(|c| Self::new(c.as_ref().expect("set filter column")))
            .collect()
    }

    fn new(column: &'a Column) -> Self {
        if let Some((buffer, selection)) = column.buffer()
            && let ColumnView::UInt8(bytes) = buffer.view().values
            && !buffer.data_type().holds_null()
        {
            match selection {
                RowSelection::All => return Self::Bytes(bytes),
                RowSelection::Range { start, end } => {
                    return Self::Bytes(&bytes[*start as usize..*end as usize]);
                }
                RowSelection::Indices(_) => {}
            }
        }
        Self::Column(column)
    }

    fn for_matches(
        masks: &[Self],
        rows: usize,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        // Each set bit marks the high bit of one nonzero byte, including values other than one.
        fn flags(word: [u8; 8]) -> u64 {
            let x = u64::from_le_bytes(word);
            let low = 0x7f7f_7f7f_7f7f_7f7f;
            (((x & low) + low) | x) & !low
        }
        fn visit_words(
            words: impl Iterator<Item = u64>,
            visit: &mut impl FnMut(usize) -> Result<()>,
        ) -> Result<()> {
            for (i, mut mask) in words.enumerate() {
                while mask != 0 {
                    visit(i * 8 + (mask.trailing_zeros() / 8) as usize)?;
                    mask &= mask - 1;
                }
            }
            Ok(())
        }
        match masks {
            [Self::Bytes(a)] => {
                let (words, tail) = a.as_chunks::<8>();
                visit_words(words.iter().map(|&w| flags(w)), &mut visit)?;
                for (i, &flag) in tail.iter().enumerate() {
                    if flag != 0 {
                        visit(words.len() * 8 + i)?;
                    }
                }
            }
            [Self::Bytes(a), Self::Bytes(b)] => {
                let (left, ltail) = a.as_chunks::<8>();
                let (right, rtail) = b.as_chunks::<8>();
                visit_words(
                    left.iter().zip(right).map(|(&x, &y)| flags(x) & flags(y)),
                    &mut visit,
                )?;
                for (i, (&x, &y)) in ltail.iter().zip(rtail).enumerate() {
                    if x != 0 && y != 0 {
                        visit(left.len() * 8 + i)?;
                    }
                }
            }
            [Self::Bytes(a), Self::Bytes(b), Self::Bytes(c)] => {
                let (left, ltail) = a.as_chunks::<8>();
                let (middle, mtail) = b.as_chunks::<8>();
                let (right, rtail) = c.as_chunks::<8>();
                let matched = left
                    .iter()
                    .zip(middle)
                    .zip(right)
                    .map(|((&x, &y), &z)| flags(x) & flags(y) & flags(z));
                visit_words(matched, &mut visit)?;
                for (i, ((&x, &y), &z)) in ltail.iter().zip(mtail).zip(rtail).enumerate() {
                    if x != 0 && y != 0 && z != 0 {
                        visit(left.len() * 8 + i)?;
                    }
                }
            }
            _ => {
                for row in 0..rows {
                    if masks.iter().all(|m| m.matches(row)) {
                        visit(row)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn matches(&self, row: usize) -> bool {
        match self {
            Self::Bytes(bytes) => bytes[row] != 0,
            Self::Column(column) => column.truth(row) == Some(true),
        }
    }
}

impl BlockCursor for SharedSet<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if self.held.is_some() {
            // A consumer may already have read part of the ordered output.
            let mut remaining = 0;
            while let Some(block) = self.next_block(rt)? {
                remaining += block.rows();
            }
            return Ok(remaining);
        }
        let held = self.held.insert(Reservation::batched(rt.memory()));
        rt.check_deadline()?;
        while let Some(block) = self.input.next_block(rt)? {
            rt.check_deadline()?;
            let keys = block.column(0)?;
            let (left, right) = block.columns()[1..].split_at(self.split - 1);
            SetMask::visit_keys(keys, left, |_, key| {
                self.left.insert_unsigned(key, held).map(|_| ())
            })?;
            SetMask::visit_keys(keys, right, |_, key| {
                self.right.insert_unsigned(key, held).map(|_| ())
            })?;
        }
        self.done = true;
        let both = self.left.unsigned_overlap(&self.right);
        Ok(match self.op {
            SetOpKind::IntersectDistinct => both,
            SetOpKind::ExceptDistinct => self.left.unsigned_cardinality() - both,
            SetOpKind::UnionDistinct => {
                self.left.unsigned_cardinality() - both + self.right.unsigned_cardinality()
            }
            _ => unreachable!("shared scan requires a distinct set operation"),
        })
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let held = self
            .held
            .get_or_insert_with(|| Reservation::batched(rt.memory()));
        while !self.done {
            let Some(block) = self.input.next_block(rt)? else {
                self.done = true;
                break;
            };
            let keys = block.column(0)?;
            let (left, right) = block.columns()[1..].split_at(self.split - 1);
            let union = matches!(self.op, SetOpKind::UnionDistinct);
            let mut keep = Vec::new();
            // The intersection and difference need the first left position even if
            // the matching right row arrives in a later block. Union can emit it now.
            SetMask::visit_keys(keys, left, |row, key| {
                if self.left.insert_unsigned(key, held)? {
                    if union {
                        keep.push(row as u32);
                    } else {
                        held.grow(size_of::<u64>() as u64)?;
                        self.pending.push(key);
                    }
                }
                Ok(())
            })?;
            SetMask::visit_keys(keys, right, |_, key| {
                if union && self.left.contains_unsigned(key) {
                    return Ok(());
                }
                let fresh = self.right.insert_unsigned(key, held)?;
                if union && fresh {
                    held.grow(size_of::<u64>() as u64)?;
                    self.pending.push(key);
                }
                Ok(())
            })?;
            if !keep.is_empty() {
                return block
                    .project(self.schema.clone(), vec![Some(keys.clone())])?
                    .selected(RowSelection::indices(keep))
                    .map(Some);
            }
        }
        let mut output = Vec::new();
        while self.position < self.pending.len() && output.len() < 8192 {
            let key = self.pending[self.position];
            self.position += 1;
            let keep = if matches!(self.op, SetOpKind::UnionDistinct) {
                self.left.insert_unsigned(key, held)?
            } else {
                self.right.contains_unsigned(key) == matches!(self.op, SetOpKind::IntersectDistinct)
            };
            if keep {
                output.push(key);
            }
        }
        if output.is_empty() {
            return Ok(None);
        }
        let rows = output.len();
        Block::new(
            self.schema.clone(),
            vec![Some(Column::new(Arc::new(ColumnBuffer::from_u64(output))))],
            rows,
        )
        .map(Some)
    }
}

pub(crate) fn block_set_op<'e>(
    op: SetOpKind,
    collations: &'e [Collation],
    left: Box<dyn BlockCursor + 'e>,
    right: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    if matches!(op, SetOpKind::IntersectDistinct | SetOpKind::ExceptDistinct)
        && let (Some(lhs), Some(rhs)) = (left.schema(), right.schema())
        && lhs.types() == rhs.types()
        && let Some(text) = super::parallel::text_integer_position(lhs.types(), collations)
    {
        return Box::new(PairSetOp {
            left,
            right: Some(right),
            text,
            intersect: matches!(op, SetOpKind::IntersectDistinct),
            membership: Default::default(),
            emitted: Default::default(),
            held: None,
        });
    }
    let unsigned = |cursor: &dyn BlockCursor| {
        cursor
            .schema()
            .is_some_and(|schema| schema.types() == [DataType::UInt64])
    };
    if unsigned(&*left) && unsigned(&*right) {
        if matches!(op, SetOpKind::UnionDistinct) {
            let input = block_set_op(SetOpKind::UnionAll, collations, left, right);
            return super::distinct::block_distinct(input, collations);
        }
        if matches!(op, SetOpKind::IntersectDistinct | SetOpKind::ExceptDistinct) {
            return Box::new(UnsignedSetOp {
                keep_present: matches!(op, SetOpKind::IntersectDistinct),
                left,
                right: Some(right),
                membership: DistinctKeys::new(&[DataType::UInt64]),
                emitted: DistinctKeys::new(&[DataType::UInt64]),
                held: None,
            });
        }
    }
    let state = match op {
        SetOpKind::UnionAll => BlockSetState::Union { seen: None },
        SetOpKind::UnionDistinct => BlockSetState::Union {
            seen: Some(HashSet::new()),
        },
        SetOpKind::IntersectAll => BlockSetState::Count {
            ready: false,
            counts: HashMap::new(),
            keep_matched: true,
        },
        SetOpKind::ExceptAll => BlockSetState::Count {
            ready: false,
            counts: HashMap::new(),
            keep_matched: false,
        },
        SetOpKind::IntersectDistinct => BlockSetState::Exists {
            ready: false,
            right_keys: HashSet::new(),
            emitted: HashSet::new(),
            keep_present: true,
        },
        SetOpKind::ExceptDistinct => BlockSetState::Exists {
            ready: false,
            right_keys: HashSet::new(),
            emitted: HashSet::new(),
            keep_present: false,
        },
    };
    Box::new(BlockSetOp {
        left,
        right: Some(right),
        left_done: false,
        state,
        collations,
        held: None,
    })
}

/** DISTINCT intersection and difference preserve the first visible probe row for each
 * key. A numeric membership table avoids constructing a composite key for each row. */
struct UnsignedSetOp<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    keep_present: bool,
    membership: DistinctKeys,
    emitted: DistinctKeys,
    held: Option<Reservation>,
}

/** Intern byte labels once across both inputs. The second bitmap records which
 * qualifying pairs were emitted, preserving the order of the left input. */
struct PairSetOp<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    text: usize,
    intersect: bool,
    membership: TextIntegerKeys,
    emitted: TextIntegerKeys,
    held: Option<Reservation>,
}

impl PairSetOp<'_> {
    fn visit(&mut self, block: &Block, build: bool, rt: &Runtime) -> Result<Vec<u32>> {
        let text = block.column(self.text)?;
        let numbers = block.column(1 - self.text)?;
        let held = self
            .held
            .get_or_insert_with(|| Reservation::batched(rt.memory()));
        if build {
            self.membership.prepare(numbers, held)?;
        } else {
            self.emitted.prepare(numbers, held)?;
        }
        let mut intern = |bytes: &[u8]| {
            if build || !self.intersect {
                self.membership.label(bytes, held).map(Some)
            } else {
                Ok(self.membership.known_label(bytes))
            }
        };
        let codes = match text.map_string_cycles(|_, bytes| intern(bytes))? {
            Some(codes) => codes,
            None => {
                let read = text.string_reader();
                (0..block.rows())
                    .map(|i| intern(read(i).expect("binary set key")))
                    .collect::<Result<Vec<_>>>()?
            }
        };
        let mut keep = Vec::new();
        super::aggregate::for_each_u64(numbers, |row, key| {
            if let Some(label) = codes[row] {
                if build {
                    self.membership.insert(key, label, held)?;
                } else if self.membership.contains(key, label) == self.intersect
                    && self.emitted.insert(key, label, held)?
                {
                    keep.push(row as u32);
                }
            }
            Ok(())
        })?;
        Ok(keep)
    }
}

impl BlockCursor for PairSetOp<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.left.schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if let Some(mut right) = self.right.take() {
            while let Some(block) = right.next_block(rt)? {
                rt.check_deadline()?;
                self.visit(&block, true, rt)?;
            }
        }
        while let Some(block) = self.left.next_block(rt)? {
            rt.check_deadline()?;
            let keep = self.visit(&block, false, rt)?;
            if keep.len() == block.rows() {
                return Ok(Some(block));
            }
            if !keep.is_empty() {
                return block.selected(RowSelection::indices(keep)).map(Some);
            }
        }
        Ok(None)
    }
}

impl UnsignedSetOp<'_> {
    fn build_right(&mut self, rt: &mut Runtime) -> Result<()> {
        let held = self
            .held
            .get_or_insert_with(|| Reservation::batched(rt.memory()));
        if let Some(mut right) = self.right.take() {
            while let Some(block) = right.next_block(rt)? {
                rt.check_deadline()?;
                super::aggregate::for_each_u64(block.column(0)?, |_, key| {
                    self.membership.insert_unsigned(key, held).map(|_| ())
                })?;
            }
        }
        Ok(())
    }

    fn probe(&mut self, block: &Block, mut keep: impl FnMut(usize)) -> Result<()> {
        let keys = block.column(0)?;
        if self.keep_present {
            // Removing a matched key makes the right set also track duplicates
            // on the left. The first matching row retains its original position.
            return super::aggregate::for_each_u64(keys, |row, key| {
                if self.membership.take_unsigned(key) {
                    keep(row);
                }
                Ok(())
            });
        }
        let held = self.held.as_mut().expect("right set initialized");
        super::aggregate::for_each_u64(keys, |row, key| {
            if !self.membership.contains_unsigned(key) && self.emitted.insert_unsigned(key, held)? {
                keep(row);
            }
            Ok(())
        })
    }
}

impl BlockCursor for UnsignedSetOp<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.left.schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        self.build_right(rt)?;
        while let Some(block) = self.left.next_block(rt)? {
            rt.check_deadline()?;
            let mut keep = Vec::new();
            self.probe(&block, |row| keep.push(row as u32))?;
            if keep.len() == block.rows() {
                return Ok(Some(block));
            }
            if !keep.is_empty() {
                return block.selected(RowSelection::indices(keep)).map(Some);
            }
        }
        Ok(None)
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        self.build_right(rt)?;
        let mut count = 0;
        while let Some(block) = self.left.next_block(rt)? {
            rt.check_deadline()?;
            self.probe(&block, |_| count += 1)?;
        }
        Ok(count)
    }
}

enum BlockSetState {
    Union {
        seen: Option<HashSet<Vec<BlockKey>>>,
    },
    Count {
        ready: bool,
        counts: HashMap<Vec<BlockKey>, u64>,
        keep_matched: bool,
    },
    Exists {
        ready: bool,
        right_keys: HashSet<Vec<BlockKey>>,
        emitted: HashSet<Vec<BlockKey>>,
        keep_present: bool,
    },
}

struct BlockSetOp<'e> {
    left: Box<dyn BlockCursor + 'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_done: bool,
    state: BlockSetState,
    collations: &'e [Collation],
    held: Option<Reservation>,
}

impl BlockSetOp<'_> {
    fn key(&self, block: &Block, row: usize) -> Vec<BlockKey> {
        block
            .columns()
            .iter()
            .enumerate()
            .map(|(position, column)| match column {
                Some(column) => column_key(
                    column,
                    row,
                    self.collations
                        .get(position)
                        .copied()
                        .unwrap_or(Collation::Binary),
                ),
                None => BlockKey::Null,
            })
            .collect()
    }

    fn next_concat(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if !self.left_done {
            if let Some(block) = self.left.next_block(rt)? {
                return Ok(Some(block));
            }
            self.left_done = true;
        }
        self.right
            .as_mut()
            .expect("set right input present")
            .next_block(rt)
    }

    fn prepare_right(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = self.right.take().expect("set right input present");
        let mut held = Reservation::new(rt.memory());
        while let Some(block) = right.next_block(rt)? {
            for row in 0..block.rows() {
                let key = self.key(&block, row);
                let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                match &mut self.state {
                    BlockSetState::Count { counts, .. } => {
                        let count = counts.entry(key).or_insert(0);
                        if *count == 0 {
                            held.grow(bytes + size_of::<u64>() as u64)?;
                        }
                        *count += 1;
                    }
                    BlockSetState::Exists { right_keys, .. } => {
                        if right_keys.insert(key) {
                            held.grow(bytes)?;
                        }
                    }
                    BlockSetState::Union { .. } => unreachable!(),
                }
            }
        }
        match &mut self.state {
            BlockSetState::Count { ready, .. } | BlockSetState::Exists { ready, .. } => {
                *ready = true;
            }
            BlockSetState::Union { .. } => unreachable!(),
        }
        self.held = Some(held);
        Ok(())
    }
}

impl BlockCursor for BlockSetOp<'_> {
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        self.left.schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let ready = match &self.state {
            BlockSetState::Count { ready, .. } | BlockSetState::Exists { ready, .. } => *ready,
            BlockSetState::Union { .. } => true,
        };
        if !ready {
            self.prepare_right(rt)?;
        }
        let Some(block) = (match &self.state {
            BlockSetState::Union { .. } => self.next_concat(rt)?,
            _ => self.left.next_block(rt)?,
        }) else {
            return Ok(None);
        };
        if matches!(&self.state, BlockSetState::Union { seen: None }) {
            return Ok(Some(block));
        }
        let mut indices = Vec::with_capacity(block.rows());
        for row in 0..block.rows() {
            let key = self.key(&block, row);
            let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
            let keep = match &mut self.state {
                BlockSetState::Union { seen } => seen.as_mut().expect("distinct union").insert(key),
                BlockSetState::Count {
                    counts,
                    keep_matched,
                    ..
                } => {
                    let matched = match counts.get_mut(&key) {
                        Some(count) => {
                            *count -= 1;
                            if *count == 0 {
                                counts.remove(&key);
                            }
                            true
                        }
                        None => false,
                    };
                    matched == *keep_matched
                }
                BlockSetState::Exists {
                    right_keys,
                    emitted,
                    keep_present,
                    ..
                } => right_keys.contains(&key) == *keep_present && emitted.insert(key),
            };
            if keep {
                if let Some(held) = &mut self.held {
                    held.grow(bytes)?;
                }
                indices.push(row as u32);
            }
        }
        Ok(Some(block.selected(RowSelection::indices(indices))?))
    }
}
