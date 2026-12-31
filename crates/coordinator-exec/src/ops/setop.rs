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
            rt.check_deadline()?;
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
            let (keep, charge) = match &mut self.state {
                BlockSetState::Union { seen } => {
                    let inserted = seen.as_mut().expect("distinct union").insert(key);
                    (inserted, inserted)
                }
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
                    // `counts` only shrinks during the left scan; do not charge emitted left rows.
                    (matched == *keep_matched, false)
                }
                BlockSetState::Exists {
                    right_keys,
                    emitted,
                    keep_present,
                    ..
                } => {
                    let keep = right_keys.contains(&key) == *keep_present && emitted.insert(key);
                    (keep, keep)
                }
            };
            if charge {
                self.held
                    .get_or_insert_with(|| Reservation::new(rt.memory()))
                    .grow(bytes)?;
            }
            if keep {
                indices.push(row as u32);
            }
        }
        Ok(Some(block.selected(RowSelection::indices(indices))?))
    }
}

/** Collect all leaf arms of a nested `UNION ALL` tree in left-to-right order. */
pub(super) fn collect_union_all_arms<'a>(
    node: &'a coordinator_plan::PlanNode,
    out: &mut Vec<&'a coordinator_plan::PlanNode>,
) {
    let inner = match node {
        coordinator_plan::PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    if let coordinator_plan::PlanNode::SetOp(set) = inner
        && matches!(set.op, SetOpKind::UnionAll)
        && set.shared_input.is_none()
    {
        collect_union_all_arms(&set.left, out);
        collect_union_all_arms(&set.right, out);
    } else {
        out.push(node);
    }
}

pub(super) struct SharedUnionArm {
    pub(super) predicate: Option<coordinator_expr::EvalExpr>,
    pub(super) exprs: Vec<coordinator_expr::EvalExpr>,
    pub(super) types: Vec<DataType>,
    pub(super) schema: Arc<BlockSchema>,
}

/**
 * When every `UNION ALL` arm is a plain `Project([Filter(]SortingKeyScan[)])` over the
 * same table, merge them into one shared `SortingKeyScan` plus per-arm filters/projections
 * so one parallel scan pass feeds every arm into thread-local `DenseGroups`.
 *
 * When `allow_collapse` is `true` (order-insensitive callers), pairwise-disjoint single-column
 * `PREWHERE` arms with identical projections are collapsed into a single arm backed by their
 * `OR` disjunction. Order-sensitive callers (`ordered_merge`) pass `allow_collapse = false` so
 * arm boundaries stay distinct and `UNION ALL` arm order is preserved.
 */
pub(super) fn try_build_shared_union_scan(
    arms: &[&coordinator_plan::PlanNode],
    allow_collapse: bool,
) -> Option<(coordinator_plan::PlanNode, Vec<SharedUnionArm>)> {
    use coordinator_expr::EvalExpr;
    use coordinator_plan::PlanNode;

    let mut base_scan: Option<coordinator_plan::SortingKeyScan> = None;
    let mut merged_cols: Option<std::collections::BTreeSet<usize>> =
        Some(std::collections::BTreeSet::new());
    let mut shared_prewhere_arms: Option<Vec<EvalExpr>> = Some(Vec::with_capacity(arms.len()));
    let mut specs = Vec::with_capacity(arms.len());

    for &arm in arms {
        let node = match arm {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let PlanNode::Project {
            input,
            exprs,
            types,
        } = node
        else {
            return None;
        };
        if exprs.len() != types.len() || !exprs.iter().all(coordinator_plan::runs_anywhere) {
            return None;
        }
        let (scan_node, filter_pred) = match input.as_ref() {
            PlanNode::Filter { input, predicate } => {
                if !coordinator_plan::runs_anywhere(predicate) {
                    return None;
                }
                (input.as_ref(), Some(predicate.clone()))
            }
            other => (other, None),
        };
        let scan_node = match scan_node {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let PlanNode::SortingKeyScan(scan) = scan_node else {
            return None;
        };
        if scan.final_merge
            || !scan.key.is_empty()
            || !scan.indexes.is_empty()
            || !scan.projection_keys.is_empty()
            || scan.aggregate_projection.is_some()
            || scan.vector.is_some()
            || scan.text.is_some()
            || scan.qbit.is_some()
            || scan.include_row_locator
            || !scan.lengths.is_empty()
            || !scan.null_maps.is_empty()
            || !scan.partition_filter.is_empty()
            || !scan.runtime_filters.is_empty()
        {
            return None;
        }
        if let Some(pre) = &scan.prewhere
            && !coordinator_plan::runs_anywhere(pre)
        {
            return None;
        }
        if let Some(prev) = &base_scan {
            if prev.db != scan.db || prev.table != scan.table {
                return None;
            }
        } else {
            let mut merged = scan.clone();
            merged.prewhere = None;
            merged.columns = None;
            base_scan = Some(merged);
        }
        match (&mut merged_cols, &scan.columns) {
            (Some(set), Some(cols)) => set.extend(cols.iter().copied()),
            _ => merged_cols = None,
        }
        if let Some(pre_arms) = &mut shared_prewhere_arms {
            if let Some(pre) = &scan.prewhere {
                pre_arms.push(pre.clone());
            } else {
                shared_prewhere_arms = None;
            }
        }
        let combined_pred = match (scan.prewhere.clone(), filter_pred) {
            (Some(a), Some(b)) => Some(EvalExpr::And(Box::new(a), Box::new(b))),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        specs.push(SharedUnionArm {
            predicate: combined_pred,
            exprs: exprs.clone(),
            types: types.clone(),
            schema: Arc::new(BlockSchema::new(types.clone())),
        });
    }

    let mut scan = base_scan?;
    let mut collapsed_disjoint = false;
    if let Some(pre_arms) = shared_prewhere_arms
        && !pre_arms.is_empty()
    {
        // Push the disjunction of planner-approved arm PREWHERE predicates into the shared scan
        // when they touch one common column so unmatched rows never decode non-filter columns.
        let mut pre_cols = std::collections::BTreeSet::new();
        for p in &pre_arms {
            for col in coordinator_expr::column_refs(p) {
                pre_cols.insert(col);
            }
        }
        if pre_cols.len() == 1 {
            let col = *pre_cols.iter().next().expect("single prewhere column");
            let all_only_prewhere = specs.iter().zip(&pre_arms).all(|(arm, pre)| {
                arm.predicate
                    .as_ref()
                    .is_some_and(|p| coordinator_expr::same_expression(p, pre))
            });
            let same_projection = specs.len() >= 2
                && specs[1..].iter().all(|arm| {
                    arm.types == specs[0].types
                        && arm.exprs.len() == specs[0].exprs.len()
                        && arm
                            .exprs
                            .iter()
                            .zip(&specs[0].exprs)
                            .all(|(a, b)| coordinator_expr::same_expression(a, b))
                });
            if allow_collapse
                && all_only_prewhere
                && same_projection
                && prewhere_arms_are_pairwise_disjoint(col, &pre_arms)
            {
                collapsed_disjoint = true;
            }
            // Only push the disjunction into scan PREWHERE when either all arms collapse
            // into one pass or additional payload columns exist to skip decoding; when the
            // scan reads only the filter column itself, per-arm filtering avoids evaluating
            // the disjunction redundantly on every row.
            let has_other_columns = merged_cols.as_ref().is_none_or(|cols| cols.len() > 1);
            if collapsed_disjoint || has_other_columns {
                let mut it = pre_arms.into_iter();
                let first = it.next().expect("non-empty prewhere arms");
                let disj = it.fold(first, |acc, next| {
                    EvalExpr::Or(Box::new(acc), Box::new(next))
                });
                scan.prewhere = Some(disj);
            }
        }
    }
    if collapsed_disjoint {
        let mut first = specs.into_iter().next().expect("non-empty specs");
        first.predicate = None;
        specs = vec![first];
    }
    if let Some(cols) = merged_cols {
        scan.columns = Some(cols.into_iter().collect());
    }
    Some((PlanNode::SortingKeyScan(scan), specs))
}

/**
 * Return `true` when every predicate in `arms` touches `col` and any two predicates are
 * provably mutually exclusive (distinct binary string equalities or non-overlapping finite
 * numeric intervals), so a single `PREWHERE` disjunction produces every row with exact
 * multiplicity 1 without re-filtering per arm.
 */
fn prewhere_arms_are_pairwise_disjoint(col: usize, arms: &[coordinator_expr::EvalExpr]) -> bool {
    use coordinator_expr::EvalExpr;
    use coordinator_types::{Collation, ComparisonOp};

    // Rule 1: distinct binary string equality literals on `col`.
    let mut string_lits: Vec<&[u8]> = Vec::with_capacity(arms.len());
    let mut all_str_eq = true;
    for arm in arms {
        let EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            left,
            right,
            call,
        } = arm
        else {
            all_str_eq = false;
            break;
        };
        let (r, lit, side) = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, 0),
            (EvalExpr::Literal(l), EvalExpr::Column(r)) => (*r, l, 1),
            _ => {
                all_str_eq = false;
                break;
            }
        };
        if r != col
            || call.arg_types()[side].remove_nullable() != &DataType::String
            || call.arg_types()[1 - side].remove_nullable() != &DataType::String
            || call.source().collation.whole != Collation::Binary
            || lit.is_null()
        {
            all_str_eq = false;
            break;
        }
        let Some(bytes) = lit.as_bytes() else {
            all_str_eq = false;
            break;
        };
        if string_lits.contains(&bytes) {
            return false;
        }
        string_lits.push(bytes);
    }
    if all_str_eq && string_lits.len() == arms.len() {
        return true;
    }

    // Rule 2: pairwise non-overlapping numeric intervals on `col`.
    #[derive(Clone, Copy)]
    struct NumInterval {
        lo: f64,
        lo_inc: bool,
        hi: f64,
        hi_inc: bool,
    }
    fn lit_as_f64(v: &Value) -> Option<f64> {
        const MAX_EXACT_INT: u64 = 1u64 << 53;
        let f = match *v {
            Value::Float64(x) => x,
            Value::Int64(x) if x.unsigned_abs() <= MAX_EXACT_INT => x as f64,
            Value::UInt64(x) if x <= MAX_EXACT_INT => x as f64,
            _ => return None,
        };
        f.is_finite().then_some(f)
    }
    fn intersect(a: NumInterval, b: NumInterval) -> NumInterval {
        let (lo, lo_inc) = if a.lo > b.lo {
            (a.lo, a.lo_inc)
        } else if b.lo > a.lo {
            (b.lo, b.lo_inc)
        } else {
            (a.lo, a.lo_inc && b.lo_inc)
        };
        let (hi, hi_inc) = if a.hi < b.hi {
            (a.hi, a.hi_inc)
        } else if b.hi < a.hi {
            (b.hi, b.hi_inc)
        } else {
            (a.hi, a.hi_inc && b.hi_inc)
        };
        NumInterval {
            lo,
            lo_inc,
            hi,
            hi_inc,
        }
    }
    fn extract_interval(expr: &EvalExpr, col: usize) -> Option<NumInterval> {
        match expr {
            EvalExpr::And(a, b) => Some(intersect(
                extract_interval(a, col)?,
                extract_interval(b, col)?,
            )),
            EvalExpr::Between {
                negated: false,
                subject,
                low,
                high,
                ge,
                le,
            } => {
                let (EvalExpr::Column(r), EvalExpr::Literal(lo), EvalExpr::Literal(hi)) =
                    (subject.as_ref(), low.as_ref(), high.as_ref())
                else {
                    return None;
                };
                if *r != col
                    || !ge
                        .arg_types()
                        .iter()
                        .chain(le.arg_types())
                        .all(|t| t.remove_nullable().number_size().is_some())
                {
                    return None;
                }
                Some(NumInterval {
                    lo: lit_as_f64(lo)?,
                    lo_inc: true,
                    hi: lit_as_f64(hi)?,
                    hi_inc: true,
                })
            }
            EvalExpr::Compare {
                op,
                null_safe: false,
                left,
                right,
                call,
            } => {
                let (r, lit, eff_op) = match (left.as_ref(), right.as_ref()) {
                    (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, *op),
                    (EvalExpr::Literal(l), EvalExpr::Column(r)) => {
                        let flipped = match *op {
                            ComparisonOp::Less => ComparisonOp::Greater,
                            ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                            ComparisonOp::Greater => ComparisonOp::Less,
                            ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
                            other => other,
                        };
                        (*r, l, flipped)
                    }
                    _ => return None,
                };
                if r != col
                    || !call
                        .arg_types()
                        .iter()
                        .all(|t| t.remove_nullable().number_size().is_some())
                {
                    return None;
                }
                let t = lit_as_f64(lit)?;
                Some(match eff_op {
                    ComparisonOp::Less => NumInterval {
                        lo: f64::NEG_INFINITY,
                        lo_inc: false,
                        hi: t,
                        hi_inc: false,
                    },
                    ComparisonOp::LessOrEquals => NumInterval {
                        lo: f64::NEG_INFINITY,
                        lo_inc: false,
                        hi: t,
                        hi_inc: true,
                    },
                    ComparisonOp::Greater => NumInterval {
                        lo: t,
                        lo_inc: false,
                        hi: f64::INFINITY,
                        hi_inc: false,
                    },
                    ComparisonOp::GreaterOrEquals => NumInterval {
                        lo: t,
                        lo_inc: true,
                        hi: f64::INFINITY,
                        hi_inc: false,
                    },
                    ComparisonOp::Equals => NumInterval {
                        lo: t,
                        lo_inc: true,
                        hi: t,
                        hi_inc: true,
                    },
                    ComparisonOp::NotEquals => return None,
                })
            }
            _ => None,
        }
    }
    let mut intervals = Vec::with_capacity(arms.len());
    for arm in arms {
        let Some(iv) = extract_interval(arm, col) else {
            return false;
        };
        intervals.push(iv);
    }
    for i in 0..intervals.len() {
        for j in (i + 1)..intervals.len() {
            let (a, b) = (intervals[i], intervals[j]);
            let a_before_b = a.hi < b.lo || (a.hi == b.lo && !(a.hi_inc && b.lo_inc));
            let b_before_a = b.hi < a.lo || (b.hi == a.lo && !(b.hi_inc && a.lo_inc));
            if !a_before_b && !b_before_a {
                return false;
            }
        }
    }
    true
}

/**
 * Execute a shared-scan `UNION DISTINCT` / `INTERSECT DISTINCT` / `EXCEPT DISTINCT`
 * feeding an order-insensitive `Aggregate` directly inside `run_scan_workers`.
 *
 * Eliminates the single-threaded `Top::Rows` read-ahead exchange (which buffered 14–19 MiB
 * of intermediate blocks) and merges tiny thread-local `DistinctKeys` bitsets in parallel,
 * streaming the exact distinct `UInt64` keys in 8192-row blocks directly to `Aggregate`.
 */
pub(super) fn try_block_shared_set_input<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    use coordinator_plan::PlanNode;

    if a.phase != coordinator_plan::AggregatePhase::Single {
        return Ok(None);
    }
    if a.aggregates.iter().any(|call| {
        !call.order_by.is_empty()
            || !call.func.merges_in_any_order_with_params(
                &call.params,
                &call.arg_types,
                call.arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary),
            )
    }) {
        return Ok(None);
    }
    let inner = match a.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::SetOp(set) = inner else {
        return Ok(None);
    };
    if !matches!(
        set.op,
        SetOpKind::UnionDistinct | SetOpKind::IntersectDistinct | SetOpKind::ExceptDistinct
    ) {
        return Ok(None);
    }
    let Some((scan_plan, split)) = &set.shared_input else {
        return Ok(None);
    };
    let project_node = match scan_plan.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::Project {
        input: leaf,
        exprs,
        types,
    } = project_node
    else {
        return Ok(None);
    };
    if exprs.len() != types.len()
        || *split <= 1
        || *split >= exprs.len()
        || !matches!(
            leaf.as_ref(),
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_)
        )
        || !exprs.iter().all(coordinator_plan::runs_anywhere)
    {
        return Ok(None);
    }
    Ok(Some(Box::new(ParallelSharedSetCursor {
        leaf: leaf.as_ref(),
        exprs: exprs.as_slice(),
        types: types.as_slice(),
        split: *split,
        op: set.op.clone(),
        env,
        schema: Arc::new(BlockSchema::new(vec![DataType::UInt64])),
        state: None,
    })))
}

struct ParallelSharedSetState {
    left: DistinctKeys,
    right: DistinctKeys,
    word_idx: usize,
    overflow_keys: Vec<u64>,
    overflow_pos: usize,
    _held: Reservation,
}

struct ParallelSharedSetCursor<'e> {
    leaf: &'e coordinator_plan::PlanNode,
    exprs: &'e [coordinator_expr::EvalExpr],
    types: &'e [DataType],
    split: usize,
    op: SetOpKind,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    state: Option<ParallelSharedSetState>,
}

impl<'e> ParallelSharedSetCursor<'e> {
    fn ensure_built(&mut self, rt: &mut Runtime) -> Result<&mut ParallelSharedSetState> {
        if self.state.is_none() {
            let exprs: Arc<[coordinator_expr::EvalExpr]> = Arc::from(self.exprs.to_vec());
            let types: Arc<[DataType]> = Arc::from(self.types.to_vec());
            let split = self.split;
            let memory = rt.memory().clone();
            let make_state = {
                let memory = memory.clone();
                move || {
                    Ok((
                        DistinctKeys::new(&[DataType::UInt64]),
                        DistinctKeys::new(&[DataType::UInt64]),
                        Reservation::batched(&memory),
                        Vec::<Value>::new(),
                    ))
                }
            };
            fn ingest_shared_set_block<C: coordinator_expr::EvalContext>(
                state: &mut (DistinctKeys, DistinctKeys, Reservation, Vec<Value>),
                block: &Block,
                exprs: &[coordinator_expr::EvalExpr],
                types: &[DataType],
                split: usize,
                ctx: &mut C,
            ) -> Result<()> {
                let (left, right, held, scratch) = state;
                let rows = block.rows();
                let mut start = 0;
                while start < rows {
                    let end = (start + 8192).min(rows);
                    let slice = if start == 0 && end == rows {
                        block.clone()
                    } else {
                        block.slice(start..end)?
                    };
                    let keys =
                        super::block::eval_typed_with(&exprs[0], &types[0], &slice, ctx, scratch)?;
                    let mut preds = Vec::with_capacity(exprs.len() - 1);
                    for i in 1..exprs.len() {
                        preds.push(Some(super::block::eval_typed_with(
                            &exprs[i], &types[i], &slice, ctx, scratch,
                        )?));
                    }
                    let (left_preds, right_preds) = preds.split_at(split - 1);
                    SetMask::visit_keys(&keys, left_preds, |_, key| {
                        left.insert_unsigned(key, held).map(|_| ())
                    })?;
                    SetMask::visit_keys(&keys, right_preds, |_, key| {
                        right.insert_unsigned(key, held).map(|_| ())
                    })?;
                    start = end;
                }
                Ok(())
            }
            let partials = if let Some(worker_states) =
                super::parallel::run_scan_workers(self.leaf, self.env, rt, make_state.clone(), {
                    let exprs = Arc::clone(&exprs);
                    let types = Arc::clone(&types);
                    move |state: &mut (DistinctKeys, DistinctKeys, Reservation, Vec<Value>),
                          block: Block,
                          _base_first: u128,
                          ctx: &mut super::parallel::WorkerCtx<'_>| {
                        ingest_shared_set_block(state, &block, &exprs, &types, split, ctx)
                    }
                })? {
                worker_states
            } else {
                let mut state = make_state()?;
                if let Some(mut cursor) = super::block::build(self.leaf, self.env, &[])? {
                    while let Some(block) = cursor.next_block(rt)? {
                        rt.check_deadline()?;
                        let mut ctx = crate::context::EvalCtx {
                            rt,
                            env: self.env,
                            outer: &[],
                        };
                        ingest_shared_set_block(
                            &mut state, &block, &exprs, &types, split, &mut ctx,
                        )?;
                    }
                }
                vec![state]
            };
            let mut left = DistinctKeys::new(&[DataType::UInt64]);
            let mut right = DistinctKeys::new(&[DataType::UInt64]);
            let mut merged_held = Reservation::batched(rt.memory());
            for (p_left, p_right, mut p_held, _) in partials {
                p_held.settle();
                left.union_unsigned(p_left);
                right.union_unsigned(p_right);
                drop(p_held);
            }
            let (lw, lo) = left.unsigned_parts();
            let (rw, ro) = right.unsigned_parts();
            let bitset_bytes = ((lw.len() + rw.len()) * size_of::<u64>()
                + (lo.len() + ro.len()) * (size_of::<u64>() + 2))
                as u64;
            merged_held.grow(bitset_bytes)?;
            let mut overflow_keys = Vec::new();
            match self.op {
                SetOpKind::UnionDistinct => {
                    overflow_keys.extend(lo.iter().copied());
                    overflow_keys.extend(ro.iter().filter(|k| !lo.contains(*k)).copied());
                }
                SetOpKind::IntersectDistinct => {
                    overflow_keys.extend(lo.iter().filter(|k| ro.contains(*k)).copied());
                }
                SetOpKind::ExceptDistinct => {
                    overflow_keys.extend(lo.iter().filter(|k| !ro.contains(*k)).copied());
                }
                _ => unreachable!("shared set requires a distinct set operation"),
            }
            if !overflow_keys.is_empty() {
                merged_held.grow((overflow_keys.len() * size_of::<u64>()) as u64)?;
            }
            self.state = Some(ParallelSharedSetState {
                left,
                right,
                word_idx: 0,
                overflow_keys,
                overflow_pos: 0,
                _held: merged_held,
            });
        }
        self.state.as_mut().ok_or_else(|| {
            coordinator_types::Error::internal("shared set state missing after build")
        })
    }
}

impl BlockCursor for ParallelSharedSetCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let op = self.op.clone();
        let state = self.ensure_built(rt)?;
        let both = state.left.unsigned_overlap(&state.right);
        Ok(match op {
            SetOpKind::IntersectDistinct => both,
            SetOpKind::ExceptDistinct => state.left.unsigned_cardinality() - both,
            SetOpKind::UnionDistinct => {
                state.left.unsigned_cardinality() - both + state.right.unsigned_cardinality()
            }
            _ => unreachable!("shared set requires a distinct set operation"),
        })
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let op = self.op.clone();
        let schema = self.schema.clone();
        let state = self.ensure_built(rt)?;
        let (lw, _) = state.left.unsigned_parts();
        let (rw, _) = state.right.unsigned_parts();
        let max_words = match op {
            SetOpKind::UnionDistinct => lw.len().max(rw.len()),
            SetOpKind::IntersectDistinct => lw.len().min(rw.len()),
            SetOpKind::ExceptDistinct => lw.len(),
            _ => unreachable!(),
        };
        let mut out = Vec::with_capacity(8192);
        while state.word_idx < max_words && out.len() + 64 <= 8192 {
            let l = lw.get(state.word_idx).copied().unwrap_or(0);
            let r = rw.get(state.word_idx).copied().unwrap_or(0);
            let mut w = match op {
                SetOpKind::UnionDistinct => l | r,
                SetOpKind::IntersectDistinct => l & r,
                SetOpKind::ExceptDistinct => l & !r,
                _ => unreachable!(),
            };
            let base = (state.word_idx as u64) * 64;
            while w != 0 {
                out.push(base + w.trailing_zeros() as u64);
                w &= w - 1;
            }
            state.word_idx += 1;
        }
        while state.overflow_pos < state.overflow_keys.len() && out.len() < 8192 {
            out.push(state.overflow_keys[state.overflow_pos]);
            state.overflow_pos += 1;
        }
        if out.is_empty() {
            return Ok(None);
        }
        let rows = out.len();
        Block::new(
            schema,
            vec![Some(Column::new(Arc::new(ColumnBuffer::from_u64(out))))],
            rows,
        )
        .map(Some)
    }
}

/**
 * Parallel aggregation directly over `UNION ALL` arms, eliminating single-threaded
 * read-ahead buffering and fusing same-table arms into a single parallel scan pass.
 */
pub(super) fn try_block_union_all_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    use coordinator_plan::{AggregatePhase, PlanNode};

    if a.phase != AggregatePhase::Single || !a.grouping_sets.is_empty() {
        return Ok(None);
    }
    let inner = match a.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::SetOp(set) = inner else {
        return Ok(None);
    };
    if !matches!(set.op, SetOpKind::UnionAll) || set.shared_input.is_some() {
        return Ok(None);
    }
    let is_ungrouped = a.group_by.is_empty();
    let valid_grouping = if is_ungrouped {
        a.aggregates
            .iter()
            .all(|call| call.order_by.is_empty() && !call.distinct)
    } else {
        a.group_collations.iter().all(|c| *c == Collation::Binary)
            && super::aggregate::dense_grouping(a)
    };
    if !valid_grouping {
        return Ok(None);
    }
    let mut ordered_merge = false;
    if a.group_by
        .iter()
        .chain(
            a.aggregates
                .iter()
                .flat_map(|c| c.args.iter().chain(c.filter.iter())),
        )
        .any(|e| !coordinator_plan::runs_anywhere(e))
        || a.aggregates.iter().any(|call| {
            if call.distinct || !call.order_by.is_empty() {
                return true;
            }
            let collation = call
                .arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary);
            if call
                .func
                .merges_in_any_order_with_params(&call.params, &call.arg_types, collation)
            {
                false
            } else if call.func.merges_in_order_with_params(
                &call.params,
                &call.arg_types,
                collation,
            ) {
                ordered_merge = true;
                false
            } else {
                true
            }
        })
    {
        return Ok(None);
    }
    let mut arms = Vec::new();
    collect_union_all_arms(inner, &mut arms);
    if arms.len() < 2 {
        return Ok(None);
    }
    let shared = try_build_shared_union_scan(&arms, !ordered_merge);
    let mut arm_cursors: Vec<Option<Box<dyn BlockCursor + 'e>>> = Vec::new();
    if shared.is_none() {
        arm_cursors.reserve(arms.len());
        for &arm in &arms {
            let mut leaf = arm;
            let direct_scan = loop {
                match leaf {
                    PlanNode::Parallel { input }
                    | PlanNode::Filter { input, .. }
                    | PlanNode::Project { input, .. } => leaf = input,
                    PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => break true,
                    _ => break false,
                }
            };
            if direct_scan {
                arm_cursors.push(None);
            } else {
                let Some(cursor) = super::block::build(arm, env, &[])? else {
                    return Ok(None);
                };
                arm_cursors.push(Some(cursor));
            }
        }
    }
    let schema = Arc::new(BlockSchema::new(
        a.group_types
            .iter()
            .cloned()
            .chain(a.aggregates.iter().map(|c| c.bound.return_type.clone()))
            .collect::<Vec<_>>(),
    ));
    Ok(Some(Box::new(UnionAllAggregateCursor {
        a,
        env,
        arms,
        arm_cursors,
        shared,
        is_ungrouped,
        ordered_merge,
        schema,
        output: None,
        done: false,
    })))
}

struct UnionAllAggregateCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
    arms: Vec<&'e coordinator_plan::PlanNode>,
    arm_cursors: Vec<Option<Box<dyn BlockCursor + 'e>>>,
    shared: Option<(coordinator_plan::PlanNode, Vec<SharedUnionArm>)>,
    is_ungrouped: bool,
    ordered_merge: bool,
    schema: Arc<BlockSchema>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> UnionAllAggregateCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let memory = rt.memory().clone();
        let a_owned = Arc::new(self.a.clone());
        let empty_dict = vec![Row::new()];
        let is_ungrouped = self.is_ungrouped;
        let make_state = {
            let a = Arc::clone(&a_owned);
            let memory = memory.clone();
            let empty_dict = empty_dict.clone();
            move || -> Result<(super::aggregate::DenseGroups, Vec<Value>)> {
                let groups = if is_ungrouped {
                    super::aggregate::DenseGroups::from_dictionary(&a, &empty_dict, &memory)?
                } else {
                    super::aggregate::DenseGroups::new(&a, &memory)
                };
                Ok((groups, Vec::new()))
            }
        };

        let ordered_merge = self.ordered_merge;
        let mut partials = Vec::new();
        if let Some((scan_node, specs)) = self.shared.take() {
            let specs = Arc::new(specs);
            if ordered_merge {
                // Keep one partial state per arm per worker and merge in arm-major,
                // worker-order so `UNION ALL` arm boundaries and scan order are preserved
                // exactly for order-sensitive aggregates (`min`, `max`, `argMin`, `argMax`).
                let arm_count = specs.len();
                let make_arm_states = {
                    let make_state = make_state.clone();
                    move || -> Result<(Vec<super::aggregate::DenseGroups>, Vec<Value>)> {
                        let mut per_arm = Vec::with_capacity(arm_count);
                        for _ in 0..arm_count {
                            per_arm.push(make_state()?.0);
                        }
                        Ok((per_arm, Vec::new()))
                    }
                };
                let step_shared_ordered = {
                    let a = Arc::clone(&a_owned);
                    let specs = Arc::clone(&specs);
                    move |(arm_groups, scratch): &mut (
                        Vec<super::aggregate::DenseGroups>,
                        Vec<Value>,
                    ),
                          block: Block,
                          base_first: u128,
                          ctx: &mut super::parallel::WorkerCtx<'_>| {
                        if block.rows() == 0 {
                            return Ok(());
                        }
                        let mut ids_buf = Vec::new();
                        for (arm_idx, arm) in specs.iter().enumerate() {
                            let filtered_block = if let Some(pred) = &arm.predicate {
                                let fb = super::block::filtered(&block, pred, ctx)?;
                                if fb.is_empty() {
                                    continue;
                                }
                                fb
                            } else {
                                block.clone()
                            };
                            let mut cols = Vec::with_capacity(arm.exprs.len());
                            for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                                cols.push(Some(super::block::eval_typed_with(
                                    expr,
                                    ty,
                                    &filtered_block,
                                    ctx,
                                    scratch,
                                )?));
                            }
                            let arm_block =
                                Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                            let arm_first = ((arm_idx as u128) << 96) | base_first;
                            let groups = &mut arm_groups[arm_idx];
                            if is_ungrouped {
                                groups.note_group_first(0, arm_first);
                                ids_buf.clear();
                                ids_buf.resize(arm_block.rows(), 0u32);
                                groups.ingest_group_ids(&a, ctx, &arm_block, &ids_buf, scratch)?;
                            } else {
                                let created = groups.ingest_block(&a, ctx, &arm_block, scratch)?;
                                groups.extend_first(
                                    created.into_iter().map(|row| arm_first + row as u128),
                                );
                            }
                        }
                        Ok(())
                    }
                };
                if let Some(worker_states) = super::parallel::run_scan_workers_ordered(
                    &scan_node,
                    self.env,
                    rt,
                    make_arm_states.clone(),
                    step_shared_ordered,
                )? {
                    let mut per_worker: Vec<Vec<Option<super::aggregate::DenseGroups>>> =
                        worker_states
                            .into_iter()
                            .map(|(gs, _)| gs.into_iter().map(Some).collect())
                            .collect();
                    for arm_idx in 0..arm_count {
                        for worker in &mut per_worker {
                            if let Some(groups) = worker[arm_idx].take() {
                                partials.push(groups);
                            }
                        }
                    }
                } else if let Some(mut cursor) = super::block::build(&scan_node, self.env, &[])? {
                    let (mut arm_groups, mut scratch) = make_arm_states()?;
                    let mut ids_buf = Vec::new();
                    let mut seq = 0u128;
                    while let Some(block) = cursor.next_block(rt)? {
                        rt.check_deadline()?;
                        if block.rows() == 0 {
                            continue;
                        }
                        let mut ctx = crate::context::EvalCtx {
                            rt,
                            env: self.env,
                            outer: &[],
                        };
                        for (arm_idx, arm) in specs.iter().enumerate() {
                            let filtered_block = if let Some(pred) = &arm.predicate {
                                let fb = super::block::filtered(&block, pred, &mut ctx)?;
                                if fb.is_empty() {
                                    continue;
                                }
                                fb
                            } else {
                                block.clone()
                            };
                            let mut cols = Vec::with_capacity(arm.exprs.len());
                            for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                                cols.push(Some(super::block::eval_typed_with(
                                    expr,
                                    ty,
                                    &filtered_block,
                                    &mut ctx,
                                    &mut scratch,
                                )?));
                            }
                            let arm_block =
                                Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                            let arm_first = ((arm_idx as u128) << 96) | (seq << 32);
                            let groups = &mut arm_groups[arm_idx];
                            if is_ungrouped {
                                groups.note_group_first(0, arm_first);
                                ids_buf.clear();
                                ids_buf.resize(arm_block.rows(), 0u32);
                                groups.ingest_group_ids(
                                    &a_owned,
                                    &mut ctx,
                                    &arm_block,
                                    &ids_buf,
                                    &mut scratch,
                                )?;
                            } else {
                                let created = groups.ingest_block(
                                    &a_owned,
                                    &mut ctx,
                                    &arm_block,
                                    &mut scratch,
                                )?;
                                groups.extend_first(
                                    created.into_iter().map(|row| arm_first + row as u128),
                                );
                            }
                        }
                        seq += 1;
                    }
                    partials.extend(arm_groups);
                }
            } else {
                let step_shared = {
                    let a = Arc::clone(&a_owned);
                    let specs = Arc::clone(&specs);
                    move |(groups, scratch): &mut (super::aggregate::DenseGroups, Vec<Value>),
                          block: Block,
                          base_first: u128,
                          ctx: &mut super::parallel::WorkerCtx<'_>| {
                        if block.rows() == 0 {
                            return Ok(());
                        }
                        let mut ids_buf = Vec::new();
                        for (arm_idx, arm) in specs.iter().enumerate() {
                            let filtered_block = if let Some(pred) = &arm.predicate {
                                let fb = super::block::filtered(&block, pred, ctx)?;
                                if fb.is_empty() {
                                    continue;
                                }
                                fb
                            } else {
                                block.clone()
                            };
                            let mut cols = Vec::with_capacity(arm.exprs.len());
                            for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                                cols.push(Some(super::block::eval_typed_with(
                                    expr,
                                    ty,
                                    &filtered_block,
                                    ctx,
                                    scratch,
                                )?));
                            }
                            let arm_block =
                                Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                            let arm_first = ((arm_idx as u128) << 96) | base_first;
                            if is_ungrouped {
                                groups.note_group_first(0, arm_first);
                                ids_buf.clear();
                                ids_buf.resize(arm_block.rows(), 0u32);
                                groups.ingest_group_ids(&a, ctx, &arm_block, &ids_buf, scratch)?;
                            } else {
                                let created = groups.ingest_block(&a, ctx, &arm_block, scratch)?;
                                groups.extend_first(
                                    created.into_iter().map(|row| arm_first + row as u128),
                                );
                            }
                        }
                        Ok(())
                    }
                };
                if let Some(worker_states) = super::parallel::run_scan_workers(
                    &scan_node,
                    self.env,
                    rt,
                    make_state.clone(),
                    step_shared,
                )? {
                    for (groups, _) in worker_states {
                        partials.push(groups);
                    }
                } else if let Some(mut cursor) = super::block::build(&scan_node, self.env, &[])? {
                    let (mut groups, mut scratch) = make_state()?;
                    let mut ids_buf = Vec::new();
                    let mut seq = 0u128;
                    while let Some(block) = cursor.next_block(rt)? {
                        rt.check_deadline()?;
                        if block.rows() == 0 {
                            continue;
                        }
                        let mut ctx = crate::context::EvalCtx {
                            rt,
                            env: self.env,
                            outer: &[],
                        };
                        for (arm_idx, arm) in specs.iter().enumerate() {
                            let filtered_block = if let Some(pred) = &arm.predicate {
                                let fb = super::block::filtered(&block, pred, &mut ctx)?;
                                if fb.is_empty() {
                                    continue;
                                }
                                fb
                            } else {
                                block.clone()
                            };
                            let mut cols = Vec::with_capacity(arm.exprs.len());
                            for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                                cols.push(Some(super::block::eval_typed_with(
                                    expr,
                                    ty,
                                    &filtered_block,
                                    &mut ctx,
                                    &mut scratch,
                                )?));
                            }
                            let arm_block =
                                Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                            let arm_first = ((arm_idx as u128) << 96) | (seq << 32);
                            if is_ungrouped {
                                groups.note_group_first(0, arm_first);
                                ids_buf.clear();
                                ids_buf.resize(arm_block.rows(), 0u32);
                                groups.ingest_group_ids(
                                    &a_owned,
                                    &mut ctx,
                                    &arm_block,
                                    &ids_buf,
                                    &mut scratch,
                                )?;
                            } else {
                                let created = groups.ingest_block(
                                    &a_owned,
                                    &mut ctx,
                                    &arm_block,
                                    &mut scratch,
                                )?;
                                groups.extend_first(
                                    created.into_iter().map(|row| arm_first + row as u128),
                                );
                            }
                        }
                        seq += 1;
                    }
                    partials.push(groups);
                }
            }
        } else {
            for (arm_idx, &arm) in self.arms.iter().enumerate() {
                let arm_base = (arm_idx as u128) << 96;
                let step_arm = {
                    let a = Arc::clone(&a_owned);
                    move |(groups, scratch): &mut (super::aggregate::DenseGroups, Vec<Value>),
                          block: Block,
                          base_first: u128,
                          ctx: &mut super::parallel::WorkerCtx<'_>| {
                        if block.rows() == 0 {
                            return Ok(());
                        }
                        let first = arm_base | base_first;
                        if is_ungrouped {
                            groups.note_group_first(0, first);
                            let ids = vec![0u32; block.rows()];
                            groups.ingest_group_ids(&a, ctx, &block, &ids, scratch)?;
                        } else {
                            let created = groups.ingest_block(&a, ctx, &block, scratch)?;
                            groups.extend_first(created.into_iter().map(|row| first + row as u128));
                        }
                        Ok(())
                    }
                };
                let worker_states = if ordered_merge {
                    super::parallel::run_scan_workers_ordered(
                        arm,
                        self.env,
                        rt,
                        make_state.clone(),
                        step_arm,
                    )?
                } else {
                    super::parallel::run_scan_workers(
                        arm,
                        self.env,
                        rt,
                        make_state.clone(),
                        step_arm,
                    )?
                };
                if let Some(worker_states) = worker_states {
                    for (groups, _) in worker_states {
                        partials.push(groups);
                    }
                } else {
                    let cursor = match self.arm_cursors.get_mut(arm_idx).and_then(Option::take) {
                        Some(cursor) => Some(cursor),
                        None => super::block::build(arm, self.env, &[])?,
                    };
                    if let Some(mut cursor) = cursor {
                        let (mut groups, mut scratch) = make_state()?;
                        let mut ids_buf = Vec::new();
                        let mut seq = 0u128;
                        while let Some(block) = cursor.next_block(rt)? {
                            rt.check_deadline()?;
                            if block.rows() == 0 {
                                continue;
                            }
                            let mut ctx = crate::context::EvalCtx {
                                rt,
                                env: self.env,
                                outer: &[],
                            };
                            let first = arm_base | (seq << 32);
                            seq += 1;
                            if is_ungrouped {
                                groups.note_group_first(0, first);
                                ids_buf.clear();
                                ids_buf.resize(block.rows(), 0u32);
                                groups.ingest_group_ids(
                                    &a_owned,
                                    &mut ctx,
                                    &block,
                                    &ids_buf,
                                    &mut scratch,
                                )?;
                            } else {
                                let created = groups.ingest_block(
                                    &a_owned,
                                    &mut ctx,
                                    &block,
                                    &mut scratch,
                                )?;
                                groups.extend_first(
                                    created.into_iter().map(|row| first + row as u128),
                                );
                            }
                        }
                        partials.push(groups);
                    }
                }
            }
        }

        if is_ungrouped {
            if partials.is_empty() {
                partials.push(make_state()?.0);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(self.a, &empty_dict, partials, self.env, rt)
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for UnionAllAggregateCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let next = self
            .output
            .as_mut()
            .ok_or_else(|| {
                coordinator_types::Error::internal("union-all aggregate output missing")
            })?
            .next_block(rt, Arc::clone(&self.schema))?;
        self.done = next.is_none();
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{PlanNode, SortingKeyScan};
    use coordinator_types::{ArgType, CompareSource, ComparisonOp, DatabaseId};

    fn str_eq(col: usize, lit: &str) -> EvalExpr {
        let call = CompareSource::dispatch(
            ComparisonOp::Equals,
            Collation::Binary,
            ArgType::column(&DataType::String),
            ArgType::column(&DataType::String),
        )
        .unwrap();
        EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::new(call),
            left: Box::new(EvalExpr::Column(col)),
            right: Box::new(EvalExpr::Literal(Value::string(lit))),
        }
    }

    fn arm_node(prewhere: EvalExpr) -> PlanNode {
        PlanNode::Project {
            input: Box::new(PlanNode::SortingKeyScan(SortingKeyScan {
                table: "t".into(),
                db: DatabaseId::DEFAULT,
                column_count: 2,
                columns: Some(vec![0, 1]),
                null_maps: Vec::new(),
                lengths: Vec::new(),
                prewhere: Some(prewhere),
                key: Vec::new(),
                projection_keys: Vec::new(),
                aggregate_projection: None,
                indexes: Vec::new(),
                partition_filter: Vec::new(),
                text: None,
                vector: None,
                qbit: None,
                source: None,
                include_row_locator: false,
                runtime_filters: Vec::new(),
                final_merge: false,
            })),
            exprs: vec![EvalExpr::Column(1)],
            types: vec![DataType::Int64],
        }
    }

    #[test]
    fn shared_union_scan_keeps_arm_boundaries_when_collapse_disallowed() {
        let arm_b = arm_node(str_eq(0, "b"));
        let arm_a = arm_node(str_eq(0, "a"));
        let arms = [&arm_b, &arm_a];

        let (_, ordered_specs) = try_build_shared_union_scan(&arms, false).unwrap();
        assert_eq!(ordered_specs.len(), 2);
        assert!(ordered_specs[0].predicate.is_some());
        assert!(ordered_specs[1].predicate.is_some());

        let (_, unordered_specs) = try_build_shared_union_scan(&arms, true).unwrap();
        assert_eq!(unordered_specs.len(), 1);
        assert!(unordered_specs[0].predicate.is_none());
    }

    #[test]
    fn disjoint_between_rejects_non_native_decimal_types() {
        let dec = DataType::decimal(9, 2).unwrap();
        let make_between = |bound_ty: &DataType, lo: Value, hi: Value| {
            let ge = CompareSource::dispatch(
                ComparisonOp::GreaterOrEquals,
                Collation::Binary,
                ArgType::column(&dec),
                ArgType::column(bound_ty),
            )
            .unwrap();
            let le = CompareSource::dispatch(
                ComparisonOp::LessOrEquals,
                Collation::Binary,
                ArgType::column(&dec),
                ArgType::column(bound_ty),
            )
            .unwrap();
            EvalExpr::Between {
                negated: false,
                subject: Box::new(EvalExpr::Column(0)),
                low: Box::new(EvalExpr::Literal(lo)),
                high: Box::new(EvalExpr::Literal(hi)),
                ge: Arc::new(ge),
                le: Arc::new(le),
            }
        };
        // Both represent [1.00, 2.00] in Decimal(9, 2), stored as Int64(100..200) vs UInt64(1..2).
        let arm0 = make_between(&dec, Value::Int64(100), Value::Int64(200));
        let arm1 = make_between(&DataType::UInt8, Value::UInt64(1), Value::UInt64(2));
        assert!(!prewhere_arms_are_pairwise_disjoint(0, &[arm0, arm1]));
    }
}
