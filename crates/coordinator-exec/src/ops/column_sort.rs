use std::cmp::Ordering;
use std::sync::{Arc, mpsc};

use coordinator_columns::{
    Block, BlockSchema, Column, ColumnBuffer, ColumnView, OffsetsView, RowSelection,
};
use coordinator_expr::{EvalExpr, SortKey, eval_block};
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, NullOrder, Result, Row, value_bytes,
};
use hashbrown::HashMap;

/** Output chunk size emitted by `ColumnSort` to avoid monolithic >32-bit blocks and 2x peak RAM. */
const SORT_OUTPUT_BLOCK_ROWS: usize = 65_536;

/** Minimum row count before `ColumnSort` fans out packed numeric sorting across worker threads. */
const PARALLEL_SORT_MIN_ROWS: usize = 32_768;

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::keys::{BlockKey, compare_key_lists};
use crate::memory::Reservation;
use crate::ops::sort::{SortBuffer, SortedRuns};
use crate::ops::sortkey::{
    KeySlice, compare_column_block_keys, compare_dense_block_keys, compare_dense_block_positions,
    dense_key_slices,
};
use crate::runtime::Runtime;
use crate::worker::WorkerPool;
use coordinator_system::QueryStatus;

pub(crate) fn block_sort<'e>(
    env: Env<'e>,
    input_types: &'e [DataType],
    keys: &'e [SortKey],
    retain: Option<usize>,
    with_ties: bool,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(ColumnSort {
        env,
        input_types,
        keys,
        retain,
        with_ties,
        input: Some(input),
        arena: Vec::new(),
        sorted: SortResult::Empty,
        emit_schema: None,
        emit_pos: 0,
        built: false,
        merged: None,
        held: None,
        done: false,
    })
}

/**
 * Build an unbounded [`ColumnSort`] directly from pre-compacted blocks in scan order.
 *
 * Used by parallel `Top::Sort` when `retain` is `None` and external spilling is disabled so
 * workers stay fully columnar and sort via parallel packed numeric keys instead of row-based
 * `SortBuffer` / `SortedRuns`.
 */
pub(super) fn block_sort_from_blocks<'e>(
    env: Env<'e>,
    input_types: &'e [DataType],
    keys: &'e [SortKey],
    blocks: Vec<Block>,
    held: Reservation,
    rt: &mut Runtime,
) -> Result<Box<dyn BlockCursor + 'e>> {
    let mut sort = ColumnSort {
        env,
        input_types,
        keys,
        retain: None,
        with_ties: false,
        input: None,
        arena: Vec::new(),
        sorted: SortResult::Empty,
        emit_schema: None,
        emit_pos: 0,
        built: false,
        merged: None,
        held: None,
        done: false,
    };
    sort.sort_collected_blocks(blocks, held, rt)?;
    Ok(Box::new(sort))
}

/**
 * Explicit output representation of [`ColumnSort`]:
 * - `Indices`: unbounded dense-key sort stores 8-byte `(block, row)` coordinates referencing
 *   blocks in `arena` directly, avoiding per-row `SortItem` and cloned string/key buffers.
 * - `Items`: bounded Top-N sort or fallback full sort over non-dense/nullable key columns.
 */
enum SortResult<'e> {
    Empty,
    Indices(Vec<(u32, u32)>),
    Items(Vec<SortItem<'e>>),
}

impl SortResult<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Indices(v) => v.len(),
            Self::Items(v) => v.len(),
        }
    }

    fn clear(&mut self) {
        *self = Self::Empty;
    }
}

struct SortItem<'k> {
    keys: Vec<BlockKey>,
    encoded: Option<[u64; 3]>,
    block: u32,
    row: u32,
    seq: u128,
    sort_keys: &'k [SortKey],
    /**
     * The winner's own output row and column presence in bounded Top-N mode. Owning the row
     * lets the sort drop every input block instead of keeping the whole input in the arena.
     */
    owned: Option<(Row, Arc<[bool]>)>,
}

impl SortItem<'_> {
    fn bytes(&self) -> u64 {
        self.keys.iter().map(BlockKey::bytes).sum::<u64>()
            + size_of::<SortItem>() as u64
            + self
                .owned
                .as_ref()
                .map(|(row, _)| {
                    row.iter()
                        .map(|value| value_bytes(value) as u64)
                        .sum::<u64>()
                })
                .unwrap_or(0)
    }

    fn key_cmp(&self, other: &Self) -> Ordering {
        match (self.encoded, other.encoded) {
            (Some(left), Some(right)) => left.cmp(&right),
            _ => compare_key_lists(&self.keys, &other.keys, self.sort_keys),
        }
    }

    fn output_cmp(&self, other: &Self) -> Ordering {
        self.key_cmp(other).then(self.seq.cmp(&other.seq))
    }
}

impl Ord for SortItem<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.output_cmp(other)
    }
}
impl PartialOrd for SortItem<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for SortItem<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.output_cmp(other) == Ordering::Equal
    }
}
impl Eq for SortItem<'_> {}

struct ColumnSort<'e> {
    env: Env<'e>,
    input_types: &'e [DataType],
    keys: &'e [SortKey],
    retain: Option<usize>,
    with_ties: bool,
    input: Option<Box<dyn BlockCursor + 'e>>,
    arena: Vec<Block>,
    sorted: SortResult<'e>,
    emit_schema: Option<Arc<BlockSchema>>,
    emit_pos: usize,
    built: bool,
    merged: Option<SortedRuns<'e>>,
    held: Option<Reservation>,
    done: bool,
}

impl<'e> ColumnSort<'e> {
    /**
     * Evaluate all sort-key columns for `block`, cloning direct column references in O(1)
     * without copying any underlying buffer bytes. Also returns the allocated byte size of
     * newly computed (non-cloned) key columns for memory accounting.
     */
    fn eval_key_columns(&self, block: &Block, rt: &mut Runtime) -> Result<(Vec<Column>, u64)> {
        let mut key_columns = Vec::with_capacity(self.keys.len());
        let mut computed_bytes = 0u64;
        for key in self.keys {
            if let EvalExpr::Column(reg) = &key.expr {
                let col = block.column(*reg)?;
                if col.data_type() == &key.ty {
                    key_columns.push(col.clone());
                    continue;
                }
            }
            let col = eval_block(
                &key.expr,
                &key.ty,
                block,
                &mut EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                },
            )?;
            computed_bytes = computed_bytes.saturating_add(col.allocated_bytes());
            key_columns.push(col);
        }
        Ok((key_columns, computed_bytes))
    }

    /**
     * Unbounded full sort using compact 8-byte `(block, row)` indices over dense native key
     * columns (`String`, integers, floats) without allocating per-row `SortItem` or cloned
     * `BlockKey` buffers. Falls back to `SortItem` if any block has non-dense or nullable
     * sort-key columns.
     */
    fn build_unbounded(
        &mut self,
        mut input: Box<dyn BlockCursor + 'e>,
        rt: &mut Runtime,
    ) -> Result<()> {
        let mut held = Reservation::batched(rt.memory());
        let mut blocks = Vec::new();
        while let Some(raw_block) = input.next_block(rt)? {
            rt.check_deadline()?;
            if raw_block.rows() == 0 {
                continue;
            }
            let block = compact_sparse_block(raw_block)?;
            held.grow(block.allocated_bytes())?;
            blocks.push(block);
        }
        self.sort_collected_blocks(blocks, held, rt)
    }

    fn sort_collected_blocks(
        &mut self,
        blocks: Vec<Block>,
        mut held: Reservation,
        rt: &mut Runtime,
    ) -> Result<()> {
        let mut first_schema = None;
        let mut key_arena: Vec<Vec<Column>> = Vec::with_capacity(blocks.len());
        let mut key_held = Reservation::batched(rt.memory());
        let mut total_rows = 0usize;
        let mut all_dense = !self.keys.is_empty();
        for block in blocks {
            rt.check_deadline()?;
            if block.rows() == 0 {
                continue;
            }
            let _block_index = u32::try_from(self.arena.len()).map_err(|_| {
                Error::new(
                    ErrorCode::SqlLimitExceeded,
                    "In-memory sort exceeded maximum 32-bit block count; enable max_sort_memory spilling",
                )
            })?;
            let _block_rows = u32::try_from(block.rows()).map_err(|_| {
                Error::new(
                    ErrorCode::SqlLimitExceeded,
                    "In-memory sort block exceeded maximum 32-bit row count",
                )
            })?;
            if first_schema.is_none() {
                first_schema = Some(Arc::clone(block.schema()));
            }
            let (key_columns, computed_bytes) = self.eval_key_columns(&block, rt)?;
            if computed_bytes > 0 {
                key_held.grow(computed_bytes)?;
            }
            if all_dense && dense_key_slices(&key_columns).is_none() {
                all_dense = false;
            }
            total_rows += block.rows();
            key_arena.push(key_columns);
            self.arena.push(block);
        }
        let schema =
            first_schema.unwrap_or_else(|| Arc::new(BlockSchema::new(self.input_types.to_vec())));
        if total_rows == 0 {
            drop(key_arena);
            drop(key_held);
            held.settle();
            self.held = Some(held);
            self.sorted = SortResult::Empty;
            self.emit_schema = Some(schema);
            self.emit_pos = 0;
            self.built = true;
            return Ok(());
        }
        if all_dense {
            let index_bytes = (total_rows * size_of::<(u32, u32)>()) as u64;
            held.grow(index_bytes)?;
            let dense_blocks: Vec<Vec<_>> = key_arena
                .iter()
                .map(|cols| dense_key_slices(cols).expect("verified dense key slices"))
                .collect();
            let indices = if let Some(sorted) = sort_packed_numeric_keys(
                &dense_blocks,
                &self.arena,
                self.keys,
                total_rows,
                rt,
                &mut held,
            )? {
                sorted
            } else {
                let mut indices = Vec::with_capacity(total_rows);
                for (bi, block) in self.arena.iter().enumerate() {
                    rt.check_deadline()?;
                    let b = bi as u32;
                    for r in 0..block.rows() as u32 {
                        indices.push((b, r));
                    }
                }
                indices.sort_unstable_by(|&(b1, r1), &(b2, r2)| {
                    compare_dense_block_positions(
                        &dense_blocks[b1 as usize],
                        r1 as usize,
                        &dense_blocks[b2 as usize],
                        r2 as usize,
                        self.keys,
                    )
                    .then_with(|| (b1, r1).cmp(&(b2, r2)))
                });
                indices
            };
            drop(dense_blocks);
            drop(key_arena);
            drop(key_held);
            held.settle();
            self.held = Some(held);
            self.sorted = SortResult::Indices(indices);
            self.emit_schema = Some(schema);
            self.emit_pos = 0;
            self.built = true;
            return Ok(());
        }
        // Fallback for non-dense / nullable / unsupported key columns: materialize SortItems
        // from the already-collected blocks and key columns without re-scanning input.
        let mut all = Vec::with_capacity(total_rows);
        let mut sequence = 0u128;
        for (bi, (block, key_columns)) in self.arena.iter().zip(key_arena.iter()).enumerate() {
            rt.check_deadline()?;
            let block_index = bi as u32;
            for row in 0..block.rows() {
                if row & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let keys = key_columns
                    .iter()
                    .zip(self.keys)
                    .map(|(column, key)| crate::keys::column_key(column, row, key.collation))
                    .collect();
                let item = SortItem {
                    keys,
                    encoded: None,
                    block: block_index,
                    row: row as u32,
                    seq: sequence,
                    sort_keys: self.keys,
                    owned: None,
                };
                sequence += 1;
                held.grow(item.bytes())?;
                all.push(item);
            }
        }
        drop(key_arena);
        drop(key_held);
        all.sort_unstable_by(SortItem::output_cmp);
        held.settle();
        self.held = Some(held);
        self.sorted = SortResult::Items(all);
        self.emit_schema = Some(schema);
        self.emit_pos = 0;
        self.built = true;
        Ok(())
    }

    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let input = self.input.take().expect("sort input present");
        if self.retain.is_none() {
            return self.build_unbounded(input, rt);
        }
        let mut input = input;
        let mut held = Reservation::batched(rt.memory());
        let mut all = Vec::new();
        let mut top: Vec<SortItem<'e>> = Vec::new();
        let mut truncated = false;
        let mut compact_threshold = self.retain.map_or(0, |r| r.saturating_mul(2));
        let mut sequence = 0u128;
        let bounded = self.retain.is_some();
        // Numeric keys have a fixed-width encoding even when every row is retained.
        // Long strings can force a fallback, so only try packing them for a bounded sort.
        let mut pack_keys = !self.keys.is_empty()
            && self.keys.len() <= 3
            && self.keys.iter().all(|key| {
                super::ranked::packable_key(key) && (bounded || key.ty != DataType::String)
            });
        let mut first_schema = None;
        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            if !bounded {
                held.grow(block.allocated_bytes())?;
            }
            let block_index = u32::try_from(self.arena.len()).map_err(|_| {
                Error::new(
                    ErrorCode::SqlLimitExceeded,
                    "In-memory sort exceeded maximum 32-bit block count; enable max_sort_memory spilling",
                )
            })?;
            let block_rows = u32::try_from(block.rows()).map_err(|_| {
                Error::new(
                    ErrorCode::SqlLimitExceeded,
                    "In-memory sort block exceeded maximum 32-bit row count",
                )
            })?;
            let _ = block_rows;
            if first_schema.is_none() {
                first_schema = Some(Arc::clone(block.schema()));
            }
            let mut first_new = top.len();
            let mut key_columns = Vec::with_capacity(self.keys.len());
            for key in self.keys {
                key_columns.push(eval_block(
                    &key.expr,
                    &key.ty,
                    &block,
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: &[],
                    },
                )?);
            }
            let dense = if bounded {
                dense_key_slices(&key_columns)
            } else {
                None
            };
            // Computed and filtered blocks need the same normalized ordering as storage scans.
            let packed = if pack_keys {
                self.keys
                    .iter()
                    .zip(&key_columns)
                    .map(|(key, column)| super::ranked::encode_keys(key, column))
                    .collect::<Result<Option<Vec<_>>>>()?
            } else {
                None
            };
            if pack_keys && packed.is_none() {
                // An unencodable value requires comparison with the ordinary keys of
                // earlier candidates. Reconstruct those keys once, only on this transition.
                for item in top.iter_mut().chain(&mut all) {
                    let encoded = item.encoded.expect("packed sort candidate");
                    item.keys = self
                        .keys
                        .iter()
                        .zip(encoded)
                        .map(|(key, bits)| super::ranked::unpack_key(key, bits))
                        .collect();
                    held.grow(item.keys.iter().map(BlockKey::bytes).sum())?;
                }
                pack_keys = false;
            }
            let packed_bytes = packed.as_ref().map_or(0, |cols| {
                cols.iter()
                    .map(|col| match col {
                        std::borrow::Cow::Owned(keys) => {
                            (keys.capacity() * size_of::<u64>()) as u64
                        }
                        std::borrow::Cow::Borrowed(_) => 0,
                    })
                    .sum()
            });
            held.grow(packed_bytes)?;
            let encoded_at = |row: usize| {
                packed.as_ref().map(|cols| {
                    [
                        cols[0][row],
                        cols.get(1).map_or(0, |v| v[row]),
                        cols.get(2).map_or(0, |v| v[row]),
                    ]
                })
            };
            let first_sequence = sequence;
            sequence += block.rows() as u128;
            let candidates = if let Some(retain) = self.retain
                && !self.with_ties
                && retain > 0
                && block.rows() / 2 > retain
                && (packed.is_some() || dense.is_some())
            {
                held.grow((block.rows() * size_of::<u32>()) as u64)?;
                let mut candidates = (0..block.rows() as u32).collect::<Vec<_>>();
                if packed.is_some() {
                    candidates
                        .select_nth_unstable_by_key(retain, |&row| (encoded_at(row as usize), row));
                } else if let Some(slices) = &dense {
                    candidates.select_nth_unstable_by(retain, |&a, &b| {
                        super::sortkey::compare_dense_positions(
                            slices, self.keys, a as usize, b as usize,
                        )
                    });
                }
                candidates.truncate(retain);
                Some(candidates)
            } else {
                None
            };
            for index in 0..candidates.as_ref().map_or(block.rows(), Vec::len) {
                let row = candidates
                    .as_ref()
                    .map_or(index, |rows| rows[index] as usize);
                let sequence = first_sequence + row as u128;
                if self.retain == Some(0) {
                    continue;
                }
                if let Some(retain) = self.retain
                    && truncated
                    && top.len() >= retain
                {
                    let last = &top[retain - 1];
                    let key_ordering = match &dense {
                        _ if packed.is_some() && last.encoded.is_some() => {
                            encoded_at(row).cmp(&last.encoded)
                        }
                        Some(slices) => {
                            compare_dense_block_keys(slices, row, &last.keys, self.keys)
                                .map(Ok)
                                .unwrap_or_else(|| {
                                    compare_column_block_keys(
                                        &key_columns,
                                        row,
                                        &last.keys,
                                        self.keys,
                                    )
                                })?
                        }
                        None => {
                            compare_column_block_keys(&key_columns, row, &last.keys, self.keys)?
                        }
                    };
                    let skip = if self.with_ties {
                        key_ordering == Ordering::Greater
                    } else {
                        key_ordering.then(sequence.cmp(&last.seq)) != Ordering::Less
                    };
                    if skip {
                        continue;
                    }
                }
                let keys = if pack_keys {
                    Vec::new()
                } else {
                    key_columns
                        .iter()
                        .zip(self.keys)
                        .map(|(column, key)| crate::keys::column_key(column, row, key.collation))
                        .collect()
                };
                let item = SortItem {
                    keys,
                    encoded: encoded_at(row),
                    block: block_index,
                    row: row as u32,
                    seq: sequence,
                    sort_keys: self.keys,
                    owned: None,
                };
                held.grow(item.bytes())?;
                match self.retain {
                    Some(_) => top.push(item),
                    None => all.push(item),
                }
            }
            held.shrink(packed_bytes);
            if candidates.is_some() {
                held.shrink((block.rows() * size_of::<u32>()) as u64);
            }
            if let Some(retain) = self.retain {
                if retain > 0 && top.len() >= compact_threshold {
                    top.select_nth_unstable_by(retain - 1, SortItem::output_cmp);
                    if self.with_ties {
                        let pivot_encoded = top[retain - 1].encoded;
                        let pivot_keys = top[retain - 1].keys.clone();
                        let mut keep_end = retain;
                        for idx in retain..top.len() {
                            let tied = match (top[idx].encoded, pivot_encoded) {
                                (Some(a), Some(b)) => a == b,
                                _ => {
                                    compare_key_lists(&top[idx].keys, &pivot_keys, self.keys)
                                        == Ordering::Equal
                                }
                            };
                            if tied {
                                top.swap(keep_end, idx);
                                keep_end += 1;
                            }
                        }
                        for dropped in top.drain(keep_end..) {
                            held.shrink(dropped.bytes());
                        }
                        compact_threshold =
                            top.len().saturating_mul(2).max(retain.saturating_mul(2));
                    } else {
                        for dropped in top.drain(retain..) {
                            held.shrink(dropped.bytes());
                        }
                    }
                    truncated = true;
                    first_new = 0;
                }
                // Earlier survivors already own their payload. Read newly retained rows
                // before releasing this block, after discarding losing candidates.
                if first_new < top.len() {
                    let present: Arc<[bool]> =
                        block.columns().iter().map(Option::is_some).collect();
                    for item in &mut top[first_new..] {
                        if item.owned.is_some() {
                            continue;
                        }
                        let mut values = vec![coordinator_types::Value::Null; block.schema().len()];
                        block.fill_row(item.row as usize, &mut values)?;
                        held.grow(values.iter().map(|value| value_bytes(value) as u64).sum())?;
                        item.owned = Some((values, present.clone()));
                    }
                }
            } else {
                self.arena.push(block);
            }
        }
        let mut winners = if self.retain.is_some() { top } else { all };
        if let Some(retain) = self.retain
            && winners.len() > retain
        {
            if self.with_ties {
                winners.sort_unstable_by(SortItem::output_cmp);
                let cut = if retain == 0 {
                    0
                } else {
                    let mut idx = retain;
                    while idx < winners.len()
                        && winners[idx].key_cmp(&winners[retain - 1]) == Ordering::Equal
                    {
                        idx += 1;
                    }
                    idx
                };
                for dropped in winners.drain(cut..) {
                    held.shrink(dropped.bytes());
                }
            } else {
                winners.select_nth_unstable_by(retain, SortItem::output_cmp);
                for dropped in winners.drain(retain..) {
                    held.shrink(dropped.bytes());
                }
                winners.sort_unstable_by(SortItem::output_cmp);
            }
        } else {
            winners.sort_unstable_by(SortItem::output_cmp);
        }
        let schema =
            first_schema.unwrap_or_else(|| Arc::new(BlockSchema::new(self.input_types.to_vec())));
        held.settle();
        self.held = Some(held);
        self.sorted = SortResult::Items(winners);
        self.emit_schema = Some(schema);
        self.emit_pos = 0;
        self.built = true;
        Ok(())
    }

    fn next_chunk(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let total = self.sorted.len();
        if self.emit_pos >= total {
            self.arena.clear();
            self.sorted.clear();
            self.held = None;
            self.done = true;
            return Ok(None);
        }
        let schema = Arc::clone(self.emit_schema.as_ref().expect("sort schema initialized"));
        let end = (self.emit_pos + SORT_OUTPUT_BLOCK_ROWS).min(total);
        let chunk_len = end - self.emit_pos;
        let mut columns = (0..schema.len()).map(|_| None).collect::<Vec<_>>();
        match &self.sorted {
            SortResult::Empty => unreachable!("checked emit_pos < total"),
            SortResult::Indices(indices) => {
                let slice = &indices[self.emit_pos..end];
                for (register, col_slot) in columns.iter_mut().enumerate().take(schema.len()) {
                    rt.check_deadline()?;
                    let ty = &schema.types()[register];
                    if let Some(col) = gather_dense_column(&self.arena, register, ty, slice)? {
                        *col_slot = Some(col);
                        continue;
                    }
                    let mut output = ColumnBuffer::new(ty);
                    output.reserve(chunk_len);
                    for &(block_idx, row_idx) in slice {
                        let block = &self.arena[block_idx as usize];
                        match block.columns()[register].as_ref() {
                            Some(column) => output.push_column_row(column, row_idx as usize)?,
                            None => output.push_default(),
                        }
                    }
                    *col_slot = Some(Column::new(Arc::new(output)));
                }
            }
            SortResult::Items(winners) => {
                let slice = &winners[self.emit_pos..end];
                for register in 0..schema.len() {
                    rt.check_deadline()?;
                    let mut output = ColumnBuffer::new(&schema.types()[register]);
                    output.reserve(chunk_len);
                    for winner in slice {
                        match &winner.owned {
                            Some((values, present)) => {
                                if present[register] {
                                    output.push(values[register].clone())?;
                                } else {
                                    output.push_default();
                                }
                            }
                            None => {
                                let block = &self.arena[winner.block as usize];
                                match block.columns()[register].as_ref() {
                                    Some(column) => {
                                        output.push_column_row(column, winner.row as usize)?
                                    }
                                    None => output.push_default(),
                                }
                            }
                        }
                    }
                    columns[register] = Some(Column::new(Arc::new(output)));
                }
            }
        }
        self.emit_pos = end;
        let block = Block::new(schema, columns, chunk_len)?;
        if self.emit_pos >= total {
            self.arena.clear();
            self.sorted.clear();
            self.held = None;
            self.done = true;
        }
        Ok(Some(block))
    }
}

impl BlockCursor for ColumnSort<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.input
            .as_ref()
            .and_then(|input| input.schema())
            .or_else(|| Some(Arc::new(BlockSchema::new(self.input_types.to_vec()))))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        super::block::same_order(keys, self.keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self
            .input
            .as_ref()
            .is_some_and(|input| input.sorted_by(self.keys))
        {
            return self
                .input
                .as_mut()
                .expect("ordered sort input present")
                .next_block(rt);
        }
        if self.done {
            return Ok(None);
        }
        if rt.query_settings().max_sort_memory > 0
            && let Some(mut input) = self.input.take()
        {
            let spill_retain = if self.with_ties { None } else { self.retain };
            let mut buffer = SortBuffer::new(
                self.keys,
                self.input_types,
                spill_retain,
                rt.query_settings().max_sort_memory,
                Some(rt.spill_manager()?),
                rt.memory(),
            );
            let mut seq = 0;
            while let Some(block) = input.next_block(rt)? {
                rt.check_deadline()?;
                buffer.block(
                    &block,
                    seq,
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: &[],
                    },
                )?;
                seq += block.rows() as u128;
            }
            self.merged = Some(SortedRuns::new(
                rt,
                buffer.finish().into_runs(self.keys, self.input_types),
                spill_retain.unwrap_or(usize::MAX),
                self.keys,
                self.input_types,
            )?);
        }
        if let Some(merged) = &mut self.merged {
            let schema = Arc::new(BlockSchema::new(self.input_types.to_vec()));
            let next = merged.next_block(rt, schema)?;
            self.done = next.is_none();
            return Ok(next);
        }
        if !self.built {
            self.build(rt)?;
        }
        self.next_chunk(rt)
    }
}

/**
 * Compact `PREWHERE`-filtered (`RowSelection::Indices`) or sparse (`< 50%` range) columns before
 * retaining `block` in `ColumnSort`'s arena so dead rows are neither pinned in memory nor force
 * fallback to heap-allocating `SortItem`s.
 */
pub(super) fn compact_sparse_block(block: Block) -> Result<Block> {
    let rows = block.rows();
    let needs_compact = block.columns().iter().flatten().any(|col| match col {
        Column::Buffer {
            selection: RowSelection::Indices(_),
            ..
        } => true,
        Column::Buffer {
            values,
            selection: RowSelection::Range { .. },
        } => rows.saturating_mul(2) < values.len(),
        _ => false,
    });
    if !needs_compact {
        return Ok(block);
    }
    let schema = Arc::clone(block.schema());
    let mut cols = Vec::with_capacity(block.columns().len());
    for col in block.columns() {
        match col {
            Some(
                c @ Column::Buffer {
                    selection: RowSelection::Indices(_),
                    ..
                },
            ) => {
                cols.push(Some(Column::new(Arc::new(c.take()?))));
            }
            Some(
                c @ Column::Buffer {
                    values,
                    selection: RowSelection::Range { .. },
                },
            ) if rows.saturating_mul(2) < values.len() => {
                cols.push(Some(Column::new(Arc::new(c.take()?))));
            }
            Some(c) => cols.push(Some(c.clone())),
            None => cols.push(None),
        }
    }
    Block::new(schema, cols, rows)
}

#[inline]
fn encode_f64_order(v: f64, desc: bool, least: bool) -> u64 {
    if v.is_nan() {
        return if least ^ desc { 0 } else { u64::MAX };
    }
    // Canonicalize -0.0 to +0.0 so both tie-break identically on subsequent sort keys.
    let bits = if v == 0.0 { 0u64 } else { v.to_bits() };
    let ordered = if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    };
    if desc { !ordered } else { ordered }
}

#[inline]
fn encode_numeric_slice_row(slice: &KeySlice<'_>, row: usize, desc: bool, least: bool) -> u64 {
    match slice {
        KeySlice::U8(v) => {
            let k = u64::from(v[row]);
            if desc { !k } else { k }
        }
        KeySlice::U16(v) => {
            let k = u64::from(v[row]);
            if desc { !k } else { k }
        }
        KeySlice::U32(v) => {
            let k = u64::from(v[row]);
            if desc { !k } else { k }
        }
        KeySlice::U64(v) => {
            let k = v[row];
            if desc { !k } else { k }
        }
        KeySlice::I8(v) => {
            let k = (i64::from(v[row]) as u64) ^ (1u64 << 63);
            if desc { !k } else { k }
        }
        KeySlice::I16(v) => {
            let k = (i64::from(v[row]) as u64) ^ (1u64 << 63);
            if desc { !k } else { k }
        }
        KeySlice::I32(v) => {
            let k = (i64::from(v[row]) as u64) ^ (1u64 << 63);
            if desc { !k } else { k }
        }
        KeySlice::I64(v) => {
            let k = (v[row] as u64) ^ (1u64 << 63);
            if desc { !k } else { k }
        }
        KeySlice::F64(v) => encode_f64_order(v[row], desc, least),
        KeySlice::String { .. } => unreachable!("validated numeric key slice"),
    }
}

fn is_numeric_key_slice(slice: &KeySlice<'_>) -> bool {
    !matches!(slice, KeySlice::String { .. })
}

/**
 * Parallel sample sort for inline order-preserving numeric key tuples.
 *
 * Splits `items` across `p` cooperative workers using `p - 1` sampled splitters, sorts each
 * partition in parallel, and extracts the sorted `(block, row)` coordinates without retaining
 * the packed keys.
 */
fn parallel_sample_sort<T: Ord + Copy + Send + Sync + 'static>(
    mut items: Vec<T>,
    workers: usize,
    rt: &Runtime,
    extract: impl Fn(T) -> (u32, u32) + Send + Sync,
) -> Result<Vec<(u32, u32)>> {
    let check = rt.statement_check();
    check.check()?;
    let n = items.len();
    let p = workers.min(n / 16_384).max(1);
    if p <= 1 {
        items.sort_unstable();
        return Ok(items.into_iter().map(extract).collect());
    }
    let process = rt.query_status();
    // Reserve peak temporary partition buffer memory (`local` + `buckets`) against the query budget.
    let mut work_held = Reservation::new(rt.memory());
    work_held.grow((n * size_of::<T>()) as u64)?;
    let sample_count = (p * 16).min(n);
    let step = (n / sample_count).max(1);
    let mut samples = Vec::with_capacity(sample_count);
    for i in 0..sample_count {
        samples.push(items[(i * step).min(n - 1)]);
    }
    samples.sort_unstable();
    let mut splitters = Vec::with_capacity(p - 1);
    for i in 1..p {
        splitters.push(samples[(i * samples.len()) / p]);
    }
    let splitters: Arc<[T]> = Arc::from(splitters);
    let chunk_len = n.div_ceil(p);
    let mut chunk_receivers = Vec::with_capacity(p);
    while !items.is_empty() {
        let take = items.len().min(chunk_len);
        let chunk = items.drain(..take).collect::<Vec<_>>();
        let splitters = Arc::clone(&splitters);
        let process = process.clone();
        let check = check.clone();
        let (send, recv) = mpsc::channel();
        WorkerPool::spawn_cooperative(move || {
            let _thread = process.as_ref().map(QueryStatus::enter_thread);
            let res: Result<Vec<Vec<T>>> = (|| {
                let mut local: Vec<Vec<T>> = (0..p).map(|_| Vec::new()).collect();
                for (i, item) in chunk.into_iter().enumerate() {
                    if i & 8191 == 0 {
                        check.check()?;
                    }
                    let bucket = splitters.partition_point(|s| *s < item);
                    local[bucket].push(item);
                }
                Ok(local)
            })();
            let _ = send.send(res);
        });
        chunk_receivers.push(recv);
    }
    drop(items);
    let mut buckets: Vec<Vec<T>> = (0..p).map(|_| Vec::new()).collect();
    for recv in chunk_receivers {
        check.check()?;
        let local = WorkerPool::receive(&recv).map_err(|_| {
            Error::internal("parallel sort partition worker stopped without a result")
        })??;
        for (dst, mut src) in buckets.iter_mut().zip(local) {
            dst.append(&mut src);
        }
    }
    let mut sort_receivers = Vec::with_capacity(p);
    for mut bucket in buckets {
        let process = process.clone();
        let check = check.clone();
        let (send, recv) = mpsc::channel();
        WorkerPool::spawn_cooperative(move || {
            let _thread = process.as_ref().map(QueryStatus::enter_thread);
            let res: Result<Vec<T>> = (|| {
                check.check()?;
                bucket.sort_unstable();
                check.check()?;
                Ok(bucket)
            })();
            let _ = send.send(res);
        });
        sort_receivers.push(recv);
    }
    let mut out = Vec::with_capacity(n);
    for recv in sort_receivers {
        check.check()?;
        let sorted = WorkerPool::receive(&recv)
            .map_err(|_| Error::internal("parallel sort worker stopped without a result"))??;
        out.extend(sorted.into_iter().map(&extract));
    }
    Ok(out)
}

fn key_slice_len(slice: &KeySlice<'_>) -> usize {
    match slice {
        KeySlice::U8(v) => v.len(),
        KeySlice::U16(v) => v.len(),
        KeySlice::U32(v) => v.len(),
        KeySlice::U64(v) => v.len(),
        KeySlice::I8(v) => v.len(),
        KeySlice::I16(v) => v.len(),
        KeySlice::I32(v) => v.len(),
        KeySlice::I64(v) => v.len(),
        KeySlice::F64(v) => v.len(),
        KeySlice::String { .. } => unreachable!("caller checks non-string key slice"),
    }
}

#[inline]
fn pack_short_sort_string(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut raw = [0u8; 16];
    raw[0] = bytes.len() as u8;
    raw[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_ne_bytes(raw))
}

/**
 * Dictionary-rank a low-cardinality binary `String` leading sort key (`<= 4096` unique values)
 * into dense order-preserving `u32` ranks so multi-key sorts like `ORDER BY event_type, value DESC, id`
 * can run through `parallel_sample_sort` instead of single-threaded indirect comparisons.
 */
fn rank_low_cardinality_string_key(
    dense_blocks: &[Vec<KeySlice<'_>>],
    arena_lens: &[usize],
    desc: bool,
    total_rows: usize,
    rt: &Runtime,
    held: &mut Reservation,
) -> Result<Option<(Vec<u32>, u64)>> {
    const MAX_DICT: usize = 4096;
    let rank_bytes = (total_rows * size_of::<u32>()) as u64;
    held.grow(rank_bytes)?;
    let mut dict_held = Reservation::batched(rt.memory());
    let mut short: HashMap<u128, u32> = HashMap::new();
    let mut long: HashMap<Box<[u8]>, u32> = HashMap::new();
    let mut entries: Vec<Box<[u8]>> = Vec::new();
    let mut raw_ids: Vec<u32> = Vec::with_capacity(total_rows);
    for (bi, cols) in dense_blocks.iter().enumerate() {
        rt.check_deadline()?;
        let KeySlice::String { ends, bytes, start } = &cols[0] else {
            held.shrink(rank_bytes);
            return Ok(None);
        };
        let rows = arena_lens[bi];
        for r in 0..rows {
            if r & 8191 == 0 {
                rt.check_deadline()?;
            }
            let sr = start + r;
            let s0 = if sr == 0 { 0 } else { ends.end(sr - 1) };
            let slice = &bytes[s0..ends.end(sr)];
            let id = if let Some(sk) = pack_short_sort_string(slice) {
                if let Some(&id) = short.get(&sk) {
                    id
                } else {
                    if entries.len() >= MAX_DICT {
                        held.shrink(rank_bytes);
                        return Ok(None);
                    }
                    let id = entries.len() as u32;
                    dict_held.grow(
                        (slice.len() + size_of::<Box<[u8]>>() + size_of::<(u128, u32)>()) as u64,
                    )?;
                    short.insert(sk, id);
                    entries.push(Box::from(slice));
                    id
                }
            } else if let Some(&id) = long.get(slice) {
                id
            } else {
                if entries.len() >= MAX_DICT {
                    held.shrink(rank_bytes);
                    return Ok(None);
                }
                let id = entries.len() as u32;
                // Both `long` and `entries` hold an owned copy of the string bytes.
                dict_held.grow(
                    (slice.len() * 2 + size_of::<Box<[u8]>>() * 2 + size_of::<u32>()) as u64,
                )?;
                let owned: Box<[u8]> = Box::from(slice);
                long.insert(owned.clone(), id);
                entries.push(owned);
                id
            };
            raw_ids.push(id);
        }
    }
    rt.check_deadline()?;
    let mut order: Vec<u32> = (0..entries.len() as u32).collect();
    order.sort_unstable_by(|&a, &b| entries[a as usize].cmp(&entries[b as usize]));
    let mut rank_of = vec![0u32; entries.len()];
    let last = entries.len().saturating_sub(1);
    for (pos, &id) in order.iter().enumerate() {
        rank_of[id as usize] = if desc {
            (last - pos) as u32
        } else {
            pos as u32
        };
    }
    for (i, id) in raw_ids.iter_mut().enumerate() {
        if i & 8191 == 0 {
            rt.check_deadline()?;
        }
        *id = rank_of[*id as usize];
    }
    Ok(Some((raw_ids, rank_bytes)))
}

fn sort_packed_numeric_keys(
    dense_blocks: &[Vec<KeySlice<'_>>],
    arena: &[Block],
    keys: &[SortKey],
    total_rows: usize,
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<Option<Vec<(u32, u32)>>> {
    if !(1..=3).contains(&keys.len()) {
        return Ok(None);
    }
    let all_numeric = dense_blocks
        .iter()
        .all(|cols| cols.iter().all(is_numeric_key_slice));
    let leading_binary_string = !all_numeric
        && keys[0].collation == Collation::Binary
        && dense_blocks.iter().all(|cols| {
            matches!(cols[0], KeySlice::String { .. }) && cols[1..].iter().all(is_numeric_key_slice)
        });
    if !all_numeric && !leading_binary_string {
        return Ok(None);
    }
    let workers = rt
        .query_settings()
        .workers()
        .min(WorkerPool::capacity())
        .max(1);
    let use_parallel = total_rows >= PARALLEL_SORT_MIN_ROWS && workers > 1;

    if leading_binary_string {
        let arena_lens: Vec<usize> = arena.iter().map(Block::rows).collect();
        let Some((ranks, rank_bytes)) = rank_low_cardinality_string_key(
            dense_blocks,
            &arena_lens,
            keys[0].desc,
            total_rows,
            rt,
            held,
        )?
        else {
            return Ok(None);
        };
        if keys.len() == 1 {
            let temp_bytes = (total_rows * size_of::<(u64, u32, u32)>()) as u64;
            held.grow(temp_bytes)?;
            let mut packed = Vec::with_capacity(total_rows);
            let mut idx = 0usize;
            for (bi, &rows) in arena_lens.iter().enumerate() {
                rt.check_deadline()?;
                let b = bi as u32;
                for r in 0..rows {
                    packed.push((u64::from(ranks[idx]), b, r as u32));
                    idx += 1;
                }
            }
            drop(ranks);
            held.shrink(rank_bytes);
            let sorted = if use_parallel {
                parallel_sample_sort(packed, workers, rt, |(_, b, r)| (b, r))?
            } else {
                packed.sort_unstable();
                packed.into_iter().map(|(_, b, r)| (b, r)).collect()
            };
            held.shrink(temp_bytes);
            return Ok(Some(sorted));
        }
        if keys.len() == 2 {
            let d1 = keys[1].desc;
            let l1 = keys[1].order().null_order() == NullOrder::Least;
            let temp_bytes = (total_rows * size_of::<(u64, u64, u32, u32)>()) as u64;
            held.grow(temp_bytes)?;
            let mut packed = Vec::with_capacity(total_rows);
            let mut idx = 0usize;
            for (bi, cols) in dense_blocks.iter().enumerate() {
                rt.check_deadline()?;
                let b = bi as u32;
                let s1 = &cols[1];
                let rows = arena_lens[bi];
                for r in 0..rows {
                    packed.push((
                        u64::from(ranks[idx]),
                        encode_numeric_slice_row(s1, r, d1, l1),
                        b,
                        r as u32,
                    ));
                    idx += 1;
                }
            }
            drop(ranks);
            held.shrink(rank_bytes);
            let sorted = if use_parallel {
                parallel_sample_sort(packed, workers, rt, |(_, _, b, r)| (b, r))?
            } else {
                packed.sort_unstable();
                packed.into_iter().map(|(_, _, b, r)| (b, r)).collect()
            };
            held.shrink(temp_bytes);
            return Ok(Some(sorted));
        }
        let d1 = keys[1].desc;
        let l1 = keys[1].order().null_order() == NullOrder::Least;
        let d2 = keys[2].desc;
        let l2 = keys[2].order().null_order() == NullOrder::Least;
        let temp_bytes = (total_rows * size_of::<(u64, u64, u64, u32, u32)>()) as u64;
        held.grow(temp_bytes)?;
        let mut packed = Vec::with_capacity(total_rows);
        let mut idx = 0usize;
        for (bi, cols) in dense_blocks.iter().enumerate() {
            rt.check_deadline()?;
            let b = bi as u32;
            let s1 = &cols[1];
            let s2 = &cols[2];
            let rows = arena_lens[bi];
            for r in 0..rows {
                packed.push((
                    u64::from(ranks[idx]),
                    encode_numeric_slice_row(s1, r, d1, l1),
                    encode_numeric_slice_row(s2, r, d2, l2),
                    b,
                    r as u32,
                ));
                idx += 1;
            }
        }
        drop(ranks);
        held.shrink(rank_bytes);
        let sorted = if use_parallel {
            parallel_sample_sort(packed, workers, rt, |(_, _, _, b, r)| (b, r))?
        } else {
            packed.sort_unstable();
            packed.into_iter().map(|(_, _, _, b, r)| (b, r)).collect()
        };
        held.shrink(temp_bytes);
        return Ok(Some(sorted));
    }

    if keys.len() == 1 {
        let d0 = keys[0].desc;
        let l0 = keys[0].order().null_order() == NullOrder::Least;
        // Detect already-ordered or strictly-reversed 1-key runs (e.g. `ORDER BY id DESC`
        // over an `id ASC` scan) in O(N) without allocating packed keys or running a sort.
        let mut is_asc = true;
        let mut is_strict_desc = true;
        let mut prev: Option<u64> = None;
        for cols in dense_blocks {
            rt.check_deadline()?;
            let s0 = &cols[0];
            let rows = key_slice_len(s0);
            for r in 0..rows {
                if r & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let k = encode_numeric_slice_row(s0, r, d0, l0);
                if let Some(p) = prev {
                    if k < p {
                        is_asc = false;
                    }
                    if k >= p {
                        is_strict_desc = false;
                    }
                    if !is_asc && !is_strict_desc {
                        break;
                    }
                }
                prev = Some(k);
            }
            if !is_asc && !is_strict_desc {
                break;
            }
        }
        if is_asc {
            let mut out = Vec::with_capacity(total_rows);
            for (bi, cols) in dense_blocks.iter().enumerate() {
                rt.check_deadline()?;
                let b = bi as u32;
                for r in 0..key_slice_len(&cols[0]) as u32 {
                    out.push((b, r));
                }
            }
            return Ok(Some(out));
        }
        if is_strict_desc {
            let mut out = Vec::with_capacity(total_rows);
            for (bi, cols) in dense_blocks.iter().enumerate().rev() {
                rt.check_deadline()?;
                let b = bi as u32;
                for r in (0..key_slice_len(&cols[0]) as u32).rev() {
                    out.push((b, r));
                }
            }
            return Ok(Some(out));
        }
        let temp_bytes = (total_rows * size_of::<(u64, u32, u32)>()) as u64;
        held.grow(temp_bytes)?;
        let mut packed: Vec<(u64, u32, u32)> = Vec::with_capacity(total_rows);
        for (bi, cols) in dense_blocks.iter().enumerate() {
            rt.check_deadline()?;
            let b = bi as u32;
            let s0 = &cols[0];
            let rows = key_slice_len(s0);
            for r in 0..rows {
                packed.push((encode_numeric_slice_row(s0, r, d0, l0), b, r as u32));
            }
        }
        let sorted = if use_parallel {
            parallel_sample_sort(packed, workers, rt, |(_, b, r)| (b, r))?
        } else {
            packed.sort_unstable();
            packed.into_iter().map(|(_, b, r)| (b, r)).collect()
        };
        held.shrink(temp_bytes);
        return Ok(Some(sorted));
    }

    if keys.len() == 2 {
        let d0 = keys[0].desc;
        let l0 = keys[0].order().null_order() == NullOrder::Least;
        let d1 = keys[1].desc;
        let l1 = keys[1].order().null_order() == NullOrder::Least;
        let temp_bytes = (total_rows * size_of::<(u64, u64, u32, u32)>()) as u64;
        held.grow(temp_bytes)?;
        let mut packed: Vec<(u64, u64, u32, u32)> = Vec::with_capacity(total_rows);
        for (bi, cols) in dense_blocks.iter().enumerate() {
            rt.check_deadline()?;
            let b = bi as u32;
            let s0 = &cols[0];
            let s1 = &cols[1];
            let rows = key_slice_len(s0);
            for r in 0..rows {
                packed.push((
                    encode_numeric_slice_row(s0, r, d0, l0),
                    encode_numeric_slice_row(s1, r, d1, l1),
                    b,
                    r as u32,
                ));
            }
        }
        let sorted = if use_parallel {
            parallel_sample_sort(packed, workers, rt, |(_, _, b, r)| (b, r))?
        } else {
            packed.sort_unstable();
            packed.into_iter().map(|(_, _, b, r)| (b, r)).collect()
        };
        held.shrink(temp_bytes);
        return Ok(Some(sorted));
    }

    let d0 = keys[0].desc;
    let l0 = keys[0].order().null_order() == NullOrder::Least;
    let d1 = keys[1].desc;
    let l1 = keys[1].order().null_order() == NullOrder::Least;
    let d2 = keys[2].desc;
    let l2 = keys[2].order().null_order() == NullOrder::Least;
    let temp_bytes = (total_rows * size_of::<(u64, u64, u64, u32, u32)>()) as u64;
    held.grow(temp_bytes)?;
    let mut packed: Vec<(u64, u64, u64, u32, u32)> = Vec::with_capacity(total_rows);
    for (bi, cols) in dense_blocks.iter().enumerate() {
        rt.check_deadline()?;
        let b = bi as u32;
        let s0 = &cols[0];
        let s1 = &cols[1];
        let s2 = &cols[2];
        let rows = key_slice_len(s0);
        for r in 0..rows {
            packed.push((
                encode_numeric_slice_row(s0, r, d0, l0),
                encode_numeric_slice_row(s1, r, d1, l1),
                encode_numeric_slice_row(s2, r, d2, l2),
                b,
                r as u32,
            ));
        }
    }
    let sorted = if use_parallel {
        parallel_sample_sort(packed, workers, rt, |(_, _, _, b, r)| (b, r))?
    } else {
        packed.sort_unstable();
        packed.into_iter().map(|(_, _, _, b, r)| (b, r)).collect()
    };
    held.shrink(temp_bytes);
    Ok(Some(sorted))
}

/**
 * Gather a chunk of sorted `(block, row)` coordinates for a non-null native fixed-width column
 * without per-row dynamic dispatch through [`ColumnBuffer::push_column_row`].
 */
fn gather_dense_column(
    arena: &[Block],
    register: usize,
    ty: &DataType,
    slice: &[(u32, u32)],
) -> Result<Option<Column>> {
    if arena.is_empty() || ty.holds_null() {
        return Ok(None);
    }
    macro_rules! gather_typed {
        ($variant:ident, $ctor:expr) => {{
            let mut slices = Vec::with_capacity(arena.len());
            for block in arena {
                let Some(col) = block.columns()[register].as_ref() else {
                    return Ok(None);
                };
                let Some((buf, sel)) = col.buffer() else {
                    return Ok(None);
                };
                let view = buf.view();
                if view.nulls.is_some() {
                    return Ok(None);
                }
                let ColumnView::$variant(vals) = view.values else {
                    return Ok(None);
                };
                let Some(contig) = sel.contiguous(vals) else {
                    return Ok(None);
                };
                slices.push(contig);
            }
            let mut out = Vec::with_capacity(slice.len());
            for &(bi, ri) in slice {
                out.push(slices[bi as usize][ri as usize]);
            }
            let buf: ColumnBuffer = $ctor(out)?;
            Ok(Some(Column::new(Arc::new(buf))))
        }};
    }
    match ty {
        DataType::UInt64 => gather_typed!(UInt64, |v| Ok::<_, Error>(ColumnBuffer::from_u64(v))),
        DataType::Int64 => gather_typed!(Int64, |v| Ok::<_, Error>(ColumnBuffer::from_i64(v))),
        DataType::Float64 => gather_typed!(Float64, |v| Ok::<_, Error>(ColumnBuffer::from_f64(v))),
        DataType::Float32 => gather_typed!(Float32, |v| Ok::<_, Error>(ColumnBuffer::from_f32(v))),
        DataType::Int32 => gather_typed!(Int32, |v| Ok::<_, Error>(ColumnBuffer::from_i32(v))),
        DataType::Date32 => gather_typed!(Int32, |v| Ok::<_, Error>(ColumnBuffer::from_date32(v))),
        DataType::Int16 => gather_typed!(Int16, |v| Ok::<_, Error>(ColumnBuffer::from_i16(v))),
        DataType::Int8 => gather_typed!(Int8, |v| Ok::<_, Error>(ColumnBuffer::from_i8(v))),
        DataType::UInt32 | DataType::IPv4 => {
            gather_typed!(UInt32, |v| ColumnBuffer::from_u32(ty, v))
        }
        DataType::DateTime(zone) => {
            gather_typed!(UInt32, |v| Ok::<_, Error>(ColumnBuffer::from_datetime(
                v,
                zone.clone()
            )))
        }
        DataType::UInt16 | DataType::Date => {
            gather_typed!(UInt16, |v| ColumnBuffer::from_u16(ty, v))
        }
        DataType::UInt8 | DataType::Bool => {
            gather_typed!(UInt8, |v| ColumnBuffer::from_u8(ty, v))
        }
        DataType::String => {
            let mut slices: Vec<(OffsetsView<'_>, &[u8], usize)> = Vec::with_capacity(arena.len());
            for block in arena {
                let Some(col) = block.columns()[register].as_ref() else {
                    return Ok(None);
                };
                let Some((buf, sel)) = col.buffer() else {
                    return Ok(None);
                };
                let start = match sel {
                    RowSelection::All => 0usize,
                    RowSelection::Range { start, .. } => *start as usize,
                    RowSelection::Indices(_) => return Ok(None),
                };
                let view = buf.view();
                if view.nulls.is_some() {
                    return Ok(None);
                }
                let ColumnView::Strings { ends, bytes } = view.values else {
                    return Ok(None);
                };
                slices.push((ends, bytes, start));
            }
            let buf = ColumnBuffer::from_string_rows(slice.len(), |i, out| {
                let (bi, ri) = slice[i];
                let (ends, bytes, start) = slices[bi as usize];
                let sr = start + ri as usize;
                let s0 = if sr == 0 { 0 } else { ends.end(sr - 1) };
                out.extend_from_slice(&bytes[s0..ends.end(sr)]);
            });
            Ok(Some(Column::new(Arc::new(buf))))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};

    use super::*;
    use crate::settings::QuerySettings;

    #[test]
    fn rank_low_cardinality_string_key_enforces_memory_limit() {
        // 512 distinct 1 KiB strings = ~1 MiB across `long` + `entries`, well under MAX_DICT (4096).
        let n = 512usize;
        let buf = ColumnBuffer::from_string_rows(n, |i, out| {
            let prefix = format!("sort-key-{i:06}-");
            out.extend_from_slice(prefix.as_bytes());
            out.resize(out.len() + 1024, b'x');
        });
        let col = Column::new(Arc::new(buf));
        let cols = vec![col];
        let dense = dense_key_slices(&cols).expect("dense string key slice");
        let dense_blocks = vec![dense];

        let mut rt = Runtime::new();
        rt.set_query_settings(QuerySettings {
            max_query_memory: 64 * 1024,
            ..QuerySettings::default()
        });
        rt.start_statement_memory();
        let mut held = Reservation::new(rt.memory());

        let err = rank_low_cardinality_string_key(&dense_blocks, &[n], false, n, &rt, &mut held)
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }

    #[test]
    fn parallel_sample_sort_checks_cancellation_and_memory_limit() {
        let items: Vec<(u64, u32, u32)> = (0..40_000u64)
            .rev()
            .enumerate()
            .map(|(i, k)| (k, 0, i as u32))
            .collect();

        // Cancelled runtime must fail immediately without sorting.
        let cancellation = QueryCancellation::default();
        cancellation.cancel();
        let mut rt = Runtime::new();
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancellation);
        let err = parallel_sample_sort(items.clone(), 4, &rt, |(_, b, r)| (b, r)).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);

        // Tight memory limit must reject the parallel partition working buffer.
        let mut rt = Runtime::new();
        rt.set_query_settings(QuerySettings {
            max_query_memory: 64 * 1024,
            ..QuerySettings::default()
        });
        rt.start_statement_memory();
        let err = parallel_sample_sort(items, 4, &rt, |(_, b, r)| (b, r)).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }
}
