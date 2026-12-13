use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{SortKey, eval_block};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, value_bytes};

/** Output chunk size emitted by `ColumnSort` to avoid monolithic >32-bit blocks and 2x peak RAM. */
const SORT_OUTPUT_BLOCK_ROWS: usize = 65_536;

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::keys::{BlockKey, compare_key_lists};
use crate::memory::Reservation;
use crate::ops::sort::{SortBuffer, SortedRuns};
use crate::ops::sortkey::{compare_column_block_keys, compare_dense_block_keys, dense_key_slices};
use crate::runtime::Runtime;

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
        winners: Vec::new(),
        emit_schema: None,
        emit_pos: 0,
        built: false,
        merged: None,
        held: None,
        done: false,
    })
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
    winners: Vec<SortItem<'e>>,
    emit_schema: Option<Arc<BlockSchema>>,
    emit_pos: usize,
    built: bool,
    merged: Option<SortedRuns<'e>>,
    held: Option<Reservation>,
    done: bool,
}

impl<'e> ColumnSort<'e> {
    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut input = self.input.take().expect("sort input present");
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
        self.winners = winners;
        self.emit_schema = Some(schema);
        self.emit_pos = 0;
        self.built = true;
        Ok(())
    }

    fn next_chunk(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.emit_pos >= self.winners.len() {
            self.arena.clear();
            self.winners.clear();
            self.held = None;
            self.done = true;
            return Ok(None);
        }
        let schema = Arc::clone(self.emit_schema.as_ref().expect("sort schema initialized"));
        let end = (self.emit_pos + SORT_OUTPUT_BLOCK_ROWS).min(self.winners.len());
        let slice = &self.winners[self.emit_pos..end];
        let mut columns = (0..schema.len()).map(|_| None).collect::<Vec<_>>();
        for register in 0..schema.len() {
            rt.check_deadline()?;
            let mut output = ColumnBuffer::new(&schema.types()[register]);
            output.reserve(slice.len());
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
                            Some(column) => output.push_column_row(column, winner.row as usize)?,
                            None => output.push_default(),
                        }
                    }
                }
            }
            columns[register] = Some(Column::new(Arc::new(output)));
        }
        self.emit_pos = end;
        let block = Block::new(schema, columns, slice.len())?;
        if self.emit_pos >= self.winners.len() {
            self.arena.clear();
            self.winners.clear();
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
