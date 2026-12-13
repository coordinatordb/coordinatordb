/*!
 * `Sort` — order the input by a list of [`SortKey`]s.
 *
 * Two paths, one visible behavior:
 *
 * - **Full sort** (no usable `LIMIT`): on the first pull, drain the whole input,
 *   compute each row's sort keys once, stable-sort, then stream the ordered rows.
 *   Bounded by the input size: no row can be emitted before the whole input is seen.
 * - **Bounded top-k** (a `LIMIT` constrains it): keep only the `retain = offset + limit`
 *   rows a full sort would place first, in a capacity-`retain` max-heap
 *   ([`TopK`]), so peak retained memory is `O(retain)` — NOT `O(N)` — by construction.
 *   The emitted rows are BYTE-IDENTICAL to the full sort then the `LIMIT`: the retained
 *   set is the `retain` smallest rows under the total order "`ORDER BY` keys, then input
 *   order for ties", which is exactly the first-`retain` prefix of the stable full sort
 *   (see [`HeapItem`]). The [`Limit`](coordinator_plan::PlanNode::Limit) node above still
 *   applies the real skip/take; this operator only avoids buffering rows it can prove the
 *   answer discards.
 *
 * A nonzero external sort threshold flushes sorted runs while reading input.
 * Worker runs use the same sequence order, bounded merge, and top-k retention.
 *
 * The retention bound is a pure OPTIMIZATION and never changes results: when it cannot be
 * used safely (a non-deterministic or negative/NULL/non-integral bound) the operator
 * falls back to the full sort.
 */

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnView, RowSelection};
use coordinator_expr::{SortKey, eval};
use coordinator_plan::SortLimit;
use coordinator_types::{DataType, Result, Row, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::ops::sortkey;
use crate::runtime::Runtime;
use crate::spill::{
    SpillManager, SpillReader, read_u128, read_values_prefix, write_u128, write_values,
};

/**
 * The initial heap capacity is capped here so a huge but valid `LIMIT` (e.g. `LIMIT
 * 9223372036854775807`) does not try to pre-allocate a gigantic heap up front. The heap
 * still GROWS to hold `min(retain, N)` rows as they arrive, so peak memory stays
 * `O(min(retain, N))` = `O(retain)`; this only bounds the *eager* allocation.
 */
const RETAIN_PREALLOC_CAP: usize = 1024;

/**
 * Build a sort of `input` by `keys`. `limit`, when `Some`, is the retention bound the
 * enclosing `LIMIT`/`OFFSET` places on the sort (a bounded top-k); `None` is a full
 * stable sort.
 *
 * Nothing is pulled here: the input is drained on the first `next_row`, so input,
 * key-evaluation, and bound-evaluation errors surface from that call. Each key is
 * evaluated with the input row as the `outer` a correlated subquery in it reads.
 */
pub(crate) fn sort<'a>(
    env: Env<'a>,
    input_types: &'a [DataType],
    keys: &'a [SortKey],
    limit: Option<&'a SortLimit>,
    input: Box<dyn RowCursor + 'a>,
) -> Box<dyn RowCursor + 'a> {
    Box::new(SortCursor {
        env,
        input_types,
        keys,
        limit,
        input,
        ordered: None,
    })
}

pub(super) struct BlockHeapItem<'k> {
    pub(super) keys: Vec<crate::keys::BlockKey>,
    pub(super) seq: u128,
    pub(super) row: Row,
    pub(super) present: Arc<[bool]>,
    pub(super) sort_keys: &'k [SortKey],
}

impl BlockHeapItem<'_> {
    pub(super) fn output_cmp(&self, other: &Self) -> Ordering {
        crate::keys::compare_key_lists(&self.keys, &other.keys, self.sort_keys)
            .then(self.seq.cmp(&other.seq))
    }

    pub(super) fn bytes(&self) -> u64 {
        self.keys
            .iter()
            .map(crate::keys::BlockKey::bytes)
            .sum::<u64>()
            + row_bytes(&self.row)
            + self.present.len() as u64
    }
}

impl Ord for BlockHeapItem<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.output_cmp(other)
    }
}
impl PartialOrd for BlockHeapItem<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for BlockHeapItem<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.output_cmp(other) == Ordering::Equal
    }
}
impl Eq for BlockHeapItem<'_> {}

/** The materializing state behind [`sort`]. */
struct SortCursor<'a> {
    /** Read context the key and bound expressions evaluate against. */
    env: Env<'a>,
    /** Types of the payload row used by disk runs. */
    input_types: &'a [DataType],
    /** The `ORDER BY` keys: expressions plus direction, NULL placement, collation. */
    keys: &'a [SortKey],
    /**
     * The retention bound (`offset + limit`) when a `LIMIT` constrains this sort, or
     * `None` for a full sort. Borrowed from the plan.
     */
    limit: Option<&'a SortLimit>,
    /** The child operator, drained on the first pull. */
    input: Box<dyn RowCursor + 'a>,
    /**
     * The materialized, ordered `(key_values, row)` pairs, produced on the first pull.
     * `None` until then; the keys ride along and are dropped as rows stream out.
     */
    ordered: Option<SortedRuns<'a>>,
}

impl RowCursor for SortCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.ordered.is_none() {
            self.ordered = Some(self.materialize(rt)?);
        }
        self.ordered
            .as_mut()
            .expect("sort initialized")
            .next_row(rt)
    }
}

impl<'a> SortCursor<'a> {
    /** Generate sorted runs while pulling the row input, preserving scan order for ties. */
    fn materialize(&mut self, rt: &mut Runtime) -> Result<SortedRuns<'a>> {
        let threshold = rt.query_settings().max_sort_memory;
        let retain = self
            .limit
            .filter(|bound| !bound.with_ties)
            .and_then(|bound| usize::try_from(bound.retain).ok());
        let manager = if threshold > 0 {
            Some(rt.spill_manager()?)
        } else {
            None
        };
        let mut buffer = SortBuffer::new(
            self.keys,
            self.input_types,
            retain,
            threshold,
            manager,
            rt.memory(),
        );
        let mut seq = 0;
        while let Some(row) = self.input.next_row(rt)? {
            rt.check_deadline()?;
            let keys = self.eval_keys(rt, &row)?;
            buffer.push(HeapItem {
                keys,
                seq,
                row,
                sort_keys: self.keys,
            })?;
            seq += 1;
        }
        SortedRuns::new(
            rt,
            buffer.finish().into_runs(self.keys, self.input_types),
            retain.unwrap_or(usize::MAX),
            self.keys,
            self.input_types,
        )
    }

    /**
     * Compute one row's sort-key values in the row evaluator's outer context.
     *
     * # Errors
     *
     * Propagates the first key expression's evaluation error.
     */
    fn eval_keys(&self, rt: &mut Runtime, row: &Row) -> Result<Vec<Value>> {
        let mut key_vals = Vec::with_capacity(self.keys.len());
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: row,
        };
        for k in self.keys {
            key_vals.push(eval(&k.expr, row, &mut ctx)?);
        }
        Ok(key_vals)
    }
}

pub(super) fn disk_run<'k>(
    reader: SpillReader,
    sort_keys: &'k [SortKey],
    input_types: &[DataType],
) -> Box<dyn SortRun<'k> + 'k> {
    Box::new(DiskRun {
        reader,
        input_types: input_types.to_vec(),
        key_types: sort_keys.iter().map(|key| key.ty.clone()).collect(),
        sort_keys,
    })
}

pub(super) fn write_items(
    manager: &SpillManager,
    items: &mut Vec<HeapItem<'_>>,
    sort_keys: &[SortKey],
    input_types: &[DataType],
) -> Result<SpillReader> {
    items.sort_unstable_by(HeapItem::output_cmp);
    let key_types = sort_keys.iter().map(|k| k.ty.clone()).collect::<Vec<_>>();
    let mut writer = manager.writer("sort")?;
    let mut record = Vec::new();
    for item in items.drain(..) {
        record.clear();
        write_u128(item.seq, &mut record);
        write_values(&key_types, &item.keys, &mut record)?;
        write_values(input_types, &item.row, &mut record)?;
        writer.write_record(&record)?;
    }
    writer.finish()
}

/** Merge equally sized generations as runs arrive. Even a one-row spill threshold
 * retains only logarithmically many file paths. Each merge opens a bounded batch. */
#[derive(Default)]
pub(super) struct SpillRuns {
    levels: Vec<Vec<SpillReader>>,
}

impl SpillRuns {
    pub(super) fn add(
        &mut self,
        mut reader: SpillReader,
        manager: &SpillManager,
        keys: &[SortKey],
        types: &[DataType],
        retain: usize,
        budget: u64,
    ) -> Result<()> {
        let mut level = 0;
        loop {
            if self.levels.len() == level {
                self.levels.push(Vec::new());
            }
            let batch = &mut self.levels[level];
            batch.push(reader);
            let bytes = batch
                .iter()
                .map(SpillReader::read_buffer_bytes)
                .max()
                .unwrap_or(0);
            if batch.len() < merge_width(budget, bytes) {
                return Ok(());
            }
            let runs = std::mem::take(batch)
                .into_iter()
                .map(|r| disk_run(r, keys, types))
                .collect();
            reader = merge_file(manager, runs, retain, keys, types)?;
            level += 1;
        }
    }

    pub(super) fn into_readers(self) -> impl Iterator<Item = SpillReader> {
        self.levels.into_iter().flatten()
    }
}

fn merge_width(budget: u64, read_bytes: usize) -> usize {
    // Leave room for decoded heap heads and the output writer.
    (budget / 2 / (read_bytes as u64).max(1)).clamp(2, 64) as usize
}

fn merge_file<'k>(
    manager: &SpillManager,
    runs: Vec<Box<dyn SortRun<'k> + 'k>>,
    retain: usize,
    keys: &[SortKey],
    types: &[DataType],
) -> Result<SpillReader> {
    let mut merge = SortedRuns::single(&manager.memory, runs, retain)?;
    let key_types = keys.iter().map(|key| key.ty.clone()).collect::<Vec<_>>();
    let mut writer = manager.writer("sort-merge")?;
    let mut record = Vec::new();
    while let Some(item) = merge.pop()? {
        manager.check.check()?;
        record.clear();
        write_u128(item.seq, &mut record);
        write_values(&key_types, &item.keys, &mut record)?;
        write_values(types, &item.row, &mut record)?;
        writer.write_record(&record)?;
    }
    writer.finish()
}

/** Bounded sort working set for one input stream. A run owns its sequence numbers,
 * so independently spilled top-k prefixes can be merged without losing tie order. */
pub(super) struct SortBuffer<'k> {
    keys: &'k [SortKey],
    types: &'k [DataType],
    retain: Option<usize>,
    all: Vec<HeapItem<'k>>,
    top: Option<TopK<'k>>,
    held: Reservation,
    threshold: u64,
    manager: Option<Arc<SpillManager>>,
    runs: SpillRuns,
}

pub(super) struct SortBatch {
    pub runs: Vec<SpillReader>,
    pub items: Vec<(Vec<Value>, u128, Row)>,
    pub held: Reservation,
}

/** Retained scalar bytes in a sort column. String offsets give the exact total
 * even for a slice starting inside a buffer. Other variable-width values keep
 * the per-row accounting and spill behavior in SortBuffer::push. */
fn retained_column_bytes(ty: &DataType, column: Option<&Column>, rows: usize) -> Option<u64> {
    let rows = rows as u64;
    let Some(column) = column else {
        return rows.checked_mul(coordinator_types::value_bytes(&ty.default_value()) as u64);
    };
    if let Some(value) = column.constant_value() {
        return rows.checked_mul(coordinator_types::value_bytes(value) as u64);
    }
    let inline = rows.checked_mul(size_of::<Value>() as u64)?;
    if ty.base().number_size().is_some_and(|width| width <= 8) || ty.base().is_date_or_date_time() {
        return Some(inline);
    }
    if *ty != DataType::String {
        return None;
    }
    let (buffer, selection) = column.buffer()?;
    let ColumnView::Strings { ends, bytes } = buffer.view().values else {
        return None;
    };
    let offset = |i: usize| if i == 0 { 0 } else { ends.end(i - 1) };
    let payload = match selection {
        RowSelection::All => bytes.len() as u64,
        RowSelection::Range { start, end } => {
            (offset(*end as usize) - offset(*start as usize)) as u64
        }
        RowSelection::Indices(indices) => indices.iter().try_fold(0u64, |sum, &row| {
            sum.checked_add((ends.end(row as usize) - offset(row as usize)) as u64)
        })?,
    };
    inline.checked_add(payload)
}

impl SortBatch {
    pub(super) fn into_runs<'k>(
        self,
        keys: &'k [SortKey],
        types: &[DataType],
    ) -> Vec<Box<dyn SortRun<'k> + 'k>> {
        let mut runs: Vec<_> = self
            .runs
            .into_iter()
            .map(|reader| disk_run(reader, keys, types))
            .collect();
        if !self.items.is_empty() {
            let items = self
                .items
                .into_iter()
                .map(|(values, seq, row)| HeapItem {
                    keys: values,
                    seq,
                    row,
                    sort_keys: keys,
                })
                .collect();
            runs.push(MemoryRun::reserved(items, self.held));
        }
        runs
    }
}

impl<'k> SortBuffer<'k> {
    pub(super) fn new(
        keys: &'k [SortKey],
        types: &'k [DataType],
        retain: Option<usize>,
        threshold: u64,
        manager: Option<Arc<SpillManager>>,
        memory: &crate::memory::MemoryTracker,
    ) -> Self {
        let held = if manager.is_some() {
            Reservation::spillable(memory)
        } else {
            Reservation::batched(memory)
        };
        Self {
            keys,
            types,
            retain,
            all: Vec::new(),
            top: retain.map(TopK::new),
            held,
            threshold: SpillManager::working_budget(memory, threshold),
            manager,
            runs: SpillRuns::default(),
        }
    }

    fn take_items(&mut self) -> Vec<HeapItem<'k>> {
        match self.top.take() {
            Some(top) => {
                self.top = self.retain.map(TopK::new);
                top.heap.into_vec()
            }
            None => std::mem::take(&mut self.all),
        }
    }

    fn flush(&mut self) -> Result<()> {
        let mut items = self.take_items();
        let manager = self.manager.as_ref().expect("spill enabled");
        let reader = write_items(manager, &mut items, self.keys, self.types)?;
        drop(items);
        self.held.shrink(self.held.bytes());
        self.runs.add(
            reader,
            manager,
            self.keys,
            self.types,
            self.retain.unwrap_or(usize::MAX),
            self.threshold,
        )
    }

    pub(super) fn push(&mut self, item: HeapItem<'k>) -> Result<()> {
        let bytes = item.bytes();
        let mut freed = match &self.top {
            Some(top) => match top.replacement(&item) {
                Some(bytes) => bytes,
                None => return Ok(()),
            },
            None => 0,
        };
        if self.manager.is_some()
            && self.held.bytes() > 0
            && self
                .held
                .bytes()
                .saturating_sub(freed)
                .saturating_add(bytes)
                > self.threshold
        {
            self.flush()?;
            freed = 0;
        }
        if let Err(error) = self.held.grow(bytes.saturating_sub(freed)) {
            if self.manager.is_none() || self.held.bytes() == 0 {
                return Err(error);
            }
            self.flush()?;
            self.held.grow(bytes)?;
            freed = 0;
        }
        self.held.shrink(freed.saturating_sub(bytes));
        match &mut self.top {
            Some(top) => {
                top.offer(item);
            }
            None => self.all.push(item),
        }
        Ok(())
    }

    pub(super) fn block<
        C: coordinator_expr::EvalContext + coordinator_functions::TableFunctionContext,
    >(
        &mut self,
        block: &coordinator_columns::Block,
        first: u128,
        ctx: &mut C,
    ) -> Result<()> {
        let columns = self
            .keys
            .iter()
            .map(|k| coordinator_expr::eval_block(&k.expr, &k.ty, block, ctx))
            .collect::<Result<Vec<_>>>()?;
        if self.retain == Some(0) {
            return Ok(());
        }
        let reserved = self.retain.is_none() && block.rows() != 0 && {
            // Each heap item owns two vectors, one for keys and one for values.
            let headers = 2 * size_of::<Vec<Value>>() as u64 * block.rows() as u64;
            let bytes = self
                .keys
                .iter()
                .zip(&columns)
                .map(|(key, col)| (&key.ty, Some(col)))
                .chain(
                    self.types
                        .iter()
                        .zip(block.columns())
                        .map(|(ty, col)| (ty, col.as_ref())),
                )
                .try_fold(headers, |sum, (ty, col)| {
                    sum.checked_add(retained_column_bytes(ty, col, block.rows())?)
                });
            bytes.is_some_and(|bytes| {
                (self.manager.is_none()
                    || self.held.bytes().saturating_add(bytes) <= self.threshold)
                    && self.held.grow(bytes).is_ok()
            })
        };
        let dense = self
            .retain
            .and_then(|_| sortkey::dense_key_slices(&columns));
        for i in 0..block.rows() {
            if i % 256 == 0 {
                ctx.check_deadline()?;
            }
            let seq = first + i as u128;
            if let Some(top) = &self.top
                && top.heap.len() == top.retain
                && let Some(last) = top.heap.peek()
            {
                let ordering = match dense
                    .as_ref()
                    .and_then(|slices| sortkey::compare_dense_row(slices, i, &last.keys, self.keys))
                {
                    Some(ordering) => ordering,
                    None => sortkey::compare_column_keys(&columns, i, &last.keys, self.keys)?,
                };
                if !ordering.then(seq.cmp(&last.seq)).is_lt() {
                    continue;
                }
            }
            let keys = columns
                .iter()
                .map(|c| c.value(i))
                .collect::<Result<Vec<_>>>()?;
            let mut item = HeapItem {
                keys,
                seq,
                row: Vec::with_capacity(self.types.len()),
                sort_keys: self.keys,
            };
            for (ty, col) in self.types.iter().zip(block.columns()) {
                item.row.push(match col {
                    Some(column) => column.value(i)?,
                    None => ty.default_value(),
                });
            }
            if reserved {
                self.all.push(item);
            } else {
                self.push(item)?;
            }
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> SortBatch {
        let mut items = self.take_items();
        items.sort_unstable_by(HeapItem::output_cmp);
        self.held.settle();
        SortBatch {
            runs: self.runs.into_readers().collect(),
            items: items.into_iter().map(|i| (i.keys, i.seq, i.row)).collect(),
            held: self.held,
        }
    }
}

/**
 * One buffered candidate in the bounded top-k heap: its precomputed sort-key values, the
 * input sequence index (`seq` — the stability tiebreak, lower = earlier), the row, and a
 * borrow of the sort modifiers so [`Ord`] can rank two items.
 *
 * `Ord` IS the desired OUTPUT ORDER — `compare_sort_keys` on the keys, then ascending
 * `seq` for ties — NOT its reverse. `std::collections::BinaryHeap` is a MAX-heap, so its
 * root is the greatest item, i.e. the one that sorts LAST: exactly the row to EVICT to
 * keep the `retain` SMALLEST (first-k) rows. Two items compare `Equal` only when both
 * their keys AND `seq` match, which never happens (`seq` is unique per row), so the order
 * is total and the retained set — and its final order — is deterministic and equals the
 * first-`retain` prefix of the stable full sort.
 */
pub(crate) struct HeapItem<'k> {
    /** The row's precomputed sort-key values, one per `sort_keys` entry. */
    pub(crate) keys: Vec<Value>,
    /**
     * Input position; unique per row, so it breaks every key tie. On one thread the
     * row's number in the input; on a thread of a parallel sort (`ops::parallel`) its
     * morsel's number in the high 64 bits and its number in the morsel in the low, which
     * orders the rows of all threads as one scan would.
     */
    pub(crate) seq: u128,
    /** The input row emitted if this item is retained. */
    pub(crate) row: Row,
    /** The `ORDER BY` modifiers `keys` are compared under. */
    pub(crate) sort_keys: &'k [SortKey],
}

impl HeapItem<'_> {
    /** The output order: the sort keys, then ascending `seq`. Never `Equal` for two rows. */
    pub(crate) fn output_cmp(&self, other: &Self) -> Ordering {
        sortkey::compare_sort_keys(&self.keys, &other.keys, self.sort_keys)
            .then(self.seq.cmp(&other.seq))
    }

    /** The bytes the item's keys and row take, as counted against the memory budget. */
    pub(crate) fn bytes(&self) -> u64 {
        row_bytes(&self.keys) + row_bytes(&self.row)
    }
}

impl Ord for HeapItem<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.output_cmp(other)
    }
}

impl PartialOrd for HeapItem<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for HeapItem<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.output_cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem<'_> {}

pub(crate) trait SortRun<'k> {
    fn read_buffer_bytes(&self) -> usize {
        0
    }
    fn next_item(&mut self) -> Result<Option<HeapItem<'k>>>;
}

pub(crate) struct MemoryRun<'k> {
    items: std::vec::IntoIter<HeapItem<'k>>,
    held: Reservation,
}

impl<'k> MemoryRun<'k> {
    pub(super) fn reserved(
        items: Vec<HeapItem<'k>>,
        held: Reservation,
    ) -> Box<dyn SortRun<'k> + 'k> {
        Box::new(Self {
            items: items.into_iter(),
            held,
        })
    }
}

impl<'k> SortRun<'k> for MemoryRun<'k> {
    fn next_item(&mut self) -> Result<Option<HeapItem<'k>>> {
        let item = self.items.next();
        if let Some(item) = &item {
            self.held.shrink(item.bytes());
            self.held.settle();
        }
        Ok(item)
    }
}

struct DiskRun<'k> {
    reader: SpillReader,
    input_types: Vec<DataType>,
    key_types: Vec<DataType>,
    sort_keys: &'k [SortKey],
}

impl<'k> SortRun<'k> for DiskRun<'k> {
    fn read_buffer_bytes(&self) -> usize {
        self.reader.read_buffer_bytes()
    }
    fn next_item(&mut self) -> Result<Option<HeapItem<'k>>> {
        let Some(record) = self.reader.next_record()? else {
            return Ok(None);
        };
        let mut input = record;
        let seq = read_u128(&mut input)?;
        let keys = read_values_prefix(&self.key_types, &mut input)?;
        let row = read_values_prefix(&self.input_types, &mut input)?;
        if !input.is_empty() {
            return Err(coordinator_types::Error::format(
                "sort spill record has trailing bytes",
            ));
        }
        Ok(Some(HeapItem {
            keys,
            seq,
            row,
            sort_keys: self.sort_keys,
        }))
    }
}

struct RunHead<'k> {
    item: HeapItem<'k>,
    run: usize,
}

impl<'k> Ord for RunHead<'k> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.item.output_cmp(&self.item)
    }
}
impl<'k> PartialOrd for RunHead<'k> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<'k> PartialEq for RunHead<'k> {
    fn eq(&self, other: &Self) -> bool {
        self.item.output_cmp(&other.item) == Ordering::Equal
    }
}
impl<'k> Eq for RunHead<'k> {}

pub(crate) struct SortedRuns<'k> {
    runs: Vec<Box<dyn SortRun<'k> + 'k>>,
    heads: BinaryHeap<RunHead<'k>>,
    held: Reservation,
    remaining: usize,
    error: Option<coordinator_types::Error>,
}

impl<'k> SortedRuns<'k> {
    pub(crate) fn new(
        rt: &mut Runtime,
        runs: Vec<Box<dyn SortRun<'k> + 'k>>,
        remaining: usize,
        sort_keys: &'k [SortKey],
        input_types: &[DataType],
    ) -> Result<Self> {
        Self::with_budget(
            rt,
            runs,
            remaining,
            sort_keys,
            input_types,
            rt.query_settings().max_sort_memory,
        )
    }

    pub(super) fn with_budget(
        rt: &mut Runtime,
        runs: Vec<Box<dyn SortRun<'k> + 'k>>,
        remaining: usize,
        sort_keys: &'k [SortKey],
        input_types: &[DataType],
        threshold: u64,
    ) -> Result<Self> {
        let budget = [threshold, rt.memory().limit()]
            .into_iter()
            .filter(|&b| b > 0)
            .min()
            .unwrap_or(u64::MAX);
        let head = runs
            .iter()
            .map(|r| r.read_buffer_bytes())
            .max()
            .unwrap_or(0);
        if head == 0 {
            return Self::single(rt.memory(), runs, remaining);
        }
        let fan_in = merge_width(budget, head);
        let mut queue = std::collections::VecDeque::from(runs);
        while queue.len() > fan_in {
            let batch = queue.drain(..fan_in).collect();
            let manager = rt.spill_manager()?;
            let reader = merge_file(&manager, batch, remaining, sort_keys, input_types)?;
            queue.push_back(disk_run(reader, sort_keys, input_types));
        }
        Self::single(rt.memory(), queue.into(), remaining)
    }

    fn single(
        memory: &MemoryTracker,
        runs: Vec<Box<dyn SortRun<'k> + 'k>>,
        remaining: usize,
    ) -> Result<Self> {
        let mut this = Self {
            runs,
            heads: BinaryHeap::new(),
            held: Reservation::new(memory),
            remaining,
            error: None,
        };
        for run in 0..this.runs.len() {
            if let Some(item) = this.runs[run].next_item()? {
                this.held.grow(item.bytes())?;
                this.heads.push(RunHead { item, run });
            }
        }
        Ok(this)
    }

    pub(super) fn next_item(&mut self, rt: &mut Runtime) -> Result<Option<HeapItem<'k>>> {
        rt.check_deadline()?;
        self.pop()
    }

    fn pop(&mut self) -> Result<Option<HeapItem<'k>>> {
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        let Some(RunHead { item, run }) = self.heads.pop() else {
            return Ok(None);
        };
        let previous = item.bytes();
        let next = if self.remaining > 1 {
            self.runs[run]
                .next_item()
                .inspect_err(|_| self.held.shrink(previous))?
        } else {
            None
        };
        if let Some(next) = next {
            let bytes = next.bytes();
            if let Err(error) = self.held.grow(bytes.saturating_sub(previous)) {
                self.held.shrink(previous);
                self.error = Some(error);
            } else {
                self.held.shrink(previous.saturating_sub(bytes));
                self.heads.push(RunHead { item: next, run });
            }
        } else {
            self.held.shrink(previous);
        }
        self.remaining = self.remaining.saturating_sub(1);
        Ok(Some(item))
    }

    pub(super) fn next_block(
        &mut self,
        rt: &mut Runtime,
        schema: Arc<coordinator_columns::BlockSchema>,
    ) -> Result<Option<coordinator_columns::Block>> {
        let mut rows = Vec::new();
        let mut held = Reservation::new(rt.memory());
        let limit = match rt.memory().limit() {
            0 => 1 << 20,
            limit => (limit.saturating_sub(rt.memory().used()) / 2).clamp(1, 1 << 20),
        };
        while rows.len() < 8192 && held.bytes() < limit {
            let Some(row) = self.next_row(rt)? else { break };
            held.grow(row_bytes(&row))?;
            rows.push(row);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        coordinator_columns::Block::from_rows(schema, rows).map(Some)
    }

    pub(crate) fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        Ok(self.next_item(rt)?.map(|item| item.row))
    }
}

/**
 * A bounded top-k accumulator: a max-heap that retains only the `retain` smallest items
 * offered to it (smallest in [`HeapItem`] output order). The whole memory win of the
 * operator lives here — the heap never holds more than `retain` rows, so peak retained
 * memory is `O(retain)`, independent of how many rows are offered.
 */
pub(crate) struct TopK<'k> {
    /** Maximum number of items kept (`offset + limit`). */
    retain: usize,
    /** The kept items; the root is the one that sorts last (the next to evict). */
    heap: BinaryHeap<HeapItem<'k>>,
    /**
     * The greatest retained size observed — a test-only witness the non-materialization
     * unit tests assert on. Gated out of non-test builds so it costs the hot `offer` path
     * nothing.
     */
    #[cfg(test)]
    peak: usize,
}

impl<'k> TopK<'k> {
    /** An empty accumulator that keeps at most `retain` items. */
    pub(crate) fn new(retain: usize) -> Self {
        // Cap the EAGER allocation so a huge-but-valid LIMIT does not pre-allocate a giant
        // heap; it still grows to hold `min(retain, N)` rows, keeping peak memory O(retain).
        let cap = retain.saturating_add(1).min(RETAIN_PREALLOC_CAP);
        TopK {
            retain,
            heap: BinaryHeap::with_capacity(cap),
            #[cfg(test)]
            peak: 0,
        }
    }

    /** Bytes freed by admitting a candidate, or None if the heap would reject it. */
    pub(super) fn replacement(&self, item: &HeapItem<'k>) -> Option<u64> {
        if self.heap.len() < self.retain {
            return Some(0);
        }
        self.heap
            .peek()
            .filter(|worst| item < *worst)
            .map(HeapItem::bytes)
    }

    /**
     * Offer one candidate, keeping the heap at the `retain` smallest items seen so far.
     *
     * Below capacity, push. Once full, the COMMON case — a row no better than the current
     * worst kept (the max-heap root) — is a single O(1) comparison with NO heap mutation;
     * only a row that displaces the worst pays one O(log retain) sift-down (via `PeekMut`,
     * which re-sifts on drop ONLY when the root was actually mutated). That is strictly less
     * work than an unconditional push-then-pop (two heap operations) on every row, and it
     * never transiently exceeds `retain`.
     *
     * Stability is preserved: `seq` strictly increases, so a later row whose keys equal the
     * root compares GREATER (never `< *worst`) and is rejected — ties keep the earliest
     * rows, exactly as the stable full sort does. `retain == 0` keeps nothing (the fill
     * branch is skipped and `peek_mut` on the empty heap is a no-op).
     *
     * # Returns
     *
     * The item the heap no longer holds: the evicted worst, or `item` itself when it is
     * not kept; `None` when the heap took `item` below capacity. The caller gives the
     * returned item's memory back to the budget.
     */
    pub(crate) fn offer(&mut self, item: HeapItem<'k>) -> Option<HeapItem<'k>> {
        let dropped = if self.heap.len() < self.retain {
            self.heap.push(item);
            None
        } else if let Some(mut worst) = self.heap.peek_mut() {
            // At capacity: replace the worst kept row iff the new one is strictly smaller in
            // output order, else drop it in O(1) (no heap mutation).
            if item < *worst {
                Some(std::mem::replace(&mut *worst, item))
            } else {
                Some(item)
            }
        } else {
            Some(item)
        };
        #[cfg(test)]
        {
            self.peak = self.peak.max(self.heap.len());
        }
        // The O(retain) invariant, checked on the REAL path in every debug (test) build: a
        // materializing regression (buffering all N) trips this immediately.
        debug_assert!(
            self.heap.len() <= self.retain,
            "TopK retained {} rows, exceeding retain {}",
            self.heap.len(),
            self.retain
        );
        dropped
    }

    /**
     * Drain the heap into `(keys, row)` pairs in ascending output order (the stream
     * order). `BinaryHeap::into_sorted_vec` sorts ascending by the item `Ord`, which is
     * the output order, so this is exactly the first-`retain` prefix of the stable full
     * sort, in order.
     */
    #[cfg(test)]
    fn into_sorted_pairs(self) -> Vec<(Vec<Value>, Row)> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|it| (it.keys, it.row))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{Plan, PlanNode};
    use coordinator_types::{Collation, DataType, Value};

    use super::*;

    /** A BINARY key on column 0, `DESC` when `desc`. */
    fn key(desc: bool) -> SortKey {
        SortKey {
            expr: EvalExpr::Column(0),
            ty: DataType::Int64,
            desc,
            nulls_first: None,
            collation: Collation::Binary,
        }
    }

    // ---- TopK: the memory-bound + correctness witness on the real structure ----

    /** A `HeapItem` over a single integer key column, for the structure tests. */
    fn item<'k>(k: i64, seq: u128, keys: &'k [SortKey]) -> HeapItem<'k> {
        HeapItem {
            keys: vec![Value::Int64(k)],
            seq,
            row: vec![Value::Int64(k)],
            sort_keys: keys,
        }
    }

    #[test]
    fn topk_never_retains_more_than_k_and_keeps_the_k_smallest() {
        // The non-materialization proof: offer 5000 shuffled keys with retain=3 and assert
        // the heap NEVER holds more than 3 rows (a full-materialize regression would hold
        // ~5000 and fail here), and that the survivors are the 3 smallest, in order.
        let keys = [key(false)];
        let retain = 3;
        let mut topk = TopK::new(retain);
        // A deterministic shuffle of 0..5000 (a full-period LCG step, coprime to 5000).
        let n: i64 = 5000;
        let mut x: i64 = 1234;
        for seq in 0..n as u128 {
            x = (x + 2_237) % n; // step by a value coprime to 5000 => visits every residue
            topk.offer(item(x, seq, &keys));
            assert!(topk.len() <= retain, "retained {} > {}", topk.len(), retain);
        }
        assert_eq!(
            topk.peak(),
            retain,
            "steady retained size is exactly retain once filled"
        );
        let got: Vec<i64> = topk
            .into_sorted_pairs()
            .into_iter()
            .map(|(_, row)| match row[0] {
                Value::Int64(i) => i,
                ref other => panic!("expected Int64, got {other:?}"),
            })
            .collect();
        assert_eq!(got, vec![0, 1, 2], "the 3 smallest keys, ascending");
    }

    #[test]
    fn topk_breaks_ties_by_input_order_lowest_seq_wins() {
        // All keys equal => the retained set is decided purely by the stability tiebreak:
        // keep the EARLIEST rows (lowest seq), in seq order. This is what makes the bounded
        // result byte-identical to the stable full sort truncated to k. The row payload
        // carries `seq` so the kept rows' original positions are directly observable.
        let keys = [key(false)];
        let retain = 3;
        let mut topk = TopK::new(retain);
        for seq in 0..1000u128 {
            let it = HeapItem {
                keys: vec![Value::Int64(42)], // identical key for every row
                seq,
                row: vec![Value::Int64(seq as i64)],
                sort_keys: &keys,
            };
            topk.offer(it);
            assert!(topk.len() <= retain);
        }
        let kept_seqs: Vec<i64> = topk
            .into_sorted_pairs()
            .into_iter()
            .map(|(_, row)| match row[0] {
                Value::Int64(i) => i,
                ref other => panic!("expected Int64, got {other:?}"),
            })
            .collect();
        assert_eq!(
            kept_seqs,
            vec![0, 1, 2],
            "ties keep the earliest rows, in input order"
        );
    }

    #[test]
    fn topk_retain_zero_keeps_nothing() {
        let keys = [key(false)];
        let mut topk = TopK::new(0);
        for seq in 0..10u128 {
            topk.offer(item(seq as i64, seq, &keys));
            assert_eq!(topk.len(), 0, "retain 0 holds nothing");
        }
        assert!(topk.into_sorted_pairs().is_empty());
    }

    impl TopK<'_> {
        /** The number of items currently retained. */
        fn len(&self) -> usize {
            self.heap.len()
        }
        /** The greatest retained size seen so far. */
        fn peak(&self) -> usize {
            self.peak
        }
    }

    // ---- SortCursor end-to-end: the bounded cursor emits the correct first-k ----

    /**
     * An `n`-row single-column source yielding descending keys `n-1, n-2, …, 0`, so the
     * correct ascending top-k is the LAST rows pulled — a materialize-then-truncate that
     * ignored ordering would get this wrong.
     */
    struct DescSource {
        /** The next key to yield; the source ends once it drops below zero. */
        next: i64,
    }

    impl RowCursor for DescSource {
        fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
            if self.next < 0 {
                return Ok(None);
            }
            let v = self.next;
            self.next -= 1;
            Ok(Some(vec![Value::Int64(v)]))
        }
    }

    #[test]
    fn sort_cursor_bounded_emits_first_k_over_a_large_source() {
        // Drive the REAL cursor over 5000 rows with LIMIT 3. Correctness: the emitted rows
        // are the 3 smallest, ascending. Memory: the `debug_assert!` in `TopK::offer` runs
        // on this real path in the (debug) test build and trips if the heap ever exceeds
        // retain — the end-to-end non-materialization guard.
        let cat = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
        let plan = Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        };
        let session = coordinator_storage::StorageSession::new(
            std::sync::Arc::new(coordinator_storage::EngineRegistry::new()),
            std::sync::Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let keys = [key(false)];
        let sl = SortLimit {
            retain: 3,
            with_ties: false,
        };
        let source = DescSource { next: 4999 };

        let types = [DataType::Int64];
        let mut cur = sort(env, &types, &keys, Some(&sl), Box::new(source));
        let mut rt = Runtime::new();
        let mut got = Vec::new();
        while let Some(row) = cur.next_row(&mut rt).unwrap() {
            got.push(match row[0] {
                Value::Int64(i) => i,
                ref other => panic!("expected Int64, got {other:?}"),
            });
        }
        assert_eq!(
            got,
            vec![0, 1, 2],
            "bounded sort emits the 3 smallest, ascending"
        );
    }

    #[test]
    fn sort_cursor_bounded_matches_full_sort_with_offset() {
        // retain = offset + limit: `LIMIT 3 OFFSET 2` keeps the first 5 ordered rows; the
        // cursor here emits those 5 (the Limit node, absent in this unit, would then skip
        // 2 and take 3). Compare against the full ascending order truncated to 5.
        let cat = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
        let plan = Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        };
        let session = coordinator_storage::StorageSession::new(
            std::sync::Arc::new(coordinator_storage::EngineRegistry::new()),
            std::sync::Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let keys = [key(false)];
        let sl = SortLimit {
            retain: 5,
            with_ties: false,
        };
        let source = DescSource { next: 99 };

        let types = [DataType::Int64];
        let mut cur = sort(env, &types, &keys, Some(&sl), Box::new(source));
        let mut rt = Runtime::new();
        let mut got = Vec::new();
        while let Some(row) = cur.next_row(&mut rt).unwrap() {
            got.push(match row[0] {
                Value::Int64(i) => i,
                ref other => panic!("expected Int64, got {other:?}"),
            });
        }
        assert_eq!(
            got,
            vec![0, 1, 2, 3, 4],
            "retain = offset + limit = 5 smallest, ascending"
        );
    }
}
