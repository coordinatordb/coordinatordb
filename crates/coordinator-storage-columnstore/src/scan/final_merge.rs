/*!
 * [`FinalMergeCursor`]: streaming read-time `FINAL` k-way merge and folding cursor for
 * `ColumnStore` tables with active merge modes (`replace` or `sum`).
 *
 * # Soundness Invariants
 *
 * - Parts are grouped per partition while strictly preserving `snapshot.parts` slice order
 *   within each partition (committed `base_parts` oldest-to-newest followed by uncommitted
 *   MVCC `staged_parts`), never re-sorting by `PartName`.
 * - Every partition — including single-part partitions — streams through [`MergeFolder`]
 *   with `drop_tombstones = true` so intra-part duplicate keys fold and winning tombstones
 *   are suppressed.
 * - Only sorting-key bounds (`ranges`) and partition filters prune parts/granules before
 *   folding; non-key skipping indexes, projections, and non-key pre-fold predicates are
 *   never used to drop rows before folding.
 * - Virtual `ALIAS` / computed columns, `prewhere`, and `runtime_filters` are evaluated
 *   strictly post-fold on the assembled folded block.
 * - Memory for loaded input granules, the single buffered key group in [`MergeFolder`],
 *   and output block buffers is accounted against [`MemoryTracker`] via [`Reservation`].
 */

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer, RowSelection,
};
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    ComputedColumn, RowExpr, RuntimeFilterBinding, ScanCursor, ScanMetrics, ScanRequest,
};
use coordinator_types::{Result, Row, Value};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns, read_into};
use crate::key::compare_key_rows;
use crate::mask::GranuleSkips;
use crate::merge_mode::{MergeFolder, ResolvedMergeMode};
use crate::observer::Observer;
use crate::part::reader::{PartReader, ReadAhead};
use crate::partition::PartitionId;
use crate::parts::PartEntry;

use super::{
    GranuleBatches, OwnedRange, PartTracker, Pruning, ReadSchema, may_hold, table_block_schema,
};

/** Maximum folded rows accumulated per emitted [`ColumnBlock`]. */
const FINAL_BLOCK_ROWS: usize = 8192;

/** One opened part inside the currently active partition merge. */
struct FinalInput<'f> {
    reader: PartReader<'f>,
    mask: Option<Arc<RoaringTreemap>>,
    granules: GranuleBatches,
    columns: PartColumns<'f>,
    /** Destination slot for each `columns.stored`: `Ok(layout_slot)` or `Err(extra_slot)`. */
    stored_targets: Vec<std::result::Result<usize, usize>>,
    /** Destination slot in `values` for each `columns.constants` that belongs to `layout_positions`. */
    constant_targets: Vec<Option<usize>>,
    /** Stored/extra dependencies needed to evaluate missing stored columns' computed defaults. */
    computed_layout_reads: Vec<(usize, usize)>,
    computed_extra_reads: Vec<(usize, usize)>,
    /** Loaded granule buffers aligned with `layout_positions`. */
    values: Vec<ColumnBuffer>,
    /** Extra dependency buffers only needed to evaluate missing stored column defaults on old parts. */
    extra_values: Vec<ColumnBuffer>,
    /** Scratch buffers for type casts and per-part computed default evaluation. */
    row_scratch: Vec<Value>,
    cast_scratch: Vec<Value>,
    layout_positions: Arc<[usize]>,
    /** Column positions reported to `observer.granule_columns_read`. */
    observed_positions: Vec<usize>,
    /** Memory reservation for loaded granule buffers. */
    held: Reservation,
    /** Current granule state. */
    first: u64,
    at: usize,
    rows: usize,
    skips: GranuleSkips,
}

impl<'f> FinalInput<'f> {
    /**
     * Advance to the next non-deleted row in this part, loading the next selected granule
     * when needed. Returns `Ok(false)` once the part is exhausted.
     */
    fn ready(
        &mut self,
        source: &PartSource<'f>,
        schema: &ReadSchema,
        observer: Option<&dyn Observer>,
        metrics: Option<&ScanMetrics>,
    ) -> Result<bool> {
        loop {
            self.at = self.skips.next_kept(self.at);
            if self.at < self.rows {
                return Ok(true);
            }
            let pruning = Pruning {
                table: &schema.shape.def,
                key: &schema.shape.key,
                projections: false,
                reader: &self.reader,
                mask: self.mask.as_deref(),
            };
            let Some(granule) = self.granules.next(&pruning, &[], observer, metrics, 0)? else {
                // Release granule buffer memory once the part finishes.
                self.values.iter_mut().for_each(ColumnBuffer::clear);
                self.extra_values.iter_mut().for_each(ColumnBuffer::clear);
                let held = self.held.bytes();
                if held > 0 {
                    self.held.shrink(held);
                }
                return Ok(false);
            };
            self.load(granule, source, schema, observer, metrics)?;
            self.at = 0;
        }
    }

    fn load(
        &mut self,
        granule: u64,
        _source: &PartSource<'f>,
        schema: &ReadSchema,
        observer: Option<&dyn Observer>,
        metrics: Option<&ScanMetrics>,
    ) -> Result<()> {
        let layout = self.reader.meta().layout();
        self.first = layout.first(granule);
        self.rows = self.reader.granule_rows(granule);
        self.skips.load(self.mask.as_deref(), self.first, self.rows);
        self.values.iter_mut().for_each(ColumnBuffer::clear);
        self.extra_values.iter_mut().for_each(ColumnBuffer::clear);

        for (column, &target) in self.columns.stored.iter_mut().zip(&self.stored_targets) {
            let dest = match target {
                Ok(slot) => &mut self.values[slot],
                Err(extra_slot) => &mut self.extra_values[extra_slot],
            };
            read_into(column, granule, dest, &mut self.cast_scratch)?;
        }
        for ((_, value), &target) in self.columns.constants.iter().zip(&self.constant_targets) {
            if let Some(slot) = target {
                for _ in 0..self.rows {
                    self.values[slot].push(value.clone())?;
                }
            }
        }
        if !self.columns.computed.is_empty() {
            for (pos, value) in &self.columns.constants {
                self.row_scratch[*pos] = value.clone();
            }
            for at in 0..self.rows {
                for &(slot, position) in &self.computed_layout_reads {
                    self.row_scratch[position] = self.values[slot].value(at)?;
                }
                for &(extra_slot, position) in &self.computed_extra_reads {
                    self.row_scratch[position] = self.extra_values[extra_slot].value(at)?;
                }
                for (position, expr) in &self.columns.computed {
                    let value = expr.eval(&self.row_scratch)?;
                    if let Ok(slot) = self.layout_positions.binary_search(position) {
                        self.values[slot].push(value.clone())?;
                    }
                    self.row_scratch[*position] = value;
                }
            }
        }

        let allocated: u64 = self
            .values
            .iter()
            .chain(&self.extra_values)
            .map(ColumnBuffer::allocated_bytes)
            .sum();
        let current_held = self.held.bytes();
        if allocated > current_held {
            self.held.grow(allocated - current_held)?;
        } else if current_held > allocated {
            self.held.shrink(current_held - allocated);
        }

        if let Some(observer) = observer
            && !self.observed_positions.is_empty()
        {
            observer.granule_columns_read(&schema.shape.def.name, &self.observed_positions);
        }
        if let Some(m) = metrics {
            m.add_granules_read(1);
            m.add_rows_scanned(self.skips.left(0, self.rows));
        }
        Ok(())
    }
}

/** Active k-way merge state for one partition. */
struct ActivePartition<'f> {
    inputs: Vec<FinalInput<'f>>,
    heap: Vec<usize>,
    folder: MergeFolder,
}

/**
 * Streaming read-time `FINAL` merge cursor.
 *
 * Processes one partition at a time with bounded memory: one granule per part in the
 * current partition, one buffered key group in [`MergeFolder`], and one output block of
 * up to [`FINAL_BLOCK_ROWS`] folded rows.
 */
pub struct FinalMergeCursor<'f> {
    source: PartSource<'f>,
    schema: Arc<ReadSchema>,
    block_schema: Arc<ColumnBlockSchema>,
    observer: Option<&'f dyn Observer>,
    ranges: Vec<OwnedRange>,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    /** Sorted unique stored column positions read from parts and folded by `MergeFolder`. */
    layout_positions: Arc<[usize]>,
    /** Key column indices inside `layout_positions` (in sorting-key order). */
    key_slots: Vec<usize>,
    /** Virtual `ALIAS` / computed columns evaluated strictly post-fold, in dependency order. */
    post_fold_computed: Vec<(usize, Arc<dyn RowExpr>)>,
    /** Layout slots read by `post_fold_computed`: `(layout_slot, table_col_pos)`. */
    post_fold_inputs: Vec<(usize, usize)>,
    /** Constant fallback values for any requested virtual column without an expression. */
    post_fold_constants: Vec<(usize, Value)>,
    /** Remaining partitions to merge, each keeping exact `snapshot.parts` slice order. */
    partitions: VecDeque<Vec<Arc<PartEntry>>>,
    total_partitions: usize,
    current: Option<ActivePartition<'f>>,
    /** Single-block buffer used by `next_row` so row and block reads share one folding path. */
    buffered_block: Option<(ColumnBlock, usize)>,
    memory: MemoryTracker,
    metrics: Option<Arc<ScanMetrics>>,
    part_tracker: Option<Arc<PartTracker>>,
}

impl<'f> FinalMergeCursor<'f> {
    /**
     * Construct a streaming `FINAL` merge cursor over `parts`.
     *
     * # Errors
     *
     * Errors from compiling virtual `ALIAS` expressions when any virtual column is
     * requested.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mut source: PartSource<'f>,
        schema: Arc<ReadSchema>,
        observer: Option<&'f dyn Observer>,
        req: &ScanRequest<'_>,
        ranges: Vec<OwnedRange>,
        parts: &[Arc<PartEntry>],
        metrics: Option<Arc<ScanMetrics>>,
        part_tracker: Option<Arc<PartTracker>>,
    ) -> Result<FinalMergeCursor<'f>> {
        if let Some(m) = &metrics {
            source.set_metrics(Some(Arc::clone(m)));
        }
        let shape = &schema.shape;
        let def = &shape.def;
        let key = &shape.key;

        // 1. Collect all requested logical column positions (projection + prewhere + runtime filters).
        let mut requested: Vec<usize> = match req.columns {
            Some(cols) => cols.to_vec(),
            None => (0..def.columns.len()).collect(),
        };
        if let Some(expr) = req.prewhere {
            requested.extend(coordinator_expr::column_refs(expr));
        }
        let runtime_filters: Arc<[RuntimeFilterBinding]> = req
            .runtime_filters
            .iter()
            .filter(|rf| {
                !rf.filter.is_bypassed()
                    && rf.column < def.columns.len()
                    && rf
                        .filter
                        .is_compatible_with(&def.columns[rf.column].data_type)
            })
            .cloned()
            .collect();
        for rf in runtime_filters.iter() {
            requested.push(rf.column);
        }
        requested.sort_unstable();
        requested.dedup();

        // 2. Separate stored columns from virtual ALIAS columns, expanding virtual dependencies.
        let mut needed_stored: Vec<usize> = Vec::new();
        let mut post_fold_computed: Vec<(usize, Arc<dyn RowExpr>)> = Vec::new();
        let mut post_fold_constants: Vec<(usize, Value)> = Vec::new();
        let mut fills_cache: Option<Arc<Vec<ComputedColumn>>> = None;
        let mut visited_virtual = vec![false; def.columns.len()];

        for &pos in &requested {
            if pos >= def.columns.len() {
                continue;
            }
            if def.stores_column(pos) {
                needed_stored.push(pos);
            } else {
                expand_virtual_column(
                    pos,
                    def,
                    &shape.fills,
                    source.files(),
                    &mut fills_cache,
                    &mut visited_virtual,
                    &mut needed_stored,
                    &mut post_fold_computed,
                    &mut post_fold_constants,
                )?;
            }
        }

        // 3. Always include sorting key and Replace control columns (version / delete).
        // For Sum mode, unprojected sum columns are intentionally excluded so they are not read.
        needed_stored.extend(key.columns.iter().copied());
        if let ResolvedMergeMode::Replace { version, delete } = &shape.merge_mode {
            if let Some(v) = version {
                needed_stored.push(v.position);
            }
            if let Some(d) = delete {
                needed_stored.push(d.position);
            }
        }
        needed_stored.retain(|&pos| pos < def.columns.len() && def.stores_column(pos));
        needed_stored.sort_unstable();
        needed_stored.dedup();

        if let Some(observer) = observer {
            observer.columns_read(&def.name, &needed_stored);
        }

        let layout_positions: Arc<[usize]> = Arc::from(needed_stored);
        let key_slots: Vec<usize> = key
            .columns
            .iter()
            .filter_map(|c| layout_positions.binary_search(c).ok())
            .collect();

        let mut post_fold_inputs = Vec::new();
        for (_, expr) in &post_fold_computed {
            for &dep in expr.reads() {
                if let Ok(slot) = layout_positions.binary_search(&dep)
                    && !post_fold_inputs.contains(&(slot, dep))
                {
                    post_fold_inputs.push((slot, dep));
                }
            }
        }

        // 4. Group candidate parts by partition, strictly preserving `parts` slice order
        //    (base committed parts oldest-to-newest, followed by uncommitted MVCC staged parts).
        let mut partition_indices: HashMap<PartitionId, usize> = HashMap::new();
        let mut groups: Vec<Vec<Arc<PartEntry>>> = Vec::new();
        for part in parts.iter().filter(|p| may_hold(key, &ranges, p)) {
            let idx = *partition_indices
                .entry(part.name.partition)
                .or_insert_with(|| {
                    let next = groups.len();
                    groups.push(Vec::new());
                    next
                });
            groups[idx].push(Arc::clone(part));
        }
        let total_partitions = groups.len();
        let block_schema = table_block_schema(&schema);
        let memory = source.memory();

        Ok(FinalMergeCursor {
            source,
            schema,
            block_schema,
            observer,
            ranges,
            prewhere: req.prewhere.map(|expr| Arc::new(expr.clone())),
            runtime_filters,
            layout_positions,
            key_slots,
            post_fold_computed,
            post_fold_inputs,
            post_fold_constants,
            partitions: groups.into(),
            total_partitions,
            current: None,
            buffered_block: None,
            memory,
            metrics,
            part_tracker,
        })
    }

    /** Open the next non-empty partition and initialize its min-heap and `MergeFolder`. */
    fn open_next_partition(&mut self) -> Result<bool> {
        let shape = &self.schema.shape;
        let def = &shape.def;
        let key = &shape.key;
        let sparse = !self.ranges.is_empty();
        let read_ahead = if sparse {
            ReadAhead::Selected
        } else {
            ReadAhead::Sequential
        };

        while let Some(part_group) = self.partitions.pop_front() {
            let mut inputs: Vec<FinalInput<'f>> = Vec::with_capacity(part_group.len());
            for part in part_group {
                let reader = self
                    .source
                    .open(part.name, def, key)?
                    .with_read_ahead(read_ahead);
                let mask = self.source.mask(&part)?;
                let (mut granules, initial_granules) =
                    GranuleBatches::for_part_counted(key, &self.ranges, &reader, &part, None)?;
                if let Some(m) = &self.metrics {
                    m.add_granules_total(part.marks);
                    m.add_granules_pruned_pk(part.marks.saturating_sub(initial_granules));
                }
                granules.selective = sparse;
                let pruning = Pruning {
                    table: def,
                    key,
                    projections: false,
                    reader: &reader,
                    mask: mask.as_deref(),
                };
                if !granules.refill(&pruning, &[], self.observer, |_, _, _, _| {})? {
                    if let Some(m) = &self.metrics
                        && initial_granules == 0
                        && part.marks > 0
                    {
                        m.add_parts_pruned_pk(1);
                    }
                    continue;
                }
                if let Some(m) = &self.metrics {
                    if let Some(t) = &self.part_tracker {
                        t.mark_read(part.name, m);
                    } else {
                        m.add_parts_read(1);
                    }
                }
                let view = ColumnView {
                    def,
                    fills: &shape.fills,
                    pending: &self.schema.pending,
                    upto: u64::MAX,
                };
                let columns = PartColumns::open(
                    self.source.files(),
                    &reader,
                    &view,
                    part.name,
                    &self.layout_positions,
                )?;
                let mut stored_targets = Vec::with_capacity(columns.stored.len());
                let mut extra_values = Vec::new();
                let mut extra_positions: Vec<usize> = Vec::new();
                let mut observed_positions = Vec::with_capacity(columns.stored.len());
                for col in &columns.stored {
                    observed_positions.push(col.position);
                    match self.layout_positions.binary_search(&col.position) {
                        Ok(slot) => stored_targets.push(Ok(slot)),
                        Err(_) => {
                            let extra_slot = extra_values.len();
                            extra_values
                                .push(ColumnBuffer::new(&def.columns[col.position].data_type));
                            extra_positions.push(col.position);
                            stored_targets.push(Err(extra_slot));
                        }
                    }
                }
                let constant_targets: Vec<Option<usize>> = columns
                    .constants
                    .iter()
                    .map(|(pos, _)| self.layout_positions.binary_search(pos).ok())
                    .collect();
                let mut computed_layout_reads = Vec::new();
                let mut computed_extra_reads = Vec::new();
                for (_, expr) in &columns.computed {
                    for &dep in expr.reads() {
                        if columns.computed.iter().any(|(c, _)| *c == dep) {
                            continue;
                        }
                        if let Ok(slot) = self.layout_positions.binary_search(&dep) {
                            if !computed_layout_reads.contains(&(slot, dep)) {
                                computed_layout_reads.push((slot, dep));
                            }
                        } else if let Some(extra_slot) =
                            extra_positions.iter().position(|&p| p == dep)
                            && !computed_extra_reads.contains(&(extra_slot, dep))
                        {
                            computed_extra_reads.push((extra_slot, dep));
                        }
                    }
                }
                let values: Vec<ColumnBuffer> = self
                    .layout_positions
                    .iter()
                    .map(|&pos| ColumnBuffer::new(&def.columns[pos].data_type))
                    .collect();
                let mut input = FinalInput {
                    reader,
                    mask,
                    granules,
                    columns,
                    stored_targets,
                    constant_targets,
                    computed_layout_reads,
                    computed_extra_reads,
                    values,
                    extra_values,
                    row_scratch: vec![Value::Null; def.columns.len()],
                    cast_scratch: Vec::new(),
                    layout_positions: Arc::clone(&self.layout_positions),
                    observed_positions,
                    held: Reservation::new(&self.memory),
                    first: 0,
                    at: 0,
                    rows: 0,
                    skips: GranuleSkips::default(),
                };
                if input.ready(
                    &self.source,
                    &self.schema,
                    self.observer,
                    self.metrics.as_deref(),
                )? {
                    inputs.push(input);
                }
            }

            if inputs.is_empty() {
                continue;
            }
            let mut heap: Vec<usize> = (0..inputs.len()).collect();
            for at in (0..heap.len() / 2).rev() {
                sift_down(&mut heap, at, &inputs, &self.key_slots);
            }
            let folder = MergeFolder::new(
                &shape.merge_mode,
                key,
                &self.layout_positions,
                true,
                &self.memory,
            );
            self.current = Some(ActivePartition {
                inputs,
                heap,
                folder,
            });
            return Ok(true);
        }
        Ok(false)
    }

    /** Assemble a folded [`ColumnBlock`], computing virtual `ALIAS` columns and post-fold filters. */
    fn build_folded_block(
        &self,
        schema: &Arc<ColumnBlockSchema>,
        out: Vec<ColumnBuffer>,
        out_rows: usize,
    ) -> Result<ColumnBlock> {
        let def = &self.schema.shape.def;
        let mut columns: Vec<Option<Column>> = vec![None; schema.len()];

        // Compute virtual ALIAS columns strictly post-fold before moving `out` into `columns`.
        if !self.post_fold_computed.is_empty() {
            let mut computed_bufs: Vec<ColumnBuffer> = self
                .post_fold_computed
                .iter()
                .map(|(pos, _)| ColumnBuffer::new(&def.columns[*pos].data_type))
                .collect();
            for buf in &mut computed_bufs {
                buf.reserve(out_rows);
            }
            let mut scratch = vec![Value::Null; def.columns.len()];
            for (pos, value) in &self.post_fold_constants {
                scratch[*pos] = value.clone();
            }
            for row_idx in 0..out_rows {
                for &(slot, pos) in &self.post_fold_inputs {
                    scratch[pos] = out[slot].value(row_idx)?;
                }
                for ((pos, expr), buf) in self.post_fold_computed.iter().zip(&mut computed_bufs) {
                    let val = expr.eval(&scratch)?;
                    scratch[*pos] = val.clone();
                    buf.push(val)?;
                }
            }
            for ((pos, _), buf) in self.post_fold_computed.iter().zip(computed_bufs) {
                columns[*pos] = Some(Column::new(Arc::new(buf)));
            }
        }
        for (pos, value) in &self.post_fold_constants {
            columns[*pos] = Some(Column::constant(
                def.columns[*pos].data_type.clone(),
                value.clone(),
                out_rows,
            ));
        }
        for (&pos, buf) in self.layout_positions.iter().zip(out) {
            columns[pos] = Some(Column::new(Arc::new(buf)));
        }

        let mut block = ColumnBlock::new(Arc::clone(schema), columns, out_rows)?;

        // Apply any active runtime filters post-fold.
        if !self.runtime_filters.is_empty() && block.rows() > 0 {
            let mut selection = RowSelection::All;
            let total = block.rows();
            for rf in self.runtime_filters.iter() {
                if selection.len(total) == 0 {
                    break;
                }
                if rf.filter.is_bypassed() {
                    continue;
                }
                let Some(data) = rf.filter.data() else {
                    continue;
                };
                if data.is_empty() {
                    selection = RowSelection::range(0..0);
                    break;
                }
                if rf.column < block.schema().len()
                    && data.is_compatible_with(&block.schema().types()[rf.column])
                    && let Ok(col) = block.column(rf.column)
                {
                    let before = selection.len(total);
                    selection = rf.filter.filter_column(col, selection);
                    let after = selection.len(total);
                    if let Some(m) = &self.metrics
                        && before > after
                    {
                        m.add_rows_pruned_runtime_filter((before - after) as u64);
                    }
                }
            }
            if !matches!(selection, RowSelection::All) {
                block = block.selected(selection)?;
            }
        }

        // Apply prewhere post-fold.
        if let Some(expr) = &self.prewhere
            && block.rows() > 0
        {
            let selection = coordinator_expr::eval_block_prewhere_selection(expr, &block)?;
            if !matches!(selection, RowSelection::All) {
                block = block.selected(selection)?;
            }
            if let Some(m) = &self.metrics {
                m.add_rows_after_prewhere(block.rows() as u64);
            }
        }

        Ok(block)
    }

    /**
     * Step the active partition once, advancing its min-heap and returning the next folded
     * row (if any). Clears `self.current` once a partition drains completely.
     */
    fn next_folded_values(&mut self) -> Result<Option<Vec<Value>>> {
        loop {
            if self.current.is_none() && !self.open_next_partition()? {
                return Ok(None);
            }
            let active = self.current.as_mut().expect("active partition opened");
            if let Some(&top) = active.heap.first() {
                let input = &mut active.inputs[top];
                let emitted = active.folder.push_from_buffers(&input.values, input.at)?;
                input.at += 1;
                if !input.ready(
                    &self.source,
                    &self.schema,
                    self.observer,
                    self.metrics.as_deref(),
                )? {
                    let last = active.heap.pop().expect("heap has top");
                    if !active.heap.is_empty() {
                        active.heap[0] = last;
                        sift_down(&mut active.heap, 0, &active.inputs, &self.key_slots);
                    }
                } else {
                    sift_down(&mut active.heap, 0, &active.inputs, &self.key_slots);
                }
                if let Some(folded) = emitted {
                    return Ok(Some(folded.values));
                }
            } else {
                let emitted = active.folder.finish();
                self.current = None;
                if let Some(folded) = emitted {
                    return Ok(Some(folded.values));
                }
            }
        }
    }
}

impl ScanCursor for FinalMergeCursor<'_> {
    fn sorting_key(&self) -> Option<&[usize]> {
        (self.total_partitions <= 1).then_some(self.schema.shape.key.columns.as_slice())
    }

    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some((block, offset)) = &mut self.buffered_block {
                if *offset < block.rows() {
                    let mut row = vec![Value::Null; self.schema.shape.def.columns.len()];
                    block.fill_row(*offset, &mut row)?;
                    *offset += 1;
                    return Ok(Some(row));
                }
                self.buffered_block = None;
            }
            let schema = Arc::clone(&self.block_schema);
            let Some(block) = self.next_block(&schema)? else {
                return Ok(None);
            };
            self.buffered_block = Some((block, 0));
        }
    }

    fn next_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        if let Some((block, offset)) = self.buffered_block.take()
            && offset < block.rows()
        {
            return block
                .selected(RowSelection::range(offset as u32..block.rows() as u32))
                .map(Some);
        }
        loop {
            let mut out: Vec<ColumnBuffer> = self
                .layout_positions
                .iter()
                .map(|&pos| ColumnBuffer::new(&self.schema.shape.def.columns[pos].data_type))
                .collect();
            let mut out_rows = 0usize;
            let mut output_held = Reservation::new(&self.memory);

            while out_rows < FINAL_BLOCK_ROWS {
                let Some(values) = self.next_folded_values()? else {
                    break;
                };
                for (buf, val) in out.iter_mut().zip(values) {
                    buf.push(val)?;
                }
                out_rows += 1;
                if out_rows.is_multiple_of(1024) {
                    let allocated: u64 = out.iter().map(ColumnBuffer::allocated_bytes).sum();
                    let held = output_held.bytes();
                    if allocated > held {
                        output_held.grow(allocated - held)?;
                    } else if held > allocated {
                        output_held.shrink(held - allocated);
                    }
                }
            }
            if out_rows == 0 {
                return Ok(None);
            }
            let allocated: u64 = out.iter().map(ColumnBuffer::allocated_bytes).sum();
            let held = output_held.bytes();
            if allocated > held {
                output_held.grow(allocated - held)?;
            } else if held > allocated {
                output_held.shrink(held - allocated);
            }

            let block = self.build_folded_block(schema, out, out_rows)?;
            drop(output_held);
            if block.rows() > 0 {
                return Ok(Some(block));
            }
        }
    }

    fn count(&mut self) -> Result<u64> {
        let mut total = 0u64;
        if let Some((block, offset)) = self.buffered_block.take() {
            total += block.rows().saturating_sub(offset) as u64;
        }
        if self.prewhere.is_some()
            || self
                .runtime_filters
                .iter()
                .any(|rf| !rf.filter.is_bypassed())
        {
            let schema = Arc::clone(&self.block_schema);
            while let Some(block) = self.next_block(&schema)? {
                total += block.rows() as u64;
            }
            return Ok(total);
        }
        while self.next_folded_values()?.is_some() {
            total += 1;
        }
        Ok(total)
    }
}

/**
 * Recursively expand virtual `ALIAS` / generated column `pos`, collecting its stored
 * dependencies and appending computed expressions in topological dependency order.
 */
#[allow(clippy::too_many_arguments)]
fn expand_virtual_column(
    pos: usize,
    def: &TableDef,
    fills: &crate::columns::Fills,
    files: &dyn coordinator_files::FileStore,
    fills_cache: &mut Option<Arc<Vec<ComputedColumn>>>,
    visited: &mut [bool],
    needed_stored: &mut Vec<usize>,
    post_fold_computed: &mut Vec<(usize, Arc<dyn RowExpr>)>,
    post_fold_constants: &mut Vec<(usize, Value)>,
) -> Result<()> {
    if std::mem::replace(&mut visited[pos], true) {
        return Ok(());
    }
    if fills_cache.is_none() {
        *fills_cache = Some(fills.get(files, def)?);
    }
    let compiled = Arc::clone(fills_cache.as_ref().expect("fills compiled"));
    let Some(fill) = compiled.iter().find(|f| f.position == pos) else {
        post_fold_constants.push((pos, def.columns[pos].missing_value()));
        return Ok(());
    };
    for &dep in fill.expr.reads() {
        if def.stores_column(dep) {
            needed_stored.push(dep);
        } else {
            expand_virtual_column(
                dep,
                def,
                fills,
                files,
                fills_cache,
                visited,
                needed_stored,
                post_fold_computed,
                post_fold_constants,
            )?;
        }
    }
    post_fold_computed.push((pos, Arc::clone(&fill.expr)));
    Ok(())
}

/**
 * Compare current rows of inputs `a` and `b` in sorting-key order (`NullOrder::Greatest`),
 * breaking ties by input slice index (`a < b`, strictly oldest-to-newest).
 */
fn before(inputs: &[FinalInput<'_>], key_slots: &[usize], a: usize, b: usize) -> bool {
    let (x, y) = (&inputs[a], &inputs[b]);
    for &slot in key_slots {
        match compare_key_rows(&x.values[slot], x.at, &y.values[slot], y.at) {
            Ordering::Less => return true,
            Ordering::Greater => return false,
            Ordering::Equal => {}
        }
    }
    a < b
}

/** Restore min-heap property below `at`. */
fn sift_down(heap: &mut [usize], mut at: usize, inputs: &[FinalInput<'_>], key_slots: &[usize]) {
    loop {
        let (left, right) = (2 * at + 1, 2 * at + 2);
        let mut first = at;
        if left < heap.len() && before(inputs, key_slots, heap[left], heap[first]) {
            first = left;
        }
        if right < heap.len() && before(inputs, key_slots, heap[right], heap[first]) {
            first = right;
        }
        if first == at {
            return;
        }
        heap.swap(at, first);
        at = first;
    }
}
