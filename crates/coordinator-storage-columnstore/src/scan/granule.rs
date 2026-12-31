/*!
 * Single-granule column reading, encoded PREWHERE / rank pushdown with deferred sparse
 * materialization, runtime-filter row narrowing, and [`ColumnBlock`] assembly.
 */

use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrder;

use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer, RowSelection,
};
use coordinator_storage::{IndexFilter, RowLocator, ScanMetrics};
use coordinator_types::{DataType, Result, Value};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns};
use crate::mask::GranuleSkips;
use crate::observer::Observer;
use crate::part::reader::{PartReader, ReadWindow};

use super::ReadSchema;
use super::pruning::{GranuleBatches, partition_point};
use super::stages::{ReadStage, StageSample};

/** Map logical rows of successive granules to one copy of each verified period. */
#[derive(Default)]
pub(super) struct StringRows {
    ranges: Vec<(std::ops::Range<u32>, usize)>,
}

impl StringRows {
    fn append(&mut self, start: usize, period: usize, rows: usize) {
        if period != 0 {
            self.ranges
                .push((start as u32..(start + period) as u32, rows / period));
            let tail = rows % period;
            if tail != 0 {
                self.ranges.push((start as u32..(start + tail) as u32, 1));
            }
        }
    }
}

/** The part being read. */
pub(super) struct PartScan<'a> {
    pub(super) null_maps: Arc<[usize]>,
    pub(super) lengths: Arc<[usize]>,
    pub(super) periods: Vec<Option<StringRows>>,
    pub(super) reader: PartReader<'a>,
    /** The rows its mask removes. */
    pub(super) mask: Option<Arc<RoaringTreemap>>,
    /** Where the columns asked for come from in this part. */
    pub(super) columns: PartColumns<'a>,
    pub(super) stages: Vec<ReadStage>,
    pub(super) compact: Vec<bool>,
    pub(super) independent_predicates: bool,
    pub(super) stage_sample: Option<Arc<StageSample>>,
    pub(super) dense_granules: u8,
    pub(super) prewhere_checked: u32,
    pub(super) prewhere_hit: u32,
    pub(super) computed_inputs: Vec<(usize, usize)>,
    pub(super) part_name: crate::part::PartName,
    /** Snapshot index of this part (used when `include_row_locator` is set). */
    pub(super) part_index: u64,
    /** The selected granules, in order. */
    pub(super) granules: GranuleBatches,
    /** Effective index filters for this part (explicit scan indexes + runtime filter pruners). */
    pub(super) effective_indexes: Vec<IndexFilter>,
    /** The values of the current granule or accumulated block, one buffer per column of `columns.stored`. */
    pub(super) values: Vec<Arc<ColumnBuffer>>,
    /** The number in the part of the current granule's first row. */
    pub(super) first: u64,
    /** The next row of the current granule, and its rows. */
    pub(super) row: usize,
    pub(super) rows: usize,
    /** The rows of the current granule the mask removes. */
    pub(super) skips: GranuleSkips,
    /** Explicit row candidates; ordinary scans leave this unset. */
    pub(super) selected: Option<Arc<RoaringTreemap>>,
    /** Physical row positions surviving row candidates, deletes and early filters. */
    pub(super) visible: RowSelection,
}

pub(super) fn computed_inputs(columns: &PartColumns<'_>) -> Vec<(usize, usize)> {
    if columns.computed.is_empty() {
        return Vec::new();
    }
    columns
        .stored
        .iter()
        .enumerate()
        .filter_map(|(i, col)| {
            columns
                .computed
                .iter()
                .any(|(_, expr)| expr.reads().contains(&col.position))
                .then_some((i, col.position))
        })
        .collect()
}

/**
 * Read the stored columns `range` of one granule. With `base == 0` the buffers are reset
 * for a new block; otherwise the granule's rows are appended to the `base` rows already
 * accumulated. A buffer the last emitted block still shares is replaced by a fresh one
 * instead of being cloned row by row: resetting it would discard the rows anyway.
 */
#[allow(clippy::too_many_arguments)]
fn read_granule_columns(
    scan: &mut PartScan<'_>,
    granule: u64,
    range: std::ops::Range<usize>,
    base: usize,
    reserve: usize,
    allow_periods: bool,
    sparse: Option<&RowSelection>,
    through: Option<ReadWindow>,
) -> Result<()> {
    for index in range {
        let column_count = scan.columns.stored.len();
        let column = &mut scan.columns.stored[index];
        column.reader.read_through(through);
        let buffer = &mut scan.values[index];
        if base == 0 && Arc::strong_count(buffer) != 1 {
            let ty = buffer.data_type().clone();
            *buffer = Arc::new(ColumnBuffer::new(&ty));
        }
        let values = Arc::make_mut(buffer);
        if base == 0 {
            values.clear();
        }
        if base == 0
            && let Some(slot) = scan.periods.get_mut(index)
        {
            *slot = None;
        }
        if allow_periods
            && scan.columns.computed.is_empty()
            && column.cast.is_none()
            && scan.lengths.contains(&column.position)
        {
            let start = values.len();
            if let Some(period) = column.reader.string_period(granule, values)? {
                if period < scan.rows || scan.periods.get(index).is_some_and(Option::is_some) {
                    scan.periods.resize_with(column_count, || None);
                    let periods = scan.periods[index].get_or_insert_with(|| {
                        let mut periods = StringRows::default();
                        // Earlier uncompressed granules were written in logical order.
                        periods.append(0, start, start);
                        periods
                    });
                    periods.append(start, period, scan.rows);
                }
                continue;
            }
        }
        if column.cast.is_none()
            && scan.null_maps.contains(&column.position)
            && column.reader.try_read_null_map(granule, values)?
        {
            continue;
        }
        if let Some(selection) = sparse
            && column.cast.is_none()
            && column.reader.try_read_sparse(granule, selection, values)?
        {
            scan.compact.resize(column_count, false);
            scan.compact[index] = true;
            continue;
        }
        values.reserve(reserve.max(scan.rows));
        if let Some(cast) = &column.cast {
            let mut decoded = Vec::new();
            column.reader.read_granule(granule, &mut decoded)?;
            for value in decoded {
                values.push(cast.cast(value)?)?;
            }
        } else {
            column.reader.read_granule_into(granule, values)?;
        }
    }
    Ok(())
}

pub(super) struct RankSelection<'a> {
    pub(super) leading: usize,
    pub(super) threshold: &'a Value,
    pub(super) visitor: &'a dyn coordinator_storage::RankVisitor,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_granule(
    source: &PartSource<'_>,
    schema: &Arc<ReadSchema>,
    block_schema: &Arc<ColumnBlockSchema>,
    read_payload: bool,
    observer: Option<&dyn Observer>,
    metrics: Option<&ScanMetrics>,
    has_prewhere: bool,
    scan: &mut PartScan<'_>,
    granule: u64,
    rank: Option<RankSelection<'_>>,
) -> Result<()> {
    scan.first = scan.reader.meta().layout().first(granule);
    scan.row = 0;
    scan.rows = scan.reader.granule_rows(granule);
    scan.skips.load(scan.mask.as_deref(), scan.first, scan.rows);
    scan.compact.clear();
    let physical = scan.rows;
    let mut selection = if let Some(selected) = &scan.selected {
        let mut candidates = selected.iter();
        candidates.advance_to(scan.first);
        let end = scan.first + physical as u64;
        RowSelection::indices(
            candidates
                .take_while(|&row| row < end)
                .filter(|&row| scan.mask.as_ref().is_none_or(|mask| !mask.contains(row)))
                .map(|row| (row - scan.first) as u32)
                .collect::<Vec<_>>(),
        )
    } else if scan.skips.is_empty() {
        RowSelection::All
    } else {
        let mut rows = Vec::with_capacity(scan.skips.left(0, physical) as usize);
        let mut r = scan.skips.next_kept(0);
        while r < physical {
            rows.push(r as u32);
            r = scan.skips.next_kept(r + 1);
        }
        RowSelection::indices(rows)
    };
    let initial_rows = selection.len(physical);
    if let Some(m) = metrics {
        m.add_rows_scanned(initial_rows as u64);
    }
    let mut pruned_by_rf = false;
    let mut pruned_by_prewhere = false;
    let sampling = scan
        .stage_sample
        .as_ref()
        .is_some_and(|sample| sample.start());
    let mut deferred_cols: Vec<usize> = Vec::new();
    for stage in 0..scan.stages.len() {
        if selection.len(physical) == 0 || (!read_payload && !scan.stages[stage].has_filter()) {
            break;
        }
        if scan.stages[stage].opened.is_none() {
            let view = ColumnView {
                def: &schema.shape.def,
                fills: &schema.shape.fills,
                pending: &schema.pending,
                upto: u64::MAX,
            };
            let more = PartColumns::open(
                source.files(),
                &scan.reader,
                &view,
                scan.part_name,
                &scan.stages[stage].positions,
            )?;
            let start = scan.values.len();
            for col in more.stored {
                if scan
                    .columns
                    .stored
                    .iter()
                    .any(|c| c.position == col.position)
                {
                    continue;
                }
                scan.values.push(Arc::new(ColumnBuffer::new(
                    &schema.shape.def.columns[col.position].data_type,
                )));
                scan.columns.stored.push(col);
            }
            scan.columns.constants.extend(more.constants);
            scan.columns.computed.extend(more.computed);
            scan.computed_inputs = computed_inputs(&scan.columns);
            scan.stages[stage].opened = Some(start..scan.values.len());
        }
        let range = scan.stages[stage].opened.clone().ok_or_else(|| {
            coordinator_types::Error::internal("column scan stage was not opened")
        })?;
        let sparse = ((stage != 0 || rank.is_none())
            && !scan.stages[stage].has_filter()
            && selection.len(physical) <= physical / 16)
            .then_some(&selection);
        // A late filter or ranked leading-column stage only knows which rows survived in
        // this granule. Keep per-granule windows for ranked scans and selective filters,
        // but preserve sequential read-ahead once PREWHERE hits most granules.
        let frequent_prewhere_hits = scan.stages[0].has_filter()
            && scan.prewhere_checked >= 2
            && scan.prewhere_hit.saturating_mul(4) >= scan.prewhere_checked;
        let through = if stage > 0
            && (rank.is_some() || (scan.stages[0].has_filter() && !frequent_prewhere_hits))
            && (sparse.is_some() || scan.granules.selective)
        {
            Some(ReadWindow {
                end: granule + 1,
                next: None,
            })
        } else {
            scan.granules.read_window(granule)
        };
        // Encoded PREWHERE / RankSelection pushdown (string cycles, RLE, StringPacked Dict & FSST)
        // with deferred materialization: evaluate filters directly against encoded blocks without
        // decoding the column; surviving rows are materialized sparsely after all filter stages.
        let stage_expr = scan.stages[stage].predicate.as_ref();
        let stage_rank = (stage == 0)
            .then_some(rank.as_ref())
            .flatten()
            .filter(|r| range.len() == 1 && scan.columns.stored[range.start].position == r.leading);
        if scan.stages[stage].can_defer
            && range.len() == 1
            && schema.pending.is_empty()
            && scan.columns.stored[range.start].cast.is_none()
            && (stage_expr.is_some() || stage_rank.is_some())
            && (stage != 0 || rank.is_none() || stage_rank.is_some())
        {
            let col_idx = range.start;
            let col_pos = scan.columns.stored[col_idx].position;
            scan.columns.stored[col_idx].reader.read_through(through);
            let rank_cb = |col: &Column| {
                let r = stage_rank.expect("rank present");
                r.visitor.leading_rows(col, r.threshold)
            };
            let rank_filter: Option<crate::part::reader::EncodedRankFilter<'_>> =
                stage_rank.map(|_| &rank_cb as crate::part::reader::EncodedRankFilter<'_>);
            if let Some(matching) = scan.columns.stored[col_idx]
                .reader
                .try_eval_encoded_prewhere(
                    granule,
                    col_pos,
                    stage_expr,
                    rank_filter,
                    &selection,
                    block_schema,
                )?
            {
                if let Some(observer) = observer {
                    observer.granule_columns_read(&schema.shape.def.name, &[col_pos]);
                }
                let before_pw = selection.len(physical);
                selection = selection.select(&matching, physical);
                if stage_expr.is_some() && before_pw > 0 && selection.len(physical) == 0 {
                    pruned_by_prewhere = true;
                }
                if stage == 0 && stage_expr.is_some() {
                    scan.prewhere_checked = scan.prewhere_checked.saturating_add(1);
                    if selection.len(physical) > 0 {
                        scan.prewhere_hit = scan.prewhere_hit.saturating_add(1);
                    }
                }
                if sampling
                    && stage_expr.is_some()
                    && let Some(sample) = &scan.stage_sample
                {
                    let rejected = u64::from(selection.len(physical) == 0);
                    sample.counts[scan.stages[stage].sample_index]
                        .fetch_add((1 << 32) + rejected, AtomicOrder::Relaxed);
                }
                deferred_cols.push(col_idx);
                continue;
            }
        }
        read_granule_columns(scan, granule, range.clone(), 0, 0, false, sparse, through)?;
        if !range.is_empty()
            && let Some(observer) = observer
        {
            let positions = scan.columns.stored[range.clone()]
                .iter()
                .map(|c| c.position)
                .collect::<Vec<_>>();
            observer.granule_columns_read(&schema.shape.def.name, &positions);
        }
        if stage == 0
            && let Some(rank) = &rank
        {
            let rows = selection.len(physical);
            let column = if let Some(i) = scan
                .columns
                .stored
                .iter()
                .position(|column| column.position == rank.leading)
            {
                Some(Column::new(Arc::clone(&scan.values[i])).selected(selection.clone()))
            } else if let Some((_, value)) = scan
                .columns
                .constants
                .iter()
                .find(|(position, _)| *position == rank.leading)
            {
                Some(Column::constant(
                    block_schema.types()[rank.leading].clone(),
                    value.clone(),
                    rows,
                ))
            } else if scan
                .columns
                .computed
                .iter()
                .any(|(position, _)| *position == rank.leading)
            {
                // A computed default column on an old part is materialized by `scan_block`.
                None
            } else {
                return Err(coordinator_types::Error::internal(
                    "missing leading sort column",
                ));
            };
            if let Some(column) = column {
                let matching = rank.visitor.leading_rows(&column, rank.threshold)?;
                selection = selection.select(&matching, physical);
            }
        }
        // Key-first runtime filter narrowing before evaluating PREWHERE or reading payload columns.
        if !scan.stages[stage].runtime_filters.is_empty() {
            let before_rf = selection.len(physical);
            for rf in &scan.stages[stage].runtime_filters {
                if selection.len(physical) == 0 {
                    break;
                }
                let Some(data) = rf.filter.data() else {
                    continue;
                };
                if data.is_empty() {
                    selection = RowSelection::range(0..0);
                    break;
                }
                if let Some(col_idx) = scan
                    .columns
                    .stored
                    .iter()
                    .position(|c| c.position == rf.column)
                {
                    let col = Column::new(Arc::clone(&scan.values[col_idx]));
                    selection = rf.filter.filter_column(&col, selection);
                } else if let Some((_, value)) = scan
                    .columns
                    .constants
                    .iter()
                    .find(|(pos, _)| *pos == rf.column)
                    && !data.may_contain_value(value)
                {
                    selection = RowSelection::range(0..0);
                }
            }
            let after_rf = selection.len(physical);
            if let Some(m) = metrics
                && before_rf > after_rf
            {
                m.add_rows_pruned_runtime_filter((before_rf - after_rf) as u64);
            }
            if before_rf > 0 && after_rf == 0 {
                pruned_by_rf = true;
            }
            if stage == 0 && scan.stages[stage].predicate.is_none() {
                scan.prewhere_checked = scan.prewhere_checked.saturating_add(1);
                if after_rf > 0 {
                    scan.prewhere_hit = scan.prewhere_hit.saturating_add(1);
                }
            }
        }
        if selection.len(physical) > 0
            && let Some(expr) = &scan.stages[stage].predicate
        {
            let before_pw = selection.len(physical);
            let single_direct = range.len() == 1 && scan.columns.stored[range.start].cast.is_none();
            let direct_matching = if single_direct
                && !(schema.pending.is_empty()
                    && schema.shape.key.primary_len > 0
                    && scan.columns.stored[range.start].position == schema.shape.key.columns[0])
            {
                coordinator_expr::eval_column_prewhere_selection(
                    expr,
                    scan.columns.stored[range.start].position,
                    &scan.values[range.start],
                    &selection,
                )
            } else {
                None
            };
            let matching = if let Some(matching) = direct_matching {
                matching
            } else {
                let rows = selection.len(physical);
                let mut columns = vec![None; block_schema.len()];
                let start = if scan.independent_predicates {
                    range.start
                } else {
                    0
                };
                for (offset, (buffer, stored)) in scan.values[start..range.end]
                    .iter()
                    .zip(&scan.columns.stored[start..range.end])
                    .enumerate()
                {
                    if deferred_cols.contains(&(start + offset)) {
                        continue;
                    }
                    columns[stored.position] =
                        Some(Column::new(Arc::clone(buffer)).selected(selection.clone()));
                }
                for (pos, value) in &scan.columns.constants {
                    columns[*pos] = Some(Column::constant(
                        block_schema.types()[*pos].clone(),
                        value.clone(),
                        rows,
                    ));
                }
                let block = ColumnBlock::new(Arc::clone(block_schema), columns, rows)?;
                let key = &schema.shape.key;
                let matching = if schema.pending.is_empty()
                    && key.primary_len > 0
                    && single_direct
                    && scan.columns.stored[range.start].position == key.columns[0]
                {
                    sorted_key_list(expr, key.columns[0], &block)?
                } else {
                    None
                };
                match matching {
                    Some(matching) => matching,
                    None => coordinator_expr::eval_block_prewhere_selection(expr, &block)?,
                }
            };
            selection = selection.select(&matching, physical);
            if before_pw > 0 && selection.len(physical) == 0 {
                pruned_by_prewhere = true;
            }
            if stage == 0 {
                scan.prewhere_checked = scan.prewhere_checked.saturating_add(1);
                if selection.len(physical) > 0 {
                    scan.prewhere_hit = scan.prewhere_hit.saturating_add(1);
                }
            }
            if sampling && let Some(sample) = &scan.stage_sample {
                // Only empty granules avoid the next column read. Counting individual
                // rejected rows can move an expensive nullable filter ahead of a cheap one.
                let rejected = u64::from(selection.len(physical) == 0);
                sample.counts[scan.stages[stage].sample_index]
                    .fetch_add((1 << 32) + rejected, AtomicOrder::Relaxed);
            }
        }
    }
    if read_payload && selection.len(physical) > 0 && !deferred_cols.is_empty() {
        let column_count = scan.columns.stored.len();
        let through = scan.granules.read_window(granule);
        for col_idx in deferred_cols {
            let column = &mut scan.columns.stored[col_idx];
            column.reader.read_through(through);
            let buffer = &mut scan.values[col_idx];
            if Arc::strong_count(buffer) != 1 {
                let ty = buffer.data_type().clone();
                *buffer = Arc::new(ColumnBuffer::new(&ty));
            }
            let values = Arc::make_mut(buffer);
            values.clear();
            if let Some(slot) = scan.periods.get_mut(col_idx) {
                *slot = None;
            }
            if column.cast.is_none()
                && scan.null_maps.contains(&column.position)
                && column.reader.try_read_null_map(granule, values)?
            {
                continue;
            }
            if column.cast.is_none()
                && column.reader.try_read_sparse(granule, &selection, values)?
            {
                scan.compact.resize(column_count, false);
                scan.compact[col_idx] = true;
                continue;
            }
            values.reserve(physical);
            column.reader.read_granule_into(granule, values)?;
        }
    }
    if let Some(sample) = &scan.stage_sample {
        if sampling {
            sample.completed.fetch_add(1, AtomicOrder::AcqRel);
        }
        if sample.apply(&mut scan.stages) {
            scan.stage_sample = None;
        }
    }
    scan.rows = selection.len(physical);
    if let Some(m) = metrics {
        if has_prewhere {
            m.add_rows_after_prewhere(scan.rows as u64);
        }
        if pruned_by_rf {
            m.add_granules_pruned_runtime_filter(1);
        } else if pruned_by_prewhere {
            m.add_granules_pruned_prewhere(1);
        } else if initial_rows > 0 {
            m.add_granules_read(1);
        }
    }
    scan.dense_granules = if scan.rows >= physical - physical / 8 {
        scan.dense_granules.saturating_add(1)
    } else {
        0
    };
    scan.visible = selection;
    if scan.stages[0].predicate.is_some()
        && let Some(observer) = observer
    {
        observer.prewhere_granule(&schema.shape.def.name, scan.rows);
    }
    Ok(())
}

/** Look up constant unsigned keys in an ordered granule, keeping every equal row. */
fn sorted_key_list(
    predicate: &coordinator_expr::EvalExpr,
    register: usize,
    block: &ColumnBlock,
) -> Result<Option<RowSelection>> {
    use coordinator_columns::ColumnView;
    use coordinator_expr::EvalExpr;
    let EvalExpr::InList {
        negated: false,
        subject,
        set,
        items,
        ..
    } = predicate
    else {
        return Ok(None);
    };
    if !items.is_empty()
        || !matches!(subject.as_ref(), EvalExpr::Column(i) if *i == register)
        || set.ty != DataType::UInt64
        || set.values.len() > block.rows() / 16
    {
        return Ok(None);
    }
    let Some((buffer, selection)) = block.column(register)?.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    let ColumnView::UInt64(keys) = view.values else {
        return Ok(None);
    };
    if view.nulls.is_some() || buffer.data_type() != &set.ty {
        return Ok(None);
    }
    let key_at = |row| keys[selection.source_row(row)];
    let mut matching = Vec::new();
    let mut end = 0;
    for value in set.values.iter() {
        let key = value.as_u64().expect("bound UInt64 literal");
        let start = end
            + partition_point((block.rows() - end) as u64, |row| {
                key_at(end + row as usize) < key
            }) as usize;
        end = start;
        while end < block.rows() && key_at(end) == key {
            matching.push(end as u32);
            end += 1;
        }
    }
    Ok(Some(RowSelection::indices(matching)))
}

/**
 * Read one granule of a scan without PREWHERE, appending its rows to the `base` rows the
 * next block already holds (`base == 0` resets the buffers). Without PREWHERE every
 * requested column is opened with the part, so no second-phase read is needed.
 */
pub(super) fn append_granule(
    schema: &Arc<ReadSchema>,
    observer: Option<&dyn Observer>,
    scan: &mut PartScan<'_>,
    granule: u64,
    base: usize,
    target: usize,
) -> Result<()> {
    scan.compact.clear();
    scan.first = scan.reader.meta().layout().first(granule);
    scan.rows = scan.reader.granule_rows(granule);
    scan.skips.load(scan.mask.as_deref(), scan.first, scan.rows);
    let through = scan.granules.read_window(granule);
    // The current pruning batch already contains the granules this cursor will consume.
    // Reserve their actual rows once so a short task never allocates a full scan block.
    let mut reserve = scan.rows;
    if base == 0 {
        for &next in &scan.granules.selected[scan.granules.next..] {
            if reserve >= target {
                break;
            }
            reserve += scan.reader.granule_rows(next);
        }
    }
    read_granule_columns(
        scan,
        granule,
        0..scan.columns.stored.len(),
        base,
        reserve,
        true,
        None,
        through,
    )?;
    if let Some(observer) = observer {
        let positions = scan
            .columns
            .stored
            .iter()
            .map(|column| column.position)
            .collect::<Vec<_>>();
        observer.granule_columns_read(&schema.shape.def.name, &positions);
    }
    Ok(())
}

/** Assemble one block of the `rows` rows `selection` keeps of the scan's accumulated buffers. */
pub(super) fn scan_block(
    scan: &PartScan<'_>,
    def: &coordinator_catalog::TableDef,
    schema: &Arc<ColumnBlockSchema>,
    selection: RowSelection,
    rows: usize,
    include_row_locator: bool,
) -> Result<ColumnBlock> {
    let total_width = def.columns.len() + usize::from(include_row_locator);
    let mut columns = (0..total_width).map(|_| None).collect::<Vec<_>>();
    let logical = scan.rows.saturating_sub(rows);
    for (i, (buffer, stored)) in scan.values.iter().zip(&scan.columns.stored).enumerate() {
        let selection = if scan.compact.get(i) == Some(&true) {
            RowSelection::range(logical as u32..(logical + rows) as u32)
        } else {
            selection.clone()
        };
        let mut column = Column::new(Arc::clone(buffer));
        if let Some(Some(periods)) = scan.periods.get(i) {
            column = column.selected(RowSelection::repeated(periods.ranges.clone()));
        }
        columns[stored.position] = Some(column.selected(selection));
    }
    for (position, value) in &scan.columns.constants {
        columns[*position] = Some(Column::constant(
            def.columns[*position].data_type.clone(),
            value.clone(),
            rows,
        ));
    }
    if include_row_locator {
        let mut loc_buf = ColumnBuffer::new(&DataType::UInt128);
        loc_buf.reserve(rows);
        for selected_row in 0..rows {
            let phys = scan.first + selection.source_row(selected_row) as u64;
            loc_buf.push(Value::from_u128(
                RowLocator::new(scan.part_index, phys).to_u128(),
            ))?;
        }
        columns[def.columns.len()] = Some(Column::new(Arc::new(loc_buf)));
    }
    if scan.columns.computed.is_empty() {
        return ColumnBlock::new(Arc::clone(schema), columns, rows);
    }
    let mut computed = scan
        .columns
        .computed
        .iter()
        .map(|(position, _)| ColumnBuffer::new(&def.columns[*position].data_type))
        .collect::<Vec<_>>();
    let mut scratch = vec![Value::Null; def.columns.len()];
    for (position, value) in &scan.columns.constants {
        scratch[*position] = value.clone();
    }
    for selected_row in 0..rows {
        for &(index, position) in &scan.computed_inputs {
            let row = if scan.compact.get(index) == Some(&true) {
                logical + selected_row
            } else {
                selection.source_row(selected_row)
            };
            scratch[position] = scan.values[index].value(row)?;
        }
        for ((position, expr), output) in scan.columns.computed.iter().zip(&mut computed) {
            let value = expr.eval(&scratch)?;
            scratch[*position] = value.clone();
            output.push(value)?;
        }
    }
    for ((position, _), output) in scan.columns.computed.iter().zip(computed) {
        columns[*position] = Some(Column::new(Arc::new(output)));
    }
    ColumnBlock::new(Arc::clone(schema), columns, rows)
}

pub(super) enum GranuleDecision {
    Read,
    Skip,
    End,
}
