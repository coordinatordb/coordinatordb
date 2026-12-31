/*!
 * [`PartsCursor`]: part-by-part, granule-by-granule scan cursor over a pinned `ColumnStore`
 * snapshot, handling runtime-filter part/index pruning, projection address selection,
 * multi-granule block batching, and count fast paths.
 */

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use coordinator_catalog::SkippingIndexKind;
use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, ColumnBuffer, RowSelection,
};
use coordinator_storage::{
    IndexFilter, LiteralKeyRange, RowLocator, RuntimeFilterBinding, ScanCursor, ScanMetrics,
    SkipPredicate,
};
use coordinator_types::{ComparisonOp, Result, Row, Value};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns};
use crate::mask::{GranuleSkips, removed_in};
use crate::observer::Observer;
use crate::part::reader::{ReadAhead, SharedFiles};
use crate::parts::PartEntry;

use super::granule::{
    GranuleDecision, PartScan, RankSelection, append_granule, computed_inputs, prepare_granule,
    scan_block,
};
use super::metrics::{PartTracker, record_index_pruning, record_projection_used};
use super::pruning::{
    GranuleBatches, OwnedRange, Pruning, exact_point_width, may_hold, primary_ranges,
    row_granule_ranges, selected_left,
};
use super::stages::{
    ReadStage, StageSample, column_bounds, part_predicate, read_stages, unchanged_column,
};
use super::{ReadSchema, table_block_schema};

/** The rows a block scan accumulates from consecutive granules of one part before emitting. */
const SCAN_BLOCK_ROWS: usize = 1 << 17;
const FILTERED_BLOCK_ROWS: usize = 1 << 15;

#[derive(Clone)]
pub(super) enum PartSelection {
    Granules(Option<Range<u64>>),
    TaskGranules {
        span: usize,
        range: Range<u64>,
        rows: Option<Arc<RoaringTreemap>>,
    },
    Rows(RoaringTreemap),
    ProjectedRows {
        rows: RoaringTreemap,
        pk_selected: u64,
    },
}

pub(super) struct TaskLease {
    pub(super) shared: Arc<SharedFiles>,
    pub(super) id: usize,
}
impl Drop for TaskLease {
    fn drop(&mut self) {
        self.shared.finish(self.id);
    }
}

/**
 * A scan of a table's parts, as one snapshot lists them. Rows come part
 * by part, each part in its key order; nothing orders the parts among themselves. A row
 * the part's mask removes is not returned.
 */
pub struct PartsCursor<'a> {
    /** Where the parts are read from: their records through the database's cache. */
    pub(super) source: PartSource<'a>,
    pub(super) shared_files: Option<Arc<TaskLease>>,
    pub(super) probe_read_ahead: bool,
    pub(super) schema: Arc<ReadSchema>,
    pub(super) observer: Option<&'a dyn Observer>,
    /** The positions of the stored columns to read. */
    pub(super) read: Vec<usize>,
    /** The key ranges; empty for every row. */
    pub(super) ranges: Vec<OwnedRange>,
    pub(super) indexes: Arc<[IndexFilter]>,
    pub(super) prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    pub(super) runtime_filters: Arc<[RuntimeFilterBinding]>,
    /** The block schema of the table's columns, built once for every PREWHERE evaluation. */
    pub(super) block_schema: Arc<ColumnBlockSchema>,
    /**
     * The parts not yet started, each with preselected granules or explicit row addresses.
     */
    pub(super) parts: std::vec::IntoIter<(Arc<PartEntry>, PartSelection)>,
    pub(super) current: Option<PartScan<'a>>,
    pub(super) emitted_row: Option<u64>,
    pub(super) sorted: Option<Vec<usize>>,
    /** Whether to append a hidden `UInt128` [`RowLocator`] column at index `def.columns.len()`. */
    pub(super) include_row_locator: bool,
    /** Mapping from `PartName` to its index in the pinned snapshot (populated only when `include_row_locator`). */
    pub(super) part_indices: HashMap<crate::part::PartName, u64>,
    /** Optional lock-free telemetry collector populated when `EXPLAIN ANALYZE` is active. */
    pub(super) metrics: Option<Arc<ScanMetrics>>,
    /** Optional per-part deduplication tracker active only when `metrics` is `Some`. */
    pub(super) part_tracker: Option<Arc<PartTracker>>,
    /** True when `granules_total` (and PK granule pruning) were already recorded before cursor creation. */
    pub(super) granules_precounted: bool,
}

impl<'a> PartsCursor<'a> {
    /**
     * A scan of `parts`, the parts of the table in a snapshot, from `source`, reading the
     * stored columns `read`, skipping what lies outside every one of `ranges`.
     *
     * The parts wholly outside the ranges are left out here, from their least and greatest
     * keys, without opening their files, and so are the parts with no row left.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source: PartSource<'a>,
        schema: Arc<ReadSchema>,
        observer: Option<&'a dyn Observer>,
        read: Vec<usize>,
        ranges: Vec<OwnedRange>,
        indexes: &[IndexFilter],
        prewhere: Option<&coordinator_expr::EvalExpr>,
        parts: &[Arc<PartEntry>],
    ) -> PartsCursor<'a> {
        let parts: Vec<(Arc<PartEntry>, PartSelection)> = parts
            .iter()
            .filter(|p| may_hold(&schema.shape.key, &ranges, p))
            .map(|p| (Arc::clone(p), PartSelection::Granules(None)))
            .collect();
        let sorted = (parts.len() == 1).then(|| schema.shape.key.columns.clone());
        let block_schema = table_block_schema(&schema);
        PartsCursor {
            source,
            shared_files: None,
            probe_read_ahead: false,
            schema,
            observer,
            read,
            ranges,
            indexes: Arc::from(indexes),
            prewhere: prewhere.map(|expr| Arc::new(expr.clone())),
            runtime_filters: Arc::from([]),
            block_schema,
            parts: parts.into_iter(),
            current: None,
            emitted_row: None,
            sorted,
            include_row_locator: false,
            part_indices: HashMap::new(),
            metrics: None,
            part_tracker: None,
            granules_precounted: false,
        }
    }

    /** Attach an optional per-scan telemetry collector and part tracker onto this cursor. */
    pub(crate) fn with_metrics(
        &mut self,
        metrics: Option<Arc<ScanMetrics>>,
        part_tracker: Option<Arc<PartTracker>>,
    ) {
        if let Some(m) = metrics {
            self.source.set_metrics(Some(Arc::clone(&m)));
            self.metrics = Some(m);
            self.part_tracker = part_tracker;
        }
    }

    /** Mark that `granules_total` was already accounted for at scan planning time. */
    pub(crate) fn mark_granules_precounted(&mut self) {
        self.granules_precounted = true;
    }

    /** Attach conservative join runtime filters evaluated at part, granule, and row level. */
    pub(crate) fn with_runtime_filters(&mut self, filters: &[RuntimeFilterBinding]) {
        self.runtime_filters = Arc::from(filters);
    }

    /** Append a hidden `UInt128` [`RowLocator`] column indexed against `snapshot_parts`. */
    pub(crate) fn enable_row_locator(&mut self, snapshot_parts: &[Arc<PartEntry>]) {
        self.include_row_locator = true;
        self.part_indices = snapshot_parts
            .iter()
            .enumerate()
            .map(|(idx, part)| (part.name, idx as u64))
            .collect();
    }

    /** Restrict a single-part cursor to one granule. */
    pub(crate) fn restrict_granule(&mut self, granule: u64) {
        self.restrict_granules(granule..granule + 1);
    }

    /** Restrict a single-part cursor to a contiguous granule range for bounded sampling. */
    pub(crate) fn restrict_granules(&mut self, granules: Range<u64>) {
        let part = self.parts.next().expect("single base part").0;
        self.parts = vec![(part, PartSelection::Granules(Some(granules)))].into_iter();
    }

    pub(crate) fn use_probe_read_ahead(&mut self, enabled: bool) {
        self.probe_read_ahead = enabled;
    }

    pub(crate) fn use_projections(
        &mut self,
        requests: &[coordinator_storage::ProjectionRange<'_>],
    ) -> Result<()> {
        if requests.is_empty() || !self.schema.pending.is_empty() {
            return Ok(());
        }
        let shape = &self.schema.shape;
        let mut chosen = Vec::new();
        for (part, selection) in self.parts.by_ref() {
            if self.source.has_tx_changes(part.name) {
                chosen.push((part, selection));
                continue;
            }
            let reader = self.source.open(part.name, &shape.def, &shape.key)?;
            let primary = primary_ranges(&shape.key, &self.ranges, &reader, &part)?;
            let pk_selected: u64 = primary.iter().map(|r| r.end - r.start).sum();
            let rows = crate::part::projection::addresses(
                &reader, &shape.def, &self.read, requests, &primary,
            );
            chosen.push((
                part,
                rows.map_or(selection, |(id, rows)| {
                    record_projection_used(self.metrics.as_deref(), &shape.def, id);
                    PartSelection::ProjectedRows { rows, pk_selected }
                }),
            ));
        }
        self.parts = chosen.into_iter();
        Ok(())
    }

    /**
     * Open the next part, or return `false` when none is left.
     *
     * # Errors
     *
     * The errors of opening the part, its mask, and its columns.
     */
    fn open_next_part(&mut self) -> Result<bool> {
        self.open_part(false)
    }

    fn open_part(&mut self, reverse: bool) -> Result<bool> {
        self.open_part_with_leading(reverse, None)
    }

    pub(super) fn open_part_with_leading(
        &mut self,
        reverse: bool,
        leading: Option<usize>,
    ) -> Result<bool> {
        let Some((part, selection)) = self.parts.next() else {
            return Ok(false);
        };
        let shape = &self.schema.shape;
        let is_task_slice = matches!(selection, PartSelection::TaskGranules { .. });
        let slice_granules = match &selection {
            PartSelection::TaskGranules { range, .. } => range.end - range.start,
            _ => 0,
        };
        let record_rf_part_prune =
            |metrics: Option<&ScanMetrics>, tracker: Option<&PartTracker>| {
                if let Some(m) = metrics {
                    if is_task_slice {
                        m.add_granules_pruned_runtime_filter(slice_granules);
                    }
                    if let Some(t) = tracker {
                        t.mark_pruned_rf(part.name, m);
                    } else {
                        m.add_parts_pruned_runtime_filter(1);
                    }
                }
            };
        // Short-circuit empty runtime filters before opening any part files.
        for rf in self.runtime_filters.iter() {
            if rf.column < shape.def.columns.len()
                && let Some(data) = rf.filter.data()
                && data.is_compatible_with(&shape.def.columns[rf.column].data_type)
                && data.is_empty()
            {
                record_rf_part_prune(self.metrics.as_deref(), self.part_tracker.as_deref());
                return Ok(true);
            }
        }
        let sparse = !self.ranges.is_empty()
            || !self.indexes.is_empty()
            || matches!(
                selection,
                PartSelection::Rows(_)
                    | PartSelection::ProjectedRows { .. }
                    | PartSelection::TaskGranules { rows: Some(_), .. }
            );
        let mode = if self.probe_read_ahead {
            ReadAhead::Probe
        } else if sparse {
            ReadAhead::Selected
        } else {
            ReadAhead::Sequential
        };
        let reader = match (&self.shared_files, &selection) {
            (Some(task), PartSelection::TaskGranules { span, range, .. }) => self
                .source
                .open_shared(part.name, &shape.def, &shape.key, &task.shared, *span)?
                .with_shared_files(task.shared.clone(), *span, range.clone()),
            _ => self.source.open(part.name, &shape.def, &shape.key)?,
        }
        .with_read_ahead(mode);
        let predicate = self.prewhere.as_deref();
        let predicate = if reader.has_tx_patch() {
            predicate
        } else {
            match predicate.and_then(|expr| part_predicate(expr, &self.schema, reader.meta())) {
                Some(false) => {
                    if let Some(m) = &self.metrics {
                        if is_task_slice {
                            m.add_granules_pruned_prewhere(slice_granules);
                            if let Some(t) = &self.part_tracker {
                                t.finish_slice(part.name, m);
                            }
                        } else if !self.granules_precounted {
                            m.add_granules_total(part.marks);
                            m.add_granules_pruned_prewhere(part.marks);
                        }
                    }
                    return Ok(true);
                }
                Some(true) => None,
                None => predicate,
            }
        };
        // Apply part-level runtime filter pruning and synthesize granule-level primary-key /
        // data skipping index pruners from Ready runtime filters.
        let mut effective_indexes = self.indexes.to_vec();
        if !self.runtime_filters.is_empty() {
            let meta = reader.meta();
            let part_clean =
                self.schema.pending.is_empty() && !reader.has_tx_patch() && meta.patch_bytes == 0;
            for rf in self.runtime_filters.iter() {
                if rf.column >= shape.def.columns.len() {
                    continue;
                }
                let Some(data) = rf.filter.data() else {
                    continue;
                };
                let col_ty = &shape.def.columns[rf.column].data_type;
                if !data.is_compatible_with(col_ty) {
                    continue;
                }
                if data.is_empty() {
                    record_rf_part_prune(self.metrics.as_deref(), self.part_tracker.as_deref());
                    return Ok(true);
                }
                if !part_clean {
                    continue;
                }
                if let Some([lo, hi]) = column_bounds(rf.column, &self.schema, meta)
                    && !data.may_contain_min_max(&lo, &hi)
                {
                    record_rf_part_prune(self.metrics.as_deref(), self.part_tracker.as_deref());
                    return Ok(true);
                }
                let unchanged = unchanged_column(rf.column, &self.schema, meta).is_some();
                if !unchanged {
                    continue;
                }
                if shape.key.primary_len > 0
                    && rf.column == shape.key.columns[0]
                    && !part.min_key.is_empty()
                    && !part.max_key.is_empty()
                    && !data.may_contain_min_max(&part.min_key[0], &part.max_key[0])
                {
                    record_rf_part_prune(self.metrics.as_deref(), self.part_tracker.as_deref());
                    return Ok(true);
                }
                if let Some(pk) = &shape.def.storage.partition_key
                    && let Some(slot) = pk.columns.iter().position(|&c| c == rf.column)
                    && part.partition.col_minmax_types.get(slot) == Some(col_ty)
                    && let Some((Some(lo), Some(hi))) = part.partition.col_minmax.get(slot)
                    && !data.may_contain_min_max(lo, hi)
                {
                    record_rf_part_prune(self.metrics.as_deref(), self.part_tracker.as_deref());
                    return Ok(true);
                }
                // Primary-key granule pruning via MinMaxEnvelope.
                if shape.key.primary_len > 0
                    && rf.column == shape.key.columns[0]
                    && let Some(env) = data.min_max()
                {
                    match env.to_column_bounds(data.key_type(), col_ty) {
                        Some(None) => {
                            record_rf_part_prune(
                                self.metrics.as_deref(),
                                self.part_tracker.as_deref(),
                            );
                            return Ok(true);
                        }
                        Some(Some((lo, hi))) => {
                            effective_indexes.push(IndexFilter::Ordered {
                                projection: None,
                                ranges: vec![LiteralKeyRange {
                                    low: Some((vec![lo], true)),
                                    high: Some((vec![hi], true)),
                                }],
                            });
                        }
                        None => {}
                    }
                }
                // Skipping index granule pruning (`minmax`, `set`, `bloom_filter`) on `rf.column`.
                let col_name = &shape.def.columns[rf.column].name;
                for index in shape.def.skipping_indexes() {
                    if index.dependencies.as_slice() != [rf.column]
                        || index.data_type != *col_ty
                        || !matches!(
                            &index.expr,
                            coordinator_sql::Expr::Column {
                                schema: None,
                                table: None,
                                name,
                            } if name == col_name
                        )
                    {
                        continue;
                    }
                    match index.kind {
                        SkippingIndexKind::MinMax => {
                            if let Some(env) = data.min_max() {
                                match env.to_column_bounds(data.key_type(), col_ty) {
                                    Some(None) => {
                                        record_rf_part_prune(
                                            self.metrics.as_deref(),
                                            self.part_tracker.as_deref(),
                                        );
                                        return Ok(true);
                                    }
                                    Some(Some((lo, hi))) => {
                                        effective_indexes.push(IndexFilter::Probe {
                                            id: index.id,
                                            predicate: SkipPredicate::And(
                                                Box::new(SkipPredicate::Compare {
                                                    component: None,
                                                    op: ComparisonOp::GreaterOrEquals,
                                                    value: lo,
                                                }),
                                                Box::new(SkipPredicate::Compare {
                                                    component: None,
                                                    op: ComparisonOp::LessOrEquals,
                                                    value: hi,
                                                }),
                                            ),
                                        });
                                    }
                                    None => {}
                                }
                            }
                        }
                        SkippingIndexKind::Set(_) | SkippingIndexKind::BloomFilter(_) => {
                            if let Some(small) = data.small_set()
                                && let Some(vals) = small.to_column_values(data.key_type(), col_ty)
                            {
                                if vals.is_empty() {
                                    record_rf_part_prune(
                                        self.metrics.as_deref(),
                                        self.part_tracker.as_deref(),
                                    );
                                    return Ok(true);
                                }
                                effective_indexes.push(IndexFilter::Probe {
                                    id: index.id,
                                    predicate: SkipPredicate::In {
                                        component: None,
                                        values: vals,
                                    },
                                });
                            }
                        }
                        SkippingIndexKind::FullText(_) | SkippingIndexKind::VectorSimilarity(_) => {
                        }
                    }
                }
            }
        }
        let mask = self.source.mask(&part)?;
        let projected_pk = match &selection {
            PartSelection::ProjectedRows { pk_selected, .. } => Some(*pk_selected),
            _ => None,
        };
        let count_whole_part = !is_task_slice
            && !self.granules_precounted
            && matches!(
                selection,
                PartSelection::Granules(None) | PartSelection::ProjectedRows { .. }
            );
        let (chosen, selected) = match selection {
            PartSelection::Granules(range) => (range.map(|range| vec![range]), None),
            PartSelection::TaskGranules { range, rows, .. } => (Some(vec![range]), rows),
            PartSelection::Rows(rows) | PartSelection::ProjectedRows { rows, .. } => {
                let ranges = row_granule_ranges(&rows, reader.meta().layout());
                (Some(ranges), Some(Arc::new(rows)))
            }
        };
        let (mut granules, initial_granules) =
            GranuleBatches::for_part_counted(&shape.key, &self.ranges, &reader, &part, chosen)?;
        if let Some(m) = &self.metrics
            && count_whole_part
        {
            m.add_granules_total(part.marks);
            if let Some(pk_selected) = projected_pk {
                m.add_granules_pruned_pk(part.marks.saturating_sub(pk_selected));
                m.add_granules_pruned_index(pk_selected.saturating_sub(initial_granules));
            } else {
                m.add_granules_pruned_pk(part.marks.saturating_sub(initial_granules));
            }
        }
        let pruning = Pruning {
            table: &shape.def,
            key: &shape.key,
            projections: self.schema.pending.is_empty() && !self.source.has_tx_changes(part.name),
            reader: &reader,
            mask: mask.as_deref(),
        };
        granules.reverse = reverse;
        granules.selective =
            mode == ReadAhead::Selected || effective_indexes.len() > self.indexes.len();
        let explicit_indexes = self.indexes.len();
        let metrics_ref = self.metrics.as_deref();
        let mut pruned_by_index = 0u64;
        let mut pruned_by_rf = 0u64;
        if !granules.refill(
            &pruning,
            &effective_indexes,
            self.observer,
            |at, _, before, after| {
                let pruned = before.saturating_sub(after);
                if pruned > 0 {
                    if at < explicit_indexes {
                        pruned_by_index += pruned;
                    } else {
                        pruned_by_rf += pruned;
                    }
                    record_index_pruning(metrics_ref, explicit_indexes, at, before, after);
                }
            },
        )? {
            if let Some(m) = &self.metrics {
                if initial_granules == 0 {
                    if projected_pk.is_some() {
                        if let Some(t) = &self.part_tracker {
                            t.mark_pruned_index(part.name, is_task_slice, m);
                        } else {
                            m.add_parts_pruned_index(1);
                        }
                    } else if count_whole_part && part.marks > 0 {
                        m.add_parts_pruned_pk(1);
                    } else if is_task_slice && let Some(t) = &self.part_tracker {
                        t.finish_slice(part.name, m);
                    }
                } else if pruned_by_rf > 0 && pruned_by_index == 0 {
                    if is_task_slice {
                        if let Some(t) = &self.part_tracker {
                            t.finish_slice(part.name, m);
                        }
                    } else if let Some(t) = &self.part_tracker {
                        t.mark_pruned_rf(part.name, m);
                    } else {
                        m.add_parts_pruned_runtime_filter(1);
                    }
                } else if pruned_by_index > 0 {
                    if let Some(t) = &self.part_tracker {
                        t.mark_pruned_index(part.name, is_task_slice, m);
                    } else {
                        m.add_parts_pruned_index(1);
                    }
                } else if is_task_slice && let Some(t) = &self.part_tracker {
                    t.finish_slice(part.name, m);
                }
            }
            return Ok(true);
        }
        if let Some(m) = &self.metrics {
            if let Some(t) = &self.part_tracker {
                t.mark_read(part.name, m);
            } else {
                m.add_parts_read(1);
            }
        }
        let view = ColumnView {
            def: &shape.def,
            fills: &shape.fills,
            pending: &self.schema.pending,
            upto: u64::MAX,
        };
        let point_suffix = exact_point_width(&self.ranges)
            .filter(|&width| width > 1)
            .map(|width| shape.key.columns[width - 1]);
        let mut stages = read_stages(
            &self.read,
            predicate,
            &self.runtime_filters,
            Some(reader.meta()),
            point_suffix,
            &self.schema,
        );
        if let Some(leading) = leading
            && stages.len() == 1
            && stages[0].positions.len() > 1
            && stages[0].positions.contains(&leading)
        {
            stages[0].positions.retain(|&position| position != leading);
            let mut stage0 = ReadStage::payload(vec![leading], 0);
            stage0.can_defer = true;
            stages.insert(0, stage0);
        }
        let independent_predicates =
            self.runtime_filters.is_empty() && stages.len() > 2 && stages[0].bytes_per_row > 0.0;
        let stage_sample = independent_predicates
            .then(|| {
                let make = || Arc::new(StageSample::new(stages.len() - 1));
                self.shared_files.as_ref().map_or_else(make, |lease| {
                    Arc::clone(lease.shared.stage_sample.get_or_init(make))
                })
            })
            .filter(|sample| !sample.apply(&mut stages));
        let columns = PartColumns::open(
            self.source.files(),
            &reader,
            &view,
            part.name,
            &stages[0].positions,
        )?;
        let values = columns
            .stored
            .iter()
            .map(|column| {
                Arc::new(ColumnBuffer::new(
                    &shape.def.columns[column.position].data_type,
                ))
            })
            .collect();
        stages[0].opened = Some(0..columns.stored.len());
        let computed_inputs = computed_inputs(&columns);
        let part_index = self.part_indices.get(&part.name).copied().unwrap_or(0);
        self.current = Some(PartScan {
            null_maps: self.schema.null_maps.clone(),
            lengths: self.schema.lengths.clone(),
            periods: Vec::new(),
            reader,
            mask,
            columns,
            compact: Vec::new(),
            independent_predicates,
            stage_sample,
            dense_granules: 0,
            prewhere_checked: 0,
            prewhere_hit: 0,
            stages,
            computed_inputs,
            part_name: part.name,
            part_index,
            granules,
            effective_indexes,
            values,
            first: 0,
            row: 0,
            rows: 0,
            skips: GranuleSkips::default(),
            selected,
            visible: RowSelection::All,
        });
        Ok(true)
    }

    pub(super) fn emitted_row(&self) -> u64 {
        self.emitted_row
            .expect("a PartsCursor row was emitted before its address is requested")
    }
}

impl PartsCursor<'_> {
    /** Leave the next visible row ready, opening only predicate columns when counting. */
    pub(super) fn reach_visible_granule(&mut self, read_payload: bool) -> Result<bool> {
        self.reach_filtered_granule(read_payload, None, |_, _| Ok(GranuleDecision::Read))
    }

    pub(super) fn reach_filtered_granule(
        &mut self,
        read_payload: bool,
        rank: Option<(usize, &dyn coordinator_storage::RankVisitor)>,
        mut keep: impl FnMut(&PartScan<'_>, u64) -> Result<GranuleDecision>,
    ) -> Result<bool> {
        loop {
            if let Some(scan) = &mut self.current {
                if scan.row < scan.rows {
                    return Ok(true);
                }
                let pruning = Pruning {
                    table: &self.schema.shape.def,
                    key: &self.schema.shape.key,
                    projections: self.schema.pending.is_empty()
                        && !self.source.has_tx_changes(scan.part_name),
                    reader: &scan.reader,
                    mask: scan.mask.as_deref(),
                };
                if let Some(granule) = scan.granules.next(
                    &pruning,
                    &scan.effective_indexes,
                    self.observer,
                    self.metrics.as_deref(),
                    self.indexes.len(),
                )? {
                    match keep(scan, granule)? {
                        GranuleDecision::Read => {}
                        GranuleDecision::Skip => continue,
                        GranuleDecision::End => return Ok(false),
                    }
                    let threshold = rank.and_then(|(_, visitor)| visitor.threshold());
                    prepare_granule(
                        &self.source,
                        &self.schema,
                        &self.block_schema,
                        read_payload,
                        self.observer,
                        self.metrics.as_deref(),
                        self.prewhere.is_some(),
                        scan,
                        granule,
                        rank.zip(threshold.as_ref())
                            .map(|((leading, visitor), threshold)| RankSelection {
                                leading,
                                threshold,
                                visitor,
                            }),
                    )?;
                    continue;
                }
                self.current = None;
            }
            if !self.open_next_part()? {
                return Ok(false);
            }
        }
    }

    /**
     * Accumulate whole granules into one block of up to [`SCAN_BLOCK_ROWS`] rows: a granule
     * no mask or explicit row candidates filter costs no per-row work at all, and only the
     * filtered granules contribute indices to the block's selection.
     */
    fn next_scan_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        let dense = self.prewhere.is_some();
        loop {
            if self.current.is_none() && !self.open_next_part()? {
                return Ok(None);
            }
            let Some(scan) = self.current.as_mut() else {
                continue;
            };
            let target = if dense {
                FILTERED_BLOCK_ROWS
            } else {
                let stored_cols = scan.columns.stored.len();
                if stored_cols >= 4 {
                    // Keep wide multi-column scan blocks around ~1 MiB per worker so
                    // decompressed columns stay L1/L2-resident and avoid large-slab mmap churn.
                    ((1 << 20) / (stored_cols * 8)).clamp(8192, SCAN_BLOCK_ROWS)
                } else {
                    SCAN_BLOCK_ROWS
                }
            };
            let mut rows = 0usize;
            let mut kept: Option<Vec<u32>> = None;
            let mut exhausted = false;
            let mut block_granules = 0u64;
            while rows < target {
                let pruning = Pruning {
                    table: &self.schema.shape.def,
                    key: &self.schema.shape.key,
                    projections: self.schema.pending.is_empty()
                        && !self.source.has_tx_changes(scan.part_name),
                    reader: &scan.reader,
                    mask: scan.mask.as_deref(),
                };
                let Some(granule) = scan.granules.next(
                    &pruning,
                    &scan.effective_indexes,
                    self.observer,
                    self.metrics.as_deref(),
                    self.indexes.len(),
                )?
                else {
                    exhausted = true;
                    break;
                };
                append_granule(&self.schema, self.observer, scan, granule, rows, target)?;
                block_granules += 1;
                let granule_rows = scan.rows;
                if scan.skips.is_empty() && scan.selected.is_none() {
                    if let Some(indices) = &mut kept {
                        indices.extend((rows..rows + granule_rows).map(|row| row as u32));
                    }
                } else {
                    let indices = kept.get_or_insert_with(|| (0..rows as u32).collect());
                    let mut row = 0;
                    while row < granule_rows {
                        row = scan.skips.next_kept(row);
                        while row < granule_rows
                            && scan
                                .selected
                                .as_ref()
                                .is_some_and(|selected| !selected.contains(scan.first + row as u64))
                        {
                            row = scan.skips.next_kept(row + 1);
                        }
                        if row < granule_rows {
                            indices.push((rows + row) as u32);
                            row += 1;
                        }
                    }
                }
                rows += granule_rows;
            }
            let selected = kept.as_ref().map_or(rows, Vec::len);
            if selected == 0 {
                if let Some(m) = &self.metrics
                    && block_granules > 0
                {
                    m.add_granules_read(block_granules);
                }
                if exhausted {
                    self.current = None;
                }
                if dense {
                    return self.next_block(schema);
                }
                continue;
            }
            if let Some(m) = &self.metrics {
                m.add_rows_scanned(selected as u64);
            }
            let selection = match kept {
                Some(indices) => RowSelection::indices(indices),
                None => RowSelection::All,
            };
            let mut block = scan_block(
                scan,
                &self.schema.shape.def,
                schema,
                selection,
                selected,
                false,
            )?;
            if dense {
                for predicate in scan
                    .stages
                    .iter()
                    .filter_map(|stage| stage.predicate.as_ref())
                {
                    if block.rows() == 0 {
                        break;
                    }
                    let selection =
                        coordinator_expr::eval_block_prewhere(predicate, &block)?.true_selection();
                    if !matches!(selection, RowSelection::All) {
                        block = block.selected(selection)?;
                    }
                }
                if let Some(m) = &self.metrics {
                    m.add_rows_after_prewhere(block.rows() as u64);
                    if block.rows() == 0 {
                        m.add_granules_pruned_prewhere(block_granules);
                    } else {
                        m.add_granules_read(block_granules);
                    }
                }
                if block.rows() < selected - selected / 8 {
                    scan.dense_granules = 0;
                }
            } else if let Some(m) = &self.metrics {
                m.add_granules_read(block_granules);
            }
            scan.row = 0;
            scan.rows = 0;
            if exhausted {
                self.current = None;
            }
            if block.rows() > 0 {
                return Ok(Some(block));
            }
            if dense {
                return self.next_block(schema);
            }
        }
    }
}

impl ScanCursor for PartsCursor<'_> {
    fn sorting_key(&self) -> Option<&[usize]> {
        self.sorted.as_deref()
    }

    fn next_row(&mut self) -> Result<Option<Row>> {
        if !self.reach_visible_granule(true)? {
            return Ok(None);
        }
        let scan = self.current.as_mut().expect("a visible granule is ready");
        let physical = scan.visible.source_row(scan.row);
        let width = self.schema.shape.def.columns.len();
        let mut row = vec![Value::Null; width + usize::from(self.include_row_locator)];
        for (i, (values, column)) in scan.values.iter().zip(&scan.columns.stored).enumerate() {
            let index = if scan.compact.get(i) == Some(&true) {
                scan.row
            } else {
                physical
            };
            row[column.position] = values.value(index)?;
        }
        scan.columns.fill_row(&mut row[..width])?;
        let phys_row = scan.first + physical as u64;
        if self.include_row_locator {
            row[width] = Value::from_u128(RowLocator::new(scan.part_index, phys_row).to_u128());
        }
        self.emitted_row = Some(phys_row);
        scan.row += 1;
        Ok(Some(row))
    }

    /** Return the next selected rows as shared columns without assembling intermediate rows. */
    fn next_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        let has_runtime_filters = self
            .runtime_filters
            .iter()
            .any(|rf| !rf.filter.is_bypassed());
        if !self.include_row_locator
            && self.prewhere.is_none()
            && !has_runtime_filters
            && self.current.as_ref().is_none_or(|s| s.row >= s.rows)
        {
            return self.next_scan_block(schema);
        }
        if !self.include_row_locator
            && !has_runtime_filters
            && self.observer.is_none()
            && self.schema.pending.is_empty()
            && self.current.as_ref().is_some_and(|scan| {
                scan.row >= scan.rows
                    && scan.dense_granules >= 4
                    && scan.stage_sample.is_none()
                    && scan.selected.is_none()
                    && scan.mask.is_none()
                    && scan.columns.computed.is_empty()
                    && scan
                        .columns
                        .stored
                        .iter()
                        .all(|column| column.cast.is_none())
                    && scan.stages.iter().all(|stage| stage.opened.is_some())
            })
        {
            return self.next_scan_block(schema);
        }
        if !self.reach_visible_granule(true)? {
            return Ok(None);
        }
        let scan = self.current.as_mut().expect("a visible granule is ready");
        let rows = scan.rows - scan.row;
        let selection = if scan.row == 0 {
            scan.visible.clone()
        } else {
            scan.visible.slice(scan.row..scan.rows, scan.rows)
        };
        scan.row = scan.rows;
        scan_block(
            scan,
            &self.schema.shape.def,
            schema,
            selection,
            rows,
            self.include_row_locator,
        )
        .map(Some)
    }

    /**
     * Count surviving rows. Exact filters only read their input columns. An unrestricted scan
     * uses each part's stored live row count without opening its columns.
     */
    fn count(&mut self) -> Result<u64> {
        let mut n = 0;
        if self.prewhere.is_some()
            || self
                .runtime_filters
                .iter()
                .any(|rf| !rf.filter.is_bypassed())
        {
            while self.reach_visible_granule(false)? {
                let scan = self.current.as_mut().expect("a visible granule is ready");
                n += (scan.rows - scan.row) as u64;
                scan.row = scan.rows;
            }
            return Ok(n);
        }
        if let Some(mut scan) = self.current.take() {
            n += (scan.rows - scan.row) as u64;
            let layout = scan.reader.meta().layout();
            let pruning = Pruning {
                table: &self.schema.shape.def,
                key: &self.schema.shape.key,
                projections: self.schema.pending.is_empty()
                    && !self.source.has_tx_changes(scan.part_name),
                reader: &scan.reader,
                mask: scan.mask.as_deref(),
            };
            while let Some(g) = scan.granules.next(
                &pruning,
                &self.indexes,
                self.observer,
                self.metrics.as_deref(),
                self.indexes.len(),
            )? {
                let rows = scan.reader.granule_rows(g) as u64;
                let kept = scan.selected.as_ref().map_or_else(
                    || {
                        rows - scan
                            .mask
                            .as_ref()
                            .map_or(0, |mask| removed_in(mask, layout.first(g), rows))
                    },
                    |selected| selected_left(selected, scan.mask.as_deref(), layout.first(g), rows),
                );
                if let Some(m) = &self.metrics {
                    m.add_granules_read(1);
                    m.add_rows_scanned(kept);
                }
                n += kept;
            }
        }
        for (part, selection) in self.parts.by_ref() {
            let shape = &self.schema.shape;
            if matches!(&selection, PartSelection::Granules(None))
                && self.indexes.is_empty()
                && (self.ranges.is_empty() || shape.key.primary_len == 0)
            {
                if let Some(observer) = self.observer {
                    observer.granules_selected(&shape.def.name, part.marks);
                }
                n += part.rows - part.deleted;
                continue;
            }
            let is_task_slice = matches!(selection, PartSelection::TaskGranules { .. });
            let projected_pk = match &selection {
                PartSelection::ProjectedRows { pk_selected, .. } => Some(*pk_selected),
                _ => None,
            };
            let count_whole_part = !is_task_slice
                && !self.granules_precounted
                && matches!(
                    selection,
                    PartSelection::Granules(None) | PartSelection::ProjectedRows { .. }
                );
            let reader = self.source.open(part.name, &shape.def, &shape.key)?;
            let mask = self.source.mask(&part)?;
            let layout = reader.meta().layout();
            let (chosen, selected) = match selection {
                PartSelection::Granules(range) => (range.map(|range| vec![range]), None),
                PartSelection::TaskGranules { range, rows, .. } => (Some(vec![range]), rows),
                PartSelection::Rows(rows) | PartSelection::ProjectedRows { rows, .. } => {
                    let ranges = row_granule_ranges(&rows, layout);
                    (Some(ranges), Some(Arc::new(rows)))
                }
            };
            let (mut granules, initial_granules) =
                GranuleBatches::for_part_counted(&shape.key, &self.ranges, &reader, &part, chosen)?;
            if let Some(m) = &self.metrics
                && count_whole_part
            {
                m.add_granules_total(part.marks);
                if let Some(pk_selected) = projected_pk {
                    m.add_granules_pruned_pk(part.marks.saturating_sub(pk_selected));
                    m.add_granules_pruned_index(pk_selected.saturating_sub(initial_granules));
                } else {
                    m.add_granules_pruned_pk(part.marks.saturating_sub(initial_granules));
                }
            }
            let pruning = Pruning {
                table: &shape.def,
                key: &shape.key,
                projections: self.schema.pending.is_empty()
                    && !self.source.has_tx_changes(part.name),
                reader: &reader,
                mask: mask.as_deref(),
            };
            let mut part_read = false;
            while let Some(g) = granules.next(
                &pruning,
                &self.indexes,
                self.observer,
                self.metrics.as_deref(),
                self.indexes.len(),
            )? {
                if !part_read {
                    part_read = true;
                    if let Some(m) = &self.metrics {
                        if let Some(t) = &self.part_tracker {
                            t.mark_read(part.name, m);
                        } else {
                            m.add_parts_read(1);
                        }
                    }
                }
                let rows = reader.granule_rows(g) as u64;
                let kept = selected.as_ref().map_or_else(
                    || {
                        rows - mask
                            .as_ref()
                            .map_or(0, |mask| removed_in(mask, layout.first(g), rows))
                    },
                    |selected| selected_left(selected, mask.as_deref(), layout.first(g), rows),
                );
                if let Some(m) = &self.metrics {
                    m.add_granules_read(1);
                    m.add_rows_scanned(kept);
                }
                n += kept;
            }
            if !part_read && let Some(m) = &self.metrics {
                if initial_granules == 0 {
                    if projected_pk.is_some() {
                        if let Some(t) = &self.part_tracker {
                            t.mark_pruned_index(part.name, is_task_slice, m);
                        } else {
                            m.add_parts_pruned_index(1);
                        }
                    } else if count_whole_part && part.marks > 0 {
                        m.add_parts_pruned_pk(1);
                    } else if is_task_slice && let Some(t) = &self.part_tracker {
                        t.finish_slice(part.name, m);
                    }
                } else if !self.indexes.is_empty() {
                    if let Some(t) = &self.part_tracker {
                        t.mark_pruned_index(part.name, is_task_slice, m);
                    } else {
                        m.add_parts_pruned_index(1);
                    }
                } else if is_task_slice && let Some(t) = &self.part_tracker {
                    t.finish_slice(part.name, m);
                }
            }
        }
        Ok(n)
    }
}
