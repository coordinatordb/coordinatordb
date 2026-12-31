/*!
 * Vector similarity and QBit scans ([`nearest`], [`nearest_qbit`], [`VectorMorsels`]),
 * supporting HNSW graph candidate retrieval with exact block-by-block fallback and
 * memory-tracked rescoring.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrder;

use coordinator_catalog::SkippingIndexKind;
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    IndexFilter, OwnedVectorScan, QBitScan, RowLocator, ScanCursor, ScanMetrics, ScanMorsels,
    VectorAddress, VectorCandidate, VectorCandidateCursor, VectorMaterialization, VectorScan,
    VectorScanMorsels,
};
use coordinator_types::{Result, Value, VectorIndexDef, VectorMetric};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns};
use crate::observer::Observer;
use crate::parts::PartEntry;
use crate::tx::TxOverlay;

use super::addressed::{AddressSnapshot, AddressedCursor, AnnCandidates};
use super::cursor::{PartSelection, PartsCursor};
use super::metrics::PartTracker;
use super::pruning::{OwnedRange, may_hold, primary_ranges};
use super::{ReadSchema, table_block_schema};

#[derive(Debug, Clone, Copy)]
struct ScoredRow {
    distance: f64,
    part: usize,
    row: u64,
    descending: bool,
}

impl PartialEq for ScoredRow {
    fn eq(&self, other: &Self) -> bool {
        self.distance.to_bits() == other.distance.to_bits()
            && self.part == other.part
            && self.row == other.row
            && self.descending == other.descending
    }
}
impl Eq for ScoredRow {}
impl PartialOrd for ScoredRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScoredRow {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = self
            .distance
            .total_cmp(&other.distance)
            .then(self.part.cmp(&other.part))
            .then(self.row.cmp(&other.row));
        if self.descending {
            order.reverse()
        } else {
            order
        }
    }
}

/** Compute top-k from selected QBit planes, retaining only candidate granules afterward. */
#[allow(clippy::too_many_arguments)]
pub fn nearest_qbit<'a>(
    source: PartSource<'a>,
    schema: Arc<ReadSchema>,
    observer: Option<&'a dyn Observer>,
    read: Vec<usize>,
    ranges: Vec<OwnedRange>,
    indexes: &[IndexFilter],
    parts: &[Arc<PartEntry>],
    probe: QBitScan<'_>,
    metrics: Option<Arc<ScanMetrics>>,
    part_tracker: Option<Arc<PartTracker>>,
) -> Result<Box<dyn ScanCursor + 'a>> {
    let source = source.with_metrics(metrics.clone());
    if let Some(m) = &metrics {
        m.set_search_strategy("qbit");
        m.add_search_rounds(1);
    }
    let capacity = usize::try_from(probe.candidates).unwrap_or(usize::MAX);
    let reference = reference_numbers(probe.reference, probe.used_dims)?;
    let descending = probe.metric.descending();
    let mut heap = BinaryHeap::new();
    let mut selected = vec![BTreeSet::new(); parts.len()];
    let mut scored_candidates = 0u64;
    for (part_index, part) in parts
        .iter()
        .enumerate()
        .filter(|(_, part)| may_hold(&schema.shape.key, &ranges, part))
    {
        if let Some(m) = &metrics {
            m.add_granules_total(part.marks);
            if let Some(t) = &part_tracker {
                t.mark_read(part.name, m);
            } else {
                m.add_parts_read(1);
            }
        }
        let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
        let view = ColumnView {
            def: &schema.shape.def,
            fills: &schema.shape.fills,
            pending: &schema.pending,
            upto: u64::MAX,
        };
        let mut columns =
            PartColumns::open(source.files(), &reader, &view, part.name, &[probe.column])?;
        if columns.stored.len() != 1
            || columns.stored[0].cast.is_some()
            || !columns.constants.is_empty()
            || !columns.computed.is_empty()
        {
            selected[part_index].extend(0..part.marks);
            continue;
        }
        let mask = source.mask(part)?;
        let column = &mut columns.stored[0].reader;
        let mut values = Vec::new();
        for granule in 0..part.marks {
            values.clear();
            column.read_qbit_granule(granule, probe.precision, probe.used_dims, &mut values)?;
            for (at, value) in values.iter().enumerate() {
                let row = reader.meta().layout().first(granule) + at as u64;
                if mask.as_ref().is_some_and(|mask| mask.contains(row)) {
                    continue;
                }
                let distance = qbit_distance(value, &reference, probe.metric)?;
                scored_candidates += 1;
                heap.push(ScoredRow {
                    distance,
                    part: part_index,
                    row,
                    descending,
                });
                if heap.len() > capacity {
                    heap.pop();
                }
            }
        }
    }
    if let Some(m) = &metrics {
        m.add_search_candidates(scored_candidates);
        m.add_search_rescored(heap.len() as u64);
    }
    for candidate in heap {
        let part = &parts[candidate.part];
        selected[candidate.part].insert(part.layout().granule(candidate.row));
    }
    let mut segments = Vec::new();
    for (part, granules) in parts.iter().zip(selected) {
        for granule in granules {
            segments.push((
                Arc::clone(part),
                PartSelection::Granules(Some(granule..granule + 1)),
            ));
        }
    }
    Ok(Box::new(PartsCursor {
        source,
        shared_files: None,
        probe_read_ahead: false,
        block_schema: table_block_schema(&schema),
        schema,
        observer,
        read,
        ranges,
        indexes: Arc::from(indexes),
        prewhere: None,
        runtime_filters: Arc::from([]),
        parts: segments.into_iter(),
        current: None,
        emitted_row: None,
        sorted: None,
        include_row_locator: false,
        part_indices: HashMap::new(),
        metrics,
        part_tracker,
        granules_precounted: true,
    }))
}

fn reference_numbers(reference: &Value, used_dims: usize) -> Result<Vec<f64>> {
    let Some(elements) = reference.as_slice() else {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::IllegalTypeOfArgument,
            "QBit reference must be an array",
        ));
    };
    if elements.len() < used_dims {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::SizesOfArraysDontMatch,
            "QBit reference is shorter than used_dims",
        ));
    }
    elements[..used_dims]
        .iter()
        .map(crate::vector_index::reference_number)
        .collect()
}

fn qbit_distance(value: &Value, reference: &[f64], metric: VectorMetric) -> Result<f64> {
    let Some(elements) = value.as_slice() else {
        return Err(coordinator_types::Error::internal(
            "QBit value is not an array",
        ));
    };
    let mut dot = 0.0;
    let mut left_norm = 0.0;
    let mut right_norm = 0.0;
    let mut squared = 0.0;
    for (a, b) in elements.iter().zip(reference) {
        let a = crate::vector_index::reference_number(a)?;
        let b = *b;
        match metric {
            VectorMetric::L2Distance => squared += (a - b) * (a - b),
            VectorMetric::CosineDistance | VectorMetric::DotProduct => {
                dot += a * b;
                left_norm += a * a;
                right_norm += b * b;
            }
        }
    }
    Ok(match metric {
        VectorMetric::L2Distance => squared.sqrt(),
        VectorMetric::CosineDistance => 1.0 - dot / (left_norm.sqrt() * right_norm.sqrt()),
        VectorMetric::DotProduct => dot,
    })
}

/** Select candidate granules through HNSW, falling back to exact reads block by block. */
#[allow(clippy::too_many_arguments)]
pub fn nearest<'a>(
    source: PartSource<'a>,
    schema: Arc<ReadSchema>,
    observer: Option<&'a dyn Observer>,
    read: Vec<usize>,
    ranges: Vec<OwnedRange>,
    indexes: &[IndexFilter],
    parts: &[Arc<PartEntry>],
    probe: VectorScan<'_>,
    metrics: Option<Arc<ScanMetrics>>,
    part_tracker: Option<Arc<PartTracker>>,
) -> Result<Box<dyn ScanCursor + 'a>> {
    let source = source.with_metrics(metrics.clone());
    let shape = &schema.shape;
    if probe.exact {
        if let Some(m) = &metrics {
            m.set_search_strategy("exact");
            m.add_search_rounds(1);
        }
        let mut cursor =
            PartsCursor::new(source, schema, observer, read, ranges, indexes, None, parts);
        cursor.with_metrics(metrics, part_tracker);
        return Ok(Box::new(cursor));
    }
    let Some(index) = shape
        .def
        .skipping_indexes()
        .iter()
        .find(|index| index.id == probe.index)
    else {
        if let Some(m) = &metrics {
            m.set_search_strategy("exact");
            m.add_search_rounds(1);
        }
        let mut cursor =
            PartsCursor::new(source, schema, observer, read, ranges, indexes, None, parts);
        cursor.with_metrics(metrics, part_tracker);
        return Ok(Box::new(cursor));
    };
    let coordinator_catalog::SkippingIndexKind::VectorSimilarity(def) = index.kind else {
        return Err(coordinator_types::Error::internal(
            "nearest requires a vector similarity index",
        ));
    };
    if let Some(m) = &metrics {
        m.set_search_strategy("hnsw");
        m.add_search_rounds(1);
    }
    let reference = crate::vector_index::reference_numbers(def, probe.reference)?;
    let mut segments = Vec::new();
    for part in parts
        .iter()
        .filter(|part| may_hold(&shape.key, &ranges, part))
    {
        if let Some(m) = &metrics {
            m.add_granules_total(part.marks);
        }
        let reader = source.open(part.name, &shape.def, &shape.key)?;
        let blocks = part.marks.div_ceil(index.granularity as u64);
        let mut selected = BTreeSet::new();
        for ordinal in 0..blocks {
            let first = ordinal * index.granularity as u64;
            let end = (first + index.granularity as u64).min(part.marks);
            let Some(graph) = crate::part::skipping::load_vector(
                &reader,
                index,
                ordinal,
                shape.def.storage.metadata_revision,
            )?
            else {
                selected.extend(first..end);
                continue;
            };
            let block_rows = graph.rows().min(probe.candidates);
            let count = usize::try_from(block_rows).map_err(|_| {
                coordinator_types::Error::internal(
                    "vector candidate count exceeds the address space",
                )
            })?;
            let expansion = usize::try_from(probe.expansion_search).map_err(|_| {
                coordinator_types::Error::internal("HNSW expansion exceeds the address space")
            })?;
            let found = graph.search(&reference, count, expansion)?;
            if let Some(m) = &metrics {
                m.add_search_candidates(found.len() as u64);
            }
            for candidate in found {
                if candidate.row < reader.meta().rows {
                    selected.insert(reader.meta().layout().granule(candidate.row));
                }
            }
        }
        for granule in selected {
            segments.push((
                Arc::clone(part),
                PartSelection::Granules(Some(granule..granule + 1)),
            ));
        }
    }
    Ok(Box::new(PartsCursor {
        source,
        shared_files: None,
        probe_read_ahead: false,
        block_schema: table_block_schema(&schema),
        schema,
        observer,
        read,
        ranges,
        indexes: Arc::from(indexes),
        prewhere: None,
        runtime_filters: Arc::from([]),
        parts: segments.into_iter(),
        current: None,
        emitted_row: None,
        sorted: None,
        include_row_locator: false,
        part_indices: HashMap::new(),
        metrics,
        part_tracker,
        granules_precounted: true,
    }))
}

#[derive(Debug, Clone)]
enum VectorTask {
    Search { part: usize, ordinal: u64 },
    Exact { part: usize, granules: Range<u64> },
}

/** Ordered independent HNSW and exact-fallback tasks over one pinned part snapshot. */
pub struct VectorMorsels {
    snapshot: AddressSnapshot,
    /** Original index of each filtered part in the full statement snapshot `PartVersion`. */
    snapshot_part_indices: Vec<u64>,
    read: Vec<usize>,
    index: coordinator_catalog::SkippingIndex,
    probe: OwnedVectorScan,
    reference: Arc<[f64]>,
    exact_filter: Option<Arc<coordinator_expr::EvalExpr>>,
    tasks: Vec<VectorTask>,
}

impl std::ops::Deref for VectorMorsels {
    type Target = AddressSnapshot;
    fn deref(&self) -> &AddressSnapshot {
        &self.snapshot
    }
}

enum VectorSearch {
    Scored {
        scores: BTreeMap<u64, f64>,
        held: Reservation,
    },
    Exact(Range<u64>),
}

impl VectorMorsels {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: Arc<dyn FileStore>,
        table_id: u128,
        overlay: Option<Arc<TxOverlay>>,
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        indexes: &[IndexFilter],
        snapshot_parts: &[Arc<PartEntry>],
        parts: &[Arc<PartEntry>],
        probe: OwnedVectorScan,
        prewhere: Option<&coordinator_expr::EvalExpr>,
        morsel_rows: u64,
        metrics: Option<Arc<ScanMetrics>>,
        part_counts: Option<(u64, u64, u64)>,
    ) -> Result<Option<Self>> {
        let Some(index) = schema
            .shape
            .def
            .skipping_indexes()
            .iter()
            .find(|index| index.id == probe.index)
            .cloned()
        else {
            return Ok(None);
        };
        let SkippingIndexKind::VectorSimilarity(def) = index.kind else {
            return Err(coordinator_types::Error::internal(
                "VectorMorsels requires a vector similarity index",
            ));
        };
        let reference = crate::vector_index::reference_numbers(def, &probe.reference)?;
        let index_by_name: HashMap<crate::part::PartName, u64> = snapshot_parts
            .iter()
            .enumerate()
            .map(|(idx, part)| (part.name, idx as u64))
            .collect();
        let parts: Vec<_> = parts
            .iter()
            .filter(|part| may_hold(&schema.shape.key, ranges, part))
            .cloned()
            .collect();
        let snapshot_part_indices: Vec<u64> = parts
            .iter()
            .enumerate()
            .map(|(fallback_idx, part)| {
                index_by_name
                    .get(&part.name)
                    .copied()
                    .unwrap_or(fallback_idx as u64)
            })
            .collect();
        let source = PartSource::with_overlay(&*files, table_id, overlay.clone());
        let mut tasks = Vec::new();
        let mut granules_total = 0u64;
        let mut granules_pruned_pk = 0u64;
        for (part_index, part) in parts.iter().enumerate() {
            granules_total += part.marks;
            if probe.exact {
                let reader = source.open(part.name, &schema.shape.def, &schema.shape.key)?;
                let selected = primary_ranges(&schema.shape.key, ranges, &reader, part)?;
                let pk_kept: u64 = selected.iter().map(|r| r.end - r.start).sum();
                granules_pruned_pk += part.marks.saturating_sub(pk_kept);
                let step = morsel_rows.max(1).div_ceil(part.granularity).max(1);
                let layout = part.layout();
                for selected in selected {
                    let mut first = selected.start;
                    while first < selected.end {
                        let end = if part.granule_ends.is_some() {
                            let last = layout.first(first).saturating_add(morsel_rows.max(1) - 1);
                            (layout.granule(last.min(part.rows - 1)) + 1).min(selected.end)
                        } else {
                            (first + step).min(selected.end)
                        };
                        tasks.push(VectorTask::Exact {
                            part: part_index,
                            granules: first..end,
                        });
                        first = end;
                    }
                }
                continue;
            }
            for ordinal in 0..part.marks.div_ceil(index.granularity as u64) {
                tasks.push(VectorTask::Search {
                    part: part_index,
                    ordinal,
                });
            }
        }
        let part_tracker = if let Some(m) = &metrics {
            m.set_search_strategy(if probe.exact { "exact" } else { "hnsw" });
            let first_round = m.search_rounds.fetch_add(1, AtomicOrder::Relaxed) == 0;
            if first_round {
                if let Some((total, pruned_part, pruned_pk)) = part_counts {
                    m.add_parts_total(total);
                    m.add_parts_pruned_partition(pruned_part);
                    m.add_parts_pruned_pk(pruned_pk);
                }
                m.add_granules_total(granules_total);
                if granules_pruned_pk > 0 {
                    m.add_granules_pruned_pk(granules_pruned_pk);
                }
            }
            Some(Arc::new(PartTracker::new(&parts)))
        } else {
            None
        };
        Ok(Some(Self {
            snapshot: AddressSnapshot {
                files,
                table_id,
                overlay,
                schema,
                observer,
                indexes: Arc::from(indexes),
                parts: Arc::new(parts),
                metrics,
                part_tracker,
            },
            snapshot_part_indices,
            read,
            index,
            exact_filter: if probe.exact {
                prewhere.cloned().map(Arc::new)
            } else {
                None
            },
            probe,
            reference: Arc::from(reference),
            tasks,
        }))
    }

    fn task(&self, morsel: usize) -> Result<&VectorTask> {
        self.tasks.get(morsel).ok_or_else(|| {
            coordinator_types::Error::internal(format!(
                "morsel {morsel} of a vector scan of {} morsels",
                self.tasks.len()
            ))
        })
    }

    fn block_range(&self, part: usize, ordinal: u64) -> Range<u64> {
        let part = &self.parts[part];
        let first = ordinal * self.index.granularity as u64;
        let end = (first + self.index.granularity as u64).min(part.marks);
        first..end
    }

    fn search(
        &self,
        part_index: usize,
        ordinal: u64,
        memory: &MemoryTracker,
    ) -> Result<VectorSearch> {
        let part = &self.parts[part_index];
        let granules = self.block_range(part_index, ordinal);
        let source = PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone())
            .with_metrics(self.metrics.clone());
        let reader = source.open(part.name, &self.schema.shape.def, &self.schema.shape.key)?;
        if let Some(m) = &self.metrics
            && let Some(t) = &self.part_tracker
        {
            t.mark_read(part.name, m);
        }
        let removed = source.mask(part)?;
        let Some(graph) = crate::part::skipping::load_vector(
            &reader,
            &self.index,
            ordinal,
            self.schema.shape.def.storage.metadata_revision,
        )?
        else {
            return Ok(VectorSearch::Exact(granules));
        };
        let first_row = part.layout().first(granules.start);
        let end_row = part.layout().first(granules.end);
        let SkippingIndexKind::VectorSimilarity(def) = self.index.kind else {
            unreachable!("validated in VectorMorsels::new")
        };
        let single = crate::vector_index::metric_uses_f32(
            def,
            &self.index.data_type,
            &self.probe.reference_type,
        )?;
        let count = usize::try_from(graph.rows().min(self.probe.candidates)).map_err(|_| {
            coordinator_types::Error::internal("vector candidate count exceeds the address space")
        })?;
        let expansion = usize::try_from(self.probe.expansion_search).map_err(|_| {
            coordinator_types::Error::internal("HNSW expansion exceeds the address space")
        })?;
        let matches = graph.search(&self.reference, count, expansion)?;
        if let Some(m) = &self.metrics {
            m.add_search_candidates(matches.len() as u64);
        }
        if let Some(observer) = &self.observer {
            observer.ann_candidates(&self.schema.shape.def.name, matches.len() as u64);
        }
        let match_bytes = (matches.len() * size_of::<crate::vector_index::VectorMatch>()) as u64;
        let mut held = Reservation::batched(memory);
        held.grow(match_bytes)?;
        let mut scored = BTreeMap::new();
        for candidate in matches {
            if removed
                .as_ref()
                .is_some_and(|mask| mask.contains(candidate.row))
            {
                continue;
            }
            if let Some(observer) = &self.observer {
                observer.ann_approximate_distance(&self.schema.shape.def.name, candidate.distance);
            }
            if candidate.row < first_row || candidate.row >= end_row {
                return Err(coordinator_types::Error::format(
                    "HNSW candidate is outside its index block",
                ));
            }
            let exact = match graph.distance_for_row(candidate.row, &self.reference, single) {
                Ok(distance) => distance,
                Err(error) if error.error_code() == coordinator_types::ErrorCode::FormatError => {
                    return Ok(VectorSearch::Exact(granules));
                }
                Err(error) => return Err(error),
            };
            held.grow(size_of::<(u64, f64)>() as u64)?;
            scored.insert(candidate.row, exact);
        }
        held.shrink(match_bytes);
        if let Some(m) = &self.metrics {
            m.add_search_rescored(scored.len() as u64);
        }
        if let Some(observer) = &self.observer {
            observer.ann_rescored(&self.schema.shape.def.name, scored.len() as u64);
        }
        Ok(VectorSearch::Scored {
            scores: scored,
            held,
        })
    }

    fn exact_cursor<'a>(
        &'a self,
        part: usize,
        granules: Range<u64>,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + 'a>> {
        let vector_column = self.index.dependencies[0];
        let mut read = Vec::with_capacity(filter_columns.len() + 1);
        read.push(vector_column);
        read.extend(filter_columns);
        read.sort_unstable();
        read.dedup();
        let rows = AddressedCursor::new(
            self,
            vec![(part, PartSelection::Granules(Some(granules)))],
            read,
            true,
            self.exact_filter.clone(),
            memory,
            0,
        )?;
        let SkippingIndexKind::VectorSimilarity(def) = self.index.kind else {
            unreachable!("validated in VectorMorsels::new")
        };
        let single = crate::vector_index::metric_uses_f32(
            def,
            &self.index.data_type,
            &self.probe.reference_type,
        )?;
        Ok(Box::new(ExactCandidates {
            rows,
            def,
            vector_column,
            reference: Arc::clone(&self.reference),
            single,
        }))
    }

    fn opened(&self, morsel: usize, ann: bool) {
        if let Some(observer) = &self.observer {
            observer.morsel_opened(&self.schema.shape.def.name, morsel);
            observer.ann_task(&self.schema.shape.def.name, ann);
        }
    }
}

impl ScanMorsels for VectorMorsels {
    fn len(&self) -> usize {
        self.tasks.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel, matches!(&task, VectorTask::Search { .. }));
        let mut segments = Vec::new();
        match task {
            VectorTask::Search { part, ordinal } => {
                match self.search(part, ordinal, &MemoryTracker::unlimited())? {
                    VectorSearch::Scored { scores, .. } => {
                        let layout = self.parts[part].layout();
                        let granules: BTreeSet<_> =
                            scores.keys().map(|&row| layout.granule(row)).collect();
                        for granule in granules {
                            segments.push((
                                Arc::clone(&self.parts[part]),
                                PartSelection::Granules(Some(granule..granule + 1)),
                            ));
                        }
                    }
                    VectorSearch::Exact(range) => segments.push((
                        Arc::clone(&self.parts[part]),
                        PartSelection::Granules(Some(range)),
                    )),
                }
            }
            VectorTask::Exact { part, granules } => segments.push((
                Arc::clone(&self.parts[part]),
                PartSelection::Granules(Some(granules)),
            )),
        }
        Ok(Box::new(PartsCursor {
            source: PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone())
                .with_metrics(self.metrics.clone()),
            shared_files: None,
            probe_read_ahead: false,
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: None,
            runtime_filters: Arc::from([]),
            parts: segments.into_iter(),
            current: None,
            emitted_row: None,
            sorted: None,
            include_row_locator: false,
            part_indices: HashMap::new(),
            metrics: self.metrics.clone(),
            part_tracker: self.part_tracker.clone(),
            granules_precounted: true,
        }))
    }
}

impl VectorScanMorsels for VectorMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>> {
        let task = self.task(morsel)?.clone();
        self.opened(morsel, matches!(&task, VectorTask::Search { .. }));
        let (part, search) = match task {
            VectorTask::Search { part, ordinal } => (part, self.search(part, ordinal, memory)?),
            VectorTask::Exact { part, granules } => {
                return self.exact_cursor(part, granules, filter_columns, memory);
            }
        };
        match search {
            VectorSearch::Exact(granules) => {
                self.exact_cursor(part, granules, filter_columns, memory)
            }
            VectorSearch::Scored { scores, held }
                if filter_columns.is_empty() && self.indexes.is_empty() =>
            {
                Ok(Box::new(AnnCandidates::Addresses {
                    candidates: scores.into_iter().collect::<Vec<_>>().into_iter(),
                    part,
                    _held: held,
                }))
            }
            VectorSearch::Scored { scores, held } => {
                let selected = RoaringTreemap::from_iter(scores.keys().copied());
                let rows = AddressedCursor::new(
                    self,
                    vec![(part, PartSelection::Rows(selected))],
                    filter_columns.to_vec(),
                    true,
                    None,
                    memory,
                    scores.len(),
                )?;
                Ok(Box::new(AnnCandidates::Materialized {
                    scores: scores.into_iter().collect(),
                    rows,
                    _held: held,
                }))
            }
        }
    }

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        self.snapshot.fetch(addresses, columns, memory)
    }

    fn rows_after_filter(&self, rows: u64) {
        if let Some(m) = &self.metrics {
            m.add_search_after_filter(rows);
        }
        if let Some(observer) = &self.observer {
            observer.ann_rows_after_filter(&self.schema.shape.def.name, rows);
        }
    }

    fn row_locator(&self, address: VectorAddress) -> Option<RowLocator> {
        self.snapshot_part_indices
            .get(address.part)
            .map(|&part_idx| RowLocator::new(part_idx, address.row))
    }

    fn next_candidate_limit(&self) -> Option<u64> {
        let expandable = self.tasks.iter().any(|task| match *task {
            VectorTask::Search { part, ordinal } => {
                let range = self.block_range(part, ordinal);
                let rows = self.parts[part].layout().first(range.end)
                    - self.parts[part].layout().first(range.start);
                rows > self.probe.candidates
            }
            VectorTask::Exact { .. } => false,
        });
        if !expandable {
            return None;
        }
        self.probe.candidates.checked_mul(2).or(Some(u64::MAX))
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64 {
        let granules: BTreeSet<_> = addresses
            .iter()
            .filter_map(|address| {
                self.parts
                    .get(address.part)
                    .map(|part| (address.part, part.layout().granule(address.row)))
            })
            .collect();
        if let Some(observer) = &self.observer {
            observer
                .ann_materialization_granules(&self.schema.shape.def.name, granules.len() as u64);
        }
        granules.len() as u64
    }
}

struct ExactCandidates<'a> {
    rows: AddressedCursor<'a>,
    def: VectorIndexDef,
    vector_column: usize,
    reference: Arc<[f64]>,
    single: bool,
}

impl VectorCandidateCursor for ExactCandidates<'_> {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        let Some((address, row)) = self.rows.next()? else {
            return Ok(None);
        };
        let distance = crate::vector_index::exact_distance(
            self.def,
            &row[self.vector_column],
            &self.reference,
            self.single,
        )?;
        if let Some(m) = &self.rows.morsels.metrics {
            m.add_search_candidates(1);
            m.add_search_rescored(1);
        }
        if let Some(observer) = &self.rows.morsels.observer {
            observer.ann_rescored(&self.rows.morsels.schema.shape.def.name, 1);
        }
        Ok(Some(VectorCandidate {
            address,
            distance,
            row,
        }))
    }
}
