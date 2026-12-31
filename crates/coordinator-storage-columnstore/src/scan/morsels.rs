/*!
 * [`PartMorsels`]: parallel morsel layout and task splitting over primary-key candidate
 * granule ranges without materializing individual granule numbers up front.
 */

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use coordinator_files::FileStore;
use coordinator_memory::MemoryTracker;
use coordinator_storage::{
    IndexFilter, RuntimeFilterBinding, ScanCursor, ScanMetrics, ScanMorsels,
};
use coordinator_types::Result;
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::observer::Observer;
use crate::part::reader::SharedFiles;
use crate::parts::PartEntry;
use crate::tx::TxOverlay;

use super::cursor::{PartSelection, PartsCursor, TaskLease};
use super::metrics::{PartTracker, record_projection_used};
use super::pruning::{OwnedRange, may_hold, primary_ranges, row_granule_ranges};
use super::stages::read_stages;
use super::{ReadSchema, table_block_schema};

/** Parallel tasks address ranges in the ordered stream of primary-key candidates.
 * Secondary indexes and deletion masks are read only as a worker consumes its slice. */
pub struct PartMorsels {
    files: Arc<dyn FileStore>,
    table_id: u128,
    overlay: Option<Arc<TxOverlay>>,
    schema: Arc<ReadSchema>,
    observer: Option<Arc<dyn Observer>>,
    /** The positions of the stored columns read. */
    read: Vec<usize>,
    indexes: Arc<[IndexFilter]>,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    shared_files: Arc<SharedFiles>,
    spans: Arc<[PartSpan]>,
    layout: Arc<MorselLayout>,
    metrics: Option<Arc<ScanMetrics>>,
    part_tracker: Option<Arc<PartTracker>>,
}

/** One contiguous range of a part and its exclusive end in the concatenated scan. */
struct PartSpan {
    rows: Option<Arc<RoaringTreemap>>,
    part: Arc<PartEntry>,
    physical: Range<u64>,
    end: u64,
}

/** A sequence of equally sized tasks. Even one task per granule needs one run in a uniform part. */
pub(super) struct MorselRun {
    pub(super) end_task: usize,
    pub(super) end_granule: u64,
    pub(super) step: u64,
}

#[derive(Default)]
pub(super) struct MorselLayout {
    pub(super) runs: Vec<MorselRun>,
    pub(super) pending_rows: u64,
    pub(super) pending_granules: u64,
}

impl MorselLayout {
    pub(super) fn len(&self) -> usize {
        self.runs.last().map_or(0, |run| run.end_task)
    }

    pub(super) fn emit(&mut self, count: u64, step: u64) {
        if count == 0 {
            return;
        }
        let end_task = self.len() + count as usize;
        let end_granule = self.runs.last().map_or(0, |r| r.end_granule) + count * step;
        if let Some(last) = self.runs.last_mut().filter(|run| run.step == step) {
            last.end_task = end_task;
            last.end_granule = end_granule;
        } else {
            self.runs.push(MorselRun {
                end_task,
                end_granule,
                step,
            });
        }
    }

    /** Pack a run of equally sized granules, carrying the unfinished task into the next part. */
    pub(super) fn add(&mut self, count: u64, rows: u64, target: u64) {
        let needed = (target - self.pending_rows).div_ceil(rows);
        if count < needed {
            self.pending_rows += count * rows;
            self.pending_granules += count;
            return;
        }
        self.emit(1, self.pending_granules + needed);
        let remaining = count - needed;
        let step = target.div_ceil(rows);
        self.emit(remaining / step, step);
        self.pending_granules = remaining % step;
        self.pending_rows = self.pending_granules * rows;
    }

    pub(super) fn range(&self, task: usize) -> Option<Range<u64>> {
        let run = self
            .runs
            .get(self.runs.partition_point(|run| run.end_task <= task))?;
        let start = run.end_granule - (run.end_task - task) as u64 * run.step;
        Some(start..start + run.step)
    }
}

impl PartMorsels {
    /** Split primary-key ranges by physical rows. Building the layout does not read any
     * secondary index or materialize individual granule numbers. */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        files: Arc<dyn FileStore>,
        table_id: u128,
        overlay: Option<Arc<TxOverlay>>,
        schema: Arc<ReadSchema>,
        observer: Option<Arc<dyn Observer>>,
        read: Vec<usize>,
        ranges: &[OwnedRange],
        filters: &[IndexFilter],
        projections: &[coordinator_storage::ProjectionRange<'_>],
        prewhere: Option<&coordinator_expr::EvalExpr>,
        runtime_filters: &[RuntimeFilterBinding],
        parts: &[Arc<PartEntry>],
        morsel_rows: u64,
        metrics: Option<Arc<ScanMetrics>>,
        part_counts: Option<(u64, u64, u64)>,
    ) -> Result<Option<PartMorsels>> {
        let (table, key) = (&schema.shape.def, &schema.shape.key);
        let parts = parts.iter().filter(|part| may_hold(key, ranges, part));
        let target = morsel_rows.max(1);
        if parts.clone().map(|part| part.rows).sum::<u64>() <= target {
            return Ok(None);
        }
        let source = PartSource::with_overlay(&*files, table_id, overlay.clone());
        let mut layout = MorselLayout::default();
        let probe_projections = !projections.is_empty() && schema.pending.is_empty();
        let mut spans = Vec::new();
        let mut end = 0;
        let mut granules_total = 0u64;
        let mut granules_pruned_pk = 0u64;
        let mut granules_pruned_index = 0u64;
        let mut extra_parts_pruned_pk = 0u64;
        let mut extra_parts_pruned_index = 0u64;
        let mut chosen_projection: Option<u128> = None;
        let first_column = read_stages(&read, prewhere, runtime_filters, None, None, &schema)
            .first()
            .and_then(|s| s.positions.first().copied());
        for part in parts {
            // For large ranges pack tasks to the first stream's compression boundaries.
            // Small parts retain row-based splitting and share their boundary blocks.
            let mut anchor = if ranges.is_empty()
                && filters.is_empty()
                && part.granule_ends.is_none()
                && part.rows / target >= 32
                && let Some(pos) = first_column
            {
                let reader = source.open(part.name, table, key)?;
                reader
                    .meta()
                    .find_column(&table.columns[pos].name, pos)
                    .filter(|&i| {
                        !reader.meta().columns[i].expired
                            && !reader.meta().columns[i].streams.is_empty()
                    })
                    .map(|i| reader.column_marks(i))
                    .transpose()?
            } else {
                None
            };
            let mut part_pk_selected = None;
            let rows = if probe_projections && !source.has_tx_changes(part.name) {
                let reader = source.open(part.name, table, key)?;
                let primary = primary_ranges(key, ranges, &reader, part)?;
                let pk_count: u64 = primary.iter().map(|r| r.end - r.start).sum();
                part_pk_selected = Some(pk_count);
                crate::part::projection::addresses(&reader, table, &read, projections, &primary)
                    .map(|(id, rows)| {
                        chosen_projection.get_or_insert(id);
                        Arc::new(rows)
                    })
            } else {
                None
            };
            let mut append = |physical: Range<u64>| -> Result<()> {
                let count = physical.end - physical.start;
                let tail = part.rows % part.granularity;
                if part.granule_ends.is_some() {
                    let granules = part.layout();
                    for g in physical.clone() {
                        layout.add(1, granules.rows(g) as u64, target);
                    }
                } else if let Some(marks) = &mut anchor {
                    if layout.pending_granules > 0 {
                        layout.emit(1, layout.pending_granules);
                        layout.pending_granules = 0;
                        layout.pending_rows = 0;
                    }
                    let mut begin = physical.start;
                    let step = target.div_ceil(part.granularity);
                    while begin < physical.end {
                        let tentative = begin.saturating_add(step).min(physical.end);
                        let block = marks.at(tentative - 1, 0)?.block;
                        let next = marks.after_block(tentative, physical.end, 0, block)?;
                        layout.emit(1, next - begin);
                        begin = next;
                    }
                } else if physical.end == part.marks && tail != 0 {
                    layout.add(count - 1, part.granularity, target);
                    layout.add(1, tail, target);
                } else {
                    layout.add(count, part.granularity, target);
                }
                end += count;
                spans.push(PartSpan {
                    rows: rows.clone(),
                    part: Arc::clone(part),
                    physical,
                    end,
                });
                Ok(())
            };
            granules_total += part.marks;
            if let Some(rows) = &rows {
                let proj_spans = row_granule_ranges(rows, part.layout());
                let proj_count: u64 = proj_spans.iter().map(|r| r.end - r.start).sum();
                let pk_count = part_pk_selected.unwrap_or(part.marks);
                granules_pruned_pk += part.marks.saturating_sub(pk_count);
                granules_pruned_index += pk_count.saturating_sub(proj_count);
                if proj_count == 0 {
                    extra_parts_pruned_index += 1;
                }
                for span in proj_spans {
                    append(span)?;
                }
            } else if ranges.is_empty() || key.primary_len == 0 {
                append(0..part.marks)?;
            } else {
                let reader = source.open(part.name, table, key)?;
                let pk_spans = primary_ranges(key, ranges, &reader, part)?;
                let pk_count: u64 = pk_spans.iter().map(|r| r.end - r.start).sum();
                granules_pruned_pk += part.marks.saturating_sub(pk_count);
                if pk_count == 0 && part.marks > 0 {
                    extra_parts_pruned_pk += 1;
                }
                for range in pk_spans {
                    append(range)?;
                }
            }
        }
        if layout.pending_granules > 0 {
            layout.emit(1, layout.pending_granules);
        }
        if layout.len() < 2 && !probe_projections {
            return Ok(None);
        }
        // Preserve the choice for a single task, including a rejected address probe:
        // opening a second serial scan would inspect the same projection pages again.
        if layout.len() == 0 {
            layout.emit(1, 0);
        }
        let part_tracker = if let Some(m) = &metrics {
            if let Some((total, pruned_part, pruned_pk)) = part_counts {
                m.add_parts_total(total);
                m.add_parts_pruned_partition(pruned_part);
                m.add_parts_pruned_pk(pruned_pk + extra_parts_pruned_pk);
            } else if extra_parts_pruned_pk > 0 {
                m.add_parts_pruned_pk(extra_parts_pruned_pk);
            }
            if extra_parts_pruned_index > 0 {
                m.add_parts_pruned_index(extra_parts_pruned_index);
            }
            m.add_granules_total(granules_total);
            if granules_pruned_pk > 0 {
                m.add_granules_pruned_pk(granules_pruned_pk);
            }
            if granules_pruned_index > 0 {
                m.add_granules_pruned_index(granules_pruned_index);
            }
            if let Some(proj_id) = chosen_projection {
                record_projection_used(Some(m), table, proj_id);
            }
            let morsel_of = |logical: u64| {
                let run = &layout.runs[layout.runs.partition_point(|r| r.end_granule <= logical)];
                run.end_task - (run.end_granule - logical).div_ceil(run.step) as usize
            };
            let mut slice_counts: HashMap<crate::part::PartName, u32> = HashMap::new();
            for span in &spans {
                let span_len = span.physical.end - span.physical.start;
                if span_len == 0 {
                    continue;
                }
                let start = span.end - span_len;
                let first_morsel = morsel_of(start);
                let last_morsel = morsel_of(span.end - 1);
                let slices = (last_morsel - first_morsel + 1) as u32;
                *slice_counts.entry(span.part.name).or_insert(0) += slices;
            }
            Some(Arc::new(PartTracker::for_slices(slice_counts)))
        } else {
            None
        };
        let spans: Arc<[PartSpan]> = spans.into();
        let layout = Arc::new(layout);
        let last_task = {
            let spans = spans.clone();
            let layout = layout.clone();
            move |span: usize, granule: u64| {
                // Skip holes from primary-key pruning, then locate the owner of the last
                // selected granule in the compressed block.
                let rest = &spans[span..];
                let count = rest.partition_point(|s| {
                    s.part.name == rest[0].part.name && s.physical.start <= granule
                });
                let end = &rest[count - 1];
                let physical = granule.min(end.physical.end - 1);
                let logical = end.end - (end.physical.end - physical);
                let run = &layout.runs[layout.runs.partition_point(|r| r.end_granule <= logical)];
                run.end_task - (run.end_granule - logical).div_ceil(run.step) as usize
            }
        };
        Ok(Some(Self {
            files,
            table_id,
            overlay,
            schema,
            observer: observer.clone(),
            read,
            indexes: Arc::from(filters),
            prewhere: prewhere.map(|expr| Arc::new(expr.clone())),
            runtime_filters: Arc::from(runtime_filters),
            shared_files: Arc::new(SharedFiles::new(observer.clone(), spans.len(), last_task)),
            spans,
            layout,
            metrics,
            part_tracker,
        }))
    }
}

impl ScanMorsels for PartMorsels {
    fn track_memory(&self, memory: &MemoryTracker) {
        let _ = self.shared_files.memory.set(memory.clone());
    }
    fn len(&self) -> usize {
        self.layout.len()
    }

    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let range = self.layout.range(morsel).ok_or_else(|| {
            coordinator_types::Error::internal(format!(
                "morsel {morsel} of a scan of {} morsels",
                self.len()
            ))
        })?;
        let first = self.spans.partition_point(|span| span.end <= range.start);
        let mut segments = Vec::new();
        for (index, span) in self.spans.iter().enumerate().skip(first) {
            let start = span.end - (span.physical.end - span.physical.start);
            if start >= range.end {
                break;
            }
            let lo = span.physical.start + range.start.saturating_sub(start);
            let hi = span.physical.start + (range.end.min(span.end) - start);
            segments.push((
                Arc::clone(&span.part),
                PartSelection::TaskGranules {
                    span: index,
                    range: lo..hi,
                    rows: span.rows.clone(),
                },
            ));
        }
        if let Some(observer) = &self.observer {
            observer.morsel_opened(&self.schema.shape.def.name, morsel);
        }
        Ok(Box::new(PartsCursor {
            source: PartSource::with_overlay(&*self.files, self.table_id, self.overlay.clone())
                .with_metrics(self.metrics.clone()),
            probe_read_ahead: false,
            shared_files: Some(Arc::new(TaskLease {
                shared: self.shared_files.clone(),
                id: morsel,
            })),
            block_schema: table_block_schema(&self.schema),
            schema: Arc::clone(&self.schema),
            observer: self.observer.as_deref(),
            read: self.read.clone(),
            ranges: Vec::new(),
            indexes: Arc::clone(&self.indexes),
            prewhere: self.prewhere.clone(),
            runtime_filters: Arc::clone(&self.runtime_filters),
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
