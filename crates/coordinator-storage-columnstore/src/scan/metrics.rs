/*!
 * Lock-free per-part deduplication tracking and scan telemetry helpers ([`PartTracker`]).
 *
 * Allocated only when [`ScanMetrics`] profiling is enabled so default query execution incurs
 * zero tracking overhead.
 */

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering as AtomicOrder};

use coordinator_catalog::TableDef;
use coordinator_storage::ScanMetrics;

use crate::parts::PartEntry;

const PART_UNSEEN: u8 = 0;
const PART_READ: u8 = 1;
const PART_PRUNED_RF: u8 = 2;
const PART_PRUNED_INDEX: u8 = 3;

/**
 * Lock-free per-part state tracker allocated ONLY when [`ScanMetrics`] is active.
 *
 * Ensures that a part split across multiple parallel morsels or granular segments is
 * counted at most once in `parts_read`, `parts_pruned_runtime_filter`, and
 * `parts_pruned_index`.
 */
pub(crate) struct PartTracker {
    index: HashMap<crate::part::PartName, usize>,
    states: Box<[AtomicU8]>,
    remaining_slices: Box<[AtomicU32]>,
    any_index_pruned: Box<[AtomicBool]>,
}

impl PartTracker {
    /** Track unique parts in a sequential, vector, text, or ranked scan. */
    pub(crate) fn new(parts: &[Arc<PartEntry>]) -> Self {
        let mut index = HashMap::with_capacity(parts.len());
        for part in parts {
            let next = index.len();
            index.entry(part.name).or_insert(next);
        }
        let n = index.len();
        Self {
            index,
            states: (0..n).map(|_| AtomicU8::new(PART_UNSEEN)).collect(),
            remaining_slices: (0..n).map(|_| AtomicU32::new(0)).collect(),
            any_index_pruned: (0..n).map(|_| AtomicBool::new(false)).collect(),
        }
    }

    /** Track unique parts split across parallel morsel slices so whole-part pruning is exact. */
    pub(crate) fn for_slices(slice_counts: HashMap<crate::part::PartName, u32>) -> Self {
        let n = slice_counts.len();
        let mut index = HashMap::with_capacity(n);
        let mut remaining_slices = Vec::with_capacity(n);
        for (name, count) in slice_counts {
            let idx = index.len();
            index.insert(name, idx);
            remaining_slices.push(AtomicU32::new(count));
        }
        Self {
            index,
            states: (0..n).map(|_| AtomicU8::new(PART_UNSEEN)).collect(),
            remaining_slices: remaining_slices.into_boxed_slice(),
            any_index_pruned: (0..n).map(|_| AtomicBool::new(false)).collect(),
        }
    }

    /** Record that `name` was actually opened and read by at least one worker or segment. */
    pub(crate) fn mark_read(&self, name: crate::part::PartName, metrics: &ScanMetrics) {
        let Some(&idx) = self.index.get(&name) else {
            return;
        };
        let prev = self.states[idx].swap(PART_READ, AtomicOrder::Relaxed);
        match prev {
            PART_UNSEEN => metrics.add_parts_read(1),
            PART_PRUNED_RF => {
                metrics
                    .parts_pruned_runtime_filter
                    .fetch_sub(1, AtomicOrder::Relaxed);
                metrics.add_parts_read(1);
            }
            PART_PRUNED_INDEX => {
                metrics
                    .parts_pruned_index
                    .fetch_sub(1, AtomicOrder::Relaxed);
                metrics.add_parts_read(1);
            }
            _ => {}
        }
    }

    /** Record that `name` was eliminated at part level by a join runtime filter. */
    pub(crate) fn mark_pruned_rf(&self, name: crate::part::PartName, metrics: &ScanMetrics) {
        let Some(&idx) = self.index.get(&name) else {
            return;
        };
        if self.states[idx]
            .compare_exchange(
                PART_UNSEEN,
                PART_PRUNED_RF,
                AtomicOrder::Relaxed,
                AtomicOrder::Relaxed,
            )
            .is_ok()
        {
            metrics.add_parts_pruned_runtime_filter(1);
        }
    }

    /** Record that `name` (or one slice of `name`) had all granules eliminated by skipping indexes. */
    pub(crate) fn mark_pruned_index(
        &self,
        name: crate::part::PartName,
        is_slice: bool,
        metrics: &ScanMetrics,
    ) {
        let Some(&idx) = self.index.get(&name) else {
            return;
        };
        if !is_slice {
            if self.states[idx]
                .compare_exchange(
                    PART_UNSEEN,
                    PART_PRUNED_INDEX,
                    AtomicOrder::Relaxed,
                    AtomicOrder::Relaxed,
                )
                .is_ok()
            {
                metrics.add_parts_pruned_index(1);
            }
            return;
        }
        self.any_index_pruned[idx].store(true, AtomicOrder::Relaxed);
        self.finish_slice(name, metrics);
    }

    /** Decrement remaining morsel slices for `name` when a slice ends without reading data. */
    pub(crate) fn finish_slice(&self, name: crate::part::PartName, metrics: &ScanMetrics) {
        let Some(&idx) = self.index.get(&name) else {
            return;
        };
        let prev = self.remaining_slices[idx].fetch_sub(1, AtomicOrder::AcqRel);
        if prev == 1
            && self.any_index_pruned[idx].load(AtomicOrder::Acquire)
            && self.states[idx]
                .compare_exchange(
                    PART_UNSEEN,
                    PART_PRUNED_INDEX,
                    AtomicOrder::Relaxed,
                    AtomicOrder::Relaxed,
                )
                .is_ok()
        {
            metrics.add_parts_pruned_index(1);
        }
    }
}

/** Record the catalog name of projection `id` into `metrics`, if profiling is active. */
#[inline]
pub(super) fn record_projection_used(metrics: Option<&ScanMetrics>, table: &TableDef, id: u128) {
    if let Some(m) = metrics
        && let Some(proj) = table.projections().iter().find(|p| p.id == id)
    {
        m.set_projection_used(&proj.name);
    }
}

/** Attribute granules eliminated by `effective_indexes[at]` to skipping indexes or runtime filters. */
#[inline]
pub(super) fn record_index_pruning(
    metrics: Option<&ScanMetrics>,
    explicit_indexes: usize,
    at: usize,
    before: u64,
    after: u64,
) {
    if let Some(m) = metrics {
        let pruned = before.saturating_sub(after);
        if pruned > 0 {
            if at < explicit_indexes {
                m.add_granules_pruned_index(pruned);
            } else {
                m.add_granules_pruned_runtime_filter(pruned);
            }
        }
    }
}
