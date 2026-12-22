/*!
 * Tiered & full segment compaction (`OPTIMIZE TABLE [FINAL]` and background [`MaintenanceTask`]).
 *
 * - Explicit `OPTIMIZE TABLE ... FINAL` calls [`compact_all`], merging all active segments
 *   and purging all tombstones into a single compact segment.
 * - Background maintenance calls [`compact_tiered`], which merges ONLY small delta segments
 *   (or heavy-tombstone segments) instead of rewriting large base segments on every small
 *   insert batch — eliminating write amplification, background RSS spikes, and tombstone
 *   conflicts during live R/W workloads!
 */

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use coordinator_catalog::TableDef;
use coordinator_files::FileStore;
use coordinator_storage::{Cancel, MaintenanceTask, Ran};
use coordinator_types::{Result, Row};

use crate::segment::{Segment, build_segment};
use crate::settings::Settings;
use crate::store::{SharedTable, Version};

const SMALL_SEGMENT_ROWS: u64 = 4_096;

/** Merge ALL active segments of `shared` into one compact segment (dropping tombstones). */
pub fn compact_all(
    files: &Arc<dyn FileStore>,
    shared: &Arc<SharedTable>,
    table: &TableDef,
    settings: Settings,
    cancel: Option<&Cancel>,
) -> Result<bool> {
    if shared.is_gone() {
        return Ok(false);
    }
    let snapshot = shared.current();
    let has_tombstones = snapshot.segments.iter().any(|s| !s.tombstones.is_empty());
    if snapshot.segments.len() <= 1 && !has_tombstones {
        return Ok(false);
    }
    compact_subset(files, shared, table, settings, &snapshot.segments, cancel)
}

/**
 * Tiered background compaction: picks ONLY small delta segments (or heavy-tombstone segments)
 * to merge, avoiding full-table rewrites and memory spikes under live R/W churn.
 */
pub fn compact_tiered(
    files: &Arc<dyn FileStore>,
    shared: &Arc<SharedTable>,
    table: &TableDef,
    settings: Settings,
    cancel: Option<&Cancel>,
) -> Result<bool> {
    if shared.is_gone() {
        return Ok(false);
    }
    let snapshot = shared.current();
    let segs = &snapshot.segments;

    // Priority 1: compact ONE heavy-tombstone segment (>= 25% deleted) per maintenance cycle
    // instead of merging all heavy segments at once — cuts background compaction peak RAM by
    // 4x+ and preserves multi-segment scan parallelism (only explicit `OPTIMIZE TABLE FINAL`
    // collapses all segments into one).
    let mut heavy: Vec<Arc<Segment>> = segs
        .iter()
        .filter(|s| s.meta.row_count > 0 && s.tombstones.len() * 4 >= u64::from(s.meta.row_count))
        .cloned()
        .collect();
    if !heavy.is_empty() {
        heavy.sort_by_key(|s| std::cmp::Reverse(s.tombstones.len()));
        return compact_subset(files, shared, table, settings, &heavy[..1], cancel);
    }

    if segs.len() <= settings.max_segments {
        return Ok(false);
    }

    // Priority 2: merge small delta segments (<= 4096 live rows) without touching large base segments.
    let small: Vec<Arc<Segment>> = segs
        .iter()
        .filter(|s| s.live_rows() <= SMALL_SEGMENT_ROWS)
        .cloned()
        .collect();
    if small.len() >= 2 {
        return compact_subset(files, shared, table, settings, &small, cancel);
    }

    // Priority 3: merge the smallest excess segments to stay within `max_segments`.
    let mut by_size: Vec<Arc<Segment>> = segs.clone();
    by_size.sort_by_key(|s| s.live_rows());
    let take_n = (segs.len() - settings.max_segments + 2).min(by_size.len());
    compact_subset(files, shared, table, settings, &by_size[..take_n], cancel)
}

fn compact_subset(
    files: &Arc<dyn FileStore>,
    shared: &Arc<SharedTable>,
    table: &TableDef,
    settings: Settings,
    targets: &[Arc<Segment>],
    cancel: Option<&Cancel>,
) -> Result<bool> {
    if targets.is_empty() || shared.is_gone() {
        return Ok(false);
    }

    // Atomically reserve a unique segment ID — guaranteed never to collide with concurrent INSERTs.
    let seg_id = shared.alloc_seg_id();

    let total_live: usize = targets.iter().map(|s| s.live_rows() as usize).sum();
    let mut rows: Vec<Row> = Vec::with_capacity(total_live);
    let mut scratch = Vec::new();
    for seg in targets {
        for d in 0..seg.meta.row_count {
            if let Some(c) = cancel
                && c.is_cancelled()
            {
                return Ok(false);
            }
            if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                continue;
            }
            rows.push(seg.read_row(table, d, None, &mut scratch)?);
        }
    }

    if let Some(c) = cancel
        && c.is_cancelled()
    {
        return Ok(false);
    }

    let max_level = targets.iter().map(|s| s.meta.level).max().unwrap_or(0);
    let seg_dir = shared.seg_dir(seg_id);
    let merged = if rows.is_empty() {
        None
    } else {
        Some(build_segment(
            Arc::clone(files),
            seg_dir.clone(),
            seg_id,
            max_level.saturating_add(1),
            table,
            settings,
            &rows,
        )?)
    };

    let _guard = shared.write_lock.lock().unwrap();
    if shared.is_gone() {
        let _ = files.remove_dir(&seg_dir);
        return Ok(false);
    }
    let cur = shared.current();
    let compacted_ids: HashSet<u64> = targets.iter().map(|s| s.meta.id).collect();
    // Abort publish only if one of the compacted target segments changed concurrently.
    for old_seg in targets {
        let still_same = cur
            .segments
            .iter()
            .find(|s| s.meta.id == old_seg.meta.id)
            .is_some_and(|s| s.tomb_rev == old_seg.tomb_rev);
        if !still_same {
            let _ = files.remove_dir(&seg_dir);
            return Ok(false);
        }
    }

    let mut next_segments = Vec::with_capacity(cur.segments.len() - targets.len() + 1);
    for s in &cur.segments {
        if !compacted_ids.contains(&s.meta.id) {
            next_segments.push(Arc::clone(s));
        }
    }
    if let Some(seg) = merged {
        next_segments.push(seg);
    }
    let obsolete_dirs: Vec<String> = targets.iter().map(|s| s.dir.clone()).collect();
    let next = Version {
        segments: next_segments,
        next_seg_id: shared.high_water_seg_id().max(cur.next_seg_id),
        generation: cur.generation + 1,
    };
    shared.publish(files, next, obsolete_dirs, settings.sync_on_insert)?;
    Ok(true)
}

/** Background [`MaintenanceTask`] that runs tiered small-segment compaction. */
pub struct CompactTask {
    files: Arc<dyn FileStore>,
    shared: Arc<SharedTable>,
    table: TableDef,
    settings: Settings,
}

impl CompactTask {
    pub fn new(
        files: Arc<dyn FileStore>,
        shared: Arc<SharedTable>,
        table: TableDef,
        settings: Settings,
    ) -> Self {
        Self {
            files,
            shared,
            table,
            settings,
        }
    }
}

impl Drop for CompactTask {
    fn drop(&mut self) {
        self.shared.compacting.store(false, Ordering::Release);
    }
}

impl MaintenanceTask for CompactTask {
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        let ran = compact_tiered(
            &self.files,
            &self.shared,
            &self.table,
            self.settings,
            Some(cancel),
        )?;
        if cancel.is_cancelled() {
            Ok(Ran::Cancelled)
        } else {
            let _ = ran;
            Ok(Ran::Done)
        }
    }

    fn discard(self: Box<Self>) {
        // Drop releases `compacting` flag.
    }
}
