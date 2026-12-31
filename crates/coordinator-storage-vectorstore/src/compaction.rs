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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use coordinator_catalog::{SkippingIndexKind, TableDef};
use coordinator_files::FileStore;
use coordinator_storage::{Cancel, ColumnCommand, MaintenanceTask, Ran};
use coordinator_types::{CastMode, Caster, Result, Row, Value};

use crate::segment::{Segment, build_segment, build_segment_with_skip_indexes};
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
 * Rewrite all active segments from `before_def` to `after_def` (even when only 1 segment
 * with 0 tombstones exists), honoring `RENAME COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`,
 * added columns, and newly created vector/text/payload indexes.
 */
pub fn rewrite_all_for_schema(
    files: &Arc<dyn FileStore>,
    shared: &Arc<SharedTable>,
    before_def: &TableDef,
    after_def: &TableDef,
    commands: &[ColumnCommand],
    settings: Settings,
) -> Result<bool> {
    if shared.is_gone() {
        return Ok(false);
    }
    let snapshot = shared.current();
    if snapshot.segments.is_empty() {
        return Ok(false);
    }

    // Track `after_col_name -> before_col_name` across renames and drops.
    let mut dropped: HashSet<String> = HashSet::new();
    let mut current_to_origin: HashMap<String, String> = before_def
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.name.clone()))
        .collect();
    for cmd in commands {
        match cmd {
            ColumnCommand::Drop(name) => {
                if let Some(origin) = current_to_origin.remove(name) {
                    dropped.insert(origin);
                }
            }
            ColumnCommand::Rename { from, to } => {
                if let Some(origin) = current_to_origin.remove(from) {
                    current_to_origin.insert(to.clone(), origin);
                }
            }
            ColumnCommand::Modify { .. }
            | ColumnCommand::DropIndex(_)
            | ColumnCommand::BuildIndex(_) => {}
        }
    }

    let before_idx_by_name: HashMap<&str, usize> = before_def
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), i))
        .collect();

    enum ColPlan {
        Copy(usize),
        Cast(usize, Caster),
        Default(Value),
    }
    let mut col_plans = Vec::with_capacity(after_def.columns.len());
    for after_col in &after_def.columns {
        if let Some(origin) = current_to_origin.get(&after_col.name)
            && !dropped.contains(origin)
            && let Some(&old_idx) = before_idx_by_name.get(origin.as_str())
        {
            let old_ty = &before_def.columns[old_idx].data_type;
            if old_ty == &after_col.data_type {
                col_plans.push(ColPlan::Copy(old_idx));
            } else {
                let caster = Caster::new(old_ty, &after_col.data_type, CastMode::Cast)?;
                col_plans.push(ColPlan::Cast(old_idx, caster));
            }
        } else {
            let def_val = if after_col.data_type.is_nullable() {
                Value::Null
            } else {
                after_col.data_type.default_value()
            };
            col_plans.push(ColPlan::Default(def_val));
        }
    }

    let after_rev = after_def.storage.metadata_revision;
    let track_rev = after_rev != 0 && after_rev != before_def.storage.metadata_revision;
    loop {
        if shared.is_gone() {
            return Ok(false);
        }
        let snapshot = shared.current();
        if snapshot.segments.is_empty() {
            return Ok(false);
        }

        // Only rewrite segments not yet written under `after_def`'s metadata revision;
        // preserve any segments flushed concurrently under `after_def` so renames/drops/casts
        // are never applied twice.
        let targets: Vec<Arc<Segment>> = snapshot
            .segments
            .iter()
            .filter(|s| !track_rev || s.meta.schema_rev != after_rev)
            .cloned()
            .collect();
        if targets.is_empty() {
            return Ok(false);
        }

        let seg_id = shared.alloc_seg_id();
        let total_live: usize = targets.iter().map(|s| s.live_rows() as usize).sum();
        let mut rows: Vec<Row> = Vec::with_capacity(total_live);
        let mut scratch = Vec::new();
        for seg in &targets {
            for d in 0..seg.meta.row_count {
                if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                    continue;
                }
                let old_row = seg.read_row(before_def, d, None, &mut scratch)?;
                let mut new_row = Vec::with_capacity(col_plans.len());
                for plan in &col_plans {
                    match plan {
                        ColPlan::Copy(idx) => new_row.push(old_row[*idx].clone()),
                        ColPlan::Cast(idx, caster) => {
                            new_row.push(caster.cast(old_row[*idx].clone())?)
                        }
                        ColPlan::Default(val) => new_row.push(val.clone()),
                    }
                }
                rows.push(new_row);
            }
        }

        let max_level = targets.iter().map(|s| s.meta.level).max().unwrap_or(0);
        let seg_dir = shared.seg_dir(seg_id);
        let merged = if rows.is_empty() {
            None
        } else {
            match build_segment(
                Arc::clone(files),
                seg_dir.clone(),
                seg_id,
                max_level.saturating_add(1),
                after_def,
                settings,
                &rows,
            ) {
                Ok(seg) => Some(seg),
                Err(err) => {
                    let _ = files.remove_dir(&seg_dir);
                    return Err(err);
                }
            }
        };

        let _guard = shared
            .write_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if shared.is_gone() {
            let _ = files.remove_dir(&seg_dir);
            return Ok(false);
        }
        let cur = shared.current();
        let target_ids: HashSet<u64> = targets.iter().map(|s| s.meta.id).collect();
        let targets_unchanged = targets.iter().all(|old_seg| {
            cur.segments
                .iter()
                .find(|s| s.meta.id == old_seg.meta.id)
                .is_some_and(|s| s.tomb_rev == old_seg.tomb_rev)
        });
        // Retry if any target segment changed concurrently or another pre-alter segment flushed.
        let extra_all_new_schema = cur.segments.iter().all(|s| {
            target_ids.contains(&s.meta.id) || (track_rev && s.meta.schema_rev == after_rev)
        });
        if !targets_unchanged || !extra_all_new_schema {
            let _ = files.remove_dir(&seg_dir);
            drop(_guard);
            continue;
        }
        let mut next_segments = Vec::with_capacity(cur.segments.len() - targets.len() + 1);
        for s in &cur.segments {
            if !target_ids.contains(&s.meta.id) {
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
        if let Err(err) = shared.publish(files, next, obsolete_dirs, settings.sync_on_insert) {
            let _ = files.remove_dir(&seg_dir);
            return Err(err);
        }
        return Ok(true);
    }
}

/**
 * Materialize (`materialize == true`) or clear (`materialize == false`) skipping index `index_id`
 * across all active segments while preserving the materialization state of other declared indexes.
 */
pub fn mutate_index_all(
    files: &Arc<dyn FileStore>,
    shared: &Arc<SharedTable>,
    table: &TableDef,
    index_id: u128,
    materialize: bool,
    settings: Settings,
) -> Result<bool> {
    let seg_has_index = |seg: &Segment, id: u128| {
        seg.meta.vector_index_ids.contains(&id) || seg.meta.text_index_ids.contains(&id)
    };
    loop {
        if shared.is_gone() {
            return Ok(false);
        }
        let snapshot = shared.current();
        if snapshot.segments.is_empty() {
            return Ok(false);
        }
        let targets = &snapshot.segments;
        if materialize && targets.iter().all(|s| seg_has_index(s, index_id)) {
            return Ok(false);
        }
        if !materialize && !targets.iter().any(|s| seg_has_index(s, index_id)) {
            return Ok(false);
        }

        let mut skip_indexes: HashSet<u128> = HashSet::new();
        for idx in table.skipping_indexes() {
            if !matches!(
                idx.kind,
                SkippingIndexKind::VectorSimilarity(_) | SkippingIndexKind::FullText(_)
            ) {
                continue;
            }
            if idx.id == index_id {
                if !materialize {
                    skip_indexes.insert(idx.id);
                }
            } else if !targets.iter().any(|s| seg_has_index(s, idx.id)) {
                skip_indexes.insert(idx.id);
            }
        }

        let seg_id = shared.alloc_seg_id();
        let total_live: usize = targets.iter().map(|s| s.live_rows() as usize).sum();
        let mut rows: Vec<Row> = Vec::with_capacity(total_live);
        let mut scratch = Vec::new();
        for seg in targets {
            for d in 0..seg.meta.row_count {
                if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                    continue;
                }
                rows.push(seg.read_row(table, d, None, &mut scratch)?);
            }
        }

        let max_level = targets.iter().map(|s| s.meta.level).max().unwrap_or(0);
        let seg_dir = shared.seg_dir(seg_id);
        let merged = if rows.is_empty() {
            None
        } else {
            match build_segment_with_skip_indexes(
                Arc::clone(files),
                seg_dir.clone(),
                seg_id,
                max_level.saturating_add(1),
                table,
                settings,
                &rows,
                &skip_indexes,
            ) {
                Ok(seg) => Some(seg),
                Err(err) => {
                    let _ = files.remove_dir(&seg_dir);
                    return Err(err);
                }
            }
        };

        let _guard = shared
            .write_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if shared.is_gone() {
            let _ = files.remove_dir(&seg_dir);
            return Ok(false);
        }
        let cur = shared.current();
        if cur.generation != snapshot.generation {
            let _ = files.remove_dir(&seg_dir);
            drop(_guard);
            continue;
        }
        let next_segments = merged.into_iter().collect();
        let obsolete_dirs: Vec<String> = targets.iter().map(|s| s.dir.clone()).collect();
        let next = Version {
            segments: next_segments,
            next_seg_id: shared.high_water_seg_id().max(cur.next_seg_id),
            generation: cur.generation + 1,
        };
        if let Err(err) = shared.publish(files, next, obsolete_dirs, settings.sync_on_insert) {
            let _ = files.remove_dir(&seg_dir);
            return Err(err);
        }
        return Ok(true);
    }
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
        match build_segment(
            Arc::clone(files),
            seg_dir.clone(),
            seg_id,
            max_level.saturating_add(1),
            table,
            settings,
            &rows,
        ) {
            Ok(seg) => Some(seg),
            Err(err) => {
                let _ = files.remove_dir(&seg_dir);
                return Err(err);
            }
        }
    };

    let _guard = shared
        .write_lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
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
    if let Err(err) = shared.publish(files, next, obsolete_dirs, settings.sync_on_insert) {
        let _ = files.remove_dir(&seg_dir);
        return Err(err);
    }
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
