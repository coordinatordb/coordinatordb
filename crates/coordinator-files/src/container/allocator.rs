/*!
 * Two-tier free-space and extent allocator for [`ContainerStore`](super::ContainerStore).
 *
 * - Segment `0` (`<db>-head.cdb`): unbounded head/metadata/WAL/checkpoint space.
 * - Segments `1..=N` (`<db>-data-N.cdb`): table data segments capped at `max_segment_size`
 *   (default 1 GiB), lazily created on first table data write and pruned when trailing
 *   segments become empty.
 */

use std::collections::{BTreeMap, BTreeSet};

use super::format::{
    DATA_SEGMENT_OFFSET, HEAD_DATA_OFFSET, HEAD_SEGMENT_ID, PhysExtent, segment_data_offset,
};

/** Allocation policy and live space state across `<db>-head.cdb` and `<db>-data-N.cdb`. */
#[derive(Debug)]
pub struct ExtentAllocator {
    max_segment_size: u64,
    /** Number of allocated `<db>-data-N.cdb` segments (`0` when no data segments exist yet). */
    data_segment_count: u32,
    /** Append frontier of `<db>-head.cdb` (segment 0). */
    head_cursor: u64,
    /** Free extents inside `<db>-head.cdb` indexed by `(len, phys_offset)`. */
    head_by_size: BTreeSet<(u64, u64)>,
    /** Free extents inside `<db>-head.cdb` indexed by `phys_offset -> len`. */
    head_by_pos: BTreeMap<u64, u64>,
    /** Current append frontier (`next unused byte`) of each data segment (`1..=data_segment_count`). */
    data_cursors: BTreeMap<u32, u64>,
    /** Free extents in data segments indexed by `(len, segment_id, phys_offset)`. */
    data_by_size: BTreeSet<(u64, u32, u64)>,
    /** Free extents in data segments indexed by `(segment_id, phys_offset) -> len`. */
    data_by_pos: BTreeMap<(u32, u64), u64>,
    /** Number of live (allocated) bytes per data segment (`1..=data_segment_count`). */
    data_live_bytes: BTreeMap<u32, u64>,
}

impl ExtentAllocator {
    /**
     * Rebuild an exact, self-healing allocator from the set of all currently live extents
     * (inodes, active checkpoint, and active WAL extents).
     *
     * Any gaps between live extents become free extents; any bytes past the last live
     * extent in a segment are reclaimed automatically.
     */
    pub fn rebuild(
        max_segment_size: u64,
        data_segment_count: u32,
        live_extents: impl IntoIterator<Item = PhysExtent>,
    ) -> Self {
        let mut head_ranges: Vec<(u64, u64)> = Vec::new();
        let mut per_data_seg: BTreeMap<u32, Vec<(u64, u64)>> = BTreeMap::new();
        for seg in 1..=data_segment_count {
            per_data_seg.entry(seg).or_default();
        }
        let mut data_live_bytes: BTreeMap<u32, u64> = BTreeMap::new();
        for ext in live_extents {
            if ext.len == 0 {
                continue;
            }
            if ext.segment_id == HEAD_SEGMENT_ID {
                head_ranges.push((ext.phys_offset, ext.len));
            } else {
                per_data_seg
                    .entry(ext.segment_id)
                    .or_default()
                    .push((ext.phys_offset, ext.len));
                *data_live_bytes.entry(ext.segment_id).or_insert(0) += ext.len;
            }
        }
        let actual_seg_count = per_data_seg
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(data_segment_count);

        let mut alloc = Self {
            max_segment_size,
            data_segment_count: actual_seg_count,
            head_cursor: HEAD_DATA_OFFSET,
            head_by_size: BTreeSet::new(),
            head_by_pos: BTreeMap::new(),
            data_cursors: BTreeMap::new(),
            data_by_size: BTreeSet::new(),
            data_by_pos: BTreeMap::new(),
            data_live_bytes,
        };

        // Rebuild head free list (segment 0).
        head_ranges.sort_unstable_by_key(|&(off, _)| off);
        let mut head_pos = HEAD_DATA_OFFSET;
        for (off, len) in head_ranges {
            if off > head_pos {
                alloc.insert_head_free(head_pos, off - head_pos);
            }
            let end = off.saturating_add(len);
            if end > head_pos {
                head_pos = end;
            }
        }
        alloc.head_cursor = head_pos;

        // Rebuild data segment free lists (segments 1..=actual_seg_count).
        for (seg_id, mut ranges) in per_data_seg {
            ranges.sort_unstable_by_key(|&(off, _)| off);
            let mut pos = DATA_SEGMENT_OFFSET;
            for (off, len) in ranges {
                if off > pos {
                    alloc.insert_data_free(seg_id, pos, off - pos);
                }
                let end = off.saturating_add(len);
                if end > pos {
                    pos = end;
                }
            }
            alloc.data_cursors.insert(seg_id, pos);
        }
        alloc
    }

    pub fn max_segment_size(&self) -> u64 {
        self.max_segment_size
    }

    /** Number of allocated `<db>-data-N.cdb` segments (`0` if none exist yet). */
    pub fn data_segment_count(&self) -> u32 {
        self.data_segment_count
    }

    pub fn cursor(&self, segment_id: u32) -> u64 {
        if segment_id == HEAD_SEGMENT_ID {
            self.head_cursor
        } else {
            self.data_cursors
                .get(&segment_id)
                .copied()
                .unwrap_or_else(|| segment_data_offset(segment_id))
        }
    }

    /**
     * Allocate one contiguous physical extent of `len` bytes inside `<db>-head.cdb`
     * (segment `0`), growing without a segment size cap.
     */
    pub fn allocate_head_contiguous(&mut self, len: u64) -> PhysExtent {
        debug_assert!(len > 0);
        if let Some(&(free_len, off)) = self.head_by_size.range((len, 0)..).next() {
            self.remove_head_free(off, free_len);
            if free_len > len {
                self.insert_head_free(off + len, free_len - len);
            }
            return PhysExtent {
                segment_id: HEAD_SEGMENT_ID,
                phys_offset: off,
                len,
            };
        }
        let off = self.head_cursor;
        self.head_cursor = off.checked_add(len).expect("head file offset overflow");
        PhysExtent {
            segment_id: HEAD_SEGMENT_ID,
            phys_offset: off,
            len,
        }
    }

    /**
     * Allocate one contiguous physical extent of `len` bytes inside `<db>-data-N.cdb`
     * (`segment_id >= 1`), rolling over to a new data segment when needed.
     *
     * `len` must not exceed `max_segment_size - DATA_SEGMENT_OFFSET`; callers needing
     * larger writes should use [`allocate_data_multi`](Self::allocate_data_multi).
     *
     * Returns `(extent, newly_created_data_segments)`.
     */
    pub fn allocate_data_contiguous(&mut self, len: u64) -> (PhysExtent, Vec<u32>) {
        debug_assert!(len > 0);
        // 1. Best-fit lookup in freed data space.
        if let Some(&(free_len, seg_id, off)) = self.data_by_size.range((len, 1, 0)..).next() {
            self.remove_data_free(seg_id, off, free_len);
            if free_len > len {
                self.insert_data_free(seg_id, off + len, free_len - len);
            }
            *self.data_live_bytes.entry(seg_id).or_insert(0) += len;
            return (
                PhysExtent {
                    segment_id: seg_id,
                    phys_offset: off,
                    len,
                },
                Vec::new(),
            );
        }

        // 2. Append to the highest data segment if one exists and fits under `max_segment_size`.
        if self.data_segment_count >= 1 {
            let active = self.data_segment_count;
            let active_cursor = self.cursor(active);
            if active_cursor.saturating_add(len) <= self.max_segment_size {
                self.data_cursors.insert(active, active_cursor + len);
                *self.data_live_bytes.entry(active).or_insert(0) += len;
                return (
                    PhysExtent {
                        segment_id: active,
                        phys_offset: active_cursor,
                        len,
                    },
                    Vec::new(),
                );
            }

            // 3. Check if any earlier data segment still has tail room below `max_segment_size`.
            for (&seg_id, &cursor) in &self.data_cursors {
                if cursor.saturating_add(len) <= self.max_segment_size {
                    self.data_cursors.insert(seg_id, cursor + len);
                    *self.data_live_bytes.entry(seg_id).or_insert(0) += len;
                    return (
                        PhysExtent {
                            segment_id: seg_id,
                            phys_offset: cursor,
                            len,
                        },
                        Vec::new(),
                    );
                }
            }
        }

        // 4. Lazily create or roll over to a brand new `<db>-data-N.cdb` segment.
        self.data_segment_count = self
            .data_segment_count
            .checked_add(1)
            .expect("data segment count overflow");
        let new_seg = self.data_segment_count;
        let off = DATA_SEGMENT_OFFSET;
        self.data_cursors.insert(new_seg, off + len);
        *self.data_live_bytes.entry(new_seg).or_insert(0) += len;
        (
            PhysExtent {
                segment_id: new_seg,
                phys_offset: off,
                len,
            },
            vec![new_seg],
        )
    }

    /**
     * Allocate `remaining` bytes in the data tier (`<db>-data-N.cdb`), automatically
     * splitting across data segments if `remaining` exceeds a single segment's capacity.
     */
    pub fn allocate_data_multi(&mut self, mut remaining: u64) -> (Vec<PhysExtent>, Vec<u32>) {
        let mut extents = Vec::new();
        let mut created = Vec::new();
        let max_single = self.max_segment_size.saturating_sub(DATA_SEGMENT_OFFSET);
        while remaining > 0 {
            let chunk = remaining.min(max_single);
            let fits_free = self.data_by_size.range((chunk, 1, 0)..).next().is_some();
            let active_avail = if self.data_segment_count >= 1 {
                self.max_segment_size
                    .saturating_sub(self.cursor(self.data_segment_count))
            } else {
                0
            };
            let take = if fits_free || chunk <= active_avail {
                chunk
            } else if active_avail >= 1024 * 1024 && remaining > active_avail {
                // Fill large remaining tail (>= 1 MiB) before rolling over to avoid wasting space.
                active_avail
            } else {
                chunk
            };
            let (ext, new_segs) = self.allocate_data_contiguous(take);
            extents.push(ext);
            created.extend(new_segs);
            remaining -= take;
        }
        (extents, created)
    }

    /** Allocate `len` bytes in either `<db>-data-N.cdb` (`is_data`) or `<db>-head.cdb`. */
    pub fn allocate_for(&mut self, is_data: bool, len: u64) -> (Vec<PhysExtent>, Vec<u32>) {
        if is_data {
            self.allocate_data_multi(len)
        } else {
            (vec![self.allocate_head_contiguous(len)], Vec::new())
        }
    }

    /**
     * Try to extend an existing allocation `[phys_offset, phys_offset + old_len)` in place
     * by `extra` bytes without moving it or adding a new extent.
     */
    pub fn try_extend_in_place(&mut self, segment_id: u32, phys_end: u64, extra: u64) -> bool {
        if extra == 0 {
            return true;
        }
        if segment_id == HEAD_SEGMENT_ID {
            if let Some(&free_len) = self.head_by_pos.get(&phys_end)
                && free_len >= extra
            {
                self.remove_head_free(phys_end, free_len);
                if free_len > extra {
                    self.insert_head_free(phys_end + extra, free_len - extra);
                }
                return true;
            }
            if self.head_cursor == phys_end
                && let Some(new_cursor) = phys_end.checked_add(extra)
            {
                self.head_cursor = new_cursor;
                return true;
            }
            return false;
        }

        // Data segment (`segment_id >= 1`): respect `max_segment_size`.
        if let Some(&free_len) = self.data_by_pos.get(&(segment_id, phys_end))
            && free_len >= extra
        {
            self.remove_data_free(segment_id, phys_end, free_len);
            if free_len > extra {
                self.insert_data_free(segment_id, phys_end + extra, free_len - extra);
            }
            *self.data_live_bytes.entry(segment_id).or_insert(0) += extra;
            return true;
        }
        if self.cursor(segment_id) == phys_end
            && phys_end.saturating_add(extra) <= self.max_segment_size
        {
            self.data_cursors.insert(segment_id, phys_end + extra);
            *self.data_live_bytes.entry(segment_id).or_insert(0) += extra;
            return true;
        }
        false
    }

    /**
     * Return a physical extent to its tier's free pool, coalescing with adjacent free extents
     * and pulling back the segment cursor when the freed range touches the end of the segment.
     *
     * Returns `Some((segment_id, new_cursor))` if the segment's tail shrank so the caller
     * may optionally truncate the underlying OS file.
     */
    pub fn free(&mut self, ext: PhysExtent) -> Option<(u32, u64)> {
        if ext.len == 0 {
            return None;
        }
        let seg = ext.segment_id;
        if seg == HEAD_SEGMENT_ID {
            let mut start = ext.phys_offset;
            let mut len = ext.len;
            if let Some((&p_off, &p_len)) = self.head_by_pos.range(..start).next_back()
                && p_off + p_len == start
            {
                self.remove_head_free(p_off, p_len);
                start = p_off;
                len += p_len;
            }
            if let Some(&n_len) = self.head_by_pos.get(&(start + len)) {
                self.remove_head_free(start + len, n_len);
                len += n_len;
            }
            if self.head_cursor == start + len {
                self.head_cursor = start;
                return Some((HEAD_SEGMENT_ID, start));
            }
            self.insert_head_free(start, len);
            return None;
        }

        if let Some(live) = self.data_live_bytes.get_mut(&seg) {
            *live = live.saturating_sub(ext.len);
        }

        let mut start = ext.phys_offset;
        let mut len = ext.len;

        // Coalesce with preceding free extent in the same data segment.
        if let Some((&(p_seg, p_off), &p_len)) = self.data_by_pos.range(..(seg, start)).next_back()
            && p_seg == seg
            && p_off + p_len == start
        {
            self.remove_data_free(seg, p_off, p_len);
            start = p_off;
            len += p_len;
        }

        // Coalesce with succeeding free extent in the same data segment.
        if let Some(&n_len) = self.data_by_pos.get(&(seg, start + len)) {
            self.remove_data_free(seg, start + len, n_len);
            len += n_len;
        }

        // If this coalesced range touches the segment cursor, pull the cursor back!
        if self.cursor(seg) == start + len {
            self.data_cursors.insert(seg, start);
            return Some((seg, start));
        }

        self.insert_data_free(seg, start, len);
        None
    }

    /** Return whether data segment `segment_id >= 1` currently has zero live extents. */
    pub fn is_data_segment_empty(&self, segment_id: u32) -> bool {
        segment_id >= 1 && self.data_live_bytes.get(&segment_id).copied().unwrap_or(0) == 0
    }

    /**
     * Drop trailing completely empty data segments (`segment_id >= 1`) from the allocator and
     * return their ids so the caller may unlink the empty `<db>-data-N.cdb` files.
     */
    pub fn prune_trailing_empty_segments(&mut self) -> Vec<u32> {
        self.prune_trailing_empty_segments_from(1)
    }

    /**
     * Drop trailing completely empty data segments with `segment_id >= min_segment_id`
     * from the allocator and return their ids.
     */
    pub fn prune_trailing_empty_segments_from(&mut self, min_segment_id: u32) -> Vec<u32> {
        let floor = min_segment_id.max(1);
        let mut removed = Vec::new();
        while self.data_segment_count >= floor
            && self.is_data_segment_empty(self.data_segment_count)
        {
            let seg = self.data_segment_count;
            self.data_cursors.remove(&seg);
            self.data_live_bytes.remove(&seg);
            let keys: Vec<(u64, u64)> = self
                .data_by_pos
                .range((seg, 0)..=(seg, u64::MAX))
                .map(|(&(_, off), &len)| (off, len))
                .collect();
            for (off, len) in keys {
                self.remove_data_free(seg, off, len);
            }
            self.data_segment_count -= 1;
            removed.push(seg);
        }
        removed
    }

    fn insert_head_free(&mut self, off: u64, len: u64) {
        if len == 0 {
            return;
        }
        self.head_by_pos.insert(off, len);
        self.head_by_size.insert((len, off));
    }

    fn remove_head_free(&mut self, off: u64, len: u64) {
        self.head_by_pos.remove(&off);
        self.head_by_size.remove(&(len, off));
    }

    fn insert_data_free(&mut self, seg_id: u32, off: u64, len: u64) {
        if len == 0 {
            return;
        }
        self.data_by_pos.insert((seg_id, off), len);
        self.data_by_size.insert((len, seg_id, off));
    }

    fn remove_data_free(&mut self, seg_id: u32, off: u64, len: u64) {
        self.data_by_pos.remove(&(seg_id, off));
        self.data_by_size.remove(&(len, seg_id, off));
    }
}
