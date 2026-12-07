/*!
 * Free-space and segment extent allocator for [`ContainerStore`](super::ContainerStore).
 *
 * Tracks free byte ranges per segment with O(log N) best-fit allocation and automatic
 * coalescing of adjacent freed extents. When the active segment would exceed
 * `max_segment_size`, it rolls over to a new `data-N.cdb` segment file.
 */

use std::collections::{BTreeMap, BTreeSet};

use super::format::{PhysExtent, segment_data_offset};

/** Allocation policy and live space state across all `data-N.cdb` segments. */
#[derive(Debug)]
pub struct ExtentAllocator {
    max_segment_size: u64,
    segment_count: u32,
    /** Current append frontier (`next unused byte`) of each segment id (`1..=segment_count`). */
    cursors: BTreeMap<u32, u64>,
    /** Free extents indexed by `(len, segment_id, phys_offset)` for O(log N) best-fit lookup. */
    by_size: BTreeSet<(u64, u32, u64)>,
    /** Free extents indexed by `(segment_id, phys_offset) -> len` for O(log N) neighbor coalescing. */
    by_pos: BTreeMap<(u32, u64), u64>,
    /** Number of live (allocated) bytes per segment, used to detect completely empty segments. */
    live_bytes: BTreeMap<u32, u64>,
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
        segment_count: u32,
        live_extents: impl IntoIterator<Item = PhysExtent>,
    ) -> Self {
        let segment_count = segment_count.max(1);
        let mut per_seg: BTreeMap<u32, Vec<(u64, u64)>> = BTreeMap::new();
        for seg in 1..=segment_count {
            per_seg.entry(seg).or_default();
        }
        let mut live_bytes: BTreeMap<u32, u64> = BTreeMap::new();
        for ext in live_extents {
            if ext.len == 0 {
                continue;
            }
            per_seg
                .entry(ext.segment_id)
                .or_default()
                .push((ext.phys_offset, ext.len));
            *live_bytes.entry(ext.segment_id).or_insert(0) += ext.len;
        }
        let actual_seg_count = per_seg
            .keys()
            .next_back()
            .copied()
            .unwrap_or(1)
            .max(segment_count);
        let mut alloc = Self {
            max_segment_size,
            segment_count: actual_seg_count,
            cursors: BTreeMap::new(),
            by_size: BTreeSet::new(),
            by_pos: BTreeMap::new(),
            live_bytes,
        };
        for (seg_id, mut ranges) in per_seg {
            let start = segment_data_offset(seg_id);
            ranges.sort_unstable_by_key(|&(off, _)| off);
            let mut pos = start;
            for (off, len) in ranges {
                if off > pos {
                    alloc.insert_free(seg_id, pos, off - pos);
                }
                let end = off.saturating_add(len);
                if end > pos {
                    pos = end;
                }
            }
            alloc.cursors.insert(seg_id, pos);
        }
        alloc
    }

    pub fn max_segment_size(&self) -> u64 {
        self.max_segment_size
    }

    pub fn segment_count(&self) -> u32 {
        self.segment_count
    }

    pub fn cursor(&self, segment_id: u32) -> u64 {
        self.cursors
            .get(&segment_id)
            .copied()
            .unwrap_or_else(|| segment_data_offset(segment_id))
    }

    /**
     * Allocate one contiguous physical extent of `len` bytes.
     *
     * `len` must not exceed `max_segment_size - SECONDARY_DATA_OFFSET`; callers needing
     * larger writes should use [`allocate_multi`](Self::allocate_multi).
     *
     * Returns `(extent, newly_created_segments)`.
     */
    pub fn allocate_contiguous(&mut self, len: u64) -> (PhysExtent, Vec<u32>) {
        debug_assert!(len > 0);
        // 1. Best-fit lookup in freed space.
        if let Some(&(free_len, seg_id, off)) = self.by_size.range((len, 0, 0)..).next() {
            self.remove_free(seg_id, off, free_len);
            if free_len > len {
                self.insert_free(seg_id, off + len, free_len - len);
            }
            *self.live_bytes.entry(seg_id).or_insert(0) += len;
            return (
                PhysExtent {
                    segment_id: seg_id,
                    phys_offset: off,
                    len,
                },
                Vec::new(),
            );
        }

        // 2. Append to the highest segment if it fits under `max_segment_size`.
        let active = self.segment_count;
        let active_cursor = self.cursor(active);
        if active_cursor.saturating_add(len) <= self.max_segment_size {
            self.cursors.insert(active, active_cursor + len);
            *self.live_bytes.entry(active).or_insert(0) += len;
            return (
                PhysExtent {
                    segment_id: active,
                    phys_offset: active_cursor,
                    len,
                },
                Vec::new(),
            );
        }

        // 3. Check if any earlier segment still has tail room below `max_segment_size`.
        for (&seg_id, &cursor) in &self.cursors {
            if cursor.saturating_add(len) <= self.max_segment_size {
                self.cursors.insert(seg_id, cursor + len);
                *self.live_bytes.entry(seg_id).or_insert(0) += len;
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

        // 4. Roll over to a brand new segment `data-N.cdb`.
        self.segment_count = self
            .segment_count
            .checked_add(1)
            .expect("segment count overflow");
        let new_seg = self.segment_count;
        let off = segment_data_offset(new_seg);
        self.cursors.insert(new_seg, off + len);
        *self.live_bytes.entry(new_seg).or_insert(0) += len;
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
     * Allocate `total_len` bytes, automatically splitting across segments if `total_len`
     * exceeds the remaining space in a single segment or exceeds `max_segment_size`.
     *
     * Keeps each piece as large and contiguous as possible so sequential reads stay fast.
     */
    pub fn allocate_multi(&mut self, mut remaining: u64) -> (Vec<PhysExtent>, Vec<u32>) {
        let mut extents = Vec::new();
        let mut created = Vec::new();
        let max_single = self
            .max_segment_size
            .saturating_sub(super::format::SECONDARY_DATA_OFFSET);
        while remaining > 0 {
            let chunk = remaining.min(max_single);
            // If `chunk` fits contiguously somewhere, take it in one shot.
            let fits_free = self.by_size.range((chunk, 0, 0)..).next().is_some();
            let active = self.segment_count;
            let active_avail = self.max_segment_size.saturating_sub(self.cursor(active));
            let take = if fits_free || chunk <= active_avail {
                chunk
            } else if active_avail >= 1024 * 1024 && remaining > active_avail {
                // Fill large remaining tail (>= 1 MiB) before rolling over to avoid wasting space.
                active_avail
            } else {
                chunk
            };
            let (ext, new_segs) = self.allocate_contiguous(take);
            extents.push(ext);
            created.extend(new_segs);
            remaining -= take;
        }
        (extents, created)
    }

    /**
     * Try to extend an existing allocation `[phys_offset, phys_offset + old_len)` in place
     * by `extra` bytes without moving it or adding a new extent.
     *
     * Succeeds when either the segment cursor or a free extent lies immediately at `phys_offset + old_len`.
     */
    pub fn try_extend_in_place(&mut self, segment_id: u32, phys_end: u64, extra: u64) -> bool {
        if extra == 0 {
            return true;
        }
        // Case A: adjacent free extent immediately follows `phys_end`.
        if let Some(&free_len) = self.by_pos.get(&(segment_id, phys_end))
            && free_len >= extra
        {
            self.remove_free(segment_id, phys_end, free_len);
            if free_len > extra {
                self.insert_free(segment_id, phys_end + extra, free_len - extra);
            }
            *self.live_bytes.entry(segment_id).or_insert(0) += extra;
            return true;
        }
        // Case B: `phys_end` is at the segment cursor and fits under `max_segment_size`.
        if self.cursor(segment_id) == phys_end
            && phys_end.saturating_add(extra) <= self.max_segment_size
        {
            self.cursors.insert(segment_id, phys_end + extra);
            *self.live_bytes.entry(segment_id).or_insert(0) += extra;
            return true;
        }
        false
    }

    /**
     * Return a physical extent to the free pool, coalescing with adjacent free extents and
     * pulling back the segment cursor when the freed range touches the end of the segment.
     *
     * Returns `Some((segment_id, new_cursor))` if the segment's tail shrank so the caller
     * may optionally truncate the underlying OS file.
     */
    pub fn free(&mut self, ext: PhysExtent) -> Option<(u32, u64)> {
        if ext.len == 0 {
            return None;
        }
        let seg = ext.segment_id;
        if let Some(live) = self.live_bytes.get_mut(&seg) {
            *live = live.saturating_sub(ext.len);
        }

        let mut start = ext.phys_offset;
        let mut len = ext.len;

        // Coalesce with preceding free extent in the same segment.
        if let Some((&(p_seg, p_off), &p_len)) = self.by_pos.range(..(seg, start)).next_back()
            && p_seg == seg
            && p_off + p_len == start
        {
            self.remove_free(seg, p_off, p_len);
            start = p_off;
            len += p_len;
        }

        // Coalesce with succeeding free extent in the same segment.
        if let Some(&n_len) = self.by_pos.get(&(seg, start + len)) {
            self.remove_free(seg, start + len, n_len);
            len += n_len;
        }

        // If this coalesced range touches the segment cursor, pull the cursor back!
        if self.cursor(seg) == start + len {
            self.cursors.insert(seg, start);
            return Some((seg, start));
        }

        self.insert_free(seg, start, len);
        None
    }

    /** Return whether overflow segment `segment_id > 1` currently has zero live extents. */
    pub fn is_segment_empty(&self, segment_id: u32) -> bool {
        segment_id > 1 && self.live_bytes.get(&segment_id).copied().unwrap_or(0) == 0
    }

    /**
     * Drop trailing completely empty segments (`segment_id > 1`) from the allocator and
     * return their ids so the caller may unlink the empty `data-N.cdb` files.
     */
    pub fn prune_trailing_empty_segments(&mut self) -> Vec<u32> {
        let mut removed = Vec::new();
        while self.segment_count > 1 && self.is_segment_empty(self.segment_count) {
            let seg = self.segment_count;
            self.cursors.remove(&seg);
            self.live_bytes.remove(&seg);
            // Clear any stray free entries in this segment (there shouldn't be any, but be safe).
            let keys: Vec<(u64, u64)> = self
                .by_pos
                .range((seg, 0)..=(seg, u64::MAX))
                .map(|(&(_, off), &len)| (off, len))
                .collect();
            for (off, len) in keys {
                self.remove_free(seg, off, len);
            }
            self.segment_count -= 1;
            removed.push(seg);
        }
        removed
    }

    fn insert_free(&mut self, seg_id: u32, off: u64, len: u64) {
        if len == 0 {
            return;
        }
        self.by_pos.insert((seg_id, off), len);
        self.by_size.insert((len, seg_id, off));
    }

    fn remove_free(&mut self, seg_id: u32, off: u64, len: u64) {
        self.by_pos.remove(&(seg_id, off));
        self.by_size.remove(&(len, seg_id, off));
    }
}
