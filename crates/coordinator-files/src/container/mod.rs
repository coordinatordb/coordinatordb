/*!
 * [`ContainerStore`]: a two-tier per-database [`FileStore`].
 *
 * Each SQL database owns:
 * - `<db>-head.cdb` (segment `0`): dual superblocks, checkpoint, embedded WAL, and metadata files (grows without a 1 GiB limit).
 * - `<db>-data-1.cdb`, `<db>-data-2.cdb`, ... (segments `1..=N`): table data segments (`store/...`), lazily created on first write and rolling over at `max_segment_size` (default 1 GiB).
 *
 * Hot immutable reads bypass directory locks and OS `open(2)` calls, issuing a single
 * direct `pread(2)` into the segment file.
 */

pub mod allocator;
pub mod format;
pub mod tree;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result, new_uuid};

use crate::StoreCaches;
use crate::store::{self, DiskSpace, FileStore, StoreFile, check_path, short_read};

use self::allocator::ExtentAllocator;
use self::format::{
    DATA_SEGMENT_OFFSET, DEFAULT_MAX_SEGMENT_SIZE, FileExtent, HEAD_DATA_OFFSET, HEAD_SEGMENT_ID,
    HEADER_SIZE, MIN_SEGMENT_SIZE, PhysExtent, SYSTEM_DB_PREFIX, SegmentHeader, Superblock, WalOp,
    decode_wal_record, encode_wal_record, head_file_name, is_data_path,
    parse_data_segment_file_name, segment_data_offset, segment_file_name,
};
use self::tree::{FsTree, Inode, LiveExtent, io_error};

/** Number of shards in the bounded segment file-descriptor LRU cache for multi-TB databases. */
const FD_POOL_SHARDS: usize = 16;

/** Trigger automatic WAL compaction once this many WAL bytes accumulate (when segment size allows). */
const DEFAULT_WAL_CHECKPOINT_BYTES: u64 = 8 * 1024 * 1024;

/** Maximum contiguous write slab reservation for large sequential streams (16 MiB). */
const MAX_WRITE_SLAB: u64 = 16 * 1024 * 1024;

/** Configuration for a [`ContainerStore`]. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContainerConfig {
    /** Maximum size in bytes of each `<db>-data-N.cdb` segment file before rolling over. */
    pub max_segment_size: u64,
}

impl Default for ContainerConfig {
    fn default() -> Self {
        Self {
            max_segment_size: DEFAULT_MAX_SEGMENT_SIZE,
        }
    }
}

impl ContainerConfig {
    /** Validate that the configured segment size can hold superblocks, WAL, and data. */
    pub fn validate(&self) -> Result<()> {
        if self.max_segment_size < MIN_SEGMENT_SIZE {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "max_segment_size must be at least {MIN_SEGMENT_SIZE} bytes, got {}",
                    self.max_segment_size
                ),
            ));
        }
        Ok(())
    }
}

/** Per-segment write/sync generation tracking for coalesced `fsync`. */
#[derive(Debug, Default)]
struct SegmentSyncState {
    dirty_gen: AtomicU64,
    synced_gen: AtomicU64,
}

/** One shard of the bounded LRU file-descriptor pool for overflow segments. */
#[derive(Debug, Default)]
struct FdShard {
    entries: HashMap<u32, Arc<File>>,
    order: VecDeque<u32>,
}

/**
 * Pool of open `<db>-head.cdb` and `<db>-data-N.cdb` file descriptors.
 *
 * Segment 0 (`<db>-head.cdb`) stays permanently open. Up to `fd_limit` hot data
 * segments (`1..=N`) stay open in a sharded LRU so read paths never exhaust OS `RLIMIT_NOFILE`
 * even on multi-terabyte databases with tens of thousands of 1 GiB data segments.
 */
#[derive(Debug)]
struct SegmentPool {
    dir: PathBuf,
    prefix: String,
    db_uuid: [u8; 16],
    head: Arc<File>,
    fd_limit: usize,
    shards: [Mutex<FdShard>; FD_POOL_SHARDS],
    sync_states: RwLock<HashMap<u32, Arc<SegmentSyncState>>>,
}

impl SegmentPool {
    fn new(dir: PathBuf, prefix: String, db_uuid: [u8; 16], head: Arc<File>) -> Self {
        let fd_limit = detect_fd_cache_limit();
        let mut sync_map = HashMap::new();
        sync_map.insert(HEAD_SEGMENT_ID, Arc::new(SegmentSyncState::default()));
        Self {
            dir,
            prefix,
            db_uuid,
            head,
            fd_limit,
            shards: std::array::from_fn(|_| Mutex::new(FdShard::default())),
            sync_states: RwLock::new(sync_map),
        }
    }

    fn segment_path(&self, segment_id: u32) -> PathBuf {
        self.dir.join(segment_file_name(&self.prefix, segment_id))
    }

    fn sync_state(&self, segment_id: u32) -> Arc<SegmentSyncState> {
        {
            let map = self
                .sync_states
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(state) = map.get(&segment_id) {
                return Arc::clone(state);
            }
        }
        let mut map = self
            .sync_states
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(map.entry(segment_id).or_default())
    }

    fn mark_dirty(&self, segment_id: u32) {
        self.sync_state(segment_id)
            .dirty_gen
            .fetch_add(1, Ordering::Release);
    }

    /** Get an open `Arc<File>` for `segment_id`, opening and validating its header on cache miss. */
    fn get(&self, segment_id: u32) -> Result<Arc<File>> {
        if segment_id == HEAD_SEGMENT_ID {
            return Ok(Arc::clone(&self.head));
        }
        let shard_idx = (segment_id as usize) % FD_POOL_SHARDS;
        let per_shard_cap = (self.fd_limit / FD_POOL_SHARDS).max(4);
        {
            let shard = self.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(file) = shard.entries.get(&segment_id) {
                return Ok(Arc::clone(file));
            }
        }
        let path = self.segment_path(segment_id);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| fs_io_error("open segment", &path, e))?;
        let mut header_buf = [0u8; HEADER_SIZE as usize];
        file.read_exact_at(&mut header_buf, 0).map_err(|e| {
            Error::new(
                ErrorCode::FormatError,
                format!("truncated segment {}: {e}", path.display()),
            )
        })?;
        let header = SegmentHeader::decode(&header_buf)?;
        if header.db_uuid != self.db_uuid || header.segment_id != segment_id {
            return Err(Error::format(format!(
                "segment {} belongs to a different database or segment slot",
                path.display()
            )));
        }
        let file = Arc::new(file);
        let mut shard = self.shards[shard_idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = shard.entries.get(&segment_id) {
            return Ok(Arc::clone(existing));
        }
        while shard.entries.len() >= per_shard_cap {
            if let Some(evicted) = shard.order.pop_front() {
                shard.entries.remove(&evicted);
            } else {
                break;
            }
        }
        shard.entries.insert(segment_id, Arc::clone(&file));
        shard.order.push_back(segment_id);
        Ok(file)
    }

    /** Create and initialize a brand-new `<db>-data-N.cdb` segment file (`segment_id >= 1`). */
    fn create_segment(&self, segment_id: u32) -> Result<Arc<File>> {
        debug_assert!(segment_id >= 1);
        let path = self.segment_path(segment_id);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .map_err(|e| fs_io_error("create segment", &path, e))?;
        let header = SegmentHeader {
            db_uuid: self.db_uuid,
            segment_id,
        }
        .encode();
        file.write_all_at(&header, 0)
            .map_err(|e| fs_io_error("write segment header", &path, e))?;
        file.sync_all()
            .map_err(|e| fs_io_error("sync segment", &path, e))?;
        sync_os_dir(&self.dir)?;

        let file = Arc::new(file);
        let shard_idx = (segment_id as usize) % FD_POOL_SHARDS;
        let per_shard_cap = (self.fd_limit / FD_POOL_SHARDS).max(4);
        let mut shard = self.shards[shard_idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while shard.entries.len() >= per_shard_cap {
            if let Some(evicted) = shard.order.pop_front() {
                shard.entries.remove(&evicted);
            } else {
                break;
            }
        }
        shard.entries.insert(segment_id, Arc::clone(&file));
        shard.order.push_back(segment_id);
        self.sync_state(segment_id);
        Ok(file)
    }

    /** Remove an evicted/unlinked empty data segment (`segment_id >= 1`) from cache and unlink it from disk. */
    fn remove_segment(&self, segment_id: u32) {
        if segment_id == HEAD_SEGMENT_ID {
            return;
        }
        let shard_idx = (segment_id as usize) % FD_POOL_SHARDS;
        {
            let mut shard = self.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            shard.entries.remove(&segment_id);
            shard.order.retain(|&id| id != segment_id);
        }
        {
            let mut map = self
                .sync_states
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            map.remove(&segment_id);
        }
        let _ = fs::remove_file(self.segment_path(segment_id));
    }

    /** `fsync` a single segment if it has writes newer than its last completed `fsync`. */
    fn sync_segment(&self, segment_id: u32) -> Result<()> {
        let state = self.sync_state(segment_id);
        let target = state.dirty_gen.load(Ordering::Acquire);
        if target <= state.synced_gen.load(Ordering::Acquire) {
            return Ok(());
        }
        let file = self.get(segment_id)?;
        file.sync_all()
            .map_err(|e| fs_io_error("sync segment", &self.segment_path(segment_id), e))?;
        state.synced_gen.fetch_max(target, Ordering::Release);
        Ok(())
    }

    /** `fsync` every segment that has unsynced data writes. */
    fn sync_all_dirty(&self) -> Result<()> {
        let dirty_ids: Vec<u32> = {
            let map = self
                .sync_states
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            map.iter()
                .filter_map(|(&id, state)| {
                    let dirty = state.dirty_gen.load(Ordering::Acquire);
                    let synced = state.synced_gen.load(Ordering::Acquire);
                    (dirty > synced).then_some(id)
                })
                .collect()
        };
        for id in dirty_ids {
            self.sync_segment(id)?;
        }
        Ok(())
    }

    /** Truncate segment `segment_id` down to `new_len` (never below its header). */
    fn truncate_segment(&self, segment_id: u32, new_len: u64) {
        let floor = segment_data_offset(segment_id);
        let target = new_len.max(floor);
        if let Ok(file) = self.get(segment_id) {
            let _ = file.set_len(target);
        }
    }

    /** Return whether we can pin a direct `Arc<File>` inside a `ContainerReadFile`. */
    fn can_embed_fd(&self, segment_count: u32) -> bool {
        (segment_count as usize) <= self.fd_limit
    }
}

/** Detect a safe open-FD budget for the segment pool (`RLIMIT_NOFILE / 4`, clamped `[64, 2048]`). */
fn detect_fd_cache_limit() -> usize {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid writable `libc::rlimit` struct for `getrlimit`.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
    if rc == 0 {
        let cur = limit.rlim_cur as usize;
        (cur / 4).clamp(64, 2048)
    } else {
        256
    }
}

/** Active embedded WAL state inside the container. */
#[derive(Debug)]
struct WalState {
    /** All extents belonging to the WAL chain since the last checkpoint (first is `wal_head`). */
    extents: Vec<PhysExtent>,
    /** Write cursor within the last extent in `extents`. */
    cursor: u64,
    /** Total bytes written to WAL since the last checkpoint. */
    total_written: u64,
    /** Next WAL record sequence number (1-based within the current checkpoint generation). */
    next_seq: u64,
    /** Monotonic global sequence across checkpoints for lock-free group-commit checks. */
    global_seq: u64,
    /** Highest global sequence number already written to disk (page cache). */
    flushed_seq: u64,
    /** Highest global sequence number durably `fsync`ed on disk. */
    synced_seq: u64,
    /** Pending WAL operations awaiting encoding and flush under `wal_io`. */
    pending_ops: Vec<(u64, WalOp)>,
    /** Preferred WAL extent size for this container's `max_segment_size`. */
    extent_size: u64,
    /** Trigger checkpoint once WAL bytes since last checkpoint exceed this threshold. */
    checkpoint_threshold: u64,
}

impl WalState {
    fn current_extent(&self) -> PhysExtent {
        *self
            .extents
            .last()
            .expect("WAL always has at least one extent")
    }
}

/** Core mutable metadata of a [`ContainerStore`]. */
#[derive(Debug)]
struct ContainerState {
    generation: u64,
    /**
     * Minimum generation for the next checkpoint superblock. Advanced by `+2` past any
     * superblock generation whose write or `fsync` failed so retries strictly supersede
     * the uncertain attempt while staying on the inactive superblock slot rather than
     * overwriting the only guaranteed-durable committed slot in place.
     */
    min_next_checkpoint_gen: u64,
    tree: FsTree,
    allocator: ExtentAllocator,
    checkpoint_extents: Vec<PhysExtent>,
    /**
     * Extents previously referenced by a durable checkpoint or flushed WAL.
     *
     * They are NEVER returned to `allocator` until a subsequent synced checkpoint
     * publishes a newer superblock slot on disk without referencing them, preserving
     * crash-recovery safety for the previous superblock and WAL.
     */
    deferred_frees: Vec<PhysExtent>,
    deferred_free_bytes: u64,
    wal: WalState,
}

impl ContainerState {
    /** Queue one WAL operation in memory; returns its monotonic global sequence number. */
    fn push_wal(&mut self, op: WalOp) -> u64 {
        self.wal.global_seq += 1;
        let global = self.wal.global_seq;
        self.wal.pending_ops.push((global, op));
        global
    }

    /**
     * Defer freeing extents that may still be referenced by the on-disk superblock
     * checkpoint or flushed WAL until the next synced checkpoint flips the superblock.
     */
    fn defer_free_extents(&mut self, extents: Vec<PhysExtent>) {
        for ext in extents {
            self.deferred_free_bytes = self.deferred_free_bytes.saturating_add(ext.len);
            self.deferred_frees.push(ext);
        }
    }

    /**
     * Immediately return extents that were never published to any checkpoint or WAL
     * (such as unused write-slab reservations or aborted allocations).
     */
    fn free_unpublished_extents(&mut self, extents: Vec<PhysExtent>) -> Vec<(u32, u64)> {
        let mut shrinks = Vec::new();
        for ext in extents {
            if let Some(shrink) = self.allocator.free(ext) {
                shrinks.push(shrink);
            }
        }
        shrinks
    }
}

/** Shared inner state of one open [`ContainerStore`] (holds NO refs to `caches` or `snapshots` to prevent `Arc` cycles with cached `StoreFile`s). */
#[derive(Debug)]
pub(crate) struct ContainerInner {
    dir: PathBuf,
    db_uuid: [u8; 16],
    pool: SegmentPool,
    /** Strict lock order: `wal_io` -> `state` -> `inode.body` -> `pool`. */
    wal_io: Mutex<()>,
    state: RwLock<ContainerState>,
}

impl ContainerInner {
    fn state_read(&self) -> RwLockReadGuard<'_, ContainerState> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn state_write(&self) -> RwLockWriteGuard<'_, ContainerState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn wal_io_lock(&self) -> MutexGuard<'_, ()> {
        self.wal_io.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Flush any pending async WAL records to disk (used before releasing the OS flock). */
    pub(crate) fn flush_on_close(&self) {
        let _ = self.flush_wal(false, None);
    }

    /** Ensure newly created overflow segments exist on disk with valid headers. */
    fn materialize_segments(&self, new_segments: &[u32]) -> Result<()> {
        for &seg_id in new_segments {
            self.pool.create_segment(seg_id)?;
        }
        Ok(())
    }

    /**
     * Flush buffered WAL records to the embedded WAL extent on disk.
     *
     * When `sync` is `true`, synchronizes all dirty data segments first, writes the WAL
     * batch, and synchronizes the WAL segment so every mutation up to `target_seq` is
     * power-loss durable. Concurrent callers automatically coalesce via group commit.
     */
    fn flush_wal(&self, sync: bool, target_seq: Option<u64>) -> Result<()> {
        let _io_guard = self.wal_io_lock();
        // Fast group-commit check: another thread may already have flushed/synced our sequence.
        {
            let state = self.state_read();
            let already_done = match target_seq {
                Some(seq) => {
                    if sync {
                        state.wal.synced_seq >= seq && state.wal.pending_ops.is_empty()
                    } else {
                        state.wal.flushed_seq >= seq
                    }
                }
                None => {
                    state.wal.pending_ops.is_empty()
                        && (!sync || state.wal.synced_seq >= state.wal.flushed_seq)
                }
            };
            if already_done {
                if sync {
                    self.pool.sync_all_dirty()?;
                }
                return Ok(());
            }
        }

        // Encode pending operations under `state_read()` BEFORE syncing dirty data segments,
        // so every data write referenced by any `SetFileData` in `..batch_len` is guaranteed
        // to be flushed by `sync_all_dirty()` before this WAL batch hits disk.
        // Because `wal_io` serializes all flushes and checkpoints, concurrent writers can only
        // append new entries after `batch_len` in `pending_ops`; `generation`, `extents`,
        // `cursor`, and `next_seq` remain stable until we commit them after the disk write.
        let (batch_len, bytes, needed, wal_seg, phys_off, end_seq) = {
            let state = self.state_read();
            if state.wal.pending_ops.is_empty() {
                let flushed = state.wal.flushed_seq;
                let wal_seg = state.wal.current_extent().segment_id;
                (0usize, Vec::new(), 0u64, wal_seg, 0u64, flushed)
            } else {
                let generation = state.generation;
                let batch_len = state.wal.pending_ops.len();
                let mut encoded = Vec::with_capacity(batch_len * 64);
                let end_seq = state.wal.pending_ops.last().expect("non-empty").0;
                for (seq, (_, op)) in (state.wal.next_seq..).zip(state.wal.pending_ops.iter()) {
                    encode_wal_record(generation, seq, op, &mut encoded);
                }
                let needed = encoded.len() as u64;
                let cur_ext = state.wal.current_extent();
                let fits_current = state.wal.cursor + needed + 8 <= cur_ext.len;
                let hits_threshold = state.wal.total_written + needed
                    >= state.wal.checkpoint_threshold
                    || state.deferred_free_bytes >= state.wal.checkpoint_threshold;
                if !fits_current || hits_threshold {
                    drop(state);
                    return self.checkpoint_under_wal_lock();
                }
                let write_off = cur_ext.phys_offset + state.wal.cursor;
                encoded.extend_from_slice(&[0u8; 8]);
                (
                    batch_len,
                    encoded,
                    needed,
                    cur_ext.segment_id,
                    write_off,
                    end_seq,
                )
            }
        };

        if sync {
            self.pool.sync_all_dirty()?;
        }

        if batch_len > 0 {
            let file = self.pool.get(wal_seg)?;
            if let Err(e) = file.write_all_at(&bytes, phys_off) {
                // Restore the zero sentinel at `phys_off` so a partial write never corrupts
                // WAL termination while keeping `pending_ops`, `cursor`, and `next_seq` intact.
                let _ = file.write_all_at(&[0u8; 8], phys_off);
                return Err(fs_io_error(
                    "write WAL",
                    &self.pool.segment_path(wal_seg),
                    e,
                ));
            }
            self.pool.mark_dirty(wal_seg);
            let mut state = self.state_write();
            state.wal.pending_ops.drain(..batch_len);
            state.wal.next_seq += batch_len as u64;
            state.wal.cursor += needed;
            state.wal.total_written += needed;
            if end_seq > state.wal.flushed_seq {
                state.wal.flushed_seq = end_seq;
            }
        }
        if sync {
            self.pool.sync_segment(wal_seg)?;
            let mut state = self.state_write();
            if end_seq > state.wal.synced_seq {
                state.wal.synced_seq = end_seq;
            }
        }
        Ok(())
    }

    /**
     * Compact the entire live directory tree and inode table into a fresh checkpoint,
     * atomically flip the alternating Superblock slot (A <-> B) with `generation + 1`,
     * and reclaim old checkpoint + WAL extents and any trailing empty overflow segments.
     */
    fn checkpoint_now(&self) -> Result<()> {
        let _io_guard = self.wal_io_lock();
        self.checkpoint_under_wal_lock()
    }

    /**
     * Write a crash-consistent checkpoint and atomically switch the alternating superblock slot.
     *
     * Every checkpoint enforces the full durability barrier regardless of whether it was
     * triggered by an explicit sync or WAL rollover:
     * 1. Write new checkpoint + zeroed WAL sentinel into freshly allocated extents.
     * 2. `fsync` all dirty data, checkpoint, and WAL segments before touching the superblock.
     * 3. Write the alternating superblock slot (`generation + 1`) and `fsync` `<db>-head.cdb`.
     * 4. Only after the new superblock is durable, reclaim `old_checkpoint`, `old_wal`, and
     *    the `deferred_frees` recorded prior to the checkpoint snapshot.
     *
     * If an I/O failure occurs before the superblock write, newly allocated unpublished extents
     * are rolled back while previously deferred frees remain protected for the active superblock.
     */
    fn checkpoint_under_wal_lock(&self) -> Result<()> {
        struct CheckpointGuard<'a> {
            inner: &'a ContainerInner,
            committed: bool,
            superblock_written: bool,
            allocated_extents: Vec<PhysExtent>,
        }
        impl Drop for CheckpointGuard<'_> {
            fn drop(&mut self) {
                if !self.committed && !self.superblock_written && !self.allocated_extents.is_empty()
                {
                    let mut state = self.inner.state_write();
                    let rollback = std::mem::take(&mut self.allocated_extents);
                    let _ = state.free_unpublished_extents(rollback);
                }
            }
        }

        // 1. Serialize snapshot, record the prefix of `deferred_frees` absent from this
        //    snapshot, and allocate fresh contiguous extents inside `<db>-head.cdb`
        //    for the checkpoint + new WAL.
        let (
            new_gen,
            snap_global_seq,
            deferred_cutoff,
            checkpoint_bytes,
            checkpoint_extents,
            new_wal_ext,
            superblock,
        ) = {
            let mut state = self.state_write();
            let snap_global_seq = state.wal.global_seq;
            let deferred_cutoff = state.deferred_frees.len();
            let image = state
                .tree
                .to_checkpoint(state.allocator.data_segment_count());
            let (bytes, crc) = image.encode();
            let chk_ext = state.allocator.allocate_head_contiguous(bytes.len() as u64);
            let chk_exts = vec![chk_ext];
            let wal_size = state.wal.extent_size;
            let wal_ext = state.allocator.allocate_head_contiguous(wal_size);

            let new_gen =
                next_checkpoint_generation(state.generation, state.min_next_checkpoint_gen);
            let sb = Superblock {
                db_uuid: self.db_uuid,
                generation: new_gen,
                max_segment_size: state.allocator.max_segment_size(),
                next_inode_id: state.tree.next_inode_id,
                segment_count: state.allocator.data_segment_count(),
                wal_head: wal_ext,
                checkpoint_total_len: bytes.len() as u64,
                checkpoint_crc32c: crc,
                checkpoint_extents: chk_exts.clone(),
            };
            (
                new_gen,
                snap_global_seq,
                deferred_cutoff,
                bytes,
                chk_exts,
                wal_ext,
                sb,
            )
        };
        let mut allocated_extents = Vec::with_capacity(checkpoint_extents.len() + 1);
        allocated_extents.extend(checkpoint_extents.iter().copied());
        allocated_extents.push(new_wal_ext);
        let mut guard = CheckpointGuard {
            inner: self,
            committed: false,
            superblock_written: false,
            allocated_extents,
        };

        // 2. Write checkpoint bytes into `<db>-head.cdb`.
        let mut offset = 0usize;
        for ext in &checkpoint_extents {
            let len = ext.len as usize;
            let file = self.pool.get(ext.segment_id)?;
            file.write_all_at(&checkpoint_bytes[offset..offset + len], ext.phys_offset)
                .map_err(|e| {
                    fs_io_error(
                        "write checkpoint",
                        &self.pool.segment_path(ext.segment_id),
                        e,
                    )
                })?;
            self.pool.mark_dirty(ext.segment_id);
            offset += len;
        }

        // 3. Zero the first 8 bytes of the new WAL extent so it starts with a clean sentinel.
        {
            let file = self.pool.get(new_wal_ext.segment_id)?;
            file.write_all_at(&[0u8; 8], new_wal_ext.phys_offset)
                .map_err(|e| {
                    fs_io_error(
                        "initialize WAL",
                        &self.pool.segment_path(new_wal_ext.segment_id),
                        e,
                    )
                })?;
            self.pool.mark_dirty(new_wal_ext.segment_id);
        }

        // 4. Mandatory durability barrier: sync all dirty data, checkpoint, and WAL segments
        //    before publishing the new superblock slot.
        self.pool.sync_all_dirty()?;

        // 5. Atomically write the alternating Superblock slot (even -> Slot A at 0, odd -> Slot B at 4096)
        //    and sync `<db>-head.cdb` before reclaiming any previously referenced extents.
        let sb_page = superblock.encode()?;
        let slot_offset = if new_gen % 2 == 0 { 0 } else { HEADER_SIZE };
        guard.superblock_written = true;
        if let Err(err) = self
            .pool
            .head
            .write_all_at(&sb_page, slot_offset)
            .map_err(|e| {
                fs_io_error(
                    "write superblock",
                    &self.pool.segment_path(HEAD_SEGMENT_ID),
                    e,
                )
            })
        {
            let mut state = self.state_write();
            let next_min = new_gen.saturating_add(2);
            if state.min_next_checkpoint_gen < next_min {
                state.min_next_checkpoint_gen = next_min;
            }
            return Err(err);
        }
        self.pool.mark_dirty(HEAD_SEGMENT_ID);
        if let Err(err) = self.pool.sync_segment(HEAD_SEGMENT_ID) {
            let mut state = self.state_write();
            let next_min = new_gen.saturating_add(2);
            if state.min_next_checkpoint_gen < next_min {
                state.min_next_checkpoint_gen = next_min;
            }
            return Err(err);
        }

        // 7. Commit new generation in memory, keep any concurrent ops newer than `snap_global_seq`,
        //    reclaim old checkpoint/WAL + pre-snapshot deferred frees, and safely shrink/prune
        //    segments WHILE holding `state_write()` (after superblock fsync, before new allocations).
        //    Any frees appended concurrently after step 1 remain deferred until the next checkpoint
        //    because the checkpoint we just published still references them.
        {
            let mut state = self.state_write();
            guard.committed = true;
            let old_checkpoint =
                std::mem::replace(&mut state.checkpoint_extents, checkpoint_extents);
            let old_wal = std::mem::replace(&mut state.wal.extents, vec![new_wal_ext]);
            state.generation = new_gen;
            state.min_next_checkpoint_gen = new_gen.saturating_add(1);
            state.wal.cursor = 0;
            state.wal.total_written = 0;
            state.wal.next_seq = 1;
            if snap_global_seq > state.wal.flushed_seq {
                state.wal.flushed_seq = snap_global_seq;
            }
            if snap_global_seq > state.wal.synced_seq {
                state.wal.synced_seq = snap_global_seq;
            }
            state
                .wal
                .pending_ops
                .retain(|(seq, _)| *seq > snap_global_seq);

            let mut to_free: Vec<PhysExtent> =
                state.deferred_frees.drain(..deferred_cutoff).collect();
            let drained_bytes: u64 = to_free.iter().map(|e| e.len).sum();
            state.deferred_free_bytes = state.deferred_free_bytes.saturating_sub(drained_bytes);
            to_free.extend(old_checkpoint);
            to_free.extend(old_wal);
            let shrinks = state.free_unpublished_extents(to_free);
            let removed_segments = state.allocator.prune_trailing_empty_segments();
            for (seg_id, _) in shrinks {
                if !removed_segments.contains(&seg_id) {
                    let live_cursor = state.allocator.cursor(seg_id);
                    self.pool.truncate_segment(seg_id, live_cursor);
                }
            }
            for seg_id in removed_segments {
                self.pool.remove_segment(seg_id);
            }
        }
        Ok(())
    }

    /** Flush pending WAL operations to OS page cache (no fsync) so process aborts match POSIX semantics. */
    fn flush_wal_page_cache(&self) -> Result<()> {
        self.flush_wal(false, None)
    }

    /**
     * Reclaim any unused reserved tail on `inode`, record dirty metadata in WAL if needed,
     * and reap the inode if it was already unlinked and this was its last handle.
     */
    fn release_write_handle(&self, inode: &Arc<Inode>) {
        let prev_writers = inode.write_handles.fetch_sub(1, Ordering::AcqRel);
        if prev_writers == 1 {
            // Acquire `state_write()` BEFORE `inode.body.write()` (matching lock order
            // `state -> inode.body`) so `WalOp::SetFileData` ordering always matches
            // `inode.body` mutation order and never races with concurrent writers/truncates.
            let mut pushed_wal = false;
            {
                let mut state = self.state_write();
                let mut body = inode.body.write().unwrap_or_else(PoisonError::into_inner);
                let mut trimmed = Vec::new();
                if inode.write_count() == 0 {
                    for ext in &mut body.extents {
                        if ext.reserved_len > ext.used_len {
                            trimmed.push(PhysExtent {
                                segment_id: ext.segment_id,
                                phys_offset: ext.phys_offset + ext.used_len,
                                len: ext.reserved_len - ext.used_len,
                            });
                            ext.reserved_len = ext.used_len;
                        }
                    }
                    body.extents.retain(|e| e.used_len > 0);
                }
                if body.wal_dirty {
                    body.wal_dirty = false;
                    let exts = body
                        .extents
                        .iter()
                        .filter(|e| e.used_len > 0)
                        .map(|e| e.as_file_extent())
                        .collect();
                    let len = body.len;
                    drop(body);
                    state.push_wal(WalOp::SetFileData {
                        inode_id: inode.id,
                        len,
                        extents: exts,
                    });
                    pushed_wal = true;
                } else {
                    drop(body);
                }
                if !trimmed.is_empty() {
                    let _ = state.free_unpublished_extents(trimmed);
                }
            }
            if pushed_wal {
                let _ = self.flush_wal_page_cache();
            }
        }
        self.release_open_handle(inode);
    }

    fn release_open_handle(&self, inode: &Arc<Inode>) {
        let prev = inode.open_handles.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            let mut state = self.state_write();
            if inode.open_count() == 0 {
                let retired = {
                    let mut body = inode.body.write().unwrap_or_else(PoisonError::into_inner);
                    std::mem::take(&mut body.retired_extents)
                };
                if !retired.is_empty() {
                    state.defer_free_extents(retired);
                }
            }
            let freed = state.tree.reap_if_unlinked(inode.id);
            if !freed.is_empty() {
                state.defer_free_extents(freed);
            }
        }
    }
}

impl Drop for ContainerInner {
    fn drop(&mut self) {
        // Flush any buffered async WAL records cleanly before the last handle closes.
        let _ = self.flush_wal(false, None);
    }
}

/**
 * A [`FileStore`] backed by one `<prefix>-head.cdb` file (unbounded metadata, WAL, and
 * checkpoint) and lazily created rolling `<prefix>-data-N.cdb` segments (table data, default 1 GiB).
 *
 * Clones share the exact same underlying container state, snapshot pins, and engine caches.
 */
#[derive(Debug, Clone)]
pub struct ContainerStore {
    inner: Arc<ContainerInner>,
    snapshots: Arc<SnapshotPins>,
    caches: Arc<StoreCaches>,
}

impl ContainerStore {
    /**
     * Open or create a container store in `dir` under the default `system` prefix.
     *
     * # Errors
     *
     * * `IO_ERROR` - directory or segment I/O failure.
     * * `FORMAT_ERROR` - `<prefix>-head.cdb` or a data segment is corrupt or foreign.
     */
    pub fn open(
        dir: impl Into<PathBuf>,
        config: ContainerConfig,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> Result<Self> {
        Self::open_named(dir, SYSTEM_DB_PREFIX, config, snapshots, caches)
    }

    /**
     * Open or create a container store in `dir` for encoded database prefix `prefix`,
     * backed by `<prefix>-head.cdb` and lazy `<prefix>-data-N.cdb` data segments.
     *
     * # Errors
     *
     * * `IO_ERROR` - directory or segment I/O failure.
     * * `FORMAT_ERROR` - `<prefix>-head.cdb` or a data segment is corrupt or foreign.
     */
    pub fn open_named(
        dir: impl Into<PathBuf>,
        prefix: impl Into<String>,
        config: ContainerConfig,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> Result<Self> {
        config.validate()?;
        let dir = dir.into();
        let prefix = prefix.into();
        fs::create_dir_all(&dir).map_err(|e| fs_io_error("create directory", &dir, e))?;
        let head_path = dir.join(head_file_name(&prefix));
        let head = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&head_path)
            .map_err(|e| fs_io_error("open head file", &head_path, e))?;
        Self::open_with_primary(dir, prefix, head, config, snapshots, caches)
    }

    /**
     * Open or initialize a container store using an already-opened handle to
     * `<prefix>-head.cdb`. Used by [`DirectoryLock`](crate::DirectoryLock) so the OS flock
     * and the `system` container share one canonical head file.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when an existing non-empty `<prefix>-head.cdb` is not a valid container;
     * `IO_ERROR` on filesystem failures.
     */
    pub(crate) fn open_with_primary(
        dir: PathBuf,
        prefix: String,
        head: File,
        config: ContainerConfig,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> Result<Self> {
        config.validate()?;
        let head_path = dir.join(head_file_name(&prefix));
        let file_len = head
            .metadata()
            .map_err(|e| fs_io_error("inspect head file", &head_path, e))?
            .len();

        let wal_extent_size = (config.max_segment_size / 1024).clamp(16 * 1024, 1024 * 1024);
        let checkpoint_threshold =
            (config.max_segment_size / 16).clamp(32 * 1024, DEFAULT_WAL_CHECKPOINT_BYTES);

        if file_len == 0 {
            let db_uuid = new_uuid()?.to_le_bytes();
            let wal_head = PhysExtent {
                segment_id: HEAD_SEGMENT_ID,
                phys_offset: HEAD_DATA_OFFSET,
                len: wal_extent_size,
            };
            let sb = Superblock {
                db_uuid,
                generation: 1,
                max_segment_size: config.max_segment_size,
                next_inode_id: 1,
                segment_count: 0,
                wal_head,
                checkpoint_total_len: 0,
                checkpoint_crc32c: 0,
                checkpoint_extents: Vec::new(),
            };
            let page = sb.encode()?;
            // Write both slots A and B identically on initial creation + zero WAL sentinel.
            head.write_all_at(&page, 0)
                .and_then(|()| head.write_all_at(&page, HEADER_SIZE))
                .and_then(|()| head.write_all_at(&[0u8; 8], wal_head.phys_offset))
                .and_then(|()| head.sync_all())
                .map_err(|e| fs_io_error("initialize head file", &head_path, e))?;
            let _ = sync_os_dir(&dir);

            let allocator = ExtentAllocator::rebuild(config.max_segment_size, 0, [wal_head]);
            let pool = SegmentPool::new(dir.clone(), prefix, db_uuid, Arc::new(head));
            let state = ContainerState {
                generation: 1,
                min_next_checkpoint_gen: 2,
                tree: FsTree::new(false),
                allocator,
                checkpoint_extents: Vec::new(),
                deferred_frees: Vec::new(),
                deferred_free_bytes: 0,
                wal: WalState {
                    extents: vec![wal_head],
                    cursor: 0,
                    total_written: 0,
                    next_seq: 1,
                    global_seq: 0,
                    flushed_seq: 0,
                    synced_seq: 0,
                    pending_ops: Vec::new(),
                    extent_size: wal_extent_size,
                    checkpoint_threshold,
                },
            };
            return Ok(Self {
                inner: Arc::new(ContainerInner {
                    dir,
                    db_uuid,
                    pool,
                    wal_io: Mutex::new(()),
                    state: RwLock::new(state),
                }),
                snapshots,
                caches,
            });
        }

        // Existing non-empty `<prefix>-head.cdb`: read both superblock slots and pick the newer valid one.
        if file_len < HEAD_DATA_OFFSET {
            return Err(Error::format(
                "Not a valid CoordinatorDB database file (truncated header)",
            ));
        }
        let mut slot_a = [0u8; HEADER_SIZE as usize];
        let mut slot_b = [0u8; HEADER_SIZE as usize];
        head.read_exact_at(&mut slot_a, 0)
            .and_then(|()| head.read_exact_at(&mut slot_b, HEADER_SIZE))
            .map_err(|e| fs_io_error("read superblock", &head_path, e))?;

        let mut candidates = Vec::with_capacity(2);
        let slot_a_res = Superblock::decode(&slot_a);
        let slot_b_res = Superblock::decode(&slot_b);
        match (slot_a_res, slot_b_res) {
            (Ok(a), Ok(b)) => {
                if b.generation > a.generation {
                    candidates.push(b);
                    candidates.push(a);
                } else if a.generation > b.generation {
                    candidates.push(a);
                    candidates.push(b);
                } else {
                    candidates.push(a);
                }
            }
            (Ok(a), Err(_)) => candidates.push(a),
            (Err(_), Ok(b)) => candidates.push(b),
            (Err(e), Err(_)) => return Err(e),
        }

        let effective_max_seg = config.max_segment_size;
        let wal_extent_size = (effective_max_seg / 1024).clamp(16 * 1024, 1024 * 1024);
        let checkpoint_threshold =
            (effective_max_seg / 16).clamp(32 * 1024, DEFAULT_WAL_CHECKPOINT_BYTES);
        let head = Arc::new(head);

        let mut primary_error = None;
        for sb in candidates {
            match Self::load_from_superblock(
                dir.clone(),
                prefix.clone(),
                Arc::clone(&head),
                sb,
                effective_max_seg,
                wal_extent_size,
                checkpoint_threshold,
            ) {
                Ok(inner) => {
                    return Ok(Self {
                        inner: Arc::new(inner),
                        snapshots,
                        caches,
                    });
                }
                Err(err) => {
                    if primary_error.is_none() {
                        primary_error = Some(err);
                    }
                }
            }
        }
        Err(primary_error.expect("at least one superblock candidate was decoded"))
    }

    /**
     * Load a container state from one decoded superblock candidate, verifying its checkpoint
     * payload, replaying its WAL chain, and validating referenced data segments.
     */
    fn load_from_superblock(
        dir: PathBuf,
        prefix: String,
        head: Arc<File>,
        sb: Superblock,
        effective_max_seg: u64,
        wal_extent_size: u64,
        checkpoint_threshold: u64,
    ) -> Result<ContainerInner> {
        let pool = SegmentPool::new(dir.clone(), prefix.clone(), sb.db_uuid, head);

        // Load checkpoint image if present.
        let mut tree = if sb.checkpoint_total_len > 0 {
            let extents_total = sb
                .checkpoint_extents
                .iter()
                .try_fold(0u64, |acc, e| acc.checked_add(e.len))
                .ok_or_else(|| Error::format("checkpoint extent lengths overflow"))?;
            if extents_total != sb.checkpoint_total_len {
                return Err(Error::format(format!(
                    "checkpoint extent length mismatch: expected {}, got {extents_total}",
                    sb.checkpoint_total_len
                )));
            }
            let total_len = usize::try_from(sb.checkpoint_total_len)
                .map_err(|_| Error::format("checkpoint length exceeds addressable memory"))?;
            // Validate every checkpoint extent fits within its on-disk segment file BEFORE
            // allocating `chk_bytes` so a corrupt superblock cannot trigger an OOM abort.
            for ext in &sb.checkpoint_extents {
                let end = ext
                    .phys_offset
                    .checked_add(ext.len)
                    .ok_or_else(|| Error::format("checkpoint extent offset overflow"))?;
                let file = pool.get(ext.segment_id)?;
                let file_len = file
                    .metadata()
                    .map_err(|e| {
                        fs_io_error("inspect segment", &pool.segment_path(ext.segment_id), e)
                    })?
                    .len();
                if end > file_len {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        format!(
                            "checkpoint extent exceeds segment {} length ({end} > {file_len})",
                            ext.segment_id
                        ),
                    ));
                }
            }
            let mut chk_bytes = vec![0u8; total_len];
            let mut pos = 0usize;
            for ext in &sb.checkpoint_extents {
                let len = usize::try_from(ext.len)
                    .map_err(|_| Error::format("checkpoint extent exceeds addressable memory"))?;
                let file = pool.get(ext.segment_id)?;
                file.read_exact_at(&mut chk_bytes[pos..pos + len], ext.phys_offset)
                    .map_err(|e| {
                        Error::new(
                            ErrorCode::FormatError,
                            format!(
                                "cannot read checkpoint from segment {}: {e}",
                                ext.segment_id
                            ),
                        )
                    })?;
                pos += len;
            }
            let image = format::CheckpointImage::decode(&chk_bytes, sb.checkpoint_crc32c)?;
            FsTree::from_checkpoint(image)?
        } else {
            let mut t = FsTree::new(false);
            t.next_inode_id = sb.next_inode_id.max(1);
            t
        };

        // Replay valid WAL records starting at `sb.wal_head`.
        let mut wal_extents = vec![sb.wal_head];
        let wal_cursor;
        let mut wal_total_written = 0u64;
        let mut next_seq = 1u64;
        let mut cur_ext = sb.wal_head;
        loop {
            let file = pool.get(cur_ext.segment_id)?;
            let file_len = file
                .metadata()
                .map_err(|e| {
                    fs_io_error("inspect segment", &pool.segment_path(cur_ext.segment_id), e)
                })?
                .len();
            let avail = file_len
                .saturating_sub(cur_ext.phys_offset)
                .min(cur_ext.len) as usize;
            let mut buf = vec![0u8; avail];
            if avail > 0 {
                file.read_exact_at(&mut buf, cur_ext.phys_offset)
                    .map_err(|e| {
                        fs_io_error("read WAL", &pool.segment_path(cur_ext.segment_id), e)
                    })?;
            }
            let mut pos = 0usize;
            let mut chained_to = None;
            while let Some((op, consumed)) = decode_wal_record(&buf[pos..], sb.generation, next_seq)
            {
                pos += consumed;
                next_seq += 1;
                wal_total_written += consumed as u64;
                match op {
                    WalOp::CreateDir { path } => {
                        let _ = tree.create_dir(&path);
                    }
                    WalOp::CreateFile {
                        path,
                        inode_id,
                        is_data,
                    } => {
                        let _ = tree.create_file(&path, Some(inode_id), is_data);
                    }
                    WalOp::SetFileData {
                        inode_id,
                        len,
                        extents,
                    } => {
                        tree.replay_set_file_data(inode_id, len, extents);
                    }
                    WalOp::RemoveFile { path } => {
                        let _ = tree.remove_file(&path);
                    }
                    WalOp::RemoveDir { path } => {
                        let _ = tree.remove_dir(&path);
                    }
                    WalOp::Rename { from, to } => {
                        let _ = tree.rename(&from, &to);
                    }
                    WalOp::RenameNew { from, to } => {
                        let _ = tree.rename_new(&from, &to);
                    }
                    WalOp::HardLink { from, to } => {
                        let _ = tree.hard_link(&from, &to);
                    }
                    WalOp::RenameDir { from, to } => {
                        let _ = tree.rename_dir(&from, &to);
                    }
                    WalOp::ChainNext { next } => {
                        chained_to = Some(next);
                        break;
                    }
                }
            }
            if let Some(next_ext) = chained_to {
                wal_extents.push(next_ext);
                cur_ext = next_ext;
                continue;
            }
            wal_cursor = pos as u64;
            break;
        }

        // Rebuild exact self-healing free-space allocator from all live extents.
        // Only count trailing data segments that either hold live extents or still exist on disk,
        // because a previous checkpoint may have pruned & unlinked trailing empty data segments
        // right before a crash.
        let mut live = tree.all_live_extents();
        live.extend(sb.checkpoint_extents.iter().copied());
        live.extend(wal_extents.iter().copied());
        let mut max_data_seg = live
            .iter()
            .filter(|e| e.segment_id >= 1)
            .map(|e| e.segment_id)
            .max()
            .unwrap_or(0);
        for seg_id in (max_data_seg + 1)..=sb.segment_count {
            if pool.segment_path(seg_id).exists() {
                max_data_seg = seg_id;
            }
        }
        let allocator = ExtentAllocator::rebuild(effective_max_seg, max_data_seg, live);

        // Validate every data segment in `1..=data_segment_count`: live segments must exist and
        // pass header validation; an interior empty segment missing on disk is recreated cleanly.
        for seg_id in 1..=allocator.data_segment_count() {
            if pool.segment_path(seg_id).exists() || !allocator.is_data_segment_empty(seg_id) {
                let _ = pool.get(seg_id)?;
            } else {
                let _ = pool.create_segment(seg_id)?;
            }
        }

        let last_seq = next_seq - 1;
        let state = ContainerState {
            generation: sb.generation,
            min_next_checkpoint_gen: sb.generation.saturating_add(1),
            tree,
            allocator,
            checkpoint_extents: sb.checkpoint_extents,
            deferred_frees: Vec::new(),
            deferred_free_bytes: 0,
            wal: WalState {
                extents: wal_extents,
                cursor: wal_cursor,
                total_written: wal_total_written,
                next_seq,
                global_seq: last_seq,
                flushed_seq: last_seq,
                synced_seq: last_seq,
                pending_ops: Vec::new(),
                extent_size: wal_extent_size,
                checkpoint_threshold,
            },
        };
        Ok(ContainerInner {
            dir,
            db_uuid: sb.db_uuid,
            pool,
            wal_io: Mutex::new(()),
            state: RwLock::new(state),
        })
    }

    /** The directory holding `<prefix>-head.cdb` and `<prefix>-data-N.cdb`. */
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /** The encoded database prefix of this container (`system`, `default`, `test`, ...). */
    pub fn prefix(&self) -> &str {
        &self.inner.pool.prefix
    }

    /** Flush all pending metadata and compact into a clean superblock checkpoint. */
    pub fn flush_and_checkpoint(&self) -> Result<()> {
        self.inner.checkpoint_now()
    }

    /** Flush pending async WAL records without forcing a full checkpoint. */
    pub(crate) fn flush_on_close(&self) {
        self.inner.flush_on_close();
    }

    /** Return the internal inode id of `path` when it exists as a file, for inspection/tests. */
    pub fn inode_id(&self, path: &str) -> Option<u64> {
        self.inner.state_read().tree.lookup_file(path).map(|i| i.id)
    }

    /**
     * Whether this handle is the sole remaining owner of the underlying container state
     * (no open file handles or concurrent callers hold a clone).
     */
    pub(crate) fn has_exclusive_handle(&self) -> bool {
        Arc::strong_count(&self.inner) == 1
    }

    /**
     * Return whether this database container still holds any entries under `metadata/`
     * or any table directories under `store/<3hex>/`.
     */
    pub(crate) fn is_empty_of_database_state(&self) -> bool {
        let state = self.inner.state_read();
        if let Ok(meta) = state.tree.list("metadata")
            && !meta.is_empty()
        {
            return false;
        }
        if let Ok(prefixes) = state.tree.list("store") {
            for p in prefixes {
                let sub = format!("store/{p}");
                if !state.tree.is_dir(&sub) {
                    return false;
                }
                if let Ok(tables) = state.tree.list(&sub)
                    && !tables.is_empty()
                {
                    return false;
                }
            }
        }
        true
    }

    /** Unlink `<prefix>-head.cdb` and every `<prefix>-data-N.cdb` for `prefix` in `dir`. */
    pub(crate) fn unlink_database_files(dir: &Path, prefix: &str) -> Result<()> {
        let mut to_remove = Vec::new();
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().into_string().ok() else {
                    continue;
                };
                if name == head_file_name(prefix)
                    || parse_data_segment_file_name(&name).is_some_and(|(p, _)| p == prefix)
                {
                    to_remove.push(entry.path());
                }
            }
        }
        for path in to_remove {
            let _ = fs::remove_file(&path);
        }
        let _ = sync_os_dir(dir);
        Ok(())
    }

    /**
     * Return filenames of this container's `<prefix>-head.cdb` and active
     * `<prefix>-data-N.cdb` segments in order.
     */
    pub fn segment_files(&self) -> Result<Vec<String>> {
        let prefix = self.prefix();
        let head_name = head_file_name(prefix);
        let mut has_head = false;
        let mut data_segments: Vec<(u32, String)> = Vec::new();
        for entry in fs::read_dir(&self.inner.dir)
            .map_err(|e| fs_io_error("list segments", &self.inner.dir, e))?
        {
            let entry = entry.map_err(|e| fs_io_error("list segments", &self.inner.dir, e))?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if name == head_name {
                has_head = true;
            } else if let Some((p, id)) = parse_data_segment_file_name(&name)
                && p == prefix
            {
                data_segments.push((id, name));
            }
        }
        data_segments.sort_unstable_by_key(|(id, _)| *id);
        let mut out = Vec::with_capacity(usize::from(has_head) + data_segments.len());
        if has_head {
            out.push(head_name);
        }
        out.extend(data_segments.into_iter().map(|(_, name)| name));
        Ok(out)
    }
}

impl FileStore for ContainerStore {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let inode = {
            let state = self.inner.state_read();
            let inode = state
                .tree
                .lookup_file(path)
                .ok_or_else(|| io_error("open", path, "No such file or directory"))?;
            inode.open_handles.fetch_add(1, Ordering::AcqRel);
            inode.write_handles.fetch_add(1, Ordering::AcqRel);
            inode.write_epoch.fetch_add(1, Ordering::Release);
            inode
        };
        Ok(Box::new(ContainerWriteFile {
            inner: Arc::clone(&self.inner),
            inode,
            path: path.to_owned(),
        }))
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        check_path(path, false)?;
        let (inode, segment_count, epoch_before) = {
            let state = self.inner.state_read();
            let inode = state
                .tree
                .lookup_file(path)
                .ok_or_else(|| io_error("open", path, "No such file or directory"))?;
            inode.open_handles.fetch_add(1, Ordering::AcqRel);
            let epoch = inode.write_epoch.load(Ordering::Acquire);
            (inode, state.allocator.data_segment_count(), epoch)
        };

        // Hot path: immutable committed file (zero active writers) -> lock-free extent snapshot!
        if inode.write_count() == 0 {
            let (len, extents) = {
                let body = inode.body.read().unwrap_or_else(PoisonError::into_inner);
                let exts: Vec<FileExtent> = body
                    .extents
                    .iter()
                    .filter(|e| e.used_len > 0)
                    .map(|e| e.as_file_extent())
                    .collect();
                (body.len, exts)
            };
            // Re-check write_count and write_epoch after snapshotting to prevent ABA races
            // with writers that opened, mutated/truncated, and closed concurrently.
            if inode.write_count() == 0 && inode.write_epoch.load(Ordering::Acquire) == epoch_before
            {
                let embed_fd = self.inner.pool.can_embed_fd(segment_count);
                let storage = match extents.as_slice() {
                    [] => ReadExtents::Empty,
                    [one] if one.logical_offset == 0 && one.len == len => {
                        let seg = if embed_fd {
                            match self.inner.pool.get(one.segment_id) {
                                Ok(file) => SegmentRef::Direct(file),
                                Err(_) => SegmentRef::Pooled(one.segment_id),
                            }
                        } else {
                            SegmentRef::Pooled(one.segment_id)
                        };
                        ReadExtents::Single {
                            segment: seg,
                            phys_offset: one.phys_offset,
                            len: one.len,
                        }
                    }
                    many => {
                        let mut resolved = Vec::with_capacity(many.len());
                        for ext in many {
                            let seg = if embed_fd {
                                match self.inner.pool.get(ext.segment_id) {
                                    Ok(file) => SegmentRef::Direct(file),
                                    Err(_) => SegmentRef::Pooled(ext.segment_id),
                                }
                            } else {
                                SegmentRef::Pooled(ext.segment_id)
                            };
                            resolved.push(ResolvedExtent {
                                logical_offset: ext.logical_offset,
                                segment: seg,
                                phys_offset: ext.phys_offset,
                                len: ext.len,
                            });
                        }
                        ReadExtents::Multi(resolved.into_boxed_slice())
                    }
                };
                return Ok(Arc::new(ContainerReadFile {
                    inner: Arc::clone(&self.inner),
                    inode,
                    path: path.to_owned(),
                    mode: ReadMode::Immutable { len, storage },
                }));
            }
        }

        // File currently has an open writer: read live extents under the per-inode RwLock.
        Ok(Arc::new(ContainerReadFile {
            inner: Arc::clone(&self.inner),
            inode,
            path: path.to_owned(),
            mode: ReadMode::Live,
        }))
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let is_data = is_data_path(path);
        let inode = {
            let mut state = self.inner.state_write();
            let (inode, freed) = state.tree.create_file(path, None, is_data)?;
            inode.open_handles.fetch_add(1, Ordering::AcqRel);
            inode.write_handles.fetch_add(1, Ordering::AcqRel);
            state.push_wal(WalOp::CreateFile {
                path: path.to_owned(),
                inode_id: inode.id,
                is_data,
            });
            state.defer_free_extents(freed);
            inode
        };
        let handle = ContainerWriteFile {
            inner: Arc::clone(&self.inner),
            inode,
            path: path.to_owned(),
        };
        // Construct `handle` before flushing WAL so an error drops it and releases
        // `write_handles` and `open_handles` cleanly.
        self.inner.flush_wal_page_cache()?;
        Ok(Box::new(handle))
    }

    fn exists(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        Ok(self.inner.state_read().tree.exists(path))
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        Ok(self.inner.state_read().tree.is_dir(path))
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        {
            let mut state = self.inner.state_write();
            let already = state.tree.is_dir(path);
            state.tree.create_dir(path)?;
            if !already {
                state.push_wal(WalOp::CreateDir {
                    path: path.to_owned(),
                });
            }
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        {
            let mut state = self.inner.state_write();
            let (removed, freed) = state.tree.remove_file(path)?;
            if removed {
                state.push_wal(WalOp::RemoveFile {
                    path: path.to_owned(),
                });
            }
            state.defer_free_extents(freed);
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        {
            let mut state = self.inner.state_write();
            let (removed, freed) = state.tree.remove_dir(path)?;
            if removed {
                state.push_wal(WalOp::RemoveDir {
                    path: path.to_owned(),
                });
            }
            state.defer_free_extents(freed);
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        check_path(path, true)?;
        self.inner.state_read().tree.list(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        {
            let mut state = self.inner.state_write();
            let freed = state.tree.rename(from, to)?;
            if from != to {
                state.push_wal(WalOp::Rename {
                    from: from.to_owned(),
                    to: to.to_owned(),
                });
            }
            state.defer_free_extents(freed);
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        {
            let mut state = self.inner.state_write();
            state.tree.rename_new(from, to)?;
            state.push_wal(WalOp::RenameNew {
                from: from.to_owned(),
                to: to.to_owned(),
            });
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        {
            let mut state = self.inner.state_write();
            state.tree.hard_link(from, to)?;
            state.push_wal(WalOp::HardLink {
                from: from.to_owned(),
                to: to.to_owned(),
            });
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        {
            let mut state = self.inner.state_write();
            state.tree.rename_dir(from, to)?;
            state.push_wal(WalOp::RenameDir {
                from: from.to_owned(),
                to: to.to_owned(),
            });
        }
        self.inner.flush_wal_page_cache()?;
        Ok(())
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        let seq = {
            let state = self.inner.state_read();
            if !state.tree.is_dir(path) {
                return Err(io_error(
                    "sync directory",
                    path,
                    "No such file or directory",
                ));
            }
            state.wal.global_seq
        };
        self.inner.flush_wal(true, Some(seq))
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        statvfs_space(&self.inner.dir)
    }

    fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.snapshots
    }

    fn caches(&self) -> &Arc<StoreCaches> {
        &self.caches
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        store::remove_after_readers(self, paths)
    }
}

/** Reference to a segment's file descriptor: direct `Arc<File>` or pooled LRU lookup. */
#[derive(Debug, Clone)]
enum SegmentRef {
    Direct(Arc<File>),
    Pooled(u32),
}

impl SegmentRef {
    #[inline]
    fn read_exact_at(
        &self,
        pool: &SegmentPool,
        buf: &mut [u8],
        phys_offset: u64,
        path: &str,
    ) -> Result<()> {
        let result = match self {
            Self::Direct(file) => file.read_exact_at(buf, phys_offset),
            Self::Pooled(seg_id) => {
                let file = pool.get(*seg_id)?;
                file.read_exact_at(buf, phys_offset)
            }
        };
        result.map_err(|e| Error::new(ErrorCode::IoError, format!("cannot read {path}: {e}")))
    }
}

#[derive(Debug)]
struct ResolvedExtent {
    logical_offset: u64,
    segment: SegmentRef,
    phys_offset: u64,
    len: u64,
}

#[derive(Debug)]
enum ReadExtents {
    Empty,
    Single {
        segment: SegmentRef,
        phys_offset: u64,
        len: u64,
    },
    Multi(Box<[ResolvedExtent]>),
}

#[derive(Debug)]
enum ReadMode {
    Immutable { len: u64, storage: ReadExtents },
    Live,
}

/**
 * Lock-free immutable reader (or live-inode fallback) returned by [`ContainerStore::open_read`].
 */
#[derive(Debug)]
struct ContainerReadFile {
    inner: Arc<ContainerInner>,
    inode: Arc<Inode>,
    path: String,
    mode: ReadMode,
}

impl Drop for ContainerReadFile {
    fn drop(&mut self) {
        self.inner.release_open_handle(&self.inode);
    }
}

impl StoreFile for ContainerReadFile {
    fn len(&self) -> Result<u64> {
        match &self.mode {
            ReadMode::Immutable { len, .. } => Ok(*len),
            ReadMode::Live => Ok(self
                .inode
                .body
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .len),
        }
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        match &self.mode {
            ReadMode::Immutable { len, storage } => {
                let end = offset
                    .checked_add(buf.len() as u64)
                    .ok_or_else(|| short_read(&self.path, offset, buf.len(), *len))?;
                if end > *len {
                    return Err(short_read(&self.path, offset, buf.len(), *len));
                }
                match storage {
                    ReadExtents::Single {
                        segment,
                        phys_offset,
                        len: ext_len,
                    } => {
                        debug_assert!(end <= *ext_len);
                        segment.read_exact_at(
                            &self.inner.pool,
                            buf,
                            *phys_offset + offset,
                            &self.path,
                        )
                    }
                    ReadExtents::Empty => {
                        buf.fill(0);
                        Ok(())
                    }
                    ReadExtents::Multi(extents) => {
                        read_from_resolved(&self.inner.pool, extents, buf, offset, &self.path)
                    }
                }
            }
            ReadMode::Live => {
                read_from_live(&self.inner.pool, &self.inode, buf, offset, &self.path)
            }
        }
    }

    fn write_all_at(&self, _data: &[u8], _offset: u64) -> Result<()> {
        Err(io_error("write", &self.path, "read-only file handle"))
    }

    fn set_len(&self, _len: u64) -> Result<()> {
        Err(io_error("resize", &self.path, "read-only file handle"))
    }

    fn sync(&self) -> Result<()> {
        Ok(())
    }
}

/** Writable file handle returned by [`ContainerStore::open`] and [`ContainerStore::create`]. */
#[derive(Debug)]
struct ContainerWriteFile {
    inner: Arc<ContainerInner>,
    inode: Arc<Inode>,
    path: String,
}

impl Drop for ContainerWriteFile {
    fn drop(&mut self) {
        self.inner.release_write_handle(&self.inode);
    }
}

impl ContainerWriteFile {
    /** Record dirty inode length/extents in WAL and write to OS page cache (no fsync). */
    fn publish_inode_wal_page_cache(&self) -> Result<()> {
        let pushed = {
            let mut state = self.inner.state_write();
            let mut body = self
                .inode
                .body
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if body.wal_dirty {
                body.wal_dirty = false;
                let exts = body
                    .extents
                    .iter()
                    .filter(|e| e.used_len > 0)
                    .map(|e| e.as_file_extent())
                    .collect();
                let len = body.len;
                drop(body);
                state.push_wal(WalOp::SetFileData {
                    inode_id: self.inode.id,
                    len,
                    extents: exts,
                });
                true
            } else {
                false
            }
        };
        if pushed {
            self.inner.flush_wal_page_cache()?;
        }
        Ok(())
    }
}

impl StoreFile for ContainerWriteFile {
    fn len(&self) -> Result<u64> {
        Ok(self
            .inode
            .body
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        read_from_live(&self.inner.pool, &self.inode, buf, offset, &self.path)
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io_error("write", &self.path, "file offset overflow"))?;

        // Fast path 1: pure append or in-place write inside an already-allocated extent/slab.
        {
            let mut body = self
                .inode
                .body
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if try_write_fast(&self.inner.pool, &mut body, data, offset, end, &self.path)? {
                drop(body);
                return self.publish_inode_wal_page_cache();
            }
        }

        // General path: cover `[offset .. end)` chunk by chunk without ever holding
        // `inode.body` across `state` locks (preserves strict lock ordering).
        let mut cursor = offset;
        let mut data_pos = 0usize;
        while cursor < end {
            let remaining = (end - cursor) as usize;
            // Inspect current extent layout at `cursor`.
            let action = {
                let mut body = self
                    .inode
                    .body
                    .write()
                    .unwrap_or_else(PoisonError::into_inner);
                let idx = body
                    .extents
                    .partition_point(|e| e.logical_offset + e.used_len <= cursor);
                if let Some(ext) = body.extents.get(idx)
                    && ext.logical_offset <= cursor
                {
                    // Overwrite inside an existing extent.
                    let rel = cursor - ext.logical_offset;
                    let avail = (ext.used_len - rel) as usize;
                    let take = remaining.min(avail);
                    let file = self.inner.pool.get(ext.segment_id)?;
                    file.write_all_at(&data[data_pos..data_pos + take], ext.phys_offset + rel)
                        .map_err(|e| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("cannot write {}: {e}", self.path),
                            )
                        })?;
                    self.inner.pool.mark_dirty(ext.segment_id);
                    WriteStep::Done(take)
                } else if idx > 0
                    && body.extents[idx - 1].logical_offset + body.extents[idx - 1].reserved_len
                        > cursor
                {
                    // Append into unused reserved tail of the immediately preceding extent.
                    let next_limit = body
                        .extents
                        .get(idx)
                        .map_or(u64::MAX, |next| next.logical_offset);
                    let prev = &mut body.extents[idx - 1];
                    let max_end = (prev.logical_offset + prev.reserved_len).min(next_limit);
                    let used_end = prev.logical_offset + prev.used_len;
                    let take = remaining.min((max_end - cursor) as usize);
                    let file = self.inner.pool.get(prev.segment_id)?;
                    if cursor > used_end {
                        zero_range(
                            &file,
                            prev.phys_offset + prev.used_len,
                            cursor - used_end,
                            &self.path,
                        )?;
                    }
                    let rel = cursor - prev.logical_offset;
                    file.write_all_at(&data[data_pos..data_pos + take], prev.phys_offset + rel)
                        .map_err(|e| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("cannot write {}: {e}", self.path),
                            )
                        })?;
                    self.inner.pool.mark_dirty(prev.segment_id);
                    prev.used_len = prev.used_len.max(rel + take as u64);
                    body.len = body.len.max(cursor + take as u64);
                    body.wal_dirty = true;
                    WriteStep::Done(take)
                } else {
                    // Need new allocation from the global allocator.
                    let next_start = body.extents.get(idx).map(|next| next.logical_offset);
                    let need = match next_start {
                        Some(ns) => (ns - cursor).min(remaining as u64),
                        None => remaining as u64,
                    };
                    let extend_prev = if idx > 0 {
                        let prev = body.extents[idx - 1];
                        if prev.logical_offset + prev.reserved_len == cursor {
                            Some((prev.segment_id, prev.phys_offset + prev.reserved_len))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let is_eof_append = next_start.is_none();
                    let current_len = body.len;
                    let empty_file = body.extents.is_empty() && cursor == 0;
                    WriteStep::NeedAlloc {
                        need,
                        extend_prev,
                        is_eof_append,
                        current_len,
                        empty_file,
                    }
                }
            };

            match action {
                WriteStep::Done(taken) => {
                    cursor += taken as u64;
                    data_pos += taken;
                }
                WriteStep::NeedAlloc {
                    need,
                    extend_prev,
                    is_eof_append,
                    current_len,
                    empty_file,
                } => {
                    let reserve = choose_reserve_size(
                        need,
                        current_len,
                        is_eof_append,
                        empty_file,
                        self.inode.is_data,
                        self.inner.state_read().allocator.max_segment_size(),
                    );

                    // Try extending the preceding extent in-place first (zero extra extent!).
                    if let Some((seg_id, phys_end)) = extend_prev {
                        let extended = {
                            let mut state = self.inner.state_write();
                            state
                                .allocator
                                .try_extend_in_place(seg_id, phys_end, reserve)
                        };
                        if extended {
                            let mut body = self
                                .inode
                                .body
                                .write()
                                .unwrap_or_else(PoisonError::into_inner);
                            // Re-verify preceding extent is still at `phys_end`.
                            if let Some(prev) = body.extents.iter_mut().find(|e| {
                                e.segment_id == seg_id && e.phys_offset + e.reserved_len == phys_end
                            }) {
                                prev.reserved_len += reserve;
                                continue;
                            }
                            drop(body);
                            let mut state = self.inner.state_write();
                            state.allocator.free(PhysExtent {
                                segment_id: seg_id,
                                phys_offset: phys_end,
                                len: reserve,
                            });
                            continue;
                        }
                    }

                    // Allocate fresh extent(s) from the appropriate tier (catalog vs data).
                    // Materialize any newly opened `<db>-data-N.cdb` segment before releasing
                    // `state_write()` so concurrent writers cannot allocate from a segment
                    // before its file and header exist on disk.
                    let phys_exts = {
                        let mut state = self.inner.state_write();
                        let (phys_exts, new_segs) =
                            state.allocator.allocate_for(self.inode.is_data, reserve);
                        if !new_segs.is_empty()
                            && let Err(err) = self.inner.materialize_segments(&new_segs)
                        {
                            for ext in phys_exts {
                                state.allocator.free(ext);
                            }
                            let rollback_floor = new_segs[0];
                            let removed = state
                                .allocator
                                .prune_trailing_empty_segments_from(rollback_floor);
                            for seg_id in removed {
                                self.inner.pool.remove_segment(seg_id);
                            }
                            return Err(err);
                        }
                        phys_exts
                    };

                    // Write payload bytes directly to the unreferenced physical extents (lock-free!).
                    // If any write fails, return every newly allocated extent to the allocator.
                    let mut written = 0usize;
                    let mut new_live = Vec::with_capacity(phys_exts.len());
                    let mut logical = cursor;
                    let mut unused_exts = Vec::new();
                    let write_result: Result<()> = (|| {
                        for &phys in &phys_exts {
                            if written < need as usize {
                                let take = ((need as usize) - written).min(phys.len as usize);
                                let file = self.inner.pool.get(phys.segment_id)?;
                                file.write_all_at(
                                    &data[data_pos + written..data_pos + written + take],
                                    phys.phys_offset,
                                )
                                .map_err(|e| {
                                    Error::new(
                                        ErrorCode::IoError,
                                        format!("cannot write {}: {e}", self.path),
                                    )
                                })?;
                                self.inner.pool.mark_dirty(phys.segment_id);
                                new_live.push(LiveExtent {
                                    logical_offset: logical,
                                    segment_id: phys.segment_id,
                                    phys_offset: phys.phys_offset,
                                    used_len: take as u64,
                                    reserved_len: phys.len,
                                });
                                logical += take as u64;
                                written += take;
                            } else {
                                unused_exts.push(phys);
                            }
                        }
                        Ok(())
                    })();
                    if let Err(err) = write_result {
                        let mut state = self.inner.state_write();
                        let _ = state.free_unpublished_extents(phys_exts);
                        return Err(err);
                    }

                    // Attach newly written extents to the inode (handling any concurrent race safely).
                    let mut to_free = unused_exts;
                    {
                        let mut body = self
                            .inode
                            .body
                            .write()
                            .unwrap_or_else(PoisonError::into_inner);
                        let conflict = new_live.iter().any(|cand| {
                            let c_end = cand.logical_offset + cand.used_len;
                            body.extents.iter().any(|e| {
                                let e_end = e.logical_offset + e.used_len;
                                cand.logical_offset < e_end && c_end > e.logical_offset
                            })
                        });
                        if conflict {
                            for ext in new_live {
                                to_free.push(ext.as_phys_extent());
                            }
                        } else {
                            for ext in new_live {
                                let pos = body
                                    .extents
                                    .partition_point(|e| e.logical_offset < ext.logical_offset);
                                body.extents.insert(pos, ext);
                            }
                            coalesce_live_extents(&mut body.extents);
                            body.len = body.len.max(cursor + written as u64);
                            body.wal_dirty = true;
                            cursor += written as u64;
                            data_pos += written;
                        }
                    }
                    if !to_free.is_empty() {
                        let mut state = self.inner.state_write();
                        let _ = state.free_unpublished_extents(to_free);
                    }
                }
            }
        }
        self.publish_inode_wal_page_cache()
    }

    fn set_len(&self, new_len: u64) -> Result<()> {
        let pushed = {
            // Hold `state_write()` then `inode.body.write()` so WAL publication,
            // open-handle retirement checks, and `deferred_frees` are atomic.
            let mut state = self.inner.state_write();
            let mut body = self
                .inode
                .body
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut freed = Vec::new();
            if new_len < body.len {
                let mut kept = Vec::with_capacity(body.extents.len());
                for mut ext in body.extents.drain(..) {
                    if ext.logical_offset >= new_len {
                        freed.push(ext.as_phys_extent());
                    } else if ext.logical_offset + ext.reserved_len > new_len {
                        let keep = new_len - ext.logical_offset;
                        if ext.reserved_len > keep {
                            freed.push(PhysExtent {
                                segment_id: ext.segment_id,
                                phys_offset: ext.phys_offset + keep,
                                len: ext.reserved_len - keep,
                            });
                        }
                        ext.used_len = ext.used_len.min(keep);
                        ext.reserved_len = keep;
                        if ext.used_len > 0 {
                            kept.push(ext);
                        }
                    } else {
                        kept.push(ext);
                    }
                }
                body.extents = kept;
            }
            if body.len != new_len {
                body.len = new_len;
                body.wal_dirty = true;
                self.inode.write_epoch.fetch_add(1, Ordering::Release);
            }
            // If concurrent handles exist (e.g. `ReadMode::Immutable` readers), keep
            // detached extents retired on the inode until `open_handles` reaches zero.
            if !freed.is_empty() {
                if self.inode.open_count() > 1 {
                    body.retired_extents.extend(freed);
                } else {
                    state.defer_free_extents(freed);
                }
            }
            if body.wal_dirty {
                body.wal_dirty = false;
                let exts = body
                    .extents
                    .iter()
                    .filter(|e| e.used_len > 0)
                    .map(|e| e.as_file_extent())
                    .collect();
                let len = body.len;
                drop(body);
                state.push_wal(WalOp::SetFileData {
                    inode_id: self.inode.id,
                    len,
                    extents: exts,
                });
                true
            } else {
                false
            }
        };

        if pushed {
            self.inner.flush_wal_page_cache()?;
        }
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        let target_seq = {
            let mut state = self.inner.state_write();
            let mut body = self
                .inode
                .body
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if body.wal_dirty {
                body.wal_dirty = false;
                let exts = body
                    .extents
                    .iter()
                    .filter(|e| e.used_len > 0)
                    .map(|e| e.as_file_extent())
                    .collect();
                let len = body.len;
                drop(body);
                Some(state.push_wal(WalOp::SetFileData {
                    inode_id: self.inode.id,
                    len,
                    extents: exts,
                }))
            } else {
                drop(body);
                Some(state.wal.global_seq)
            }
        };
        self.inner.flush_wal(true, target_seq)
    }
}

enum WriteStep {
    Done(usize),
    NeedAlloc {
        need: u64,
        extend_prev: Option<(u32, u64)>,
        is_eof_append: bool,
        current_len: u64,
        empty_file: bool,
    },
}

/** Fast path for in-place overwrites or appends inside an already reserved extent tail. */
fn try_write_fast(
    pool: &SegmentPool,
    body: &mut tree::InodeBody,
    data: &[u8],
    offset: u64,
    end: u64,
    path: &str,
) -> Result<bool> {
    if let Some(last) = body.extents.last_mut()
        && offset >= last.logical_offset
        && end <= last.logical_offset + last.reserved_len
    {
        let rel = offset - last.logical_offset;
        let file = pool.get(last.segment_id)?;
        if rel > last.used_len {
            zero_range(
                &file,
                last.phys_offset + last.used_len,
                rel - last.used_len,
                path,
            )?;
        }
        file.write_all_at(data, last.phys_offset + rel)
            .map_err(|e| Error::new(ErrorCode::IoError, format!("cannot write {path}: {e}")))?;
        pool.mark_dirty(last.segment_id);
        let new_used = rel + data.len() as u64;
        if new_used > last.used_len {
            last.used_len = new_used;
            body.wal_dirty = true;
        }
        if end > body.len {
            body.len = end;
            body.wal_dirty = true;
        }
        return Ok(true);
    }

    // Check in-place overwrite inside an earlier extent (e.g., header rewrite at offset 0).
    let idx = body
        .extents
        .partition_point(|e| e.logical_offset + e.used_len <= offset);
    if let Some(ext) = body.extents.get(idx)
        && offset >= ext.logical_offset
        && end <= ext.logical_offset + ext.used_len
    {
        let rel = offset - ext.logical_offset;
        let file = pool.get(ext.segment_id)?;
        file.write_all_at(data, ext.phys_offset + rel)
            .map_err(|e| Error::new(ErrorCode::IoError, format!("cannot write {path}: {e}")))?;
        pool.mark_dirty(ext.segment_id);
        return Ok(true);
    }
    Ok(false)
}

/** Pick a contiguous slab reservation size balancing zero fragmentation and zero waste. */
fn choose_reserve_size(
    need: u64,
    current_len: u64,
    is_eof_append: bool,
    empty_file: bool,
    is_data: bool,
    max_segment_size: u64,
) -> u64 {
    if !is_eof_append {
        return need;
    }
    // Single-shot tiny metadata files (`.sql`, `meta`, small indexes): allocate exact size.
    if empty_file && need <= 4096 {
        return need;
    }
    if !is_data {
        // Head files (`metadata/*.sql`, `memory_groups.bin`, etc.) stay compact inside `<db>-head.cdb`.
        let target = if current_len < 64 * 1024 {
            16 * 1024
        } else if current_len < 1024 * 1024 {
            128 * 1024
        } else {
            1024 * 1024
        };
        return need.max(target);
    }
    let max_slab = MAX_WRITE_SLAB.min(max_segment_size.saturating_sub(DATA_SEGMENT_OFFSET) / 4);
    let target = if current_len < 64 * 1024 {
        64 * 1024
    } else if current_len < 512 * 1024 {
        256 * 1024
    } else if current_len < 4 * 1024 * 1024 {
        1024 * 1024
    } else if current_len < 16 * 1024 * 1024 {
        4 * 1024 * 1024
    } else {
        16 * 1024 * 1024
    };
    need.max(target.min(max_slab.max(need)))
}

/** Merge adjacent extents that are contiguous both logically and physically in the same segment. */
fn coalesce_live_extents(extents: &mut Vec<LiveExtent>) {
    if extents.len() < 2 {
        return;
    }
    let mut write = 0usize;
    for read in 1..extents.len() {
        let cur = extents[read];
        let prev = &mut extents[write];
        if prev.segment_id == cur.segment_id
            && prev.used_len == prev.reserved_len
            && prev.logical_offset + prev.used_len == cur.logical_offset
            && prev.phys_offset + prev.used_len == cur.phys_offset
        {
            prev.used_len += cur.used_len;
            prev.reserved_len += cur.reserved_len;
        } else {
            write += 1;
            extents[write] = cur;
        }
    }
    extents.truncate(write + 1);
}

fn read_from_resolved(
    pool: &SegmentPool,
    extents: &[ResolvedExtent],
    buf: &mut [u8],
    offset: u64,
    path: &str,
) -> Result<()> {
    let mut cursor = offset;
    let mut pos = 0usize;
    let end = offset + buf.len() as u64;
    let mut idx = extents.partition_point(|e| e.logical_offset + e.len <= cursor);
    while cursor < end {
        if let Some(ext) = extents.get(idx) {
            if ext.logical_offset > cursor {
                let gap = (ext.logical_offset - cursor).min(end - cursor) as usize;
                buf[pos..pos + gap].fill(0);
                cursor += gap as u64;
                pos += gap;
                continue;
            }
            let rel = cursor - ext.logical_offset;
            let take = (ext.len - rel).min(end - cursor) as usize;
            ext.segment.read_exact_at(
                pool,
                &mut buf[pos..pos + take],
                ext.phys_offset + rel,
                path,
            )?;
            cursor += take as u64;
            pos += take;
            if cursor >= ext.logical_offset + ext.len {
                idx += 1;
            }
        } else {
            buf[pos..].fill(0);
            break;
        }
    }
    Ok(())
}

fn read_from_live(
    pool: &SegmentPool,
    inode: &Inode,
    buf: &mut [u8],
    offset: u64,
    path: &str,
) -> Result<()> {
    let body = inode.body.read().unwrap_or_else(PoisonError::into_inner);
    let end = offset
        .checked_add(buf.len() as u64)
        .ok_or_else(|| short_read(path, offset, buf.len(), body.len))?;
    if end > body.len {
        return Err(short_read(path, offset, buf.len(), body.len));
    }
    let mut cursor = offset;
    let mut pos = 0usize;
    let mut idx = body
        .extents
        .partition_point(|e| e.logical_offset + e.used_len <= cursor);
    while cursor < end {
        if let Some(ext) = body.extents.get(idx) {
            if ext.logical_offset > cursor {
                let gap = (ext.logical_offset - cursor).min(end - cursor) as usize;
                buf[pos..pos + gap].fill(0);
                cursor += gap as u64;
                pos += gap;
                continue;
            }
            let rel = cursor - ext.logical_offset;
            let take = (ext.used_len - rel).min(end - cursor) as usize;
            let file = pool.get(ext.segment_id)?;
            file.read_exact_at(&mut buf[pos..pos + take], ext.phys_offset + rel)
                .map_err(|e| Error::new(ErrorCode::IoError, format!("cannot read {path}: {e}")))?;
            cursor += take as u64;
            pos += take;
            if cursor >= ext.logical_offset + ext.used_len {
                idx += 1;
            }
        } else {
            buf[pos..].fill(0);
            break;
        }
    }
    Ok(())
}

fn zero_range(file: &File, mut phys_offset: u64, mut remaining: u64, path: &str) -> Result<()> {
    const ZEROS: [u8; 4096] = [0u8; 4096];
    while remaining > 0 {
        let take = remaining.min(ZEROS.len() as u64) as usize;
        file.write_all_at(&ZEROS[..take], phys_offset)
            .map_err(|e| Error::new(ErrorCode::IoError, format!("cannot zero {path}: {e}")))?;
        phys_offset += take as u64;
        remaining -= take as u64;
    }
    Ok(())
}

/**
 * Choose the next checkpoint generation strictly above `committed` and at least `min_next`
 * while keeping opposite parity from `committed` so the write always targets the inactive
 * superblock slot rather than overwriting the last durably committed slot in place.
 */
pub(super) fn next_checkpoint_generation(committed: u64, min_next: u64) -> u64 {
    let mut candidate = committed.saturating_add(1).max(min_next);
    if candidate % 2 == committed % 2 {
        candidate = candidate.saturating_add(1);
    }
    candidate
}

fn sync_os_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| fs_io_error("sync directory", dir, e))
}

fn fs_io_error(op: &str, path: &Path, error: std::io::Error) -> Error {
    Error::new(
        ErrorCode::IoError,
        format!("cannot {op} {}: {error}", path.display()),
    )
}

fn statvfs_space(dir: &Path) -> Result<Option<DiskSpace>> {
    let path = CString::new(dir.as_os_str().as_bytes()).map_err(|_| {
        Error::new(
            ErrorCode::IoError,
            format!(
                "cannot inspect disk space {}: path contains a NUL byte",
                dir.display()
            ),
        )
    })?;
    // SAFETY: `libc::statvfs` is a C POD struct where an all-zero bit pattern is valid.
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and `stats` is a valid writable `libc::statvfs`.
    let rc = unsafe { libc::statvfs(path.as_ptr(), &mut stats) };
    if rc != 0 {
        return Err(fs_io_error(
            "inspect disk space",
            dir,
            std::io::Error::last_os_error(),
        ));
    }
    let fragment = stats.f_frsize as u64;
    Ok(Some(DiskSpace {
        free: (stats.f_bavail as u64).saturating_mul(fragment),
        total: (stats.f_blocks as u64).saturating_mul(fragment),
    }))
}
