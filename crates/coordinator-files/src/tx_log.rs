/*!
 * Database-wide durable transaction commit log ([`TxCommitLog`]) and cross-table
 * MVCC snapshot visibility clock.
 *
 * A multi-engine or multi-table transaction prepares its physical artifacts in each
 * participant (`AtomicCatalog`, `ColumnStore`, `MemoryStore`), then appends one CRC32C-checked
 * `Committed(tx_id)` record to `tx_commit.log` in the root store (`system-head.cdb`).
 * That single durable append is the transaction's atomic commit point across all engines:
 * before it, startup recovery rolls back every prepared artifact; after it, startup
 * recovery rolls forward every prepared artifact idempotently.
 */

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use coordinator_types::{Error, ErrorCode, Result};

use crate::FileStore;

/** Path of the append-only transaction commit log in the root file store. */
pub const TX_COMMIT_LOG_PATH: &str = "tx_commit.log";

/** Compute the CRC32C checksum over `bytes` (shared by durable transaction intents). */
pub fn checksum_crc32c(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

const MAGIC: &[u8; 8] = b"CTXLOG02";
const RECORD_LEN: usize = 29;
const FLAG_COMMITTED: u8 = 1;
const FLAG_PREPARED_DTX: u8 = 2;
const FLAG_ABORTED_DTX: u8 = 3;

/**
 * Shared per-database transaction commit log and global MVCC snapshot visibility clock.
 *
 * Stored once per database inside [`FileStore::caches`] and retrieved via
 * [`TxCommitLog::of`]. In addition to local `Committed(tx_id)` records, the log tracks
 * prepared 2PC distributed transactions (`Prepared(gtx_id, tx_id)` -> `Committed` or
 * `Aborted`) so startup recovery preserves in-doubt prepared artifacts until the Raft
 * metastore decision is consulted.
 */
pub struct TxCommitLog {
    next_tx_id: AtomicU64,
    visible_lsn: AtomicU64,
    ram_publish: Mutex<()>,
    active_snapshots: Mutex<BTreeMap<u64, u32>>,
    committed: RwLock<HashSet<u64>>,
    /** Prepared distributed transactions (`gtx_id -> local_tx_id`) awaiting a final decision. */
    in_doubt: RwLock<BTreeMap<u128, u64>>,
    /** Reverse lookup (`local_tx_id -> gtx_id`) for fast O(1) startup recovery checks. */
    in_doubt_by_local: RwLock<HashSet<u64>>,
    log_state: Mutex<LogState>,
    recovered: AtomicBool,
}

#[derive(Default)]
struct LogState {
    offset: u64,
    initialized: bool,
    needs_dir_sync: bool,
}

impl Default for TxCommitLog {
    fn default() -> Self {
        Self::new()
    }
}

/**
 * RAII guard holding an active transaction's `snapshot_lsn` in [`TxCommitLog`].
 *
 * While alive, storage engines retain historical snapshots and row lineage needed for
 * reads and conflict checks at `lsn()`. Dropping the guard releases the pin so older
 * history entries can be pruned.
 */
pub struct SnapshotLsnGuard {
    log: Arc<TxCommitLog>,
    lsn: u64,
}

impl SnapshotLsnGuard {
    /** The global visibility LSN captured when this snapshot began. */
    pub fn lsn(&self) -> u64 {
        self.lsn
    }
}

impl Drop for SnapshotLsnGuard {
    fn drop(&mut self) {
        let mut active = self
            .log
            .active_snapshots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = active.get_mut(&self.lsn) {
            if *count <= 1 {
                active.remove(&self.lsn);
            } else {
                *count -= 1;
            }
        }
    }
}

/**
 * Guard holding [`TxCommitLog`]'s pure-RAM publication mutex so multiple storage tables
 * become visible at the same `commit_lsn` without tearing.
 */
pub struct RamPublishGuard<'a> {
    log: &'a TxCommitLog,
    _guard: MutexGuard<'a, ()>,
    commit_lsn: u64,
}

impl<'a> RamPublishGuard<'a> {
    /** The LSN that will become visible when [`Self::publish`] completes. */
    pub fn commit_lsn(&self) -> u64 {
        self.commit_lsn
    }

    /** Advance `visible_lsn` so every table updated under this guard becomes visible atomically. */
    pub fn publish(self) -> u64 {
        self.log
            .visible_lsn
            .store(self.commit_lsn, Ordering::Release);
        self.commit_lsn
    }
}

impl TxCommitLog {
    /** Create a fresh commit log instance (initial `visible_lsn = 1`). */
    pub fn new() -> Self {
        Self {
            next_tx_id: AtomicU64::new(1),
            visible_lsn: AtomicU64::new(1),
            ram_publish: Mutex::new(()),
            active_snapshots: Mutex::new(BTreeMap::new()),
            committed: RwLock::new(HashSet::new()),
            in_doubt: RwLock::new(BTreeMap::new()),
            in_doubt_by_local: RwLock::new(HashSet::new()),
            log_state: Mutex::new(LogState::default()),
            recovered: AtomicBool::new(false),
        }
    }

    /** Fetch or initialize the process-wide [`TxCommitLog`] attached to `files`. */
    pub fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Allocate a fresh, monotonically increasing transaction identifier (`>= 1`). */
    pub fn allocate_tx_id(&self) -> u64 {
        self.next_tx_id.fetch_add(1, Ordering::AcqRel)
    }

    /** Current globally visible MVCC commit LSN. */
    pub fn visible_lsn(&self) -> u64 {
        self.visible_lsn.load(Ordering::Acquire)
    }

    /**
     * Capture the current `visible_lsn` and pin it against history pruning until the
     * returned [`SnapshotLsnGuard`] is dropped.
     */
    pub fn pin_snapshot(self: &Arc<Self>) -> SnapshotLsnGuard {
        let mut active = self
            .active_snapshots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let lsn = self.visible_lsn.load(Ordering::Acquire);
        *active.entry(lsn).or_insert(0) += 1;
        SnapshotLsnGuard {
            log: Arc::clone(self),
            lsn,
        }
    }

    /** Lowest `snapshot_lsn` held by any live transaction, or `None` when none are pinned. */
    pub fn oldest_active_snapshot_lsn(&self) -> Option<u64> {
        self.active_snapshots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .next()
            .copied()
    }

    /**
     * Acquire the pure-RAM publication lock for an atomic multi-table visibility switch.
     * Callers must perform zero disk I/O while holding the returned guard.
     */
    pub fn begin_ram_publish(&self) -> RamPublishGuard<'_> {
        let guard = self
            .ram_publish
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let commit_lsn = self.visible_lsn.load(Ordering::Acquire) + 1;
        RamPublishGuard {
            log: self,
            _guard: guard,
            commit_lsn,
        }
    }

    /**
     * Load `tx_commit.log` on database open, truncating any torn trailing record left by
     * a crash mid-append, and return the set of durably committed transaction IDs.
     *
     * # Errors
     *
     * Returns `FORMAT_ERROR` if `tx_commit.log` starts with an invalid header, or
     * `IO_ERROR` if reading or truncating the file fails.
     */
    pub fn recover(&self, files: &dyn FileStore) -> Result<HashSet<u64>> {
        let mut state = self
            .log_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.recovered.load(Ordering::Acquire) {
            return Ok(self.committed_set());
        }
        let mut set = HashSet::new();
        let mut in_doubt_map = BTreeMap::new();
        let mut max_id = 0u64;
        if files.exists(TX_COMMIT_LOG_PATH)? {
            let file = files.open(TX_COMMIT_LOG_PATH)?;
            let len = file.len()? as usize;
            let mut bytes = vec![0u8; len];
            if len > 0 {
                file.read_exact_at(&mut bytes, 0)?;
            }
            if bytes.is_empty() {
                state.offset = 0;
                state.initialized = false;
            } else if bytes.len() < MAGIC.len() && MAGIC.starts_with(&bytes) {
                // Torn initial header written before any transaction ever committed; truncate cleanly.
                file.set_len(0)?;
                file.sync()?;
                state.offset = 0;
                state.initialized = false;
            } else {
                if bytes.len() < MAGIC.len() || &bytes[..MAGIC.len()] != MAGIC {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "tx_commit.log has an invalid header",
                    ));
                }
                let mut pos = MAGIC.len();
                while let Some(rec) = bytes
                    .get(pos..pos + RECORD_LEN)
                    .and_then(|s| <[u8; RECORD_LEN]>::try_from(s).ok())
                {
                    let expected_crc = crc32c::crc32c(&rec[..25]);
                    let stored_crc = u32::from_le_bytes([rec[25], rec[26], rec[27], rec[28]]);
                    if expected_crc != stored_crc {
                        break;
                    }
                    let tx_id = u64::from_le_bytes([
                        rec[0], rec[1], rec[2], rec[3], rec[4], rec[5], rec[6], rec[7],
                    ]);
                    let flags = rec[8];
                    let gtx_id = u128::from_le_bytes([
                        rec[9], rec[10], rec[11], rec[12], rec[13], rec[14], rec[15], rec[16],
                        rec[17], rec[18], rec[19], rec[20], rec[21], rec[22], rec[23], rec[24],
                    ]);
                    if tx_id != 0 {
                        max_id = max_id.max(tx_id);
                        match flags {
                            FLAG_COMMITTED => {
                                set.insert(tx_id);
                                if gtx_id != 0 {
                                    in_doubt_map.remove(&gtx_id);
                                } else {
                                    in_doubt_map.retain(|_, local| *local != tx_id);
                                }
                            }
                            FLAG_PREPARED_DTX if gtx_id != 0 => {
                                if !set.contains(&tx_id) {
                                    in_doubt_map.insert(gtx_id, tx_id);
                                }
                            }
                            FLAG_ABORTED_DTX => {
                                if gtx_id != 0 {
                                    in_doubt_map.remove(&gtx_id);
                                } else {
                                    in_doubt_map.retain(|_, local| *local != tx_id);
                                }
                            }
                            _ => {}
                        }
                    }
                    pos += RECORD_LEN;
                }
                if pos < bytes.len() {
                    // Truncate torn tail record written before a crash.
                    file.set_len(pos as u64)?;
                    file.sync()?;
                }
                state.offset = pos as u64;
                state.initialized = true;
            }
        }
        {
            let mut committed = self
                .committed
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            committed.extend(set.iter().copied());
        }
        {
            let mut in_doubt = self
                .in_doubt
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut by_local = self
                .in_doubt_by_local
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            in_doubt.clear();
            by_local.clear();
            for (gtx_id, local_tx_id) in in_doubt_map {
                in_doubt.insert(gtx_id, local_tx_id);
                by_local.insert(local_tx_id);
            }
        }
        if max_id >= self.next_tx_id.load(Ordering::Acquire) {
            self.next_tx_id.store(max_id + 1, Ordering::Release);
        }
        self.recovered.store(true, Ordering::Release);
        Ok(set)
    }

    /** Append one CRC32C-checked record `(tx_id, flag, gtx_id)` to `tx_commit.log`. */
    fn append_record(
        &self,
        files: &dyn FileStore,
        tx_id: u64,
        flag: u8,
        gtx_id: u128,
        sync: bool,
    ) -> Result<()> {
        let mut state = self
            .log_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let file = if !state.initialized {
            if files.exists(TX_COMMIT_LOG_PATH)? {
                let f = files.open(TX_COMMIT_LOG_PATH)?;
                let len = f.len()?;
                if len == 0 {
                    f.write_all_at(MAGIC, 0)?;
                    state.offset = MAGIC.len() as u64;
                } else {
                    state.offset = len;
                }
                state.initialized = true;
                f
            } else {
                let f = files.create(TX_COMMIT_LOG_PATH)?;
                f.write_all_at(MAGIC, 0)?;
                state.offset = MAGIC.len() as u64;
                state.initialized = true;
                state.needs_dir_sync = true;
                f
            }
        } else {
            files.open(TX_COMMIT_LOG_PATH)?
        };

        let mut rec = [0u8; RECORD_LEN];
        rec[..8].copy_from_slice(&tx_id.to_le_bytes());
        rec[8] = flag;
        rec[9..25].copy_from_slice(&gtx_id.to_le_bytes());
        let crc = crc32c::crc32c(&rec[..25]);
        rec[25..29].copy_from_slice(&crc.to_le_bytes());

        let prev_offset = state.offset;
        if let Err(err) = file.write_all_at(&rec, prev_offset) {
            let _ = file.set_len(prev_offset);
            return Err(err);
        }
        if sync {
            if let Err(err) = file.sync() {
                // Best-effort rollback of the unsynced tail; if truncation fails, advance
                // `state.offset` so subsequent appends never overwrite an uncertain slot.
                if file.set_len(prev_offset).is_err() {
                    state.offset = prev_offset + RECORD_LEN as u64;
                }
                return Err(err);
            }
            // The record is now durably in the file; advance `state.offset` before syncing
            // the directory so a transient `sync_dir` failure never causes the next append
            // to overwrite this record at `prev_offset`.
            state.offset = prev_offset + RECORD_LEN as u64;
            if state.needs_dir_sync {
                files.sync_dir("")?;
                state.needs_dir_sync = false;
            }
        } else {
            state.offset = prev_offset + RECORD_LEN as u64;
        }
        Ok(())
    }

    /**
     * Durably append `Committed(tx_id)` to `tx_commit.log`.
     *
     * Once this returns `Ok(())`, `tx_id` is permanently committed across all engines.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if creating, writing, or syncing `tx_commit.log` fails.
     */
    pub fn record_committed(&self, files: &dyn FileStore, tx_id: u64, sync: bool) -> Result<()> {
        self.append_record(files, tx_id, FLAG_COMMITTED, 0, sync)?;
        self.committed
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tx_id);
        Ok(())
    }

    /**
     * Durably record that distributed transaction `gtx_id` (mapped to `tx_id`) completed
     * Phase 1 (`PREPARE`) on this shard and is now awaiting the global commit decision.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if creating, writing, or syncing `tx_commit.log` fails.
     */
    pub fn record_prepared_dtx(
        &self,
        files: &dyn FileStore,
        gtx_id: u128,
        tx_id: u64,
        sync: bool,
    ) -> Result<()> {
        self.append_record(files, tx_id, FLAG_PREPARED_DTX, gtx_id, sync)?;
        self.in_doubt
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(gtx_id, tx_id);
        self.in_doubt_by_local
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tx_id);
        Ok(())
    }

    /**
     * Durably record the final `Committed` or `Aborted` outcome for a prepared distributed
     * transaction `gtx_id` (`tx_id`) and clear it from the in-doubt set.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if writing or syncing `tx_commit.log` fails.
     */
    pub fn resolve_in_doubt_tx(
        &self,
        files: &dyn FileStore,
        gtx_id: u128,
        tx_id: u64,
        committed: bool,
        sync: bool,
    ) -> Result<()> {
        let flag = if committed {
            FLAG_COMMITTED
        } else {
            FLAG_ABORTED_DTX
        };
        self.append_record(files, tx_id, flag, gtx_id, sync)?;
        if committed {
            self.committed
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(tx_id);
        }
        self.in_doubt
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&gtx_id);
        self.in_doubt_by_local
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&tx_id);
        Ok(())
    }

    /** Snapshot of all prepared distributed transactions (`gtx_id -> local_tx_id`) still in doubt. */
    pub fn in_doubt_dtx(&self) -> BTreeMap<u128, u64> {
        self.in_doubt
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Whether local transaction `tx_id` is an unresolved prepared distributed transaction. */
    pub fn is_in_doubt_tx(&self, tx_id: u64) -> bool {
        self.in_doubt_by_local
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&tx_id)
    }

    /** Whether `tx_id` has passed the durable commit point. */
    pub fn is_committed(&self, tx_id: u64) -> bool {
        self.committed
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&tx_id)
    }

    /** Snapshot of all durably committed transaction IDs recorded in this log. */
    pub fn committed_set(&self) -> HashSet<u64> {
        self.committed
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemFiles;

    #[test]
    fn ctxlog02_prepared_dtx_roundtrip_and_reconcile() {
        let store = MemFiles::new();
        store.create_dir("").unwrap();
        let log = TxCommitLog::default();
        log.recover(&store).unwrap();

        let tx_commit = log.allocate_tx_id();
        let tx_abort = log.allocate_tx_id();
        let gtx_commit = 0x1111_2222_3333_4444_5555_6666_7777_8888u128;
        let gtx_abort = 0xAAAA_BBBB_CCCC_DDDD_EEEE_FFFF_0000_1111u128;

        log.record_prepared_dtx(&store, gtx_commit, tx_commit, false)
            .unwrap();
        log.record_prepared_dtx(&store, gtx_abort, tx_abort, false)
            .unwrap();

        // Append 5 trailing garbage bytes to simulate a torn tail record on crash.
        let file = store.open(TX_COMMIT_LOG_PATH).unwrap();
        let len = file.len().unwrap();
        file.write_all_at(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01], len)
            .unwrap();

        // Recover into a fresh TxCommitLog instance (simulating server restart).
        let recovered = TxCommitLog::default();
        let committed = recovered.recover(&store).unwrap();
        assert!(committed.is_empty());
        assert!(recovered.is_in_doubt_tx(tx_commit));
        assert!(recovered.is_in_doubt_tx(tx_abort));
        assert_eq!(recovered.in_doubt_dtx().get(&gtx_commit), Some(&tx_commit));
        assert_eq!(recovered.in_doubt_dtx().get(&gtx_abort), Some(&tx_abort));
        // Torn tail bytes were truncated.
        assert_eq!(
            store.open(TX_COMMIT_LOG_PATH).unwrap().len().unwrap() as usize,
            MAGIC.len() + 2 * RECORD_LEN
        );

        // Reconcile one as committed and one as aborted.
        recovered
            .resolve_in_doubt_tx(&store, gtx_commit, tx_commit, true, false)
            .unwrap();
        recovered
            .resolve_in_doubt_tx(&store, gtx_abort, tx_abort, false, false)
            .unwrap();
        assert!(recovered.is_committed(tx_commit));
        assert!(!recovered.is_committed(tx_abort));
        assert!(recovered.in_doubt_dtx().is_empty());

        // Re-recover again to verify resolved decisions persist cleanly.
        let final_log = TxCommitLog::default();
        let final_committed = final_log.recover(&store).unwrap();
        assert!(final_committed.contains(&tx_commit));
        assert!(!final_committed.contains(&tx_abort));
        assert!(final_log.in_doubt_dtx().is_empty());
    }

    #[test]
    fn sync_dir_failure_does_not_overwrite_synced_commit_record() {
        struct FailFirstSyncDir {
            inner: MemFiles,
            fail_next: AtomicBool,
        }

        impl FileStore for FailFirstSyncDir {
            fn open(&self, path: &str) -> Result<Box<dyn crate::StoreFile>> {
                self.inner.open(path)
            }
            fn open_read(&self, path: &str) -> Result<Arc<dyn crate::StoreFile>> {
                self.inner.open_read(path)
            }
            fn create(&self, path: &str) -> Result<Box<dyn crate::StoreFile>> {
                self.inner.create(path)
            }
            fn exists(&self, path: &str) -> Result<bool> {
                self.inner.exists(path)
            }
            fn is_dir(&self, path: &str) -> Result<bool> {
                self.inner.is_dir(path)
            }
            fn create_dir(&self, path: &str) -> Result<()> {
                self.inner.create_dir(path)
            }
            fn remove_file(&self, path: &str) -> Result<()> {
                self.inner.remove_file(path)
            }
            fn remove_dir(&self, path: &str) -> Result<()> {
                self.inner.remove_dir(path)
            }
            fn list(&self, path: &str) -> Result<Vec<String>> {
                self.inner.list(path)
            }
            fn rename(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename(from, to)
            }
            fn rename_new(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename_new(from, to)
            }
            fn hard_link(&self, from: &str, to: &str) -> Result<()> {
                self.inner.hard_link(from, to)
            }
            fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename_dir(from, to)
            }
            fn sync_dir(&self, path: &str) -> Result<()> {
                if self.fail_next.swap(false, Ordering::AcqRel) {
                    return Err(Error::new(ErrorCode::IoError, "injected sync_dir failure"));
                }
                self.inner.sync_dir(path)
            }
            fn snapshots(&self) -> &Arc<coordinator_snapshot::SnapshotPins> {
                self.inner.snapshots()
            }
            fn caches(&self) -> &Arc<crate::StoreCaches> {
                self.inner.caches()
            }
            fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
                self.inner.remove_after_readers(paths)
            }
        }

        let store = FailFirstSyncDir {
            inner: MemFiles::new(),
            fail_next: AtomicBool::new(true),
        };
        store.create_dir("").unwrap();
        let log = TxCommitLog::default();
        log.recover(&store).unwrap();

        let tx1 = log.allocate_tx_id();
        let tx2 = log.allocate_tx_id();
        let err = log.record_committed(&store, tx1, true).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);

        // Next commit must append after `tx1`'s already-synced record instead of overwriting it.
        log.record_committed(&store, tx2, true).unwrap();

        let recovered = TxCommitLog::default();
        let committed = recovered.recover(&store).unwrap();
        assert!(committed.contains(&tx1));
        assert!(committed.contains(&tx2));
        assert_eq!(
            store.open(TX_COMMIT_LOG_PATH).unwrap().len().unwrap() as usize,
            MAGIC.len() + 2 * RECORD_LEN
        );
    }
}
