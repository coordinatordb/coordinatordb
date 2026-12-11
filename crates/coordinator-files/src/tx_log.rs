/*!
 * Database-wide durable transaction commit log ([`TxCommitLog`]) and cross-table
 * MVCC snapshot visibility clock.
 *
 * A multi-engine or multi-table transaction prepares its physical artifacts in each
 * participant (`AtomicCatalog`, `MergeColumns`, `Memory`), then appends one CRC32C-checked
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

const MAGIC: &[u8; 8] = b"CTXLOG01";
const RECORD_LEN: usize = 13;
const FLAG_COMMITTED: u8 = 1;

/**
 * Shared per-database transaction commit log and global MVCC snapshot visibility clock.
 *
 * Stored once per database inside [`FileStore::caches`] and retrieved via
 * [`TxCommitLog::of`].
 */
pub struct TxCommitLog {
    next_tx_id: AtomicU64,
    visible_lsn: AtomicU64,
    ram_publish: Mutex<()>,
    active_snapshots: Mutex<BTreeMap<u64, u32>>,
    committed: RwLock<HashSet<u64>>,
    log_state: Mutex<LogState>,
    recovered: AtomicBool,
}

#[derive(Default)]
struct LogState {
    offset: u64,
    initialized: bool,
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
            } else {
                if bytes.len() < MAGIC.len() || &bytes[..MAGIC.len()] != MAGIC {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "tx_commit.log has an invalid header",
                    ));
                }
                let mut pos = MAGIC.len();
                while pos + RECORD_LEN <= bytes.len() {
                    let rec = &bytes[pos..pos + RECORD_LEN];
                    let expected_crc = crc32c::crc32c(&rec[..9]);
                    let stored_crc = u32::from_le_bytes(rec[9..13].try_into().unwrap());
                    if expected_crc != stored_crc {
                        break;
                    }
                    let tx_id = u64::from_le_bytes(rec[..8].try_into().unwrap());
                    let flags = rec[8];
                    if flags == FLAG_COMMITTED && tx_id != 0 {
                        set.insert(tx_id);
                        max_id = max_id.max(tx_id);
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
        if max_id >= self.next_tx_id.load(Ordering::Acquire) {
            self.next_tx_id.store(max_id + 1, Ordering::Release);
        }
        self.recovered.store(true, Ordering::Release);
        Ok(set)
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
        let mut state = self
            .log_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut created = false;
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
                created = true;
                f
            }
        } else {
            files.open(TX_COMMIT_LOG_PATH)?
        };

        let mut rec = [0u8; RECORD_LEN];
        rec[..8].copy_from_slice(&tx_id.to_le_bytes());
        rec[8] = FLAG_COMMITTED;
        let crc = crc32c::crc32c(&rec[..9]);
        rec[9..13].copy_from_slice(&crc.to_le_bytes());

        file.write_all_at(&rec, state.offset)?;
        if sync {
            file.sync()?;
            if created {
                files.sync_dir("")?;
            }
        }
        state.offset += RECORD_LEN as u64;
        self.committed
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tx_id);
        Ok(())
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
