/*!
 * Engine-neutral transaction coordination types: [`ActiveTxRecord`], [`TxRegistry`],
 * [`PreparedEngineTx`], and an `Arc`-owned mutex guard ([`OwnedLock`]) used to hold
 * engine commit locks cleanly across two-phase commit steps.
 */

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use coordinator_files::FileStore;
use coordinator_types::Result;

/** Snapshot of one active SQL transaction exposed through `system.transactions`. */
#[derive(Debug, Clone)]
pub struct ActiveTxRecord {
    pub tx_id: u64,
    pub user: String,
    pub database: String,
    /** `"Active"` or `"Aborted"`. */
    pub state: &'static str,
    /** `"ReadWrite"` or `"ReadOnly"`. */
    pub mode: &'static str,
    /** Unix timestamp in nanoseconds when `BEGIN` ran. */
    pub started_at_ns: u64,
    /** Global MVCC `visible_lsn` captured when the transaction started. */
    pub snapshot_lsn: u64,
    /** Current savepoint nesting depth. */
    pub savepoints: u64,
    /** Number of distinct tables modified so far in this transaction. */
    pub tables_modified: u64,
}

/** Process-wide registry of live transactions attached to one database's [`FileStore::caches`]. */
#[derive(Default)]
pub struct TxRegistry {
    active: Mutex<BTreeMap<u64, ActiveTxRecord>>,
}

impl TxRegistry {
    /** Fetch or initialize the shared [`TxRegistry`] for `files`. */
    pub fn of(files: &dyn FileStore) -> Arc<Self> {
        files.caches().get::<Self>()
    }

    /** Register a newly started transaction. */
    pub fn register(&self, record: ActiveTxRecord) {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(record.tx_id, record);
    }

    /** Mutate metadata of an active transaction in place. */
    pub fn update(&self, tx_id: u64, f: impl FnOnce(&mut ActiveTxRecord)) {
        if let Some(record) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&tx_id)
        {
            f(record);
        }
    }

    /** Remove a committed or rolled-back transaction. */
    pub fn unregister(&self, tx_id: u64) {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&tx_id);
    }

    /** Return a point-in-time snapshot of all currently open transactions ordered by `tx_id`. */
    pub fn snapshot(&self) -> Vec<ActiveTxRecord> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/**
 * Prepared changes of one storage engine participating in a transaction's 3-phase commit.
 *
 * Implementations may hold engine-level commit locks from Phase 1 through Phase 3 so no
 * concurrent writer can observe or race with the prepared commit sequence before RAM swap.
 */
pub trait PreparedEngineTx: Send {
    /**
     * Phase 3a (infallible, pure RAM, under `TxCommitLog::begin_ram_publish`):
     * switch in-memory table versions/snapshots to `commit_lsn`.
     */
    fn publish_ram(&mut self, commit_lsn: u64);

    /**
     * Phase 3b (after RAM swap): remove temporary intent files, emit deferred replication
     * entries, release commit locks, and return table UUIDs needing background maintenance.
     */
    fn finish_commit(self: Box<Self>, files: &dyn FileStore) -> Result<Vec<u128>>;

    /**
     * Roll back Phase 1 artifacts and release commit locks when preparation or the commit
     * point failed before `TxCommitLog::record_committed` succeeded.
     */
    fn abort(self: Box<Self>, files: &dyn FileStore);
}

/**
 * A simple non-reentrant mutex whose guard owns an `Arc<OwnedLock>` (`'static`), allowing
 * [`PreparedEngineTx`] implementations to hold commit locks cleanly across 2PC phases.
 */
#[derive(Default)]
pub struct OwnedLock {
    held: Mutex<bool>,
    free: Condvar,
}

/** RAII guard releasing an [`OwnedLock`] on drop. */
pub struct OwnedLockGuard {
    lock: Arc<OwnedLock>,
}

impl OwnedLock {
    /** Create an unlocked [`OwnedLock`]. */
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /** Acquire the lock, blocking until any previous holder releases it. */
    pub fn lock(self: &Arc<Self>) -> OwnedLockGuard {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        while *held {
            held = self.free.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        *held = true;
        OwnedLockGuard {
            lock: Arc::clone(self),
        }
    }

    /**
     * Acquire the lock within `timeout`, returning `None` if another holder keeps it past
     * the deadline. Used by distributed 2PC `PREPARE` to break cross-shard lock cycles.
     */
    pub fn lock_timeout(self: &Arc<Self>, timeout: std::time::Duration) -> Option<OwnedLockGuard> {
        let deadline = std::time::Instant::now().checked_add(timeout);
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        while *held {
            if let Some(deadline) = deadline {
                let remaining = deadline.checked_duration_since(std::time::Instant::now())?;
                let (guard, wait_res) = self
                    .free
                    .wait_timeout(held, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                held = guard;
                if *held && wait_res.timed_out() {
                    return None;
                }
            } else {
                held = self.free.wait(held).unwrap_or_else(PoisonError::into_inner);
            }
        }
        *held = true;
        Some(OwnedLockGuard {
            lock: Arc::clone(self),
        })
    }
}

impl Drop for OwnedLockGuard {
    fn drop(&mut self) {
        let mut held = self
            .lock
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *held = false;
        self.lock.free.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_lock_timeout_handles_duration_max_without_panicking() {
        let lock = OwnedLock::new();
        let guard = lock.lock_timeout(std::time::Duration::MAX);
        assert!(guard.is_some());
        drop(guard);
        let guard2 = lock.lock_timeout(std::time::Duration::from_millis(u64::MAX));
        assert!(guard2.is_some());
    }
}
