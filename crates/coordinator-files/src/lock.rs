use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::StoreCaches;
use crate::container::{ContainerConfig, format::PRIMARY_DB_FILE};
use crate::database::DatabaseHub;

/** The name of the primary lock file (`system-head.cdb`) locked exclusively by the owning process. */
pub const LOCK_FILE_NAME: &str = PRIMARY_DB_FILE;

/**
 * The exclusive OS lock on a database directory's anchor file (`system-head.cdb`),
 * shared by every connection of the process that has the directory open.
 */
#[derive(Debug)]
pub struct DirectoryLock {
    /** The canonical path of the directory, its key in the registry. */
    dir: PathBuf,
    /** The open primary `system-head.cdb` file; the OS lock lives as long as it is held. */
    file: File,
    /**
     * Whether the process repaired the database since it took the lock (see
     * [`DirectoryLock::recover_once`]); its mutex makes later openers wait for the repair.
     */
    recovered: Mutex<bool>,
    /** Shared snapshot pins of this database across all connections in the process. */
    snapshots: Arc<SnapshotPins>,
    /** Shared engine caches of this database across all connections in the process. */
    caches: Arc<StoreCaches>,
    /** Shared multi-database container hub, initialized once on first `DatabaseDir::open`. */
    hub: Mutex<Option<Arc<DatabaseHub>>>,
}

/** The locks this process holds, by canonical directory path. */
type Registry = HashMap<PathBuf, Weak<DirectoryLock>>;

fn registry() -> MutexGuard<'static, Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

impl DirectoryLock {
    /**
     * Lock the database directory `dir` for this process via `system-head.cdb`, or share
     * the lock the process already holds on it. Creates `system-head.cdb` when missing.
     *
     * # Errors
     *
     * * `DATABASE_IN_USE` - another process holds the lock.
     * * `IO_ERROR` - `dir` does not exist, or `system-head.cdb` cannot be opened or locked.
     */
    pub fn acquire(dir: &Path) -> Result<Arc<DirectoryLock>> {
        let cannot_open = |e: std::io::Error| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot open database directory {}: {e}", dir.display()),
            )
        };
        let dir = dir.canonicalize().map_err(cannot_open)?;
        loop {
            let mut locks = registry();
            match locks.get(&dir) {
                Some(weak) => {
                    if let Some(lock) = weak.upgrade() {
                        if lock.is_current() {
                            return Ok(lock);
                        }
                        // The directory or anchor file was replaced: lock the new one.
                        let fresh = Arc::new(DirectoryLock::lock(dir.clone())?);
                        locks.insert(dir, Arc::downgrade(&fresh));
                        return Ok(fresh);
                    }
                    // The last holder is dropping it: wait for its `Drop` to unlock.
                    drop(locks);
                    std::thread::yield_now();
                }
                None => {
                    let lock = Arc::new(DirectoryLock::lock(dir.clone())?);
                    locks.insert(dir, Arc::downgrade(&lock));
                    return Ok(lock);
                }
            }
        }
    }

    /** The snapshot pins of the database shared by every connection in the process. */
    pub fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.snapshots
    }

    /** The engines' in-memory state of the database shared across the process. */
    pub fn caches(&self) -> &Arc<StoreCaches> {
        &self.caches
    }

    /**
     * Return the shared [`DatabaseHub`] of this locked directory, opening or
     * initializing `system-head.cdb` and all existing `<db>-head.cdb` containers
     * on the first call under this lock.
     */
    pub(crate) fn open_hub(&self, config: ContainerConfig) -> Result<Arc<DatabaseHub>> {
        let mut slot = self.hub.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(hub) = slot.as_ref() {
            return Ok(Arc::clone(hub));
        }
        let cloned = self.file.try_clone().map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot duplicate database file handle {}: {e}",
                    self.dir.join(PRIMARY_DB_FILE).display()
                ),
            )
        })?;
        let hub = Arc::new(DatabaseHub::open(
            self.dir.clone(),
            cloned,
            config,
            Arc::clone(&self.snapshots),
            Arc::clone(&self.caches),
        )?);
        *slot = Some(Arc::clone(&hub));
        Ok(hub)
    }

    /** Open and lock `dir/system-head.cdb`. */
    fn lock(dir: PathBuf) -> Result<DirectoryLock> {
        let path = dir.join(PRIMARY_DB_FILE);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| {
                Error::new(
                    ErrorCode::IoError,
                    format!("cannot open {}: {e}", path.display()),
                )
            })?;
        match file.try_lock() {
            Ok(()) => {
                // Sync both `dir` (for the newly created `system-head.cdb` entry) and its parent.
                let _ = File::open(&dir).and_then(|directory| directory.sync_all());
                if let Some(parent) = dir.parent()
                    && !parent.as_os_str().is_empty()
                {
                    let _ = File::open(parent).and_then(|directory| directory.sync_all());
                }
                Ok(DirectoryLock {
                    dir,
                    file,
                    recovered: Mutex::new(false),
                    snapshots: SnapshotPins::new(),
                    caches: Arc::default(),
                    hub: Mutex::new(None),
                })
            }
            Err(TryLockError::WouldBlock) => Err(Error::new(
                ErrorCode::DatabaseInUse,
                format!("database is in use by another process: {}", dir.display()),
            )),
            Err(TryLockError::Error(e)) => Err(Error::new(
                ErrorCode::IoError,
                format!("cannot lock {}: {e}", path.display()),
            )),
        }
    }

    /** The canonical path of the locked directory. */
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /** Run `repair` once per process lock lifetime; concurrent openers wait for completion. */
    pub fn recover_once(&self, repair: impl FnOnce() -> Result<()>) -> Result<()> {
        let mut recovered = self
            .recovered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !*recovered {
            repair()?;
            *recovered = true;
        }
        Ok(())
    }

    /** Whether the open locked anchor file is still the one at `dir/system-head.cdb`. */
    fn is_current(&self) -> bool {
        let on_disk = std::fs::metadata(self.dir.join(PRIMARY_DB_FILE));
        match (self.file.metadata(), on_disk) {
            (Ok(open), Ok(on_disk)) => (open.dev(), open.ino()) == (on_disk.dev(), on_disk.ino()),
            _ => false,
        }
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // Flush pending WAL records of every open database container while we still hold OS flock.
        let hub = self
            .hub
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(hub) = hub {
            hub.flush_all_on_close();
            drop(hub);
        }

        let mut locks = registry();
        let _ = self.file.unlock();
        if locks
            .get(&self.dir)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            locks.remove(&self.dir);
        }
    }
}
