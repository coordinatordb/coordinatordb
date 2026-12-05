use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::StoreCaches;

/** The name of the lock file in a database directory. */
pub const LOCK_FILE_NAME: &str = "LOCK";

/**
 * The exclusive lock on a database directory's `LOCK` file, shared by every connection
 * of the process that has the database open.
 *
 * # Examples
 *
 * ```
 * use coordinator_files::DirectoryLock;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let dir = std::env::temp_dir().join(format!("lock-doc-{}", std::process::id()));
 * std::fs::create_dir_all(&dir).unwrap();
 * let first = DirectoryLock::acquire(&dir)?;
 * let second = DirectoryLock::acquire(&dir)?; // the same process shares it
 * assert!(std::sync::Arc::ptr_eq(&first, &second));
 * # drop((first, second));
 * # std::fs::remove_dir_all(&dir).ok();
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug)]
pub struct DirectoryLock {
    /** The canonical path of the directory, its key in the registry. */
    dir: PathBuf,
    /** The open `LOCK` file; the OS lock lives as long as it is open. */
    file: File,
    /**
     * Whether the process repaired the database since it took the lock (see
     * [`DirectoryLock::recover_once`]); its mutex makes later openers wait for the repair.
     */
    recovered: Mutex<bool>,
    /**
     * The database's snapshot pins, shared by every connection of the process: what a
     * publication stops naming is removed only once the statements that
     * began before it have ended (see `FileStore::snapshots`).
     */
    snapshots: Arc<SnapshotPins>,
    /**
     * The engines' in-memory caches of the database's files, shared by every connection
     * of the process (see `FileStore::caches`): a database opened again after its last
     * connection is gone, or a directory replaced under the same path, starts with none.
     */
    caches: Arc<StoreCaches>,
}

/** The locks this process holds, by canonical directory path. */
type Registry = HashMap<PathBuf, Weak<DirectoryLock>>;

fn registry() -> MutexGuard<'static, Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    // The registry is changed in single inserts and removes, so a panic elsewhere cannot
    // leave it half-updated: a poisoned lock is taken over.
    REGISTRY
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

impl DirectoryLock {
    /**
     * Lock the database directory `dir` for this process, or share the lock the process
     * already holds on it. Creates the `LOCK` file when missing.
     *
     * # Arguments
     *
     * * `dir` - The database directory; it must exist.
     *
     * # Returns
     *
     * The process's lock on `dir`. It is released when the last clone is dropped.
     *
     * # Errors
     *
     * * `DATABASE_IN_USE` - another process holds the lock.
     * * `IO_ERROR` - `dir` does not exist, or the `LOCK` file cannot be opened or locked.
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
                        // The directory was replaced: lock the new one's `LOCK` file.
                        let fresh = Arc::new(DirectoryLock::lock(dir.clone())?);
                        locks.insert(dir, Arc::downgrade(&fresh));
                        return Ok(fresh);
                    }
                    // The last holder is dropping it: its `Drop` releases the OS lock and
                    // removes this entry under the registry mutex, so wait for that rather
                    // than fail on the lock it still holds.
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

    /**
     * The snapshot pins of the database: one set per database directory in the process,
     * so every connection that has the database open pins and retires in the same set.
     */
    pub fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.snapshots
    }

    /**
     * The engines' in-memory state of the database ([`StoreCaches`]): one set per database
     * directory in the process.
     */
    pub fn caches(&self) -> &Arc<StoreCaches> {
        &self.caches
    }

    /** Open and lock `dir/LOCK`. */
    fn lock(dir: PathBuf) -> Result<DirectoryLock> {
        let path = dir.join(LOCK_FILE_NAME);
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
                // DatabaseDir creates this directory before locking it. Persist its entry
                // here, once per physical lock, before any shared opener publishes data.
                if let Some(parent) = dir.parent() {
                    File::open(parent)
                        .and_then(|directory| directory.sync_all())
                        .map_err(|error| {
                            Error::new(
                                ErrorCode::IoError,
                                format!(
                                    "cannot sync data directory parent {}: {error}",
                                    parent.display()
                                ),
                            )
                        })?;
                }
                Ok(DirectoryLock {
                    dir,
                    file,
                    recovered: Mutex::new(false),
                    snapshots: SnapshotPins::new(),
                    caches: Arc::default(),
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

    /**
     * Run `repair` unless it already succeeded under this lock: the first opener of the
     * database in the process repairs what a crashed process left (a table engine's
     * half-written files), and every later opener skips it. While one opener repairs, the
     * others wait here, so no connection of the process uses the database before it is
     * repaired; a failed repair is tried again by the next opener.
     *
     * The lock is the process's, so the repair runs again only after every connection let
     * go of the database and one opened it anew, when another process may have written it.
     *
     * # Errors
     *
     * The error of `repair`.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::DirectoryLock;
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let dir = std::env::temp_dir().join(format!("recover-doc-{}", std::process::id()));
     * std::fs::create_dir_all(&dir).unwrap();
     * let lock = DirectoryLock::acquire(&dir)?;
     * let mut runs = 0;
     * lock.recover_once(|| { runs += 1; Ok(()) })?;
     * lock.recover_once(|| { runs += 1; Ok(()) })?; // already repaired
     * assert_eq!(runs, 1);
     * # drop(lock);
     * # std::fs::remove_dir_all(&dir).ok();
     * # Ok(())
     * # }
     * ```
     */
    pub fn recover_once(&self, repair: impl FnOnce() -> Result<()>) -> Result<()> {
        // A panic in an earlier repair left the flag false: the next opener repairs again.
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

    /**
     * Whether the open `LOCK` file is still the one at the directory's path (same device
     * and inode); false once the directory or the file was removed or replaced.
     */
    fn is_current(&self) -> bool {
        let on_disk = std::fs::metadata(self.dir.join(LOCK_FILE_NAME));
        match (self.file.metadata(), on_disk) {
            (Ok(open), Ok(on_disk)) => (open.dev(), open.ino()) == (on_disk.dev(), on_disk.ino()),
            _ => false,
        }
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let mut locks = registry();
        // Release the OS lock before the entry goes, both under the registry mutex: an
        // `acquire` that finds no entry then always finds the file unlocked. Closing the
        // file releases it too; the explicit unlock only makes the order certain.
        let _ = self.file.unlock();
        // The entry may be a newer lock of a replaced directory, which stays.
        if locks
            .get(&self.dir)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            locks.remove(&self.dir);
        }
    }
}
