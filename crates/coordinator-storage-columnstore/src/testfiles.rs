/*!
 * [`LoggedFiles`]: a file store for the tests of this crate that logs what makes a write durable
 * or gives it its name, and fails the operations a test names.
 */

use std::sync::{Arc, Mutex};

use coordinator_files::{FileStore, MemFiles, StoreCaches, StoreFile};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

/** What reached the disk, in order: `sync <file>`, `sync_dir <dir>`, `rename <from> <to>`. */
type Events = Arc<Mutex<Vec<String>>>;

/**
 * A store over [`MemFiles`]. An operation described by `<op> <path>` (`open store/000/00000000-0000-0000-0000-000000000007/meta`, `rename
 * store/000/00000000-0000-0000-0000-000000000007/tmp_a store/000/00000000-0000-0000-0000-000000000007/all_1_1_0`, `sync_dir 7`, `remove_dir store/000/00000000-0000-0000-0000-000000000007/tmp_a`) fails with `IO_ERROR` when it starts
 * with what [`fail`](LoggedFiles::fail) was given, until [`heal`](LoggedFiles::heal).
 *
 * # Examples
 *
 * ```ignore
 * let files = LoggedFiles::default();
 * files.fail("sync_dir store/000/00000000-0000-0000-0000-000000000007");
 * assert!(files.sync_dir("store/000/00000000-0000-0000-0000-000000000007").is_err());
 * ```
 */
#[derive(Default)]
pub struct LoggedFiles {
    /** The store itself, for what a test does behind the faults. */
    pub inner: MemFiles,
    events: Events,
    fault: Mutex<Option<(String, bool)>>,
}

impl LoggedFiles {
    /** Fail the operations whose description starts with `operation`. */
    pub fn fail(&self, operation: &str) {
        *self.fault.lock().unwrap() = Some((operation.to_string(), false));
    }

    /** Fail only the operation with this complete description. */
    pub fn fail_exact(&self, operation: &str) {
        *self.fault.lock().unwrap() = Some((operation.to_string(), true));
    }

    /** Fail nothing any more. */
    pub fn heal(&self) {
        *self.fault.lock().unwrap() = None;
    }

    /** What was logged since the last call. */
    pub fn take_events(&self) -> Vec<String> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }

    /** `IO_ERROR` when `operation` is to fail. */
    fn check(&self, operation: String) -> Result<()> {
        match &*self.fault.lock().unwrap() {
            Some((fault, exact))
                if if *exact {
                    operation == *fault
                } else {
                    operation.starts_with(fault.as_str())
                } =>
            {
                Err(Error::new(
                    ErrorCode::IoError,
                    format!("{operation} failed"),
                ))
            }
            _ => Ok(()),
        }
    }

    fn wrap(&self, path: &str, inner: Box<dyn StoreFile>) -> Box<dyn StoreFile> {
        Box::new(LoggedFile {
            path: path.to_string(),
            inner,
            events: Arc::clone(&self.events),
        })
    }
}

/** A file of [`LoggedFiles`]. */
struct LoggedFile {
    path: String,
    inner: Box<dyn StoreFile>,
    events: Events,
}

impl StoreFile for LoggedFile {
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        self.inner.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.inner.write_all_at(data, offset)
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.inner.set_len(len)
    }

    fn sync(&self) -> Result<()> {
        self.events
            .lock()
            .unwrap()
            .push(format!("sync {}", self.path));
        self.inner.sync()
    }
}

impl FileStore for LoggedFiles {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.check(format!("open {path}"))?;
        Ok(self.wrap(path, self.inner.open(path)?))
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        Ok(self.wrap(path, self.inner.create(path)?))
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
        self.check(format!("remove_file {path}"))?;
        self.inner.remove_file(path)
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        self.check(format!("remove_dir {path}"))?;
        self.inner.remove_dir(path)
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        self.inner.list(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.inner.rename(from, to)
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        self.check(format!("rename {from} {to}"))?;
        self.inner.rename_new(from, to)
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.inner.hard_link(from, to)
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.check(format!("rename {from} {to}"))?;
        self.events
            .lock()
            .unwrap()
            .push(format!("rename {from} {to}"));
        self.inner.rename_dir(from, to)
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        self.check(format!("sync_dir {path}"))?;
        self.events.lock().unwrap().push(format!("sync_dir {path}"));
        self.inner.sync_dir(path)
    }

    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.inner.snapshots()
    }

    fn caches(&self) -> &Arc<StoreCaches> {
        self.inner.caches()
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        self.inner.remove_after_readers(paths)
    }
}
