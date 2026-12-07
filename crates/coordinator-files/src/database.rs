/*!
 * The server database directory, backed by segmented `data-N.cdb` container files
 * and protected by an exclusive OS lock on `data-1.cdb`.
 */

use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::container::{ContainerConfig, ContainerStore, format::DEFAULT_MAX_SEGMENT_SIZE};
use crate::{DirectoryLock, DiskSpace, FileStore, StoreCaches, StoreFile};

/** A locked database directory storing all metadata and table data inside `data-N.cdb` segments. */
#[derive(Debug)]
pub struct DatabaseDir {
    container: ContainerStore,
    lock: Arc<DirectoryLock>,
}

impl DatabaseDir {
    /**
     * Open or create a database in `path` using the default 1 GiB segment size.
     *
     * Sibling files such as `coordinator-db` or `config.xml`
     * may coexist in the same directory.
     *
     * # Errors
     *
     * * `IO_ERROR` - filesystem failure or missing parent directory.
     * * `FORMAT_ERROR` - `path` is not a directory, or `data-1.cdb` is corrupt/foreign.
     * * `DATABASE_IN_USE` - another process holds the lock on `data-1.cdb`.
     */
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_segment_size(path, DEFAULT_MAX_SEGMENT_SIZE)
    }

    /**
     * Open or create a database in `path`, rolling over to `data-2.cdb` and beyond
     * whenever a segment would exceed `max_segment_size` bytes.
     *
     * # Errors
     *
     * Same as [`open`](Self::open), plus `CONFIGURATION_ERROR` for an invalid segment size.
     */
    pub fn open_with_segment_size(path: &Path, max_segment_size: u64) -> Result<Self> {
        let config = ContainerConfig { max_segment_size };
        config.validate()?;
        match fs::metadata(path) {
            Ok(meta) if !meta.is_dir() => {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "Not a server data directory",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                fs::create_dir(path).map_err(|error| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("Cannot create data directory: {error}"),
                    )
                })?;
            }
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("Cannot open data directory: {error}"),
                ));
            }
        }
        let lock = DirectoryLock::acquire(path)?;
        let container = lock.open_container(config)?;
        container.create_dir("metadata")?;
        container.create_dir("store")?;
        container.create_dir("metadata_dropped")?;
        Ok(Self { container, lock })
    }

    pub fn recover_once(&self, repair: impl FnOnce() -> Result<()>) -> Result<()> {
        self.lock.recover_once(repair)
    }

    pub fn dir(&self) -> &Path {
        self.lock.dir()
    }

    /** Flush pending WAL records and compact into a clean superblock checkpoint. */
    pub fn flush_and_checkpoint(&self) -> Result<()> {
        self.container.flush_and_checkpoint()
    }

    /** Return the internal inode id of `path` when it exists as a file. */
    pub fn inode_id(&self, path: &str) -> Option<u64> {
        self.container.inode_id(path)
    }

    /** Return the `data-N.cdb` filenames currently belonging to this database in numeric order. */
    pub fn segment_files(&self) -> Result<Vec<String>> {
        self.container.segment_files()
    }
}

impl FileStore for DatabaseDir {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.container.open(path)
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        self.container.open_read(path)
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.container.create(path)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        self.container.exists(path)
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        self.container.is_dir(path)
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        self.container.create_dir(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        self.container.remove_file(path)
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        self.container.remove_dir(path)
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        self.container.list(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.container.rename(from, to)
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        self.container.rename_new(from, to)
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.container.hard_link(from, to)
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.container.rename_dir(from, to)
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        self.container.sync_dir(path)
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        self.container.space()
    }

    /** The pins of the process's lock: every connection to the database shares them. */
    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.container.snapshots()
    }

    /** The engines' state of the process's lock: every connection to the database shares it. */
    fn caches(&self) -> &Arc<StoreCaches> {
        self.container.caches()
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        self.container.remove_after_readers(paths)
    }
}
