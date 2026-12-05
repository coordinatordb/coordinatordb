/*! The server data directory, protected by its process-wide LOCK. */
use crate::{
    DirectoryLock, DiskFiles, DiskSpace, FileStore, LOCK_FILE_NAME, StoreCaches, StoreFile,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
/** A server directory and its root-relative metadata and table files. */
#[derive(Debug)]
pub struct DatabaseDir {
    files: DiskFiles,
    lock: Arc<DirectoryLock>,
}
impl DatabaseDir {
    /** Open or create a server directory. Its LOCK and caches are shared by this process.
     * # Errors
     * IO_ERROR for filesystem failures, FORMAT_ERROR for unrelated data, DATABASE_IN_USE
     * when another process holds the directory.
     */
    pub fn open(path: &Path) -> Result<Self> {
        match fs::metadata(path) {
            Ok(meta) if !meta.is_dir() => {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "Not a server data directory",
                ));
            }
            Ok(_) => {
                let io = |error| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("Cannot read data directory: {error}"),
                    )
                };
                if !path.join("metadata").is_dir() {
                    for entry in fs::read_dir(path).map_err(io)? {
                        if entry.map_err(io)?.file_name() != LOCK_FILE_NAME {
                            return Err(Error::new(
                                ErrorCode::FormatError,
                                "Not a valid server data directory",
                            ));
                        }
                    }
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                fs::create_dir(path).map_err(|error| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("Cannot create data directory: {error}"),
                    )
                })?
            }
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("Cannot open data directory: {error}"),
                ));
            }
        }
        let lock = DirectoryLock::acquire(path)?;
        let files = DiskFiles::sharing(
            lock.dir().to_path_buf(),
            Arc::clone(lock.snapshots()),
            Arc::clone(lock.caches()),
        );
        files.create_dir("metadata")?;
        files.create_dir("store")?;
        files.create_dir("metadata_dropped")?;
        Ok(Self { files, lock })
    }
    pub fn recover_once(&self, repair: impl FnOnce() -> Result<()>) -> Result<()> {
        self.lock.recover_once(repair)
    }
    pub fn dir(&self) -> &Path {
        self.lock.dir()
    }
}
impl FileStore for DatabaseDir {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.files.open(path)
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        self.files.open_read(path)
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.files.create(path)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        self.files.exists(path)
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        self.files.is_dir(path)
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        self.files.create_dir(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        self.files.remove_file(path)
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        self.files.remove_dir(path)
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        self.files.list(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.files.rename(from, to)
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        self.files.rename_new(from, to)
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.files.hard_link(from, to)
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.files.rename_dir(from, to)
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        self.files.sync_dir(path)
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        self.files.space()
    }

    /** The pins of the process's lock: every connection to the database shares them. */
    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.files.snapshots()
    }

    /** The engines' state of the process's lock: every connection to the database shares it. */
    fn caches(&self) -> &Arc<StoreCaches> {
        self.files.caches()
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        self.files.remove_after_readers(paths)
    }
}
