/*!
 * [`DiskFiles`], the [`FileStore`] over a server data directory.
 */

use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::StoreCaches;
use crate::store::{self, DiskSpace, FileStore, StoreFile, check_path, short_read};

/**
 * A [`FileStore`] rooted at a directory of the file system. The root is created on the
 * first [`create_dir`](FileStore::create_dir), which also makes the root's entry in its
 * parent directory durable; until then it reads as empty.
 *
 * # Examples
 *
 * ```
 * use coordinator_files::{DiskFiles, FileStore};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let dir = std::env::temp_dir().join(format!("disk-files-doc-{}", std::process::id()));
 * let files = DiskFiles::new(dir.join("tables"));
 * assert!(files.list("")?.is_empty()); // no root yet
 * files.create_dir("1")?;
 * files.create("1/x")?.write_all_at(b"x", 0)?;
 * assert_eq!(files.list("1")?, ["x"]);
 * # std::fs::remove_dir_all(&dir).ok();
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug, Clone)]
pub struct DiskFiles {
    root: PathBuf,
    /** The snapshot pins of the database, shared by the store's clones. */
    snapshots: Arc<SnapshotPins>,
    /** The engines' caches of the database's files, shared by the store's clones. */
    caches: Arc<StoreCaches>,
}

impl DiskFiles {
    /**
     * A store rooted at `root`, which need not exist yet, with snapshot pins and caches of
     * its own. A database directory's store shares its database's instead
     * ([`DatabaseDir`](crate::DatabaseDir)).
     */
    pub fn new(root: impl Into<PathBuf>) -> DiskFiles {
        DiskFiles::sharing(root, SnapshotPins::new(), Arc::default())
    }

    /** A store rooted at `root` that shares the snapshot pins `snapshots` and the caches `caches`. */
    pub fn sharing(
        root: impl Into<PathBuf>,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> DiskFiles {
        DiskFiles {
            root: root.into(),
            snapshots,
            caches,
        }
    }

    /** The directory the store is rooted at. */
    pub fn root(&self) -> &Path {
        &self.root
    }

    /** The file-system path of the valid store path `path`. */
    fn full(&self, path: &str) -> PathBuf {
        if path.is_empty() {
            self.root.clone()
        } else {
            self.root.join(path)
        }
    }
}

/** An OS error of operation `op` on `path`, as `IO_ERROR` naming both. */
fn io_error(op: &str, path: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::IoError, format!("cannot {op} {path}: {error}"))
}

impl FileStore for DiskFiles {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.full(path))
            .map_err(|e| io_error("open", path, e))?;
        Ok(Box::new(DiskFile {
            file,
            path: path.to_owned(),
        }))
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        check_path(path, false)?;
        let file = OpenOptions::new()
            .read(true)
            .open(self.full(path))
            .map_err(|e| io_error("open", path, e))?;
        Ok(Arc::new(DiskFile {
            file,
            path: path.to_owned(),
        }))
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(self.full(path))
            .map_err(|e| io_error("create", path, e))?;
        Ok(Box::new(DiskFile {
            file,
            path: path.to_owned(),
        }))
    }

    fn exists(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        self.full(path)
            .try_exists()
            .map_err(|e| io_error("inspect", path, e))
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        match fs::metadata(self.full(path)) {
            Ok(meta) => Ok(meta.is_dir()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_error("inspect", path, e)),
        }
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        // The root's entry in its parent belongs to no store path a caller could sync, so
        // the directory that creates the root makes that entry durable here.
        let creates_root = !self.root.is_dir();
        fs::create_dir_all(self.full(path)).map_err(|e| io_error("create directory", path, e))?;
        if creates_root && let Some(parent) = self.root.parent() {
            let sync_target = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            File::open(sync_target)
                .and_then(|dir| dir.sync_all())
                .map_err(|e| io_error("sync directory", &sync_target.display().to_string(), e))?;
        }
        Ok(())
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        match fs::remove_file(self.full(path)) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(io_error("remove", path, e)),
            _ => Ok(()),
        }
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        match fs::remove_dir_all(self.full(path)) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(io_error("remove directory", path, e)),
            _ => Ok(()),
        }
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        check_path(path, true)?;
        let entries = match fs::read_dir(self.full(path)) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io_error("list", path, e)),
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| io_error("list", path, e))?;
            // A name that is not UTF-8 was not written by an engine (they build their
            // names from numbers and ASCII), so it is not one of the store's entries.
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        names.sort_unstable();
        Ok(names)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        fs::rename(self.full(from), self.full(to)).map_err(|e| io_error("rename", from, e))
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        // A hard link fails with `File exists` atomically, where a check before `rename(2)`
        // would race; removing the old name then completes the move. If removing `from` fails,
        // unlink the newly created `to` so callers never see a half-published target after `Err`.
        let from_full = self.full(from);
        let to_full = self.full(to);
        fs::hard_link(&from_full, &to_full).map_err(|e| io_error("rename", from, e))?;
        if let Err(e) = fs::remove_file(&from_full) {
            let _ = fs::remove_file(&to_full);
            return Err(io_error("rename", from, e));
        }
        Ok(())
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        fs::hard_link(self.full(from), self.full(to)).map_err(|e| io_error("hard link", from, e))
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        // `rename(2)` would replace an empty directory at `to` and accept a file at `from`;
        // the contract refuses both, so the store behaves as `MemFiles` does.
        if !self.full(from).is_dir() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from}: Not a directory"),
            ));
        }
        if self.full(to).symlink_metadata().is_ok() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from} to {to}: File exists"),
            ));
        }
        fs::rename(self.full(from), self.full(to)).map_err(|e| io_error("rename", from, e))
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        File::open(self.full(path))
            .and_then(|dir| dir.sync_all())
            .map_err(|e| io_error("sync directory", path, e))
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        let path = CString::new(self.root.as_os_str().as_bytes()).map_err(|_| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot inspect disk space {}: path contains a NUL byte",
                    self.root.display()
                ),
            )
        })?;
        // SAFETY: The C `statvfs` structure contains only POD fields, so zeroing is valid.
        let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `path` is NUL-terminated and `stats` is a valid writable `libc::statvfs`.
        let rc = unsafe { libc::statvfs(path.as_ptr(), &mut stats) };
        if rc != 0 {
            return Err(io_error(
                "inspect disk space",
                &self.root.display().to_string(),
                std::io::Error::last_os_error(),
            ));
        }
        let fragment = if stats.f_frsize > 0 {
            stats.f_frsize as u64
        } else {
            stats.f_bsize as u64
        };
        Ok(Some(DiskSpace {
            free: (stats.f_bavail as u64).saturating_mul(fragment),
            total: (stats.f_blocks as u64).saturating_mul(fragment),
        }))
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

/** An open file of a [`DiskFiles`] store. */
struct DiskFile {
    file: File,
    /** The store path, for messages. */
    path: String,
}

impl StoreFile for DiskFile {
    fn len(&self) -> Result<u64> {
        Ok(self
            .file
            .metadata()
            .map_err(|e| io_error("inspect", &self.path, e))?
            .len())
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        match self.file.read_exact_at(buf, offset) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                Err(short_read(&self.path, offset, buf.len(), self.len()?))
            }
            Err(e) => Err(io_error("read", &self.path, e)),
        }
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.file
            .read_at(buf, offset)
            .map_err(|e| io_error("read", &self.path, e))
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.file
            .write_all_at(data, offset)
            .map_err(|e| io_error("write", &self.path, e))
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.file
            .set_len(len)
            .map_err(|e| io_error("resize", &self.path, e))
    }

    fn sync(&self) -> Result<()> {
        self.file
            .sync_all()
            .map_err(|e| io_error("sync", &self.path, e))
    }
}
