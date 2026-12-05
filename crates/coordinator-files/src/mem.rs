/*!
 * [`MemFiles`], the [`FileStore`] in memory: the files of a file-based engine in a
 * `:memory:` database, in `TEMP`, and in tests.
 */

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::StoreCaches;
use crate::store::{self, FileStore, StoreFile, check_path, short_read};

/** The bytes of one in-memory file, shared by its open handles and the tree. */
type MemData = Arc<RwLock<Vec<u8>>>;

/**
 * A [`FileStore`] held in memory. It behaves as [`DiskFiles`](crate::DiskFiles) does,
 * down to the errors, so an engine tested over one works over the other: the root
 * exists only after the first [`create_dir`](FileStore::create_dir), a file needs its
 * directory, and an open file outlives the removal of its path.
 *
 * Clones share the same tree: the store of one in-memory database is cloned into each
 * table that uses it.
 *
 * # Examples
 *
 * ```
 * use coordinator_files::{FileStore, MemFiles};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let files = MemFiles::new();
 * files.create_dir("1")?;
 * let file = files.create("1/x")?;
 * files.remove_dir("1")?;
 * file.write_all_at(b"still open", 0)?; // the handle keeps its bytes
 * assert!(!files.exists("1/x")?);
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug, Clone, Default)]
pub struct MemFiles {
    tree: Arc<Mutex<MemTree>>,
    /** The snapshot pins of the in-memory database, shared by the store's clones. */
    snapshots: Arc<SnapshotPins>,
    /** The engines' caches of the in-memory database's files, shared by the store's clones. */
    caches: Arc<StoreCaches>,
}

/** The directories and files of a [`MemFiles`], by path. */
#[derive(Debug, Default)]
struct MemTree {
    /** Every directory, the root `""` included once it exists. */
    dirs: BTreeSet<String>,
    files: BTreeMap<String, MemData>,
}

impl MemFiles {
    /** An empty store; its root does not exist yet. */
    pub fn new() -> MemFiles {
        MemFiles::default()
    }

    /**
     * The tree, locked. A panic while the lock was held leaves the tree as consistent as
     * any single step does (each operation changes it in one step), so a poisoned lock
     * is taken over.
     */
    fn tree(&self) -> MutexGuard<'_, MemTree> {
        self.tree.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/** The directory that holds `path`: `""` for a path at the root. */
fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

/** An `IO_ERROR` for operation `op` on `path`, worded as the OS words the same case. */
fn io_error(op: &str, path: &str, reason: &str) -> Error {
    Error::new(ErrorCode::IoError, format!("cannot {op} {path}: {reason}"))
}

impl MemTree {
    fn is_dir(&self, path: &str) -> bool {
        self.dirs.contains(path)
    }

    /** Whether `path` lies inside the directory `dir` (at any depth). */
    fn inside(path: &str, dir: &str) -> bool {
        path.len() > dir.len() && path.starts_with(dir) && path.as_bytes()[dir.len()] == b'/'
    }

    /** Create the file `path`, empty, replacing one already there, and return its bytes. */
    fn create(&mut self, path: &str) -> Result<MemData> {
        if !self.is_dir(parent(path)) {
            return Err(io_error("create", path, "No such file or directory"));
        }
        if self.is_dir(path) {
            return Err(io_error("create", path, "Is a directory"));
        }
        let data = MemData::default();
        self.files.insert(path.to_owned(), Arc::clone(&data));
        Ok(data)
    }
}

impl FileStore for MemFiles {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let data = self
            .tree()
            .files
            .get(path)
            .cloned()
            .ok_or_else(|| io_error("open", path, "No such file or directory"))?;
        Ok(Box::new(MemFile {
            data,
            path: path.to_owned(),
        }))
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let data = self.tree().create(path)?;
        Ok(Box::new(MemFile {
            data,
            path: path.to_owned(),
        }))
    }

    fn exists(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        let tree = self.tree();
        Ok(tree.is_dir(path) || tree.files.contains_key(path))
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        Ok(self.tree().is_dir(path))
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        let mut tree = self.tree();
        // Every prefix of the path, the root first, must be a directory or become one.
        let mut prefixes = vec![""];
        prefixes.extend(path.match_indices('/').map(|(i, _)| &path[..i]));
        if !path.is_empty() {
            prefixes.push(path);
        }
        if let Some(file) = prefixes.iter().find(|p| tree.files.contains_key(**p)) {
            return Err(io_error(
                "create directory",
                path,
                &format!("{file} is a file"),
            ));
        }
        for prefix in prefixes {
            tree.dirs.insert(prefix.to_owned());
        }
        Ok(())
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        let mut tree = self.tree();
        if tree.is_dir(path) {
            return Err(io_error("remove", path, "Is a directory"));
        }
        tree.files.remove(path);
        Ok(())
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        let mut tree = self.tree();
        if tree.files.contains_key(path) {
            return Err(io_error("remove directory", path, "Not a directory"));
        }
        tree.dirs.retain(|d| d != path && !MemTree::inside(d, path));
        tree.files.retain(|f, _| !MemTree::inside(f, path));
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        check_path(path, true)?;
        let tree = self.tree();
        if tree.files.contains_key(path) {
            return Err(io_error("list", path, "Not a directory"));
        }
        if !tree.is_dir(path) {
            return Ok(Vec::new());
        }
        // A direct child is an entry whose parent is `path` (the root itself is no child).
        let child = |p: &&String| !p.is_empty() && parent(p) == path;
        let name = |p: &String| p.rsplit('/').next().unwrap_or(p).to_owned();
        let mut names: Vec<String> = tree
            .dirs
            .iter()
            .filter(child)
            .map(name)
            .chain(tree.files.keys().filter(child).map(name))
            .collect();
        names.sort_unstable();
        Ok(names)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let mut tree = self.tree();
        if !tree.files.contains_key(from) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        if !tree.is_dir(parent(to)) || tree.is_dir(to) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        if let Some(data) = tree.files.remove(from) {
            tree.files.insert(to.to_owned(), data);
        }
        Ok(())
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let mut tree = self.tree();
        if !tree.files.contains_key(from) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        if tree.is_dir(to) || tree.files.contains_key(to) {
            return Err(io_error(
                "rename",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        if !tree.is_dir(parent(to)) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        if let Some(data) = tree.files.remove(from) {
            tree.files.insert(to.to_owned(), data);
        }
        Ok(())
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let mut tree = self.tree();
        let Some(data) = tree.files.get(from).cloned() else {
            return Err(io_error("hard link", from, "No such file or directory"));
        };
        if tree.is_dir(to) || tree.files.contains_key(to) {
            return Err(io_error(
                "hard link",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        if !tree.is_dir(parent(to)) {
            return Err(io_error("hard link", from, "No such file or directory"));
        }
        // The content is shared: both names hold the same `MemData`.
        tree.files.insert(to.to_owned(), data);
        Ok(())
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let mut tree = self.tree();
        if !tree.is_dir(from) {
            return Err(io_error("rename", from, "Not a directory"));
        }
        if tree.is_dir(to) || tree.files.contains_key(to) {
            return Err(io_error(
                "rename",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        if !tree.is_dir(parent(to)) || MemTree::inside(to, from) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        // Every entry at or below `from` moves to the same place below `to`, in one step
        // under the lock, so no reader of the tree sees half a move.
        let moved = |path: &str| format!("{to}{}", &path[from.len()..]);
        let dirs: Vec<String> = tree
            .dirs
            .iter()
            .filter(|d| *d == from || MemTree::inside(d, from))
            .cloned()
            .collect();
        for dir in dirs {
            tree.dirs.remove(&dir);
            tree.dirs.insert(moved(&dir));
        }
        let files: Vec<String> = tree
            .files
            .keys()
            .filter(|f| MemTree::inside(f, from))
            .cloned()
            .collect();
        for file in files {
            if let Some(data) = tree.files.remove(&file) {
                tree.files.insert(moved(&file), data);
            }
        }
        Ok(())
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        if self.tree().is_dir(path) {
            Ok(())
        } else {
            Err(io_error(
                "sync directory",
                path,
                "No such file or directory",
            ))
        }
    }

    fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.snapshots
    }

    fn caches(&self) -> &Arc<StoreCaches> {
        &self.caches
    }
    /** Nothing here outlives the process. */
    fn durable(&self) -> bool {
        false
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        store::remove_after_readers(self, paths)
    }
}

/** An open file of a [`MemFiles`] store. */
struct MemFile {
    data: MemData,
    /** The store path, for messages. */
    path: String,
}

impl MemFile {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Vec<u8>> {
        self.data.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Vec<u8>> {
        self.data.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/** `offset` as an index into memory, or `IO_ERROR` when memory cannot hold it. */
fn mem_offset(path: &str, offset: u64, len: usize) -> Result<(usize, usize)> {
    usize::try_from(offset)
        .ok()
        .and_then(|start| start.checked_add(len).map(|end| (start, end)))
        .ok_or_else(|| io_error("access", path, "File too large"))
}

impl StoreFile for MemFile {
    fn len(&self) -> Result<u64> {
        Ok(self.read().len() as u64)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read();
        match mem_offset(&self.path, offset, buf.len()) {
            Ok((start, end)) if end <= data.len() => {
                buf.copy_from_slice(&data[start..end]);
                Ok(())
            }
            _ => Err(short_read(&self.path, offset, buf.len(), data.len() as u64)),
        }
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        let (start, end) = mem_offset(&self.path, offset, data.len())?;
        let mut bytes = self.write();
        if bytes.len() < end {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(data);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<()> {
        let (len, _) = mem_offset(&self.path, len, 0)?;
        self.write().resize(len, 0);
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        Ok(())
    }
}
