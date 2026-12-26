/*!
 * Hierarchical virtual directory tree and inode table inside [`ContainerStore`](super::ContainerStore).
 *
 * Separating directory entries from inodes gives O(depth) `list` and `rename_dir`,
 * O(1) `hard_link`, and POSIX open-after-unlink lifetime via per-inode handle pins.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use coordinator_types::{Error, ErrorCode, Result};

use super::format::{CheckpointImage, CheckpointInode, FileExtent, PhysExtent};

/** One reserved extent owned by a live inode (`used_len <= reserved_len`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveExtent {
    pub logical_offset: u64,
    pub segment_id: u32,
    pub phys_offset: u64,
    /** Logical bytes covered by this extent (`<= reserved_len`). */
    pub used_len: u64,
    /** Physical bytes currently held in [`ExtentAllocator`](super::allocator::ExtentAllocator). */
    pub reserved_len: u64,
}

impl LiveExtent {
    pub fn as_file_extent(self) -> FileExtent {
        FileExtent {
            logical_offset: self.logical_offset,
            segment_id: self.segment_id,
            phys_offset: self.phys_offset,
            len: self.used_len,
        }
    }

    pub fn as_phys_extent(self) -> PhysExtent {
        PhysExtent {
            segment_id: self.segment_id,
            phys_offset: self.phys_offset,
            len: self.reserved_len,
        }
    }
}

/** Mutable payload metadata of one inode, protected by its own per-inode `RwLock`. */
#[derive(Debug, Default)]
pub struct InodeBody {
    pub len: u64,
    pub extents: Vec<LiveExtent>,
    /**
     * Extents detached by `set_len` while concurrent readers may still hold
     * lock-free snapshots (`ReadMode::Immutable`). Kept allocated until
     * `open_handles` reaches zero, then moved to `ContainerState::deferred_frees`.
     */
    pub retired_extents: Vec<PhysExtent>,
    /** Whether `len` or committed `extents` changed since the last WAL record. */
    pub wal_dirty: bool,
}

/** Shared handle to one virtual file inode. */
#[derive(Debug)]
pub struct Inode {
    pub id: u64,
    /** Whether this file's payload lives in `<db>-data-N.cdb` (`true`) or `<db>-head.cdb` (`false`). */
    pub is_data: bool,
    pub body: RwLock<InodeBody>,
    /** Active read + write handles keeping this inode's extents alive after unlink. */
    pub open_handles: AtomicU32,
    /** Active writable handles; when 0, `open_read` can take a lock-free snapshot. */
    pub write_handles: AtomicU32,
    /**
     * Monotonic epoch bumped whenever a write handle opens or truncates this inode,
     * preventing ABA races in `open_read`'s lock-free immutable snapshot check.
     */
    pub write_epoch: AtomicU64,
}

impl Inode {
    pub fn new(id: u64, len: u64, is_data: bool, extents: Vec<FileExtent>) -> Arc<Self> {
        let live = extents
            .into_iter()
            .map(|e| LiveExtent {
                logical_offset: e.logical_offset,
                segment_id: e.segment_id,
                phys_offset: e.phys_offset,
                used_len: e.len,
                reserved_len: e.len,
            })
            .collect();
        Arc::new(Self {
            id,
            is_data,
            body: RwLock::new(InodeBody {
                len,
                extents: live,
                retired_extents: Vec::new(),
                wal_dirty: false,
            }),
            open_handles: AtomicU32::new(0),
            write_handles: AtomicU32::new(0),
            write_epoch: AtomicU64::new(0),
        })
    }

    pub fn open_count(&self) -> u32 {
        self.open_handles.load(Ordering::Acquire)
    }

    pub fn write_count(&self) -> u32 {
        self.write_handles.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default)]
pub struct DirNode {
    pub files: BTreeMap<String, u64>,
    pub subdirs: BTreeMap<String, DirNode>,
}

#[derive(Debug)]
struct InodeSlot {
    inode: Arc<Inode>,
    refcount: u32,
}

/** In-memory directory hierarchy and inode registry of one container store. */
#[derive(Debug)]
pub struct FsTree {
    pub root_exists: bool,
    pub root: DirNode,
    inodes: HashMap<u64, InodeSlot>,
    pub next_inode_id: u64,
}

impl FsTree {
    pub fn new(root_exists: bool) -> Self {
        Self {
            root_exists,
            root: DirNode::default(),
            inodes: HashMap::new(),
            next_inode_id: 1,
        }
    }

    /** Reconstruct the in-memory tree from a decoded checkpoint image. */
    pub fn from_checkpoint(image: CheckpointImage) -> Result<Self> {
        let mut tree = Self::new(image.root_exists);
        tree.next_inode_id = image.next_inode_id.max(1);
        for inode in image.inodes {
            let id = inode.id;
            tree.inodes.insert(
                id,
                InodeSlot {
                    inode: Inode::new(id, inode.len, inode.is_data, inode.extents),
                    refcount: 0,
                },
            );
            if id >= tree.next_inode_id {
                tree.next_inode_id = id + 1;
            }
        }
        for dir in &image.dirs {
            tree.create_dir(dir)?;
        }
        for (path, inode_id) in image.files {
            if !tree.inodes.contains_key(&inode_id) {
                return Err(Error::format(format!(
                    "checkpoint path {path} references missing inode {inode_id}"
                )));
            }
            let (parent, name) = split_parent(&path);
            let dir = tree.dir_mut(parent).ok_or_else(|| {
                Error::format(format!("checkpoint file {path} is missing its directory"))
            })?;
            dir.files.insert(name.to_owned(), inode_id);
            tree.inodes
                .get_mut(&inode_id)
                .expect("checked above")
                .refcount += 1;
        }
        // Drop any unreferenced orphan inodes that could exist in a hand-crafted image.
        tree.inodes.retain(|_, slot| slot.refcount > 0);
        Ok(tree)
    }

    /** Produce a deterministic checkpoint snapshot of all reachable directories and inodes. */
    pub fn to_checkpoint(&self, segment_count: u32) -> CheckpointImage {
        let mut dirs = Vec::new();
        let mut files = Vec::new();
        if self.root_exists {
            collect_node(&self.root, String::new(), &mut dirs, &mut files);
        }
        let mut inodes: Vec<CheckpointInode> = self
            .inodes
            .values()
            .filter(|slot| slot.refcount > 0)
            .map(|slot| {
                let body = slot.inode.body.read().unwrap_or_else(|e| e.into_inner());
                CheckpointInode {
                    id: slot.inode.id,
                    len: body.len,
                    is_data: slot.inode.is_data,
                    extents: body
                        .extents
                        .iter()
                        .filter(|e| e.used_len > 0)
                        .map(|e| e.as_file_extent())
                        .collect(),
                }
            })
            .collect();
        inodes.sort_unstable_by_key(|i| i.id);
        CheckpointImage {
            next_inode_id: self.next_inode_id,
            segment_count,
            root_exists: self.root_exists,
            dirs,
            files,
            inodes,
        }
    }

    /** Collect every physical extent currently held by any live or open-unlinked inode. */
    pub fn all_live_extents(&self) -> Vec<PhysExtent> {
        let mut out = Vec::new();
        for slot in self.inodes.values() {
            let body = slot.inode.body.read().unwrap_or_else(|e| e.into_inner());
            for ext in &body.extents {
                if ext.reserved_len > 0 {
                    out.push(ext.as_phys_extent());
                }
            }
            out.extend(body.retired_extents.iter().copied());
        }
        out
    }

    pub fn get_inode(&self, inode_id: u64) -> Option<Arc<Inode>> {
        self.inodes.get(&inode_id).map(|s| Arc::clone(&s.inode))
    }

    pub fn lookup_file(&self, path: &str) -> Option<Arc<Inode>> {
        if !self.root_exists || path.is_empty() {
            return None;
        }
        let (parent, name) = split_parent(path);
        let dir = self.dir_ref(parent)?;
        let id = *dir.files.get(name)?;
        self.get_inode(id)
    }

    pub fn is_dir(&self, path: &str) -> bool {
        if !self.root_exists {
            return false;
        }
        if path.is_empty() {
            return true;
        }
        self.dir_ref(path).is_some()
    }

    pub fn exists(&self, path: &str) -> bool {
        if !self.root_exists {
            return false;
        }
        if path.is_empty() {
            return true;
        }
        let (parent, name) = split_parent(path);
        let Some(dir) = self.dir_ref(parent) else {
            return false;
        };
        dir.files.contains_key(name) || dir.subdirs.contains_key(name)
    }

    pub fn list(&self, path: &str) -> Result<Vec<String>> {
        if !self.root_exists {
            return Ok(Vec::new());
        }
        if !path.is_empty() && self.lookup_file(path).is_some() {
            return Err(io_error("list", path, "Not a directory"));
        }
        let Some(dir) = self.dir_ref(path) else {
            return Ok(Vec::new());
        };
        let mut names: Vec<String> = dir
            .subdirs
            .keys()
            .chain(dir.files.keys())
            .cloned()
            .collect();
        names.sort_unstable();
        Ok(names)
    }

    pub fn create_dir(&mut self, path: &str) -> Result<()> {
        self.root_exists = true;
        if path.is_empty() {
            return Ok(());
        }
        let mut node = &mut self.root;
        let mut prefix = String::new();
        for comp in path.split('/') {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(comp);
            if node.files.contains_key(comp) {
                return Err(io_error(
                    "create directory",
                    path,
                    &format!("{prefix} is a file"),
                ));
            }
            node = node.subdirs.entry(comp.to_owned()).or_default();
        }
        Ok(())
    }

    /**
     * Create or replace a file at `path` with a brand-new inode (using `explicit_id`
     * during WAL replay, or allocating the next id during normal execution).
     *
     * Returns `(new_inode, extents_to_free_from_replaced_inode)`.
     */
    pub fn create_file(
        &mut self,
        path: &str,
        explicit_id: Option<u64>,
        is_data: bool,
    ) -> Result<(Arc<Inode>, Vec<PhysExtent>)> {
        if !self.root_exists {
            return Err(io_error("create", path, "No such file or directory"));
        }
        let (parent, name) = split_parent(path);
        {
            let Some(dir) = self.dir_ref(parent) else {
                return Err(io_error("create", path, "No such file or directory"));
            };
            if dir.subdirs.contains_key(name) {
                return Err(io_error("create", path, "Is a directory"));
            }
        }
        let id = match explicit_id {
            Some(id) => {
                if id >= self.next_inode_id {
                    self.next_inode_id = id + 1;
                }
                id
            }
            None => {
                let id = self.next_inode_id;
                self.next_inode_id += 1;
                id
            }
        };
        let inode = Inode::new(id, 0, is_data, Vec::new());
        let replaced = self
            .dir_mut(parent)
            .expect("checked above")
            .files
            .insert(name.to_owned(), id);
        self.inodes.insert(
            id,
            InodeSlot {
                inode: Arc::clone(&inode),
                refcount: 1,
            },
        );
        let mut freed = Vec::new();
        if let Some(old_id) = replaced {
            self.dec_ref(old_id, &mut freed);
        }
        Ok((inode, freed))
    }

    /** Remove the file at `path` (idempotent). Returns extents ready to be freed immediately. */
    pub fn remove_file(&mut self, path: &str) -> Result<(bool, Vec<PhysExtent>)> {
        if !self.root_exists {
            return Ok((false, Vec::new()));
        }
        let (parent, name) = split_parent(path);
        let Some(dir) = self.dir_mut(parent) else {
            return Ok((false, Vec::new()));
        };
        if dir.subdirs.contains_key(name) {
            return Err(io_error("remove", path, "Is a directory"));
        }
        let mut freed = Vec::new();
        let removed = if let Some(id) = dir.files.remove(name) {
            self.dec_ref(id, &mut freed);
            true
        } else {
            false
        };
        Ok((removed, freed))
    }

    /** Remove the directory subtree at `path` (idempotent). Returns extents ready to be freed. */
    pub fn remove_dir(&mut self, path: &str) -> Result<(bool, Vec<PhysExtent>)> {
        if !self.root_exists {
            return Ok((false, Vec::new()));
        }
        let (parent, name) = split_parent(path);
        let Some(dir) = self.dir_mut(parent) else {
            return Ok((false, Vec::new()));
        };
        if dir.files.contains_key(name) {
            return Err(io_error("remove directory", path, "Not a directory"));
        }
        let Some(subtree) = dir.subdirs.remove(name) else {
            return Ok((false, Vec::new()));
        };
        let mut ids = Vec::new();
        collect_inode_ids(&subtree, &mut ids);
        let mut freed = Vec::new();
        for id in ids {
            self.dec_ref(id, &mut freed);
        }
        Ok((true, freed))
    }

    /** Atomically rename file `from` to `to`, replacing any existing file at `to`. */
    pub fn rename(&mut self, from: &str, to: &str) -> Result<Vec<PhysExtent>> {
        if !self.root_exists {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        let (from_parent, from_name) = split_parent(from);
        let (to_parent, to_name) = split_parent(to);
        if self
            .dir_ref(from_parent)
            .and_then(|d| d.files.get(from_name))
            .is_none()
        {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        let Some(to_dir) = self.dir_ref(to_parent) else {
            return Err(io_error("rename", from, "No such file or directory"));
        };
        if to_dir.subdirs.contains_key(to_name) {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        if from == to {
            return Ok(Vec::new());
        }
        let id = self
            .dir_mut(from_parent)
            .expect("checked above")
            .files
            .remove(from_name)
            .expect("checked above");
        let replaced = self
            .dir_mut(to_parent)
            .expect("checked above")
            .files
            .insert(to_name.to_owned(), id);
        let mut freed = Vec::new();
        if let Some(old_id) = replaced {
            self.dec_ref(old_id, &mut freed);
        }
        Ok(freed)
    }

    /** Atomically rename file `from` to `to`, failing if anything already exists at `to`. */
    pub fn rename_new(&mut self, from: &str, to: &str) -> Result<()> {
        if !self.root_exists {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        let (from_parent, from_name) = split_parent(from);
        let (to_parent, to_name) = split_parent(to);
        if self
            .dir_ref(from_parent)
            .and_then(|d| d.files.get(from_name))
            .is_none()
        {
            return Err(io_error("rename", from, "No such file or directory"));
        }
        let Some(to_dir) = self.dir_ref(to_parent) else {
            return Err(io_error("rename", from, "No such file or directory"));
        };
        if to_dir.files.contains_key(to_name) || to_dir.subdirs.contains_key(to_name) {
            return Err(io_error(
                "rename",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        let id = self
            .dir_mut(from_parent)
            .expect("checked above")
            .files
            .remove(from_name)
            .expect("checked above");
        self.dir_mut(to_parent)
            .expect("checked above")
            .files
            .insert(to_name.to_owned(), id);
        Ok(())
    }

    /** Create a second directory entry `to` referencing the exact same inode as `from`. */
    pub fn hard_link(&mut self, from: &str, to: &str) -> Result<()> {
        if !self.root_exists {
            return Err(io_error("hard link", from, "No such file or directory"));
        }
        let (from_parent, from_name) = split_parent(from);
        let (to_parent, to_name) = split_parent(to);
        let Some(&id) = self
            .dir_ref(from_parent)
            .and_then(|d| d.files.get(from_name))
        else {
            return Err(io_error("hard link", from, "No such file or directory"));
        };
        let Some(to_dir) = self.dir_ref(to_parent) else {
            return Err(io_error("hard link", from, "No such file or directory"));
        };
        if to_dir.files.contains_key(to_name) || to_dir.subdirs.contains_key(to_name) {
            return Err(io_error(
                "hard link",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        self.dir_mut(to_parent)
            .expect("checked above")
            .files
            .insert(to_name.to_owned(), id);
        self.inodes.get_mut(&id).expect("live inode").refcount += 1;
        Ok(())
    }

    /** Atomically move directory `from` to non-existent `to` in O(depth). */
    pub fn rename_dir(&mut self, from: &str, to: &str) -> Result<()> {
        if !self.root_exists {
            return Err(io_error("rename", from, "Not a directory"));
        }
        let (from_parent, from_name) = split_parent(from);
        let (to_parent, to_name) = split_parent(to);
        if self
            .dir_ref(from_parent)
            .and_then(|d| d.subdirs.get(from_name))
            .is_none()
        {
            return Err(io_error("rename", from, "Not a directory"));
        }
        // Prevent moving a directory inside itself.
        if to == from
            || (to.len() > from.len() && to.starts_with(from) && to.as_bytes()[from.len()] == b'/')
        {
            return Err(io_error(
                "rename",
                &format!("{from} to {to}"),
                "Invalid argument",
            ));
        }
        let Some(to_dir) = self.dir_ref(to_parent) else {
            return Err(io_error("rename", from, "No such file or directory"));
        };
        if to_dir.files.contains_key(to_name) || to_dir.subdirs.contains_key(to_name) {
            return Err(io_error(
                "rename",
                &format!("{from} to {to}"),
                "File exists",
            ));
        }
        let subtree = self
            .dir_mut(from_parent)
            .expect("checked above")
            .subdirs
            .remove(from_name)
            .expect("checked above");
        self.dir_mut(to_parent)
            .expect("checked above")
            .subdirs
            .insert(to_name.to_owned(), subtree);
        Ok(())
    }

    /**
     * Reclaim an unlinked inode once its last open handle drops.
     * Returns the physical extents that are now free.
     */
    pub fn reap_if_unlinked(&mut self, inode_id: u64) -> Vec<PhysExtent> {
        let should_remove = self
            .inodes
            .get(&inode_id)
            .is_some_and(|slot| slot.refcount == 0 && slot.inode.open_count() == 0);
        if !should_remove {
            return Vec::new();
        }
        let slot = self.inodes.remove(&inode_id).expect("checked above");
        let mut body = slot.inode.body.write().unwrap_or_else(|e| e.into_inner());
        let mut freed: Vec<PhysExtent> = body
            .extents
            .iter()
            .filter(|e| e.reserved_len > 0)
            .map(|e| e.as_phys_extent())
            .collect();
        freed.append(&mut body.retired_extents);
        freed
    }

    /** Apply a `SetFileData` WAL record during startup replay. */
    pub fn replay_set_file_data(&mut self, inode_id: u64, len: u64, extents: Vec<FileExtent>) {
        if let Some(slot) = self.inodes.get(&inode_id) {
            let mut body = slot.inode.body.write().unwrap_or_else(|e| e.into_inner());
            body.len = len;
            body.extents = extents
                .into_iter()
                .map(|e| LiveExtent {
                    logical_offset: e.logical_offset,
                    segment_id: e.segment_id,
                    phys_offset: e.phys_offset,
                    used_len: e.len,
                    reserved_len: e.len,
                })
                .collect();
            body.wal_dirty = false;
        }
    }

    fn dec_ref(&mut self, inode_id: u64, freed: &mut Vec<PhysExtent>) {
        let remove = if let Some(slot) = self.inodes.get_mut(&inode_id) {
            slot.refcount = slot.refcount.saturating_sub(1);
            slot.refcount == 0 && slot.inode.open_count() == 0
        } else {
            false
        };
        if remove && let Some(slot) = self.inodes.remove(&inode_id) {
            let mut body = slot.inode.body.write().unwrap_or_else(|e| e.into_inner());
            for ext in &body.extents {
                if ext.reserved_len > 0 {
                    freed.push(ext.as_phys_extent());
                }
            }
            freed.append(&mut body.retired_extents);
        }
    }

    fn dir_ref(&self, path: &str) -> Option<&DirNode> {
        if !self.root_exists {
            return None;
        }
        let mut node = &self.root;
        if path.is_empty() {
            return Some(node);
        }
        for comp in path.split('/') {
            node = node.subdirs.get(comp)?;
        }
        Some(node)
    }

    fn dir_mut(&mut self, path: &str) -> Option<&mut DirNode> {
        if !self.root_exists {
            return None;
        }
        let mut node = &mut self.root;
        if path.is_empty() {
            return Some(node);
        }
        for comp in path.split('/') {
            node = node.subdirs.get_mut(comp)?;
        }
        Some(node)
    }
}

fn split_parent(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

fn collect_inode_ids(node: &DirNode, out: &mut Vec<u64>) {
    out.extend(node.files.values().copied());
    for sub in node.subdirs.values() {
        collect_inode_ids(sub, out);
    }
}

fn collect_node(
    node: &DirNode,
    prefix: String,
    dirs: &mut Vec<String>,
    files: &mut Vec<(String, u64)>,
) {
    for (name, &id) in &node.files {
        let full = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}/{name}")
        };
        files.push((full, id));
    }
    for (name, sub) in &node.subdirs {
        let full = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}/{name}")
        };
        dirs.push(full.clone());
        collect_node(sub, full, dirs, files);
    }
}

pub(crate) fn io_error(op: &str, path: &str, reason: &str) -> Error {
    Error::new(ErrorCode::IoError, format!("cannot {op} {path}: {reason}"))
}
