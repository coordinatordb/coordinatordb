/*!
 * Physical point-in-time recovery. A statement or maintenance task records file operations in
 * one in-memory group; a successful commit atomically publishes that group with its final file
 * snapshots. Uncommitted work never reaches the recovery journal.
 */

use crate::{
    DiskInfo, DiskSpace, FileStore, QueryIo, RemoteBlobRef, StorageCacheStats, StoragePolicyInfo,
    StoreCaches, StoreFile,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};
use std::collections::{BTreeSet, HashMap};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: &[u8; 8] = b"CDBREC01";
const MAX_GROUP_BYTES: u64 = 64 << 30;

#[derive(Debug)]
enum Operation {
    CreateFile(String),
    CreateDir(String),
    RemoveFile(String),
    RemoveDir(String),
    Rename(String, String),
    RenameNew(String, String),
    RenameDir(String, String),
    HardLink(String, String),
    Write(String, u64, Vec<u8>),
    SetLen(String, u64),
    MoveDir(String, String),
    FinishMove(String),
    AssignOwner(String, String),
}

#[derive(Debug, Default)]
struct Group {
    operations: Vec<Operation>,
    created: BTreeSet<String>,
    snapshots: Vec<(String, u32)>,
    /** Equivalence classes of paths known to share an inode via `HardLink`. */
    hard_links: Vec<BTreeSet<String>>,
    next_blob: u32,
}

impl Group {
    /** Record that `from` and `to` share an inode. */
    fn link_paths(&mut self, from: &str, to: &str) {
        let from_idx = self.hard_links.iter().position(|set| set.contains(from));
        let to_idx = self.hard_links.iter().position(|set| set.contains(to));
        match (from_idx, to_idx) {
            (Some(a), Some(b)) if a == b => {}
            (Some(a), Some(b)) => {
                let (keep, remove) = if a < b { (a, b) } else { (b, a) };
                let other = self.hard_links.swap_remove(remove);
                self.hard_links[keep].extend(other);
            }
            (Some(a), None) => {
                self.hard_links[a].insert(to.to_string());
            }
            (None, Some(b)) => {
                self.hard_links[b].insert(from.to_string());
            }
            (None, None) => {
                let mut set = BTreeSet::new();
                set.insert(from.to_string());
                set.insert(to.to_string());
                self.hard_links.push(set);
            }
        }
    }

    /** Detach `path` from its hard-link alias set after an unlink or overwrite rename. */
    fn unlink_path(&mut self, path: &str) {
        for set in &mut self.hard_links {
            set.remove(path);
        }
        self.hard_links.retain(|set| set.len() > 1);
    }

    /** Detach every path under `dir` from hard-link alias sets. */
    fn unlink_dir(&mut self, dir: &str) {
        for set in &mut self.hard_links {
            set.retain(|p| !inside(p, dir));
        }
        self.hard_links.retain(|set| set.len() > 1);
    }

    /** Update alias sets when `from` is renamed onto `to`. */
    fn rename_link_path(&mut self, from: &str, to: &str) {
        self.unlink_path(to);
        for set in &mut self.hard_links {
            if set.remove(from) {
                set.insert(to.to_string());
            }
        }
    }

    /** Update alias sets when directory `from` is renamed onto `to`. */
    fn rename_link_dir(&mut self, from: &str, to: &str) {
        self.unlink_dir(to);
        for set in &mut self.hard_links {
            let moved: Vec<String> = set.iter().filter(|p| inside(p, from)).cloned().collect();
            for path in moved {
                set.remove(&path);
                set.insert(format!("{to}{}", &path[from.len()..]));
            }
        }
    }

    /** Invalidate `path` and any hard-linked paths sharing its inode or pre-mutation blob index. */
    fn invalidate_snapshot_for(&mut self, path: &str) {
        let mut aliases = BTreeSet::new();
        aliases.insert(path.to_string());
        if let Some(set) = self.hard_links.iter().find(|set| set.contains(path)) {
            aliases.extend(set.iter().cloned());
        }
        let shared_indices: BTreeSet<u32> = self
            .snapshots
            .iter()
            .filter(|(p, _)| aliases.contains(p))
            .map(|&(_, idx)| idx)
            .collect();
        self.snapshots
            .retain(|(p, i)| !aliases.contains(p) && !shared_indices.contains(i));
    }

    fn record(&mut self, operation: Operation) {
        if let Operation::SetLen(path, _) = &operation
            && self.created.contains(path)
        {
            // File length changed after creation; invalidate any earlier pre-close snapshot
            // (including hard-link aliases sharing the same inode) so post-truncate bytes are captured.
            self.invalidate_snapshot_for(path);
            return;
        }
        match &operation {
            Operation::CreateFile(path) => {
                // `create` truncates an existing inode in place on POSIX, affecting any hard links.
                self.invalidate_snapshot_for(path);
                self.created.insert(path.clone());
            }
            Operation::RemoveFile(path) => {
                self.created.remove(path);
                self.snapshots.retain(|(p, _)| p != path);
                self.unlink_path(path);
            }
            Operation::RemoveDir(path) => {
                self.created.retain(|created| !inside(created, path));
                self.snapshots.retain(|(p, _)| !inside(p, path));
                self.unlink_dir(path);
            }
            Operation::Rename(from, to) | Operation::RenameNew(from, to) => {
                self.snapshots.retain(|(p, _)| p != to);
                for (p, _) in &mut self.snapshots {
                    if p == from {
                        *p = to.clone();
                    }
                }
                if self.created.remove(from) {
                    self.created.insert(to.clone());
                } else {
                    self.created.remove(to);
                }
                self.rename_link_path(from, to);
            }
            Operation::HardLink(from, to) => {
                self.link_paths(from, to);
                if let Some(&(_, idx)) = self.snapshots.iter().find(|(p, _)| p == from)
                    && !self.snapshots.iter().any(|(p, _)| p == to)
                {
                    self.snapshots.push((to.clone(), idx));
                }
                if self.created.contains(from) {
                    self.created.insert(to.clone());
                }
            }
            Operation::RenameDir(from, to) => {
                self.snapshots.retain(|(p, _)| !inside(p, to));
                for (p, _) in &mut self.snapshots {
                    if inside(p, from) {
                        *p = format!("{to}{}", &p[from.len()..]);
                    }
                }
                let moved: Vec<String> = self
                    .created
                    .iter()
                    .filter(|path| inside(path, from))
                    .cloned()
                    .collect();
                for path in moved {
                    self.created.remove(&path);
                    self.created.insert(format!("{to}{}", &path[from.len()..]));
                }
                self.rename_link_dir(from, to);
            }
            _ => {}
        }
        self.operations.push(operation);
    }

    fn alloc_blob_index(&mut self) -> u32 {
        let index = self.next_blob;
        self.next_blob = self.next_blob.saturating_add(1);
        index
    }
}

/** Monotonic `(committed_ns, commit_order)` allocator so timestamps never invert commit order. */
struct CommitClock {
    next_order: u64,
    last_committed_ns: u64,
}

impl CommitClock {
    fn allocate(&mut self) -> (u64, u64) {
        let order = self.next_order;
        self.next_order = self.next_order.saturating_add(1);
        let committed_ns = now_ns().max(self.last_committed_ns);
        self.last_committed_ns = committed_ns;
        (committed_ns, order)
    }
}

/** Committed recovery groups and the next process-local group id. */
pub struct RecoveryJournal {
    root: Option<PathBuf>,
    next: AtomicU64,
    commit_clock: Mutex<CommitClock>,
    groups: Mutex<HashMap<u64, Group>>,
}

impl Default for RecoveryJournal {
    fn default() -> Self {
        Self {
            root: None,
            next: AtomicU64::new(1),
            commit_clock: Mutex::new(CommitClock {
                next_order: 1,
                last_committed_ns: 0,
            }),
            groups: Mutex::new(HashMap::new()),
        }
    }
}

impl RecoveryJournal {
    /** Open a journal rooted in the database directory, or a disabled in-memory one. */
    pub fn new(root: Option<PathBuf>) -> Self {
        if let Some(root) = &root {
            cleanup_staging(root);
        }
        let next = root.as_ref().and_then(|root| {
            let groups = root.join("recovery").join("groups");
            let latest = std::fs::read_dir(groups)
                .ok()?
                .filter_map(|entry| {
                    entry
                        .ok()?
                        .file_name()
                        .to_string_lossy()
                        .parse::<u64>()
                        .ok()
                })
                .max()?;
            Some(latest.saturating_add(1).max(1))
        });
        let (next_order, last_committed_ns) = root
            .as_ref()
            .map(|root| latest_commit_state(&root.join("recovery").join("groups")))
            .unwrap_or((1, 0));
        Self {
            root,
            next: AtomicU64::new(next.unwrap_or(1)),
            commit_clock: Mutex::new(CommitClock {
                next_order,
                last_committed_ns,
            }),
            groups: Mutex::new(HashMap::new()),
        }
    }

    /** Start one statement/task group. Zero means recovery is disabled. */
    pub fn begin(&self) -> u64 {
        if self.root.is_none() {
            return 0;
        }
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /** Copy a newly created file when its writer closes it, before another group can change it. */
    fn snapshot_store_file(&self, id: u64, path: &str, source: &dyn StoreFile) {
        let Some(root) = &self.root else {
            return;
        };
        let destination = {
            let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(group) = groups.get_mut(&id) else {
                return;
            };
            if !group.created.contains(path)
                || group.snapshots.iter().any(|(snapshot, _)| snapshot == path)
            {
                return;
            }
            let index = group.alloc_blob_index();
            let destination = root
                .join("recovery")
                .join("groups")
                .join(format!("tmp_{id}"))
                .join("blobs")
                .join(index.to_string());
            group.snapshots.push((path.to_string(), index));
            destination
        };
        if let Some(parent) = destination.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if snapshot_from_store_file(source, &destination).is_err() {
            let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(group) = groups.get_mut(&id) {
                group.snapshots.retain(|(snapshot, _)| snapshot != path);
            }
        }
    }

    /** Discard every operation of a failed statement/task. */
    pub fn abort(&self, id: u64) {
        if id != 0 {
            self.groups
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            if let Some(root) = &self.root {
                let _ = std::fs::remove_dir_all(
                    root.join("recovery")
                        .join("groups")
                        .join(format!("tmp_{id}")),
                );
            }
        }
    }

    /** Atomically publish a successful group and all files created by it. */
    pub fn commit(&self, files: &dyn FileStore, id: u64, sync: bool) -> Result<()> {
        if id == 0 {
            return Ok(());
        }
        let Some(root) = &self.root else {
            return Ok(());
        };
        let mut group = self
            .groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id)
            .unwrap_or_default();
        if group.operations.is_empty() {
            return Ok(());
        }
        // Allocate timestamp and commit order atomically so concurrent commits can never
        // invert timestamp order relative to replay order during point-in-time recovery.
        let (committed_ns, commit_order) = self
            .commit_clock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .allocate();
        let parent = root.join("recovery").join("groups");
        std::fs::create_dir_all(&parent)?;
        let temporary = parent.join(format!("tmp_{id}"));
        let final_dir = parent.join(format!("{id:020}"));
        let blobs = temporary.join("blobs");
        std::fs::create_dir_all(&blobs)?;
        for path in &group.created {
            if group.snapshots.iter().any(|(snapshot, _)| snapshot == path) {
                continue;
            }
            if !files.exists(path)? || files.is_dir(path)? {
                continue;
            }
            let source = files.open_read(path)?;
            let index = group.next_blob;
            group.next_blob = group.next_blob.saturating_add(1);
            let destination = blobs.join(index.to_string());
            snapshot_from_store_file(source.as_ref(), &destination)?;
            group.snapshots.push((path.clone(), index));
        }
        let snapshots = group.snapshots;
        let mut manifest = Vec::new();
        manifest.extend_from_slice(MAGIC);
        put_u64(&mut manifest, committed_ns);
        put_u64(&mut manifest, commit_order);
        put_u32(&mut manifest, group.operations.len() as u32);
        for operation in &group.operations {
            write_operation(&mut manifest, operation);
        }
        put_u32(&mut manifest, snapshots.len() as u32);
        for (path, index) in &snapshots {
            put_u32(&mut manifest, *index);
            put_string(&mut manifest, path);
        }
        if sync {
            // Sync every snapshot blob file before syncing the directory and manifest:
            // POSIX directory fsync does not flush file payloads inside `blobs/`.
            let mut synced_blobs = BTreeSet::new();
            for (_, index) in &snapshots {
                if synced_blobs.insert(*index) {
                    let blob = std::fs::File::open(blobs.join(index.to_string()))?;
                    blob.sync_all()?;
                }
            }
            sync_directory(&blobs)?;
        }
        let manifest_path = temporary.join("manifest");
        let mut file = std::fs::File::create(&manifest_path)?;
        file.write_all(&manifest)?;
        if sync {
            file.sync_all()?;
            sync_directory(&temporary)?;
        }
        std::fs::rename(&temporary, &final_dir)?;
        if sync {
            sync_directory(&parent)?;
        }
        Ok(())
    }

    fn record(&self, id: u64, operation: Operation) {
        if id == 0 || self.root.is_none() {
            return;
        }
        self.groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(id)
            .or_default()
            .record(operation);
    }

    /** Avoid cloning bytes of newly created files: their final snapshot replaces every write. */
    fn write(&self, id: u64, path: &str, offset: u64, data: &[u8]) {
        if id == 0 || self.root.is_none() {
            return;
        }
        let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
        let group = groups.entry(id).or_default();
        if group.created.contains(path) {
            // If an earlier handle already snapshotted this newly created file (or a hard link
            // sharing its blob), invalidate that stale snapshot so post-write content is captured.
            group.invalidate_snapshot_for(path);
            return;
        }
        group.record(Operation::Write(path.to_string(), offset, data.to_vec()));
    }
}

/** A file store that adds physical recovery recording to every mutation. */
pub struct RecoveryFiles {
    inner: Arc<dyn FileStore>,
    journal: Arc<RecoveryJournal>,
}

impl RecoveryFiles {
    /** Wrap `inner` and install its one shared journal in the existing store caches. */
    pub fn new(inner: Arc<dyn FileStore>, root: Option<PathBuf>) -> Arc<Self> {
        let journal = inner.caches().get_with(|| RecoveryJournal::new(root));
        Arc::new(Self { inner, journal })
    }

    fn record(&self, operation: Operation) {
        let Some(io) = QueryIo::current() else {
            return;
        };
        let group = io.recovery_group();
        if group == 0 {
            return;
        }
        io.mark_recovery_dirty();
        self.journal.record(group, operation);
    }

    fn file(&self, path: &str, inner: Box<dyn StoreFile>) -> Box<dyn StoreFile> {
        Box::new(RecoveryFile {
            path: path.to_string(),
            inner,
            journal: Arc::clone(&self.journal),
        })
    }
}

struct RecoveryFile {
    path: String,
    inner: Box<dyn StoreFile>,
    journal: Arc<RecoveryJournal>,
}

impl RecoveryFile {
    fn group(&self) -> u64 {
        QueryIo::current().map_or(0, |io| io.recovery_group())
    }
}

impl StoreFile for RecoveryFile {
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> Result<()> {
        self.inner.read_exact_at(buffer, offset)
    }
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> Result<usize> {
        self.inner.read_at(buffer, offset)
    }
    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.inner.write_all_at(data, offset)?;
        if let Some(io) = QueryIo::current() {
            let group = io.recovery_group();
            if group != 0 {
                io.mark_recovery_dirty();
                self.journal.write(group, &self.path, offset, data);
            }
        }
        Ok(())
    }
    fn set_len(&self, length: u64) -> Result<()> {
        self.inner.set_len(length)?;
        if let Some(io) = QueryIo::current() {
            let group = io.recovery_group();
            if group != 0 {
                io.mark_recovery_dirty();
                self.journal
                    .record(group, Operation::SetLen(self.path.clone(), length));
            }
        }
        Ok(())
    }
    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }
}

impl Drop for RecoveryFile {
    fn drop(&mut self) {
        let group = self.group();
        if group != 0 {
            self.journal
                .snapshot_store_file(group, &self.path, self.inner.as_ref());
        }
    }
}

impl FileStore for RecoveryFiles {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        Ok(self.file(path, self.inner.open(path)?))
    }
    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        self.inner.open_read(path)
    }
    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        let file = self.inner.create(path)?;
        self.record(Operation::CreateFile(path.to_string()));
        Ok(self.file(path, file))
    }
    fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path)
    }
    fn is_dir(&self, path: &str) -> Result<bool> {
        self.inner.is_dir(path)
    }
    fn create_dir(&self, path: &str) -> Result<()> {
        self.inner.create_dir(path)?;
        self.record(Operation::CreateDir(path.to_string()));
        Ok(())
    }
    fn remove_file(&self, path: &str) -> Result<()> {
        self.inner.remove_file(path)?;
        self.record(Operation::RemoveFile(path.to_string()));
        Ok(())
    }
    fn remove_dir(&self, path: &str) -> Result<()> {
        self.inner.remove_dir(path)?;
        self.record(Operation::RemoveDir(path.to_string()));
        Ok(())
    }
    fn list(&self, path: &str) -> Result<Vec<String>> {
        self.inner.list(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.inner.rename(from, to)?;
        self.record(Operation::Rename(from.to_string(), to.to_string()));
        Ok(())
    }
    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        self.inner.rename_new(from, to)?;
        self.record(Operation::RenameNew(from.to_string(), to.to_string()));
        Ok(())
    }
    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.inner.hard_link(from, to)?;
        self.record(Operation::HardLink(from.to_string(), to.to_string()));
        Ok(())
    }
    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.inner.rename_dir(from, to)?;
        self.record(Operation::RenameDir(from.to_string(), to.to_string()));
        Ok(())
    }
    fn sync_dir(&self, path: &str) -> Result<()> {
        self.inner.sync_dir(path)
    }
    fn durable(&self) -> bool {
        self.inner.durable()
    }
    fn space(&self) -> Result<Option<DiskSpace>> {
        self.inner.space()
    }
    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.inner.snapshots()
    }
    fn caches(&self) -> &Arc<StoreCaches> {
        self.inner.caches()
    }
    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        let removals = paths
            .iter()
            .map(|path| {
                Ok(if self.inner.is_dir(path)? {
                    Operation::RemoveDir(path.clone())
                } else {
                    Operation::RemoveFile(path.clone())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.inner.remove_after_readers(paths)?;
        for removal in removals {
            self.record(removal);
        }
        Ok(())
    }
    fn disk_of(&self, path: &str) -> Result<String> {
        self.inner.disk_of(path)
    }
    fn disk_names(&self) -> Vec<String> {
        self.inner.disk_names()
    }
    fn storage_policies(&self) -> Vec<StoragePolicyInfo> {
        self.inner.storage_policies()
    }
    fn disk_path(&self, disk: &str) -> Result<String> {
        self.inner.disk_path(disk)
    }
    fn disk_space(&self, disk: &str) -> Result<Option<DiskSpace>> {
        self.inner.disk_space(disk)
    }
    fn disk_for_volume(&self, volume: &str) -> Result<String> {
        self.inner.disk_for_volume(volume)
    }
    fn disk_for_policy(&self, policy: &str) -> Result<String> {
        self.inner.disk_for_policy(policy)
    }
    fn place_on_disk(&self, disk: &str, dir: &str) -> Result<()> {
        self.inner.place_on_disk(disk, dir)
    }
    fn move_dir_to_disk(&self, disk: &str, dir: &str) -> Result<()> {
        self.inner.move_dir_to_disk(disk, dir)?;
        self.record(Operation::MoveDir(disk.to_string(), dir.to_string()));
        Ok(())
    }
    fn finish_move(&self, dir: &str) -> Result<()> {
        self.inner.finish_move(dir)?;
        self.record(Operation::FinishMove(dir.to_string()));
        Ok(())
    }
    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        self.inner.assign_path_owner(path, db_prefix)?;
        self.record(Operation::AssignOwner(
            path.to_string(),
            db_prefix.to_string(),
        ));
        Ok(())
    }
    fn path_owner(&self, path: &str) -> Option<String> {
        self.inner.path_owner(path)
    }
    fn disk_info(&self, disk: &str) -> Result<Option<DiskInfo>> {
        self.inner.disk_info(disk)
    }
    fn storage_cache_stats(&self) -> Vec<StorageCacheStats> {
        self.inner.storage_cache_stats()
    }
    fn remote_io_counters(&self) -> Option<crate::RemoteIoCounters> {
        self.inner.remote_io_counters()
    }
    fn drop_storage_cache(&self, disk: Option<&str>) -> Result<u64> {
        self.inner.drop_storage_cache(disk)
    }
    fn sync_remote_metadata(&self, disk: Option<&str>) -> Result<usize> {
        self.inner.sync_remote_metadata(disk)
    }
    fn spillover_disk_for(&self, policy: &str, current_disk: &str) -> Result<Option<String>> {
        self.inner.spillover_disk_for(policy, current_disk)
    }
    fn remote_blob_ref(&self, path: &str) -> Result<Option<RemoteBlobRef>> {
        self.inner.remote_blob_ref(path)
    }
    fn attach_remote_blob(&self, path: &str, blob: &RemoteBlobRef) -> Result<bool> {
        self.inner.attach_remote_blob(path, blob)
    }
    fn copy_remote_blob(
        &self,
        path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        self.inner
            .copy_remote_blob(path, src_bucket_root, src_key, expected_size, crc32c)
    }
    fn set_remote_gc_enabled(&self, enabled: bool) {
        self.inner.set_remote_gc_enabled(enabled)
    }
}

/** Apply every committed group in `(after_ns, at_ns]` to a restored base image. */
pub fn restore_groups(
    files: &dyn FileStore,
    journal: &Path,
    after_ns: u64,
    at_ns: u64,
) -> Result<u64> {
    let groups = journal.join("groups");
    let mut applied = 0;
    let directories: Vec<PathBuf> = match std::fs::read_dir(groups) {
        Ok(entries) => entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| !name.to_string_lossy().starts_with("tmp_"))
            })
            .collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let mut selected = Vec::new();
    for directory in directories {
        let manifest_path = directory.join("manifest");
        let manifest_len = std::fs::metadata(&manifest_path)?.len();
        if manifest_len > MAX_GROUP_BYTES {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!("Recovery manifest {} is too large", directory.display()),
            ));
        }
        let bytes = std::fs::read(&manifest_path)?;
        let mut reader = Reader::new(&bytes);
        if reader.take(8)? != MAGIC {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "Recovery manifest {} has an unknown format",
                    directory.display()
                ),
            ));
        }
        let committed = reader.u64()?;
        let order = reader.u64()?;
        if committed > after_ns && committed <= at_ns {
            selected.push((order, directory, bytes));
        }
    }
    selected.sort_by_key(|(order, _, _)| *order);
    for (_, directory, bytes) in selected {
        let mut reader = Reader::new(&bytes);
        reader.take(24)?;
        let operations = reader.u32()?;
        for _ in 0..operations {
            apply_operation(files, &mut reader)?;
        }
        let snapshots = reader.u32()?;
        for _ in 0..snapshots {
            let index = reader.u32()?;
            let path = reader.string()?;
            let source = directory.join("blobs").join(index.to_string());
            if let Some((parent, _)) = path.rsplit_once('/') {
                files.create_dir(parent)?;
            }
            let output = files.create(&path)?;
            restore_blob_to_store_file(&source, output.as_ref())?;
            output.sync()?;
        }
        applied += 1;
    }
    Ok(applied)
}

fn apply_operation(files: &dyn FileStore, reader: &mut Reader<'_>) -> Result<()> {
    match reader.u8()? {
        1 => {
            let path = reader.string()?;
            files.create(&path)?;
        }
        2 => files.create_dir(&reader.string()?)?,
        3 => files.remove_file(&reader.string()?)?,
        4 => files.remove_dir(&reader.string()?)?,
        5 => files.rename(&reader.string()?, &reader.string()?)?,
        6 => files.rename_new(&reader.string()?, &reader.string()?)?,
        7 => files.rename_dir(&reader.string()?, &reader.string()?)?,
        8 => files.hard_link(&reader.string()?, &reader.string()?)?,
        9 => {
            let path = reader.string()?;
            let offset = reader.u64()?;
            let length = reader.u64()? as usize;
            let data = reader.take(length)?;
            files.open(&path)?.write_all_at(data, offset)?;
        }
        10 => {
            let path = reader.string()?;
            let length = reader.u64()?;
            files.open(&path)?.set_len(length)?;
        }
        11 => {
            let disk = reader.string()?;
            let dir = reader.string()?;
            files.move_dir_to_disk(&disk, &dir)?;
        }
        12 => files.finish_move(&reader.string()?)?,
        13 => {
            let path = reader.string()?;
            let db_prefix = reader.string()?;
            files.assign_path_owner(&path, &db_prefix)?;
        }
        kind => {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!("Unknown recovery operation {kind}"),
            ));
        }
    }
    Ok(())
}

fn write_operation(out: &mut Vec<u8>, operation: &Operation) {
    match operation {
        Operation::CreateFile(path) => write_path_operation(out, 1, path),
        Operation::CreateDir(path) => write_path_operation(out, 2, path),
        Operation::RemoveFile(path) => write_path_operation(out, 3, path),
        Operation::RemoveDir(path) => write_path_operation(out, 4, path),
        Operation::Rename(from, to) => write_pair_operation(out, 5, from, to),
        Operation::RenameNew(from, to) => write_pair_operation(out, 6, from, to),
        Operation::RenameDir(from, to) => write_pair_operation(out, 7, from, to),
        Operation::HardLink(from, to) => write_pair_operation(out, 8, from, to),
        Operation::Write(path, offset, data) => {
            out.push(9);
            put_string(out, path);
            put_u64(out, *offset);
            put_u64(out, data.len() as u64);
            out.extend_from_slice(data);
        }
        Operation::SetLen(path, length) => {
            out.push(10);
            put_string(out, path);
            put_u64(out, *length);
        }
        Operation::MoveDir(disk, dir) => write_pair_operation(out, 11, disk, dir),
        Operation::FinishMove(dir) => write_path_operation(out, 12, dir),
        Operation::AssignOwner(path, db_prefix) => write_pair_operation(out, 13, path, db_prefix),
    }
}

fn write_path_operation(out: &mut Vec<u8>, kind: u8, path: &str) {
    out.push(kind);
    put_string(out, path);
}
fn write_pair_operation(out: &mut Vec<u8>, kind: u8, first: &str, second: &str) {
    out.push(kind);
    put_string(out, first);
    put_string(out, second);
}
fn put_string(out: &mut Vec<u8>, value: &str) {
    put_u32(out, value.len() as u32);
    out.extend_from_slice(value.as_bytes());
}
fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}
fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(count)
            .ok_or_else(|| Error::new(ErrorCode::FormatError, "Recovery manifest is truncated"))?;
        let value = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| Error::new(ErrorCode::FormatError, "Recovery manifest is truncated"))?;
        self.at = end;
        Ok(value)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }
    fn string(&mut self) -> Result<String> {
        let length = self.u32()? as usize;
        String::from_utf8(self.take(length)?.to_vec())
            .map_err(|_| Error::new(ErrorCode::FormatError, "Recovery path is not UTF-8"))
    }
}

/** Stream a final snapshot out of any `StoreFile` (container, disk, or memory) into a blob file. */
fn snapshot_from_store_file(source: &dyn StoreFile, destination: &Path) -> Result<()> {
    let total = source.len()?;
    let mut output = std::fs::File::create(destination)?;
    let mut buf = vec![0u8; (total as usize).clamp(1, 256 * 1024)];
    let mut offset = 0u64;
    while offset < total {
        let take = ((total - offset) as usize).min(buf.len());
        source.read_exact_at(&mut buf[..take], offset)?;
        output.write_all(&buf[..take])?;
        offset += take as u64;
    }
    Ok(())
}

/** Stream a journal blob file back into a `StoreFile` during point-in-time restore. */
fn restore_blob_to_store_file(source: &Path, destination: &dyn StoreFile) -> Result<()> {
    use std::io::Read as _;
    let mut input = std::fs::File::open(source)?;
    let mut buf = vec![0u8; 256 * 1024];
    let mut offset = 0u64;
    loop {
        let read = input.read(&mut buf)?;
        if read == 0 {
            break;
        }
        destination.write_all_at(&buf[..read], offset)?;
        offset += read as u64;
    }
    Ok(())
}

/** Remove abandoned pre-snapshot directories once at startup, not on every statement. */
fn cleanup_staging(root: &Path) {
    let groups = root.join("recovery").join("groups");
    let Ok(entries) = std::fs::read_dir(groups) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with("tmp_") {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/** Find the next commit sequence and highest committed timestamp without loading payloads. */
fn latest_commit_state(groups: &Path) -> (u64, u64) {
    let Ok(entries) = std::fs::read_dir(groups) else {
        return (1, 0);
    };
    let mut max_order: Option<u64> = None;
    let mut max_committed_ns: u64 = 0;
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with("tmp_") {
            continue;
        }
        let path = entry.path().join("manifest");
        let Ok(mut file) = std::fs::File::open(path) else {
            continue;
        };
        let mut header = [0u8; 24];
        if std::io::Read::read_exact(&mut file, &mut header).is_err() || header[..8] != *MAGIC {
            continue;
        }
        let committed_ns = u64::from_le_bytes(header[8..16].try_into().expect("eight bytes"));
        let order = u64::from_le_bytes(header[16..24].try_into().expect("eight bytes"));
        max_committed_ns = max_committed_ns.max(committed_ns);
        max_order = Some(max_order.map_or(order, |current| current.max(order)));
    }
    (
        max_order.map_or(1, |latest| latest.saturating_add(1).max(1)),
        max_committed_ns,
    )
}

fn inside(path: &str, parent: &str) -> bool {
    path == parent || path.starts_with(&format!("{parent}/"))
}
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}
fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    std::fs::File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DiskFiles;

    fn directory(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "coordinator_recovery_{name}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        path
    }

    fn contents(files: &dyn FileStore, path: &str) -> Vec<u8> {
        let file = files.open(path).unwrap();
        let mut bytes = vec![0; file.len().unwrap() as usize];
        file.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    }

    #[test]
    fn a_committed_group_replays_new_and_modified_files() {
        let root = directory("source");
        let target = directory("target");
        let source = RecoveryFiles::new(Arc::new(DiskFiles::new(&root)), Some(root.clone()));
        source.create_dir("base").unwrap();
        source
            .create("base/existing")
            .unwrap()
            .write_all_at(b"old", 0)
            .unwrap();
        let group = source.journal.begin();
        let io = Arc::new(QueryIo::default());
        io.set_recovery_group(group);
        let scope = io.enter();
        source
            .create("base/new")
            .unwrap()
            .write_all_at(b"new", 0)
            .unwrap();
        source
            .open("base/existing")
            .unwrap()
            .write_all_at(b"!", 3)
            .unwrap();
        drop(scope);
        source.journal.commit(source.as_ref(), group, true).unwrap();

        let target_files = DiskFiles::new(&target);
        target_files.create_dir("base").unwrap();
        target_files
            .create("base/existing")
            .unwrap()
            .write_all_at(b"old", 0)
            .unwrap();
        assert_eq!(
            restore_groups(&target_files, &root.join("recovery"), 0, u64::MAX).unwrap(),
            1
        );
        assert_eq!(contents(&target_files, "base/new"), b"new");
        assert_eq!(contents(&target_files, "base/existing"), b"old!");
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(target);
    }

    #[test]
    fn an_aborted_group_has_no_recovery_record() {
        let root = directory("aborted");
        let source = RecoveryFiles::new(Arc::new(DiskFiles::new(&root)), Some(root.clone()));
        let group = source.journal.begin();
        let io = Arc::new(QueryIo::default());
        io.set_recovery_group(group);
        let scope = io.enter();
        source.create_dir("base").unwrap();
        source.create("base/new").unwrap();
        drop(scope);
        source.journal.abort(group);
        let target = DiskFiles::new(directory("aborted_target"));
        assert_eq!(
            restore_groups(&target, &root.join("recovery"), 0, u64::MAX).unwrap(),
            0
        );
        assert!(!target.exists("base/new").unwrap());
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(target.root());
    }

    #[test]
    fn hard_link_created_before_close_invalidates_alias_snapshot_on_mutation() {
        let root = directory("hardlink_open");
        let target = directory("hardlink_open_target");
        let source = RecoveryFiles::new(Arc::new(DiskFiles::new(&root)), Some(root.clone()));
        source.create_dir("base").unwrap();

        let group = source.journal.begin();
        let io = Arc::new(QueryIo::default());
        io.set_recovery_group(group);
        let scope = io.enter();
        {
            let writer = source.create("base/a").unwrap();
            writer.write_all_at(b"v1", 0).unwrap();
            // Create the hard link before `writer` closes and snapshots `base/a`.
            source.hard_link("base/a", "base/b").unwrap();
            drop(writer);
        }
        // Mutating via `base/b` must invalidate the stale `base/a` pre-close snapshot too.
        source
            .open("base/b")
            .unwrap()
            .write_all_at(b"v2", 0)
            .unwrap();
        drop(scope);
        source.journal.commit(source.as_ref(), group, true).unwrap();

        let target_files = DiskFiles::new(&target);
        target_files.create_dir("base").unwrap();
        assert_eq!(
            restore_groups(&target_files, &root.join("recovery"), 0, u64::MAX).unwrap(),
            1
        );
        assert_eq!(contents(&target_files, "base/a"), b"v2");
        assert_eq!(contents(&target_files, "base/b"), b"v2");
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(target);
    }

    #[test]
    fn restart_preserves_monotonic_committed_timestamps() {
        let root = directory("restart_clock");
        let future_group = root
            .join("recovery")
            .join("groups")
            .join(format!("{:020}", 1u64));
        std::fs::create_dir_all(future_group.join("blobs")).unwrap();
        let future_ns = now_ns().saturating_add(60_000_000_000);
        let mut manifest = Vec::new();
        manifest.extend_from_slice(MAGIC);
        put_u64(&mut manifest, future_ns);
        put_u64(&mut manifest, 7);
        put_u32(&mut manifest, 0);
        put_u32(&mut manifest, 0);
        std::fs::write(future_group.join("manifest"), &manifest).unwrap();

        let restarted = RecoveryFiles::new(Arc::new(DiskFiles::new(&root)), Some(root.clone()));
        let group = restarted.journal.begin();
        let io = Arc::new(QueryIo::default());
        io.set_recovery_group(group);
        let scope = io.enter();
        restarted.create_dir("after_restart").unwrap();
        drop(scope);
        restarted
            .journal
            .commit(restarted.as_ref(), group, true)
            .unwrap();

        let committed_manifest = std::fs::read(
            root.join("recovery")
                .join("groups")
                .join(format!("{group:020}"))
                .join("manifest"),
        )
        .unwrap();
        let mut reader = Reader::new(&committed_manifest);
        assert_eq!(reader.take(8).unwrap(), MAGIC);
        let committed_ns = reader.u64().unwrap();
        let order = reader.u64().unwrap();
        assert!(committed_ns >= future_ns);
        assert_eq!(order, 8);
        let _ = std::fs::remove_dir_all(root);
    }
}
