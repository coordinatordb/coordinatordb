/*!
 * Process-wide `VectorStore` table registry, atomic `manifest.bin` persistence, snapshot
 * versions, and deferred segment cleanup via [`SnapshotPins`].
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result, table_data_path};
use roaring::RoaringBitmap;

use crate::codec::{read_all_file, write_all_file};
use crate::segment::Segment;

const MANIFEST_MAGIC: &[u8; 4] = b"VSMF";

/** Immutable table snapshot pinned by statements and background tasks. */
#[derive(Debug, Clone)]
pub struct Version {
    pub segments: Vec<Arc<Segment>>,
    pub next_seg_id: u64,
    pub generation: u64,
}

impl Default for Version {
    fn default() -> Self {
        Self {
            segments: Vec::new(),
            next_seg_id: 1,
            generation: 0,
        }
    }
}

impl Version {
    pub fn total_rows(&self) -> u64 {
        self.segments.iter().map(|s| s.live_rows()).sum()
    }

    pub fn total_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.meta.total_bytes).sum()
    }
}

/** One persisted segment reference inside `manifest.bin`. */
#[derive(Debug, Clone)]
pub(crate) struct ManifestEntry {
    pub(crate) seg_id: u64,
    pub(crate) tomb_rev: u64,
}

/** Persisted table manifest (`store/<3hex>/<uuid>/manifest.bin`). */
#[derive(Debug, Clone)]
pub(crate) struct Manifest {
    pub(crate) next_seg_id: u64,
    pub(crate) generation: u64,
    pub(crate) entries: Vec<ManifestEntry>,
}

impl Manifest {
    pub(crate) fn from_version(v: &Version) -> Self {
        Self {
            next_seg_id: v.next_seg_id,
            generation: v.generation,
            entries: v
                .segments
                .iter()
                .map(|s| ManifestEntry {
                    seg_id: s.meta.id,
                    tomb_rev: s.tomb_rev,
                })
                .collect(),
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32 + self.entries.len() * 16);
        out.extend_from_slice(MANIFEST_MAGIC);
        out.extend_from_slice(&self.next_seg_id.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for e in &self.entries {
            out.extend_from_slice(&e.seg_id.to_le_bytes());
            out.extend_from_slice(&e.tomb_rev.to_le_bytes());
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 28 || &bytes[..4] != MANIFEST_MAGIC {
            return Err(Error::format("invalid VectorStore manifest magic"));
        }
        let payload = &bytes[..bytes.len() - 4];
        let want_crc_bytes: [u8; 4] = bytes[bytes.len() - 4..]
            .try_into()
            .map_err(|_| Error::format("truncated VectorStore manifest trailer"))?;
        let want_crc = u32::from_le_bytes(want_crc_bytes);
        if crc32c::crc32c(payload) != want_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                "VectorStore manifest checksum mismatch",
            ));
        }
        let next_seg_id = u64::from_le_bytes([
            payload[4],
            payload[5],
            payload[6],
            payload[7],
            payload[8],
            payload[9],
            payload[10],
            payload[11],
        ]);
        let generation = u64::from_le_bytes([
            payload[12],
            payload[13],
            payload[14],
            payload[15],
            payload[16],
            payload[17],
            payload[18],
            payload[19],
        ]);
        let count =
            u32::from_le_bytes([payload[20], payload[21], payload[22], payload[23]]) as usize;
        let mut entries = Vec::with_capacity(count);
        let mut pos = 24usize;
        for _ in 0..count {
            let chunk: [u8; 16] = payload
                .get(pos..pos + 16)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| Error::format("truncated VectorStore manifest"))?;
            let seg_id = u64::from_le_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let tomb_rev = u64::from_le_bytes([
                chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14],
                chunk[15],
            ]);
            pos += 16;
            entries.push(ManifestEntry { seg_id, tomb_rev });
        }
        Ok(Self {
            next_seg_id,
            generation,
            entries,
        })
    }
}

#[derive(Default)]
struct FileLeaseState {
    /** Reference count of live leased paths (segment directories and tombstone files). */
    pins: HashMap<String, usize>,
    /** Obsolete paths whose removal was deferred while leased (`path -> is_dir`). */
    deferred: HashMap<String, bool>,
}

/**
 * RAII lease keeping every segment directory and tombstone file referenced by a pinned
 * [`Version`] alive on disk until all holders drop it.
 */
pub(crate) struct VersionLease {
    files: Arc<dyn FileStore>,
    leases: Arc<Mutex<FileLeaseState>>,
    paths: Vec<String>,
}

impl Drop for VersionLease {
    fn drop(&mut self) {
        if self.paths.is_empty() {
            return;
        }
        let (mut remove_files, mut remove_dirs) = (Vec::new(), Vec::new());
        {
            let mut state = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
            for path in self.paths.drain(..) {
                let unpinned = match state.pins.get_mut(&path) {
                    Some(count) if *count > 1 => {
                        *count -= 1;
                        false
                    }
                    Some(_) => {
                        state.pins.remove(&path);
                        true
                    }
                    None => false,
                };
                if unpinned && let Some(is_dir) = state.deferred.remove(&path) {
                    if is_dir {
                        remove_dirs.push(path);
                    } else {
                        remove_files.push(path);
                    }
                }
            }
        }
        for file in remove_files {
            let _ = self.files.remove_file(&file);
        }
        for dir in remove_dirs {
            let _ = self.files.remove_dir(&dir);
        }
    }
}

fn version_leased_paths(version: &Version) -> Vec<String> {
    let mut paths = Vec::with_capacity(version.segments.len() * 2);
    for seg in &version.segments {
        paths.push(seg.dir.clone());
        if seg.tomb_rev > 0 {
            paths.push(format!("{}/tomb_{:08}.roar", seg.dir, seg.tomb_rev));
        }
    }
    paths
}

struct VersionState {
    current: Arc<Version>,
    lsn_history: BTreeMap<u64, (Arc<Version>, VersionLease)>,
}

/** Shared live state for one `VectorStore` table. */
pub struct SharedTable {
    #[allow(dead_code)]
    pub table_id: u128,
    pub root_dir: String,
    /** Current snapshot and MVCC LSN history guarded together so snapshot reads never race `publish`. */
    versions: Mutex<VersionState>,
    /** Per-path reference counts deferring deletion of leased segments and tombstones. */
    file_leases: Arc<Mutex<FileLeaseState>>,
    /** Serializes manifest writes, segment creation IDs, deletes, and compaction publication. */
    pub write_lock: Mutex<()>,
    /** Whether background compaction is currently running on this table. */
    pub compacting: AtomicBool,
    /** Monotonic segment ID allocator preventing concurrent INSERT/compaction directory collisions. */
    next_seg_id: AtomicU64,
    gone: AtomicBool,
}

impl SharedTable {
    pub fn new(table_id: u128, version: Arc<Version>) -> Self {
        let init_next = version.next_seg_id;
        Self {
            table_id,
            root_dir: table_data_path(table_id),
            versions: Mutex::new(VersionState {
                current: version,
                lsn_history: BTreeMap::new(),
            }),
            file_leases: Arc::new(Mutex::new(FileLeaseState::default())),
            write_lock: Mutex::new(()),
            compacting: AtomicBool::new(false),
            next_seg_id: AtomicU64::new(init_next),
            gone: AtomicBool::new(false),
        }
    }

    /**
     * Acquire an RAII [`VersionLease`] protecting every segment directory and tombstone file
     * referenced by `version` against concurrent deletion.
     */
    fn acquire_lease(&self, files: &Arc<dyn FileStore>, version: &Version) -> VersionLease {
        let paths = version_leased_paths(version);
        if !paths.is_empty() {
            let mut state = self
                .file_leases
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for path in &paths {
                *state.pins.entry(path.clone()).or_insert(0) += 1;
            }
        }
        VersionLease {
            files: Arc::clone(files),
            leases: Arc::clone(&self.file_leases),
            paths,
        }
    }

    /** Atomically reserve a globally unique segment ID for this table. */
    pub fn alloc_seg_id(&self) -> u64 {
        self.next_seg_id.fetch_add(1, Ordering::AcqRel)
    }

    /** Current high-water mark for persisted manifest `next_seg_id`. */
    pub fn high_water_seg_id(&self) -> u64 {
        self.next_seg_id.load(Ordering::Acquire)
    }

    pub fn current(&self) -> Arc<Version> {
        Arc::clone(
            &self
                .versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .current,
        )
    }

    /**
     * Return the committed [`Version`] visible at `snapshot_lsn` together with an RAII
     * [`VersionLease`] acquired under the versions lock so none of its segment directories or
     * tombstone files can be deleted even after earlier snapshot pins are released.
     */
    pub(crate) fn version_at_lsn_leased(
        &self,
        files: &Arc<dyn FileStore>,
        snapshot_lsn: u64,
    ) -> (Arc<Version>, VersionLease) {
        let state = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
        let ver = if let Some((_, (ver, _))) = state.lsn_history.range(..=snapshot_lsn).next_back()
        {
            Arc::clone(ver)
        } else {
            Arc::clone(&state.current)
        };
        let lease = self.acquire_lease(files, &ver);
        (ver, lease)
    }

    /**
     * Prune MVCC `lsn_history` entries no longer needed by any active transaction snapshot
     * and drop their [`VersionLease`]s outside the lock so deferred obsolete files are
     * reclaimed promptly.
     */
    pub(crate) fn prune_lsn_history(&self, files: &dyn FileStore) {
        let tx_log = TxCommitLog::of(files);
        let dropped: Vec<(Arc<Version>, VersionLease)> = {
            let mut state = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
            if state.lsn_history.is_empty() {
                return;
            }
            match tx_log.oldest_active_snapshot_lsn() {
                None => std::mem::take(&mut state.lsn_history)
                    .into_values()
                    .collect(),
                Some(oldest) => {
                    let Some(&floor) = state
                        .lsn_history
                        .range(..=oldest)
                        .next_back()
                        .map(|(k, _)| k)
                    else {
                        return;
                    };
                    let stale_keys: Vec<u64> = state
                        .lsn_history
                        .keys()
                        .copied()
                        .take_while(|&k| k < floor)
                        .collect();
                    stale_keys
                        .into_iter()
                        .filter_map(|k| state.lsn_history.remove(&k))
                        .collect()
                }
            }
        };
        drop(dropped);
    }

    pub fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Acquire)
    }

    pub fn mark_gone(&self) {
        self.gone.store(true, Ordering::Release);
    }

    pub fn seg_dir(&self, seg_id: u64) -> String {
        format!("{}/seg_{seg_id:012}", self.root_dir)
    }

    pub fn tomb_path(&self, seg_id: u64, rev: u64) -> String {
        format!("{}/tomb_{rev:08}.roar", self.seg_dir(seg_id))
    }

    pub fn manifest_path(&self) -> String {
        format!("{}/manifest.bin", self.root_dir)
    }

    /** Atomically publish `next` to disk (`manifest.bin`) and RAM, deferring removal of obsolete segments. */
    pub fn publish(
        &self,
        files: &Arc<dyn FileStore>,
        next: Version,
        obsolete_dirs: Vec<String>,
        sync: bool,
    ) -> Result<Arc<Version>> {
        if self.is_gone() {
            return Ok(self.current());
        }
        let manifest = Manifest::from_version(&next).encode();
        let tmp = format!("{}/manifest.bin.tmp", self.root_dir);
        let dst = self.manifest_path();
        write_all_file(files.as_ref(), &tmp, &manifest, sync)?;
        files.rename(&tmp, &dst)?;
        if sync {
            files.sync_dir(&self.root_dir)?;
        }
        let tx_log = TxCommitLog::of(files.as_ref());
        let published = Arc::new(next);
        let (obsolete_tombs, dropped_history) = {
            // Lock `versions` BEFORE inspecting `oldest_active_snapshot_lsn()` so a snapshot
            // pinned concurrently cannot miss `(0, prev)` seeding or observe a cleared history.
            let mut state = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
            let oldest_active = tx_log.oldest_active_snapshot_lsn();
            let ram_guard = oldest_active.map(|_| tx_log.begin_ram_publish());
            let prev = Arc::clone(&state.current);
            // Collect superseded `tomb_<old_rev>.roar` files for live segments whose
            // tombstone revision advanced so old files do not accumulate unboundedly.
            let mut obsolete_tombs = Vec::new();
            for old_seg in &prev.segments {
                if old_seg.tomb_rev > 0
                    && published.segments.iter().any(|new_seg| {
                        new_seg.meta.id == old_seg.meta.id && new_seg.tomb_rev > old_seg.tomb_rev
                    })
                {
                    obsolete_tombs.push(self.tomb_path(old_seg.meta.id, old_seg.tomb_rev));
                }
            }
            state.current = Arc::clone(&published);
            let mut dropped_history: Vec<(Arc<Version>, VersionLease)> = Vec::new();
            if let Some(oldest) = oldest_active {
                if state.lsn_history.range(..=oldest).next_back().is_none() {
                    let prev_lease = self.acquire_lease(files, &prev);
                    if let Some(old) = state.lsn_history.insert(0, (prev, prev_lease)) {
                        dropped_history.push(old);
                    }
                }
                if let Some(ref guard) = ram_guard {
                    let pub_lease = self.acquire_lease(files, &published);
                    if let Some(old) = state
                        .lsn_history
                        .insert(guard.commit_lsn(), (Arc::clone(&published), pub_lease))
                    {
                        dropped_history.push(old);
                    }
                }
                if let Some(&floor) = state
                    .lsn_history
                    .range(..=oldest)
                    .next_back()
                    .map(|(k, _)| k)
                {
                    let stale_keys: Vec<u64> = state
                        .lsn_history
                        .keys()
                        .copied()
                        .take_while(|&k| k < floor)
                        .collect();
                    for k in stale_keys {
                        if let Some(old) = state.lsn_history.remove(&k) {
                            dropped_history.push(old);
                        }
                    }
                }
            } else if !state.lsn_history.is_empty() {
                dropped_history.extend(std::mem::take(&mut state.lsn_history).into_values());
            }
            if let Some(guard) = ram_guard {
                guard.publish();
            }
            (obsolete_tombs, dropped_history)
        };
        drop(dropped_history);

        if !obsolete_dirs.is_empty() || !obsolete_tombs.is_empty() {
            let files_ref = Arc::clone(files);
            let leases_ref = Arc::clone(&self.file_leases);
            files.snapshots().retire_after_readers(move || {
                let (mut remove_files, mut remove_dirs) = (Vec::new(), Vec::new());
                {
                    let mut state = leases_ref.lock().unwrap_or_else(PoisonError::into_inner);
                    for tomb in obsolete_tombs {
                        if state.pins.contains_key(&tomb) {
                            state.deferred.insert(tomb, false);
                        } else {
                            remove_files.push(tomb);
                        }
                    }
                    for dir in obsolete_dirs {
                        if state.pins.contains_key(&dir) {
                            state.deferred.insert(dir, true);
                        } else {
                            remove_dirs.push(dir);
                        }
                    }
                }
                for tomb in remove_files {
                    let _ = files_ref.remove_file(&tomb);
                }
                for dir in remove_dirs {
                    let _ = files_ref.remove_dir(&dir);
                }
            });
        }
        Ok(published)
    }

    /** Persist a new tombstone bitmap for `seg_id` at revision `rev`. */
    pub fn write_tombstones(
        &self,
        files: &dyn FileStore,
        seg_id: u64,
        rev: u64,
        bm: &RoaringBitmap,
        sync: bool,
    ) -> Result<()> {
        let mut bytes = Vec::with_capacity(bm.serialized_size());
        bm.serialize_into(&mut bytes)
            .map_err(|e| Error::io(format!("failed to serialize tombstones: {e}")))?;
        write_all_file(files, &self.tomb_path(seg_id, rev), &bytes, sync)
    }

    /** Load a persisted tombstone bitmap for `(seg_id, rev)`. */
    pub fn read_tombstones(
        &self,
        files: &dyn FileStore,
        seg_id: u64,
        rev: u64,
    ) -> Result<Arc<RoaringBitmap>> {
        if rev == 0 {
            return Ok(Arc::new(RoaringBitmap::new()));
        }
        let bytes = read_all_file(files, &self.tomb_path(seg_id, rev))?;
        let bm = RoaringBitmap::deserialize_from(bytes.as_slice())
            .map_err(|e| Error::format(format!("corrupt VectorStore tombstones: {e}")))?;
        Ok(Arc::new(bm))
    }
}

/** Database-scoped registry of all opened `VectorStore` tables cached in `FileStore::caches()`. */
#[derive(Default)]
pub struct VectorStoreRegistry {
    tables: Arc<Mutex<HashMap<u128, Arc<SharedTable>>>>,
}

impl VectorStoreRegistry {
    pub fn create_empty(&self, files: &dyn FileStore, table_id: u128) -> Result<Arc<SharedTable>> {
        let root = table_data_path(table_id);
        files.create_dir(&root)?;
        let version = Arc::new(Version::default());
        let manifest = Manifest::from_version(&version).encode();
        write_all_file(files, &format!("{root}/manifest.bin"), &manifest, true)?;
        let shared = Arc::new(SharedTable::new(table_id, version));
        self.tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(table_id, Arc::clone(&shared));
        Ok(shared)
    }

    pub fn recover_table(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
    ) -> Result<Arc<SharedTable>> {
        let table_id = table.storage.table_id;
        let root = table_data_path(table_id);
        let manifest_path = format!("{root}/manifest.bin");
        let version = if files.exists(&manifest_path)? {
            let bytes = read_all_file(files.as_ref(), &manifest_path)?;
            let manifest = Manifest::decode(&bytes)?;
            let tmp_shared = SharedTable::new(table_id, Arc::new(Version::default()));
            let mut segments = Vec::with_capacity(manifest.entries.len());
            let mut live_seg_names = Vec::with_capacity(manifest.entries.len());
            for e in manifest.entries {
                let seg_dir = tmp_shared.seg_dir(e.seg_id);
                let tombstones =
                    tmp_shared.read_tombstones(files.as_ref(), e.seg_id, e.tomb_rev)?;
                let seg = Segment::open(
                    Arc::clone(files),
                    seg_dir.clone(),
                    table,
                    e.tomb_rev,
                    tombstones,
                )?;
                // Prune any superseded or orphaned `tomb_*.roar` files inside this live segment.
                let live_tomb = (e.tomb_rev > 0).then(|| format!("tomb_{:08}.roar", e.tomb_rev));
                if let Ok(entries) = files.list(&seg_dir) {
                    for fname in entries {
                        if fname.starts_with("tomb_")
                            && fname.ends_with(".roar")
                            && live_tomb.as_deref() != Some(fname.as_str())
                        {
                            let _ = files.remove_file(&format!("{seg_dir}/{fname}"));
                        }
                    }
                }
                live_seg_names.push(format!("seg_{:012}", e.seg_id));
                segments.push(Arc::new(seg));
            }
            // Clean up any uncommitted / orphaned segment directories left by a prior crash.
            if files.exists(&root)? {
                for name in files.list(&root)? {
                    if (name.starts_with("seg_") && !live_seg_names.contains(&name))
                        || name.starts_with("tmp_restore_")
                    {
                        let _ = files.remove_dir(&format!("{root}/{name}"));
                    } else if name == "manifest.bin.tmp" {
                        let _ = files.remove_file(&format!("{root}/{name}"));
                    }
                }
            }
            Arc::new(Version {
                segments,
                next_seg_id: manifest.next_seg_id,
                generation: manifest.generation,
            })
        } else {
            files.create_dir(&root)?;
            let v = Arc::new(Version::default());
            let m = Manifest::from_version(&v).encode();
            write_all_file(files.as_ref(), &manifest_path, &m, true)?;
            v
        };
        let shared = Arc::new(SharedTable::new(table_id, version));
        let mut guard = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(Arc::clone(guard.entry(table_id).or_insert(shared)))
    }

    /**
     * Return the already-loaded [`SharedTable`] for `table`, or recover it from `manifest.bin`
     * when the table exists on disk but has not yet been loaded into this registry.
     */
    pub fn open_or_recover(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
    ) -> Result<Arc<SharedTable>> {
        let table_id = table.storage.table_id;
        if let Some(existing) = self.existing(table_id) {
            return Ok(existing);
        }
        let manifest_path = format!("{}/manifest.bin", table_data_path(table_id));
        if files.exists(&manifest_path)? {
            return self.recover_table(files, table);
        }
        Ok(self.table(table_id))
    }

    pub fn existing(&self, table_id: u128) -> Option<Arc<SharedTable>> {
        self.tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&table_id)
            .cloned()
    }

    pub fn table(&self, table_id: u128) -> Arc<SharedTable> {
        let mut guard = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            guard.entry(table_id).or_insert_with(|| {
                Arc::new(SharedTable::new(table_id, Arc::new(Version::default())))
            }),
        )
    }

    pub fn remove(&self, table_id: u128, pins: &SnapshotPins) {
        if let Some(shared) = self
            .tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&table_id)
        {
            shared.mark_gone();
        }
        let tables = Arc::clone(&self.tables);
        pins.retire_after_readers(move || {
            tables
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&table_id);
        });
    }
}
