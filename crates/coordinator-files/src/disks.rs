/*! Named local disks behind one root-relative store, with durable part moves. */

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::config::DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT;
use crate::store::remove_after_readers;
use crate::{
    DiskInfo, DiskSpace, DiskType, FileStore, RemoteBlobRef, StorageCacheStats, StoreCaches,
    StoreFile,
};

const MOVE_JOURNAL: &str = ".disk_moves";
const COPY_BUFFER: usize = 1024 * 1024;
static NEXT_MOVE: AtomicU64 = AtomicU64::new(1);

/** Whether `path` is `directory` itself or one of its descendants. */
fn path_within(path: &str, directory: &str) -> bool {
    path == directory
        || path
            .strip_prefix(directory)
            .is_some_and(|rest| rest.starts_with('/'))
}

/** Routing shared by every connection that opens the same database. */
#[derive(Default)]
struct Routing {
    locations: Mutex<HashMap<String, String>>,
    moves: Mutex<HashMap<String, (String, String)>>,
}

/** A database's default store and additional named stores sharing caches and reader pins. */
#[derive(Clone)]
pub struct DiskRegistry {
    default: Arc<dyn FileStore>,
    disks: Arc<BTreeMap<String, Arc<dyn FileStore>>>,
    paths: Arc<BTreeMap<String, PathBuf>>,
    volumes: Arc<BTreeMap<String, Vec<String>>>,
    volume_thresholds: Arc<BTreeMap<String, u8>>,
    policies: Arc<BTreeMap<String, Vec<String>>>,
    routing: Arc<Routing>,
}

impl DiskRegistry {
    /** Route a default store and named additional stores as one database. */
    pub fn new(
        default: Arc<dyn FileStore>,
        additional: BTreeMap<String, Arc<dyn FileStore>>,
    ) -> Result<DiskRegistry> {
        if additional.contains_key("default") {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "the default disk name is reserved",
            ));
        }
        let mut disks = BTreeMap::new();
        disks.insert("default".to_string(), Arc::clone(&default));
        disks.extend(additional);
        let registry = DiskRegistry {
            default: Arc::clone(&default),
            disks: Arc::new(disks),
            paths: Arc::new(BTreeMap::new()),
            volumes: Arc::new(BTreeMap::from([(
                "default".to_string(),
                vec!["default".to_string()],
            )])),
            volume_thresholds: Arc::new(BTreeMap::from([(
                "default".to_string(),
                DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT,
            )])),
            policies: Arc::new(BTreeMap::from([(
                "default".to_string(),
                vec!["default".to_string()],
            )])),
            routing: default.caches().get::<Routing>(),
        };
        registry.recover_moves()?;
        Ok(registry)
    }

    /** Record filesystem roots for disk introspection. */
    pub fn with_disk_paths(
        mut self,
        default: PathBuf,
        additional: BTreeMap<String, PathBuf>,
    ) -> Self {
        let mut paths = BTreeMap::from([("default".to_string(), default)]);
        paths.extend(additional);
        self.paths = Arc::new(paths);
        self
    }

    /** Configure ordered volumes and validate every referenced disk. */
    pub fn with_volumes(mut self, volumes: BTreeMap<String, Vec<String>>) -> Result<Self> {
        for (name, disks) in &volumes {
            if disks.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("volume {name} has no disks"),
                ));
            }
            for disk in disks {
                self.store(disk)?;
            }
        }
        self.volumes = Arc::new(volumes);
        Ok(self)
    }

    /** Configure per-volume local disk usage thresholds (`1..=100`) for hot-to-cold spillover. */
    pub fn with_volume_thresholds(mut self, thresholds: BTreeMap<String, u8>) -> Self {
        self.volume_thresholds = Arc::new(thresholds);
        self
    }

    /** Configure ordered multi-volume policies and validate each volume reference. */
    pub fn with_policies(mut self, policies: BTreeMap<String, Vec<String>>) -> Result<Self> {
        for vols in policies.values() {
            if vols.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "storage policy must contain at least one volume",
                ));
            }
            for volume in vols {
                if !self.volumes.contains_key(volume) {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("unknown volume {volume}"),
                    ));
                }
            }
        }
        self.policies = Arc::new(policies);
        Ok(self)
    }

    /** Whether a local disk has reached or exceeded `max_usage_percent`. Object disks never overflow. */
    fn disk_exceeds_threshold(&self, disk: &str, max_usage_percent: u8) -> Result<bool> {
        let info = self.disk_info(disk)?;
        if let Some(info) = &info
            && info.disk_type == DiskType::ObjectStorage
        {
            return Ok(false);
        }
        let Some(space) = self.disk_space(disk)? else {
            return Ok(false);
        };
        if space.total == 0 {
            return Ok(false);
        }
        let used = space.total.saturating_sub(space.free);
        let used_pct = used.saturating_mul(100) / space.total;
        Ok(used_pct >= u64::from(max_usage_percent))
    }

    /** Select the freest writable, healthy disk in `volume`, optionally enforcing `max_usage_percent`. */
    fn select_disk_in_volume(
        &self,
        volume: &str,
        enforce_threshold: Option<u8>,
    ) -> Result<Option<String>> {
        let disks = self.volumes.get(volume).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown volume {volume}"),
            )
        })?;
        let mut selected: Option<(&String, u64)> = None;
        for disk in disks {
            if let Some(info) = self.disk_info(disk)?
                && (info.read_only || info.has_failed)
            {
                continue;
            }
            if let Some(limit) = enforce_threshold
                && self.disk_exceeds_threshold(disk, limit)?
            {
                continue;
            }
            let free = self.disk_space(disk)?.map_or(0, |space| space.free);
            if selected.is_none_or(|(_, best)| free > best) {
                selected = Some((disk, free));
            }
        }
        Ok(selected.map(|(disk, _)| disk.clone()))
    }

    /** Lock the path-to-disk map, tolerating a panic in unrelated maintenance. */
    fn locations(&self) -> MutexGuard<'_, HashMap<String, String>> {
        self.routing
            .locations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Lock the unfinished moves recorded by this process. */
    fn moves(&self) -> MutexGuard<'_, HashMap<String, (String, String)>> {
        self.routing
            .moves
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Resolve a store by name or reject an unknown destination. */
    fn store(&self, disk: &str) -> Result<&Arc<dyn FileStore>> {
        self.disks
            .get(disk)
            .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, format!("unknown disk {disk}")))
    }

    /** Resolve a path through its current location, defaulting to the primary store. */
    fn routed(&self, path: &str) -> Result<&Arc<dyn FileStore>> {
        let disk = self.disk_of(path)?;
        self.store(&disk)
    }

    /** Record a directory or file's physical location for subsequent reads. */
    fn locate(&self, path: &str, disk: &str) {
        if is_shared_structural_dir(path) {
            return;
        }
        self.locations().insert(path.to_string(), disk.to_string());
    }

    /** Forget a path and everything below it after its name or contents go away. */
    fn forget(&self, path: &str) {
        self.locations()
            .retain(|candidate, _| !path_within(candidate, path));
    }

    /** Return the cached disk for `path` or its nearest cached ancestor directory. */
    fn cached_disk(&self, path: &str) -> Option<String> {
        let locations = self.locations();
        if let Some(disk) = locations.get(path) {
            return Some(disk.clone());
        }
        let mut parent = path;
        while let Some((prefix, _)) = parent.rsplit_once('/') {
            if let Some(disk) = locations.get(prefix) {
                return Some(disk.clone());
            }
            parent = prefix;
        }
        None
    }

    /** Cancel any unfinished moves inside `path` before deleting `path` across disks. */
    fn cancel_moves_within(&self, path: &str) -> Result<()> {
        let pending: Vec<(String, String)> = self
            .moves()
            .iter()
            .filter(|(moved_dir, _)| path_within(moved_dir, path))
            .map(|(moved_dir, (_, intent))| (moved_dir.clone(), intent.clone()))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        for (_, intent) in &pending {
            if self.default.exists(intent)? {
                self.default.remove_file(intent)?;
            }
        }
        self.default.sync_dir(MOVE_JOURNAL)?;
        let mut moves = self.moves();
        for (moved_dir, intent) in pending {
            if moves
                .get(&moved_dir)
                .is_some_and(|(_, current)| current == &intent)
            {
                moves.remove(&moved_dir);
            }
        }
        Ok(())
    }

    /** Route a moved tree through its root, discarding every cached child location. */
    fn mark_moved(&self, path: &str, disk: &str) {
        let mut locations = self.locations();
        locations.retain(|candidate, _| !path_within(candidate, path));
        if !is_shared_structural_dir(path) {
            locations.insert(path.to_string(), disk.to_string());
        }
    }

    /** Finish or roll forward every durable move left by an earlier process. */
    fn recover_moves(&self) -> Result<()> {
        for name in self.default.list(MOVE_JOURNAL)? {
            let path = format!("{MOVE_JOURNAL}/{name}");
            if name.ends_with(".intent.tmp") {
                // Uncommitted temporary intent left by a crash before atomic rename; discard.
                let _ = self.default.remove_file(&path);
                continue;
            }
            if !name.ends_with(".intent") {
                continue;
            }
            let file = self.default.open(&path)?;
            let mut bytes = vec![0; file.len()? as usize];
            file.read_exact_at(&mut bytes, 0)?;
            let text = String::from_utf8(bytes)
                .map_err(|_| Error::format("a disk move intent is not UTF-8"))?;
            let lines: Vec<&str> = text.lines().collect();
            let ["v1", source, dir, tmp, disk] = lines.as_slice() else {
                return Err(Error::format("malformed disk move intent"));
            };
            let destination = self.store(disk)?;
            if destination.exists(dir)? {
                if destination.exists(tmp)? {
                    destination.remove_dir(tmp)?;
                }
            } else if destination.exists(tmp)? {
                destination.rename_dir(tmp, dir)?;
            } else {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot recover move of {dir}: destination is missing"),
                ));
            }
            // Persist the destination rename before removing the source copy.
            destination.sync_dir(parent_dir(dir))?;
            self.mark_moved(dir, disk);
            self.store(source)?.remove_dir(dir)?;
            self.default.remove_file(&path)?;
            self.default.sync_dir(MOVE_JOURNAL)?;
            self.moves().remove(*dir);
        }
        Ok(())
    }

    /** Copy a directory tree without loading whole files into memory. */
    fn copy_dir(
        &self,
        source: &dyn FileStore,
        target: &dyn FileStore,
        from: &str,
        to: &str,
    ) -> Result<()> {
        target.create_dir(to)?;
        for name in source.list(from)? {
            let source_path = format!("{from}/{name}");
            let target_path = format!("{to}/{name}");
            if source.is_dir(&source_path)? {
                self.copy_dir(source, target, &source_path, &target_path)?;
                continue;
            }
            let input = source.open(&source_path)?;
            let output = target.create(&target_path)?;
            let len = input.len()?;
            let mut offset = 0;
            let mut buffer = vec![0; COPY_BUFFER.min(len.max(1) as usize)];
            while offset < len {
                let count = buffer.len().min((len - offset) as usize);
                input.read_exact_at(&mut buffer[..count], offset)?;
                output.write_all_at(&buffer[..count], offset)?;
                offset += count as u64;
            }
            output.sync()?;
        }
        target.sync_dir(to)
    }

    /** Write and sync the recovery record of a move atomically via temp file + rename. */
    fn write_intent(
        &self,
        source: &str,
        dir: &str,
        tmp: &str,
        disk: &str,
        id: u64,
    ) -> Result<String> {
        self.default.create_dir(MOVE_JOURNAL)?;
        let tmp_path = format!("{MOVE_JOURNAL}/{id}.intent.tmp");
        let path = format!("{MOVE_JOURNAL}/{id}.intent");
        let body = format!("v1\n{source}\n{dir}\n{tmp}\n{disk}\n");
        let file = self.default.create(&tmp_path)?;
        if let Err(err) = file
            .write_all_at(body.as_bytes(), 0)
            .and_then(|()| file.sync())
        {
            drop(file);
            let _ = self.default.remove_file(&tmp_path);
            return Err(err);
        }
        drop(file);
        if let Err(err) = self.default.rename_new(&tmp_path, &path) {
            let _ = self.default.remove_file(&tmp_path);
            return Err(err);
        }
        self.default.sync_dir(MOVE_JOURNAL)?;
        Ok(path)
    }
}

impl FileStore for DiskRegistry {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        if self.disks.len() == 1 {
            return self.default.open(path);
        }
        if let Some(disk) = self.cached_disk(path) {
            return self.store(&disk)?.open(path);
        }
        if self.default.exists(path)? {
            return self.default.open(path);
        }
        for (disk, store) in self
            .disks
            .iter()
            .filter(|(disk, _)| disk.as_str() != "default")
        {
            if store.exists(path)? {
                self.locate(path, disk);
                return store.open(path);
            }
        }
        self.default.open(path)
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        if self.disks.len() == 1 {
            return self.default.open_read(path);
        }
        if let Some(disk) = self.cached_disk(path) {
            return self.store(&disk)?.open_read(path);
        }
        if self.default.exists(path)? {
            return self.default.open_read(path);
        }
        for (disk, store) in self
            .disks
            .iter()
            .filter(|(disk, _)| disk.as_str() != "default")
        {
            if store.exists(path)? {
                self.locate(path, disk);
                return store.open_read(path);
            }
        }
        self.default.open_read(path)
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.routed(path)?.create(path)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        if self.disks.len() == 1 {
            return self.default.exists(path);
        }
        if let Some(disk) = self.cached_disk(path) {
            return self.store(&disk)?.exists(path);
        }
        if self.default.exists(path)? {
            return Ok(true);
        }
        for (disk, store) in self
            .disks
            .iter()
            .filter(|(disk, _)| disk.as_str() != "default")
        {
            if store.exists(path)? {
                self.locate(path, disk);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        if self.disks.len() == 1 {
            return self.default.is_dir(path);
        }
        if let Some(disk) = self.cached_disk(path) {
            return self.store(&disk)?.is_dir(path);
        }
        if self.default.is_dir(path)? {
            return Ok(true);
        }
        for (disk, store) in self
            .disks
            .iter()
            .filter(|(disk, _)| disk.as_str() != "default")
        {
            if store.is_dir(path)? {
                self.locate(path, disk);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        let disk = self.disk_of(path)?;
        self.locate(path, &disk);
        self.store(&disk)?.create_dir(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        self.routed(path)?.remove_file(path)?;
        self.forget(path);
        Ok(())
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        // Clear pending move intents before removing destination directories so a crash or
        // subsequent restart never sees an intent pointing to a deleted destination.
        self.cancel_moves_within(path)?;
        if self.disks.len() == 1 {
            self.default.remove_dir(path)?;
            self.forget(path);
            return Ok(());
        }
        // A table directory (`store/<3hex>/<uuid>`) can hold parts across multiple tiers
        // (e.g. hot local NVMe + cold S3/R2). Remove `path` from every disk where it exists
        // so `DROP TABLE` never leaves orphaned parts or remote blobs behind.
        for store in self.disks.values() {
            if store.exists(path)? {
                store.remove_dir(path)?;
            }
        }
        self.forget(path);
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        let mut owners: HashMap<String, Option<&str>> = HashMap::new();
        for (disk, store) in self.disks.iter() {
            for name in store.list(path)? {
                owners
                    .entry(name)
                    .and_modify(|existing| {
                        // Entry exists on multiple disks: never pin it to a single disk.
                        *existing = None;
                    })
                    .or_insert(Some(disk.as_str()));
            }
        }
        for (name, unique_disk) in &owners {
            if let Some(disk) = unique_disk
                && *disk != "default"
            {
                let child = if path.is_empty() {
                    name.clone()
                } else {
                    format!("{path}/{name}")
                };
                if !is_shared_structural_dir(&child) && !self.locations().contains_key(&child) {
                    self.locate(&child, disk);
                }
            }
        }
        let mut names: Vec<String> = owners.into_keys().collect();
        names.sort();
        Ok(names)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let source = self.disk_of(from)?;
        let target = self.disk_of(to)?;
        if source == target {
            self.store(&source)?.rename(from, to)?;
            self.forget(from);
            self.mark_moved(to, &source);
            return Ok(());
        }
        let source_store = self.store(&source)?;
        let target_store = self.store(&target)?;
        let input = source_store.open(from)?;
        let len = input.len()?;
        let id = NEXT_MOVE.fetch_add(1, Ordering::Relaxed);
        let tmp = format!("{to}.xmove_{id}.tmp");
        let dst_parent = parent_dir(to);
        if !dst_parent.is_empty() {
            target_store.create_dir(dst_parent)?;
        }
        let output = target_store.create(&tmp)?;
        let copy_res: Result<()> = (|| {
            let mut offset = 0u64;
            let mut buffer = vec![0u8; COPY_BUFFER.min(len.max(1) as usize)];
            while offset < len {
                let count = buffer.len().min((len - offset) as usize);
                input.read_exact_at(&mut buffer[..count], offset)?;
                output.write_all_at(&buffer[..count], offset)?;
                offset += count as u64;
            }
            output.sync()
        })();
        drop(output);
        if let Err(err) = copy_res {
            let _ = target_store.remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = target_store.rename(&tmp, to) {
            let _ = target_store.remove_file(&tmp);
            return Err(err);
        }
        target_store.sync_dir(dst_parent)?;
        drop(input);
        source_store.remove_file(from)?;
        self.forget(from);
        self.mark_moved(to, &target);
        Ok(())
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        let source = self.disk_of(from)?;
        self.store(&source)?.rename_new(from, to)?;
        self.forget(from);
        self.mark_moved(to, &source);
        Ok(())
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        let source = self.disk_of(from)?;
        self.store(&source)?.hard_link(from, to)?;
        self.locate(to, &source);
        Ok(())
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        let pending: Vec<String> = self
            .moves()
            .keys()
            .filter(|moved_dir| path_within(moved_dir, from))
            .cloned()
            .collect();
        for moved_dir in pending {
            self.finish_move(&moved_dir)?;
        }
        let source = self.disk_of(from)?;
        self.store(&source)?.rename_dir(from, to)?;
        self.forget(from);
        self.mark_moved(to, &source);
        Ok(())
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        self.routed(path)?.sync_dir(path)
    }

    fn durable(&self) -> bool {
        self.disks.values().any(|store| store.durable())
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        self.default.space()
    }

    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.default.snapshots()
    }

    fn caches(&self) -> &Arc<StoreCaches> {
        self.default.caches()
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        remove_after_readers(self, paths)
    }

    fn disk_of(&self, path: &str) -> Result<String> {
        if let Some(disk) = self.cached_disk(path) {
            return Ok(disk);
        }
        // On cache miss (e.g. after clean restart), probe non-default disks for non-shared
        // paths and their non-shared ancestors before defaulting to `"default"`.
        if self.disks.len() > 1 && !path.is_empty() && !is_shared_structural_dir(path) {
            let mut probe = path;
            loop {
                if self.default.exists(probe)? {
                    return Ok("default".to_string());
                }
                for (disk, store) in self
                    .disks
                    .iter()
                    .filter(|(disk, _)| disk.as_str() != "default")
                {
                    if store.exists(probe)? {
                        self.locate(probe, disk);
                        return Ok(disk.clone());
                    }
                }
                let Some((parent, _)) = probe.rsplit_once('/') else {
                    break;
                };
                if parent.is_empty() || is_shared_structural_dir(parent) {
                    break;
                }
                probe = parent;
            }
        }
        Ok("default".to_string())
    }

    fn disk_names(&self) -> Vec<String> {
        self.disks.keys().cloned().collect()
    }

    fn storage_policies(&self) -> Vec<crate::StoragePolicyInfo> {
        let mut out = Vec::new();
        for (name, volumes) in self.policies.iter() {
            for volume in volumes {
                out.push(crate::StoragePolicyInfo {
                    name: name.clone(),
                    volume: volume.clone(),
                    disks: self.volumes.get(volume).cloned().unwrap_or_default(),
                });
            }
        }
        out
    }

    fn disk_path(&self, disk: &str) -> Result<String> {
        let store = self.store(disk)?;
        if let Some(path) = self.paths.get(disk) {
            return Ok(path.to_string_lossy().into_owned());
        }
        store.disk_path("default")
    }

    fn disk_space(&self, disk: &str) -> Result<Option<DiskSpace>> {
        self.store(disk)?.space()
    }

    fn disk_for_volume(&self, volume: &str) -> Result<String> {
        self.select_disk_in_volume(volume, None)?.ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("volume {volume} has no writable healthy disks"),
            )
        })
    }

    fn disk_for_policy(&self, policy: &str) -> Result<String> {
        let volumes = self.policies.get(policy).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown storage policy {policy}"),
            )
        })?;
        // Walk ordered volumes (hot -> warm -> cold) and pick the first volume with a writable
        // disk below its configured max_disk_usage_percent threshold.
        for volume in volumes {
            let threshold = self
                .volume_thresholds
                .get(volume)
                .copied()
                .unwrap_or(DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT);
            if let Some(disk) = self.select_disk_in_volume(volume, Some(threshold))? {
                return Ok(disk);
            }
        }
        // Fallback: if every local volume exceeded its soft threshold, pick the last writable volume
        // in the chain (typically cold object storage or the freest available disk).
        for volume in volumes.iter().rev() {
            if let Some(disk) = self.select_disk_in_volume(volume, None)? {
                return Ok(disk);
            }
        }
        Err(Error::new(
            ErrorCode::IoError,
            format!("storage policy {policy} has no writable disks"),
        ))
    }

    fn disk_info(&self, disk: &str) -> Result<Option<DiskInfo>> {
        let store = self.store(disk)?;
        let Some(mut info) = store.disk_info("default")? else {
            return Ok(None);
        };
        info.name = disk.to_string();
        if info.path.is_empty()
            && let Some(path) = self.paths.get(disk)
        {
            info.path = path.to_string_lossy().into_owned();
        }
        Ok(Some(info))
    }

    fn storage_cache_stats(&self) -> Vec<StorageCacheStats> {
        let mut out = Vec::new();
        for store in self.disks.values() {
            out.extend(store.storage_cache_stats());
        }
        out
    }

    fn remote_io_counters(&self) -> Option<crate::RemoteIoCounters> {
        let mut total: Option<crate::RemoteIoCounters> = None;
        for store in self.disks.values() {
            if let Some(counters) = store.remote_io_counters() {
                total = Some(match total {
                    Some(acc) => acc.saturating_add(counters),
                    None => counters,
                });
            }
        }
        total
    }

    fn drop_storage_cache(&self, disk: Option<&str>) -> Result<u64> {
        if let Some(name) = disk {
            return self.store(name)?.drop_storage_cache(Some(name));
        }
        let mut evicted = 0u64;
        for (name, store) in self.disks.iter() {
            evicted = evicted.saturating_add(store.drop_storage_cache(Some(name))?);
        }
        Ok(evicted)
    }

    fn sync_remote_metadata(&self, disk: Option<&str>) -> Result<usize> {
        if let Some(name) = disk {
            return self.store(name)?.sync_remote_metadata(Some(name));
        }
        let mut synced = 0usize;
        for (name, store) in self.disks.iter() {
            synced += store.sync_remote_metadata(Some(name))?;
        }
        Ok(synced)
    }

    fn spillover_disk_for(&self, policy: &str, current_disk: &str) -> Result<Option<String>> {
        let Some(volumes) = self.policies.get(policy) else {
            return Ok(None);
        };
        if volumes.len() <= 1 {
            return Ok(None);
        }
        let Some(vol_idx) = volumes.iter().position(|vol| {
            self.volumes
                .get(vol)
                .is_some_and(|disks| disks.iter().any(|d| d == current_disk))
        }) else {
            return Ok(None);
        };
        let threshold = self
            .volume_thresholds
            .get(&volumes[vol_idx])
            .copied()
            .unwrap_or(DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT);
        if !self.disk_exceeds_threshold(current_disk, threshold)? {
            return Ok(None);
        }
        for next_vol in &volumes[vol_idx + 1..] {
            let next_threshold = self
                .volume_thresholds
                .get(next_vol)
                .copied()
                .unwrap_or(DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT);
            if let Some(target) = self.select_disk_in_volume(next_vol, Some(next_threshold))?
                && target != current_disk
            {
                return Ok(Some(target));
            }
        }
        Ok(None)
    }

    fn remote_blob_ref(&self, path: &str) -> Result<Option<RemoteBlobRef>> {
        let disk = self.disk_of(path)?;
        self.store(&disk)?.remote_blob_ref(path)
    }

    fn attach_remote_blob(&self, path: &str, blob: &RemoteBlobRef) -> Result<bool> {
        let mut matched: Option<String> = None;
        // First try the hint disk name if present, then scan all registered disks for a matching bucket_identity.
        if let Some(store) = self.disks.get(&blob.disk_name)
            && store.attach_remote_blob(path, blob)?
        {
            matched = Some(blob.disk_name.clone());
        } else {
            for (name, store) in self.disks.iter() {
                if name == &blob.disk_name {
                    continue;
                }
                if store.attach_remote_blob(path, blob)? {
                    matched = Some(name.clone());
                    break;
                }
            }
        }
        let Some(disk_name) = matched else {
            return Ok(false);
        };
        // Ensure the parent staging part directory (including the 4-component part root
        // `store/<3hex>/<uuid>/<part_dir>` when attaching nested projection files) routes to the
        // matched object disk so subsequent `rename_dir(tmp, final)` publishes inside the object disk.
        let mut dir_to_route = path.rsplit_once('/').map(|(p, _)| p);
        while let Some(dir) = dir_to_route {
            if self.default.is_dir(dir).unwrap_or(false)
                && self
                    .default
                    .list(dir)
                    .is_ok_and(|entries| entries.is_empty())
            {
                let _ = self.default.remove_dir(dir);
            }
            self.locate(dir, &disk_name);
            // Stop at the 4-component part directory (`store/<3hex>/<uuid>/<part_dir>`), never
            // re-routing the shared table directory (`store/<3hex>/<uuid>`) itself.
            if dir.split('/').count() <= 4 {
                break;
            }
            dir_to_route = dir.rsplit_once('/').map(|(p, _)| p);
        }
        self.locate(path, &disk_name);
        Ok(true)
    }

    fn copy_remote_blob(
        &self,
        path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        let disk = self.disk_of(path)?;
        self.store(&disk)?
            .copy_remote_blob(path, src_bucket_root, src_key, expected_size, crc32c)
    }

    fn set_remote_gc_enabled(&self, enabled: bool) {
        for store in self.disks.values() {
            store.set_remote_gc_enabled(enabled);
        }
    }

    fn place_on_disk(&self, disk: &str, dir: &str) -> Result<()> {
        let target = self.store(disk)?;
        if let Some(owner) = self.default.path_owner(dir) {
            target.assign_path_owner(dir, &owner)?;
        }
        self.locate(dir, disk);
        Ok(())
    }

    fn move_dir_to_disk(&self, disk: &str, dir: &str) -> Result<()> {
        let target = self.store(disk)?;
        let source_name = self.disk_of(dir)?;
        if source_name == disk {
            return Ok(());
        }
        if self.moves().contains_key(dir) {
            // Complete the prior move to `source_name` before starting a new move to `disk`.
            self.finish_move(dir)?;
        }
        if target.exists(dir)? {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("destination part {dir} already exists on disk {disk}"),
            ));
        }
        let source = self.store(&source_name)?;
        let owner = source
            .path_owner(dir)
            .or_else(|| self.default.path_owner(dir));
        if let Some(owner) = &owner {
            target.assign_path_owner(dir, owner)?;
        }
        let id = NEXT_MOVE.fetch_add(1, Ordering::Relaxed);
        let tmp = format!("{dir}.move_{id}");
        if target.exists(&tmp)? {
            target.remove_dir(&tmp)?;
        }
        if let Some(owner) = &owner {
            target.assign_path_owner(&tmp, owner)?;
        }
        self.locate(&tmp, disk);
        if let Err(err) = self.copy_dir(&**source, &**target, dir, &tmp) {
            let _ = target.remove_dir(&tmp);
            self.forget(&tmp);
            return Err(err);
        }
        let intent = self.write_intent(&source_name, dir, &tmp, disk, id)?;
        if let Err(err) = target.rename_dir(&tmp, dir) {
            if !target.exists(dir).unwrap_or(false) {
                let _ = target.remove_dir(&tmp);
                let _ = self.default.remove_file(&intent);
                let _ = self.default.sync_dir(MOVE_JOURNAL);
            }
            self.forget(&tmp);
            return Err(err);
        }
        target.sync_dir(parent_dir(dir))?;
        target.sync_dir(dir)?;
        self.forget(&tmp);
        self.mark_moved(dir, disk);
        self.moves().insert(dir.to_string(), (source_name, intent));
        Ok(())
    }

    fn finish_move(&self, dir: &str) -> Result<()> {
        let Some((source, intent)) = self.moves().get(dir).cloned() else {
            return Ok(());
        };
        self.store(&source)?.remove_dir(dir)?;
        self.default.remove_file(&intent)?;
        self.default.sync_dir(MOVE_JOURNAL)?;
        self.moves().remove(dir);
        Ok(())
    }

    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        self.default.assign_path_owner(path, db_prefix)
    }

    fn path_owner(&self, path: &str) -> Option<String> {
        self.default.path_owner(path)
    }
}

fn parent_dir(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}

/**
 * Shared structural directories that span multiple disks (root, `store`, `store/<3hex>`,
 * `store/<3hex>/<uuid>`, `metadata`, `metadata/<db>`) must never be pinned to a single
 * non-default disk in `Routing::locations`.
 */
fn is_shared_structural_dir(path: &str) -> bool {
    if path.is_empty() || path == "store" || path == "metadata" {
        return true;
    }
    if let Some(rest) = path.strip_prefix("store/") {
        return rest.matches('/').count() <= 1;
    }
    if let Some(rest) = path.strip_prefix("metadata/") {
        return !rest.contains('/');
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DiskFiles;

    #[test]
    fn a_part_moves_and_finishes_on_its_destination() {
        let root = std::env::temp_dir().join(format!("disk_registry_root_{}", std::process::id()));
        let cold = std::env::temp_dir().join(format!("disk_registry_cold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let cold_store = Arc::new(DiskFiles::new(&cold));
        let files = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([("cold".to_string(), cold_store as Arc<dyn FileStore>)]),
        )
        .unwrap();
        files.create_dir("7/part").unwrap();
        files
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"x", 0)
            .unwrap();
        files.move_dir_to_disk("cold", "7/part").unwrap();
        assert!(files.exists("7/part/meta").unwrap());
        files.finish_move("7/part").unwrap();
        assert!(!default.exists("7/part").unwrap());
        assert_eq!(files.disk_of("7/part").unwrap(), "cold");
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
    }

    #[test]
    fn an_unfinished_move_recovers_from_its_intent() {
        let root = std::env::temp_dir().join(format!("disk_recovery_root_{}", std::process::id()));
        let cold = std::env::temp_dir().join(format!("disk_recovery_cold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let files = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([(
                "cold".to_string(),
                Arc::new(DiskFiles::new(&cold)) as Arc<dyn FileStore>,
            )]),
        )
        .unwrap();
        files.create_dir("7/part").unwrap();
        files
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"rows", 0)
            .unwrap();
        files.move_dir_to_disk("cold", "7/part").unwrap();
        assert!(default.exists("7/part").unwrap());
        drop(files);

        let recovered = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([(
                "cold".to_string(),
                Arc::new(DiskFiles::new(&cold)) as Arc<dyn FileStore>,
            )]),
        )
        .unwrap();
        assert_eq!(recovered.disk_of("7/part").unwrap(), "cold");
        assert!(!default.exists("7/part").unwrap());
        assert_eq!(recovered.open("7/part/meta").unwrap().len().unwrap(), 4);
        recovered.move_dir_to_disk("default", "7/part").unwrap();
        recovered.finish_move("7/part").unwrap();
        assert_eq!(recovered.open("7/part/meta").unwrap().len().unwrap(), 4);
        assert!(!cold.join("7/part").exists());
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
    }

    #[test]
    fn cached_child_routes_follow_moves_across_registries() {
        let root =
            std::env::temp_dir().join(format!("disk_shared_routing_root_{}", std::process::id()));
        let cold =
            std::env::temp_dir().join(format!("disk_shared_routing_cold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let cold_store = Arc::new(DiskFiles::new(&cold));
        let registry = || {
            DiskRegistry::new(
                Arc::clone(&default),
                BTreeMap::from([(
                    "cold".to_string(),
                    Arc::clone(&cold_store) as Arc<dyn FileStore>,
                )]),
            )
            .unwrap()
        };
        let first = registry();
        let second = registry();
        first.place_on_disk("cold", "7/part").unwrap();
        first.create_dir("7/part").unwrap();
        first
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"rows", 0)
            .unwrap();
        assert_eq!(second.open("7/part/meta").unwrap().len().unwrap(), 4);

        first.move_dir_to_disk("default", "7/part").unwrap();
        first.finish_move("7/part").unwrap();
        assert!(!cold_store.exists("7/part").unwrap());
        assert_eq!(second.disk_of("7/part/meta").unwrap(), "default");
        assert_eq!(second.open("7/part/meta").unwrap().len().unwrap(), 4);

        second.move_dir_to_disk("cold", "7/part").unwrap();
        second.finish_move("7/part").unwrap();
        assert!(!default.exists("7/part").unwrap());
        assert_eq!(first.open("7/part/meta").unwrap().len().unwrap(), 4);

        second.rename_dir("7/part", "7/renamed").unwrap();
        assert_eq!(first.open("7/renamed/meta").unwrap().len().unwrap(), 4);
        second.remove_dir("7/renamed").unwrap();
        assert!(!first.exists("7/renamed/meta").unwrap());
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
    }

    #[test]
    fn multi_volume_policy_spills_from_full_local_volume_to_cold_tier() {
        let root = std::env::temp_dir().join(format!("disk_tier_root_{}", std::process::id()));
        let cold = std::env::temp_dir().join(format!("disk_tier_cold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&cold).unwrap();
        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let cold_store: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&cold));
        let files = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([("cold".to_string(), cold_store)]),
        )
        .unwrap()
        .with_volumes(BTreeMap::from([
            ("hot".to_string(), vec!["default".to_string()]),
            ("cold_vol".to_string(), vec!["cold".to_string()]),
        ]))
        .unwrap()
        .with_volume_thresholds(BTreeMap::from([
            // Threshold 1% ensures any non-empty filesystem triggers spillover onto `cold_vol`.
            ("hot".to_string(), 1),
            ("cold_vol".to_string(), 100),
        ]))
        .with_policies(BTreeMap::from([(
            "tiered".to_string(),
            vec!["hot".to_string(), "cold_vol".to_string()],
        )]))
        .unwrap();

        assert_eq!(files.disk_for_policy("tiered").unwrap(), "cold");
        assert_eq!(
            files.spillover_disk_for("tiered", "default").unwrap(),
            Some("cold".to_string())
        );
        assert_eq!(files.spillover_disk_for("tiered", "cold").unwrap(), None);
        let policies = files.storage_policies();
        let tiered_vols: Vec<&str> = policies
            .iter()
            .filter(|p| p.name == "tiered")
            .map(|p| p.volume.as_str())
            .collect();
        assert_eq!(tiered_vols, vec!["hot", "cold_vol"]);

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
    }

    #[test]
    fn remote_io_counters_forward_and_sum_through_registry_and_recovery() {
        use crate::{MemFiles, RecoveryFiles, RemoteIoCounters};

        struct MockRemoteStore {
            inner: MemFiles,
            counters: RemoteIoCounters,
        }

        impl FileStore for MockRemoteStore {
            fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
                self.inner.open(path)
            }
            fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
                self.inner.create(path)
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
                self.inner.remove_file(path)
            }
            fn remove_dir(&self, path: &str) -> Result<()> {
                self.inner.remove_dir(path)
            }
            fn list(&self, path: &str) -> Result<Vec<String>> {
                self.inner.list(path)
            }
            fn rename(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename(from, to)
            }
            fn rename_new(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename_new(from, to)
            }
            fn hard_link(&self, from: &str, to: &str) -> Result<()> {
                self.inner.hard_link(from, to)
            }
            fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename_dir(from, to)
            }
            fn sync_dir(&self, path: &str) -> Result<()> {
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
            fn remote_io_counters(&self) -> Option<RemoteIoCounters> {
                Some(self.counters)
            }
        }

        let local: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        assert_eq!(local.remote_io_counters(), None);

        let local_only_registry = DiskRegistry::new(Arc::clone(&local), BTreeMap::new()).unwrap();
        assert_eq!(local_only_registry.remote_io_counters(), None);

        let c1 = RemoteIoCounters {
            requests: 3,
            bytes_read: 4096,
            cache_hits: 5,
            cache_misses: 3,
        };
        let c2 = RemoteIoCounters {
            requests: 2,
            bytes_read: 2048,
            cache_hits: 1,
            cache_misses: 2,
        };
        let r1: Arc<dyn FileStore> = Arc::new(MockRemoteStore {
            inner: MemFiles::new(),
            counters: c1,
        });
        let r2: Arc<dyn FileStore> = Arc::new(MockRemoteStore {
            inner: MemFiles::new(),
            counters: c2,
        });
        let registry = DiskRegistry::new(
            Arc::clone(&local),
            BTreeMap::from([("s3_a".to_string(), r1), ("r2_b".to_string(), r2)]),
        )
        .unwrap();
        let expected = RemoteIoCounters {
            requests: 5,
            bytes_read: 6144,
            cache_hits: 6,
            cache_misses: 5,
        };
        assert_eq!(registry.remote_io_counters(), Some(expected));
        assert_eq!(expected.saturating_sub(c1), c2);
        assert!(c1.saturating_sub(c1).is_empty());

        let wrapped = RecoveryFiles::new(Arc::new(registry), None);
        assert_eq!(wrapped.remote_io_counters(), Some(expected));
    }

    #[test]
    fn child_reads_during_pending_move_route_to_destination_without_cache_poisoning() {
        let root = std::env::temp_dir().join(format!(
            "disk_pending_move_routing_root_{}",
            std::process::id()
        ));
        let cold1 = std::env::temp_dir().join(format!(
            "disk_pending_move_routing_cold1_{}",
            std::process::id()
        ));
        let cold2 = std::env::temp_dir().join(format!(
            "disk_pending_move_routing_cold2_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold1);
        let _ = std::fs::remove_dir_all(&cold2);

        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let cold1_store: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&cold1));
        let cold2_store: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&cold2));
        let files = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([
                ("cold1".to_string(), Arc::clone(&cold1_store)),
                ("cold2".to_string(), Arc::clone(&cold2_store)),
            ]),
        )
        .unwrap();

        files.place_on_disk("cold1", "7/part").unwrap();
        files.create_dir("7/part").unwrap();
        files
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"v1", 0)
            .unwrap();

        // Start a move from cold1 -> cold2 without finishing yet so both copies exist on disk.
        files.move_dir_to_disk("cold2", "7/part").unwrap();
        assert!(cold1_store.exists("7/part/meta").unwrap());
        assert!(cold2_store.exists("7/part/meta").unwrap());

        // Overwrite the destination copy and verify child reads/exists route to cold2 (not stale cold1).
        files
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"v2-updated", 0)
            .unwrap();
        assert!(files.exists("7/part/meta").unwrap());
        assert_eq!(files.open("7/part/meta").unwrap().len().unwrap(), 10);
        assert_eq!(files.open_read("7/part/meta").unwrap().len().unwrap(), 10);

        // Finishing the move deletes cold1; child reads must keep working because locations was not
        // poisoned with `7/part/meta -> cold1`.
        files.finish_move("7/part").unwrap();
        assert!(!cold1_store.exists("7/part").unwrap());
        assert!(files.exists("7/part/meta").unwrap());
        assert_eq!(files.open("7/part/meta").unwrap().len().unwrap(), 10);
        assert_eq!(files.open_read("7/part/meta").unwrap().len().unwrap(), 10);

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold1);
        let _ = std::fs::remove_dir_all(&cold2);
    }

    #[test]
    fn remove_dir_cancels_pending_move_intent_so_restart_recovers_cleanly() {
        let root = std::env::temp_dir().join(format!(
            "disk_remove_pending_move_root_{}",
            std::process::id()
        ));
        let cold = std::env::temp_dir().join(format!(
            "disk_remove_pending_move_cold_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);

        let default: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&root));
        let cold_store: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&cold));
        let files = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([("cold".to_string(), Arc::clone(&cold_store))]),
        )
        .unwrap();

        files.create_dir("7/part").unwrap();
        files
            .create("7/part/meta")
            .unwrap()
            .write_all_at(b"rows", 0)
            .unwrap();
        files.move_dir_to_disk("cold", "7/part").unwrap();

        // Simulate DROP TABLE / DROP PARTITION removing the parent directory before finish_move.
        files.remove_dir("7").unwrap();
        assert!(!default.exists("7/part").unwrap());
        assert!(!cold_store.exists("7/part").unwrap());
        drop(files);

        // Restarting must succeed instead of failing in recover_moves with "destination is missing".
        let recovered = DiskRegistry::new(
            Arc::clone(&default),
            BTreeMap::from([("cold".to_string(), Arc::clone(&cold_store))]),
        )
        .unwrap();
        assert!(!recovered.exists("7/part/meta").unwrap());

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&cold);
    }
}
