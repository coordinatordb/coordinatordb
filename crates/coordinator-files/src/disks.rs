/*! Named local disks behind one root-relative store, with durable part moves. */

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::store::remove_after_readers;
use crate::{DiskSpace, FileStore, StoreCaches, StoreFile};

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
    policies: Arc<BTreeMap<String, String>>,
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
            volumes: Arc::new(BTreeMap::new()),
            policies: Arc::new(BTreeMap::from([(
                "default".to_string(),
                "default".to_string(),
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

    /** Configure policies and validate each volume reference. */
    pub fn with_policies(mut self, policies: BTreeMap<String, String>) -> Result<Self> {
        for volume in policies.values() {
            self.disk_for_volume(volume)?;
        }
        self.policies = Arc::new(policies);
        Ok(self)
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
        self.locations().insert(path.to_string(), disk.to_string());
    }

    /** Forget a path and everything below it after its name or contents go away. */
    fn forget(&self, path: &str) {
        self.locations()
            .retain(|candidate, _| !path_within(candidate, path));
    }

    /** Route a moved tree through its root, discarding every cached child location. */
    fn mark_moved(&self, path: &str, disk: &str) {
        let mut locations = self.locations();
        locations.retain(|candidate, _| !path_within(candidate, path));
        locations.insert(path.to_string(), disk.to_string());
    }

    /** Finish or roll forward every durable move left by an earlier process. */
    fn recover_moves(&self) -> Result<()> {
        for name in self.default.list(MOVE_JOURNAL)? {
            if !name.ends_with(".intent") {
                continue;
            }
            let path = format!("{MOVE_JOURNAL}/{name}");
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
            self.mark_moved(dir, disk);
            self.store(source)?.remove_dir(dir)?;
            self.default.remove_file(&path)?;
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

    /** Write and sync the recovery record of a move. */
    fn write_intent(
        &self,
        source: &str,
        dir: &str,
        tmp: &str,
        disk: &str,
        id: u64,
    ) -> Result<String> {
        self.default.create_dir(MOVE_JOURNAL)?;
        let path = format!("{MOVE_JOURNAL}/{id}.intent");
        self.default.create(&path)?.write_all_at(
            format!("v1\n{source}\n{dir}\n{tmp}\n{disk}\n").as_bytes(),
            0,
        )?;
        self.default.open(&path)?.sync()?;
        self.default.sync_dir(MOVE_JOURNAL)?;
        Ok(path)
    }
}

impl FileStore for DiskRegistry {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        if self.disks.len() == 1 {
            return self.default.open(path);
        }
        if let Some(disk) = self.locations().get(path).cloned() {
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
        if let Some(disk) = self.locations().get(path).cloned() {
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
        if let Some(disk) = self.locations().get(path).cloned() {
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
        if let Some(disk) = self.locations().get(path).cloned() {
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
        self.routed(path)?.remove_dir(path)?;
        self.forget(path);
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        let mut names = BTreeSet::new();
        for (disk, store) in self.disks.iter() {
            for name in store.list(path)? {
                let child = if path.is_empty() {
                    name.clone()
                } else {
                    format!("{path}/{name}")
                };
                if !self.locations().contains_key(&child) {
                    self.locate(&child, disk);
                }
                names.insert(name);
            }
        }
        Ok(names.into_iter().collect())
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
        let input = self.store(&source)?.open(from)?;
        let output = self.store(&target)?.create(to)?;
        let mut bytes = vec![0; input.len()? as usize];
        input.read_exact_at(&mut bytes, 0)?;
        output.write_all_at(&bytes, 0)?;
        output.sync()?;
        self.store(&source)?.remove_file(from)?;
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
        let locations = self.locations();
        if let Some(disk) = locations.get(path) {
            return Ok(disk.clone());
        }
        let mut parent = path;
        while let Some((prefix, _)) = parent.rsplit_once('/') {
            if let Some(disk) = locations.get(prefix) {
                return Ok(disk.clone());
            }
            parent = prefix;
        }
        Ok("default".to_string())
    }

    fn disk_names(&self) -> Vec<String> {
        self.disks.keys().cloned().collect()
    }

    fn storage_policies(&self) -> Vec<crate::StoragePolicyInfo> {
        self.policies
            .iter()
            .map(|(name, volume)| crate::StoragePolicyInfo {
                name: name.clone(),
                volume: volume.clone(),
                disks: self.volumes.get(volume).cloned().unwrap_or_default(),
            })
            .collect()
    }

    fn disk_path(&self, disk: &str) -> Result<String> {
        self.store(disk)?;
        Ok(self
            .paths
            .get(disk)
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default())
    }

    fn disk_space(&self, disk: &str) -> Result<Option<DiskSpace>> {
        self.store(disk)?.space()
    }

    fn disk_for_volume(&self, volume: &str) -> Result<String> {
        let disks = self.volumes.get(volume).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown volume {volume}"),
            )
        })?;
        let mut selected: Option<(&String, u64)> = None;
        for disk in disks {
            let free = self.disk_space(disk)?.map_or(0, |space| space.free);
            if selected.is_none_or(|(_, best)| free > best) {
                selected = Some((disk, free));
            }
        }
        selected
            .map(|(disk, _)| disk.clone())
            .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, "volume has no disks"))
    }

    fn disk_for_policy(&self, policy: &str) -> Result<String> {
        let volume = self.policies.get(policy).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown storage policy {policy}"),
            )
        })?;
        self.disk_for_volume(volume)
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
            self.mark_moved(dir, disk);
            return Ok(());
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
        self.copy_dir(&**source, &**target, dir, &tmp)?;
        let intent = self.write_intent(&source_name, dir, &tmp, disk, id)?;
        if target.exists(dir)? {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("destination part {dir} already exists on disk {disk}"),
            ));
        }
        target.rename_dir(&tmp, dir)?;
        target.sync_dir(dir)?;
        self.mark_moved(dir, disk);
        self.moves().insert(dir.to_string(), (source_name, intent));
        Ok(())
    }

    fn finish_move(&self, dir: &str) -> Result<()> {
        let Some((source, intent)) = self.moves().remove(dir) else {
            return Ok(());
        };
        self.store(&source)?.remove_dir(dir)?;
        self.default.remove_file(&intent)?;
        Ok(())
    }

    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        self.default.assign_path_owner(path, db_prefix)
    }

    fn path_owner(&self, path: &str) -> Option<String> {
        self.default.path_owner(path)
    }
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
}
