/*!
 * The server database directory, routing each SQL database into its own two-tier
 * container pair (`<db>-head.cdb` + lazy 1 GiB `<db>-data-N.cdb` segments) under
 * an exclusive OS lock on `system-head.cdb`.
 */

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::container::format::{
    DEFAULT_MAX_SEGMENT_SIZE, SYSTEM_DB_PREFIX, is_valid_db_prefix, parse_data_segment_file_name,
    parse_head_file_name,
};
use crate::container::{ContainerConfig, ContainerStore};
use crate::store::check_path;
use crate::{DirectoryLock, DiskSpace, FileStore, StoreCaches, StoreFile};

/**
 * Shared multi-database container hub held by [`DirectoryLock`] for one open directory.
 *
 * Holds NO reference to [`DirectoryLock`] to prevent `Arc` cycles.
 */
#[derive(Debug)]
pub(crate) struct DatabaseHub {
    dir: PathBuf,
    config: ContainerConfig,
    snapshots: Arc<SnapshotPins>,
    caches: Arc<StoreCaches>,
    /** Built-in `system` database container (`system-head.cdb` + lazy `system-data-N.cdb`). */
    system: ContainerStore,
    /** Every open SQL database container keyed by its encoded filename prefix (`system`, `default`, `test`, ...). */
    databases: RwLock<BTreeMap<String, ContainerStore>>,
    /** Owning encoded database prefix for each table directory key `<3hex>/<uuid>` under `store/`. */
    table_routes: RwLock<HashMap<String, String>>,
}

impl DatabaseHub {
    /**
     * Open or initialize `system-head.cdb` and discover every other existing
     * `<db>-head.cdb` container in `dir`, rebuilding `table_routes` in memory.
     */
    pub(crate) fn open(
        dir: PathBuf,
        primary_file: File,
        config: ContainerConfig,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> Result<Self> {
        let system = ContainerStore::open_with_primary(
            dir.clone(),
            SYSTEM_DB_PREFIX.to_string(),
            primary_file,
            config,
            Arc::clone(&snapshots),
            Arc::clone(&caches),
        )?;
        system.create_dir("metadata")?;
        system.create_dir("store")?;
        system.create_dir("metadata_dropped")?;

        let mut databases = BTreeMap::new();
        databases.insert(SYSTEM_DB_PREFIX.to_string(), system.clone());

        // Discover and open every other `<db>-head.cdb` in `dir`.
        let mut discovered_prefixes: Vec<String> = Vec::new();
        for entry in fs::read_dir(&dir).map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot scan database directory {}: {e}", dir.display()),
            )
        })? {
            let entry = entry.map_err(|e| {
                Error::new(
                    ErrorCode::IoError,
                    format!("cannot read database directory {}: {e}", dir.display()),
                )
            })?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(prefix) = parse_head_file_name(&name)
                && prefix != SYSTEM_DB_PREFIX
            {
                discovered_prefixes.push(prefix.to_owned());
            }
        }
        discovered_prefixes.sort_unstable();
        for prefix in discovered_prefixes {
            let store = ContainerStore::open_named(
                dir.clone(),
                prefix.clone(),
                config,
                Arc::clone(&snapshots),
                Arc::clone(&caches),
            )?;
            store.create_dir("metadata")?;
            store.create_dir("store")?;
            databases.insert(prefix, store);
        }

        // Populate `table_routes` from each container's in-memory `store/<3hex>/<uuid>` tree.
        let mut table_routes = HashMap::new();
        for (prefix, store) in &databases {
            if let Ok(buckets) = store.list("store") {
                for bucket in buckets {
                    let bucket_path = format!("store/{bucket}");
                    if store.is_dir(&bucket_path).unwrap_or(false)
                        && let Ok(tables) = store.list(&bucket_path)
                    {
                        for table in tables {
                            table_routes.insert(format!("{bucket}/{table}"), prefix.clone());
                        }
                    }
                }
            }
        }

        Ok(Self {
            dir,
            config,
            snapshots,
            caches,
            system,
            databases: RwLock::new(databases),
            table_routes: RwLock::new(table_routes),
        })
    }

    /** Flush pending WAL records of every open database container before releasing flock. */
    pub(crate) fn flush_all_on_close(&self) {
        let stores: Vec<ContainerStore> = self
            .databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for store in stores {
            store.flush_on_close();
        }
    }

    /** Checkpoint every open database container cleanly (used by offline backup/restore). */
    pub(crate) fn flush_and_checkpoint_all(&self) -> Result<()> {
        let stores: Vec<ContainerStore> = self
            .databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for store in stores {
            store.flush_and_checkpoint()?;
        }
        Ok(())
    }

    fn all_containers(&self) -> Vec<(String, ContainerStore)> {
        self.databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn get_db(&self, prefix: &str) -> Option<ContainerStore> {
        if prefix == SYSTEM_DB_PREFIX {
            return Some(self.system.clone());
        }
        self.databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(prefix)
            .cloned()
    }

    fn get_or_create_db(&self, prefix: &str) -> Result<ContainerStore> {
        if prefix == SYSTEM_DB_PREFIX {
            return Ok(self.system.clone());
        }
        if !is_valid_db_prefix(prefix) {
            return Err(Error::internal(format!(
                "invalid encoded database prefix: {prefix:?}"
            )));
        }
        if let Some(existing) = self.get_db(prefix) {
            return Ok(existing);
        }
        let mut map = self
            .databases
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = map.get(prefix) {
            return Ok(existing.clone());
        }
        let store = ContainerStore::open_named(
            self.dir.clone(),
            prefix.to_owned(),
            self.config,
            Arc::clone(&self.snapshots),
            Arc::clone(&self.caches),
        )?;
        store.create_dir("metadata")?;
        store.create_dir("store")?;
        map.insert(prefix.to_owned(), store.clone());
        Ok(store)
    }

    fn route_existing(&self, path: &str) -> Option<(String, ContainerStore)> {
        if let Some(prefix) = metadata_db_prefix(path) {
            return self.get_db(prefix).map(|s| (prefix.to_owned(), s));
        }
        if let Some(key) = store_table_key(path) {
            let owner = self
                .table_routes
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&key)
                .cloned();
            if let Some(prefix) = owner {
                return self.get_db(&prefix).map(|s| (prefix, s));
            }
            // Fallback for direct `store/<x>/<y>` test paths not registered via catalog.
            if self.system.exists(path).unwrap_or(false) {
                return Some((SYSTEM_DB_PREFIX.to_string(), self.system.clone()));
            }
            return None;
        }
        Some((SYSTEM_DB_PREFIX.to_string(), self.system.clone()))
    }

    /** Classify the target database prefix for `path` without creating a new container. */
    fn target_prefix_for_write(&self, path: &str) -> String {
        if let Some(prefix) = metadata_db_prefix(path) {
            return prefix.to_owned();
        }
        if let Some(key) = store_table_key(path)
            && let Some(prefix) = self
                .table_routes
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&key)
                .cloned()
        {
            return prefix;
        }
        SYSTEM_DB_PREFIX.to_string()
    }

    fn route_for_write(&self, path: &str) -> Result<(String, ContainerStore)> {
        if let Some(prefix) = metadata_db_prefix(path) {
            let store = self.get_or_create_db(prefix)?;
            return Ok((prefix.to_owned(), store));
        }
        if let Some(key) = store_table_key(path) {
            let owner = self
                .table_routes
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&key)
                .cloned();
            if let Some(prefix) = owner {
                let store = self.get_or_create_db(&prefix)?;
                return Ok((prefix, store));
            }
            return Ok((SYSTEM_DB_PREFIX.to_string(), self.system.clone()));
        }
        Ok((SYSTEM_DB_PREFIX.to_string(), self.system.clone()))
    }

    /**
     * When a non-`system` database container has neither metadata nor table directories left,
     * retire it after active snapshot readers drain and unlink its `<db>-head.cdb` and
     * `<db>-data-N.cdb` files from disk.
     */
    fn maybe_retire_empty_database(self: &Arc<Self>, prefix: &str) {
        if prefix == SYSTEM_DB_PREFIX {
            return;
        }
        let empty = self
            .get_db(prefix)
            .is_some_and(|store| store.is_empty_of_database_state());
        if !empty {
            return;
        }
        let hub = Arc::clone(self);
        let target = prefix.to_owned();
        self.snapshots.retire_after_readers(move || {
            // Keep the databases write lock held across removal, handle drop, and file
            // unlinking so a concurrent CREATE DATABASE for the same prefix cannot create
            // a fresh `<db>-head.cdb` only for this callback to unlink the new files.
            let mut map = hub
                .databases
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let can_retire = map.get(&target).is_some_and(|store| {
                store.has_exclusive_handle() && store.is_empty_of_database_state()
            });
            if can_retire && let Some(store) = map.remove(&target) {
                let dir = store.dir().to_path_buf();
                let prefix = store.prefix().to_owned();
                drop(store);
                let _ = ContainerStore::unlink_database_files(&dir, &prefix);
            }
        });
    }

    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        check_path(path, false)?;
        let _ = self.get_or_create_db(db_prefix)?;
        if let Some(key) = store_table_key(path) {
            self.table_routes
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key, db_prefix.to_owned());
        }
        Ok(())
    }

    fn path_owner(&self, path: &str) -> Option<String> {
        if let Some(prefix) = metadata_db_prefix(path) {
            return Some(prefix.to_owned());
        }
        if let Some(key) = store_table_key(path) {
            return self
                .table_routes
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&key)
                .cloned();
        }
        None
    }

    fn cross_container_rename(
        self: &Arc<Self>,
        src_prefix: &str,
        src: ContainerStore,
        dst: &ContainerStore,
        from: &str,
        to: &str,
        fail_if_exists: bool,
    ) -> Result<()> {
        if !src.exists(from)? || src.is_dir(from)? {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from}: No such file or directory"),
            ));
        }
        if fail_if_exists && dst.exists(to)? {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from} to {to}: File exists"),
            ));
        }
        if dst.is_dir(to)? {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from} to {to}: Is a directory"),
            ));
        }
        let input = src.open_read(from)?;
        let len = input.len()?;

        let dst_parent = to.rsplit_once('/').map_or("", |(p, _)| p);
        if !dst_parent.is_empty() {
            dst.create_dir(dst_parent)?;
        }
        let move_id = NEXT_XMOVE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = format!("{to}.xmove.{move_id}.tmp");
        let out = dst.create(&tmp)?;
        let copy_res: Result<()> = (|| {
            const COPY_CHUNK: usize = 64 * 1024;
            let mut offset = 0u64;
            let mut buf = vec![0u8; COPY_CHUNK.min(len.max(1) as usize)];
            while offset < len {
                let count = buf.len().min((len - offset) as usize);
                input.read_exact_at(&mut buf[..count], offset)?;
                out.write_all_at(&buf[..count], offset)?;
                offset += count as u64;
            }
            out.sync()
        })();
        drop(out);
        drop(input);
        if let Err(err) = copy_res {
            let _ = dst.remove_file(&tmp);
            return Err(err);
        }
        if fail_if_exists {
            if let Err(err) = dst.rename_new(&tmp, to) {
                let _ = dst.remove_file(&tmp);
                return Err(err);
            }
        } else if let Err(err) = dst.rename(&tmp, to) {
            let _ = dst.remove_file(&tmp);
            return Err(err);
        }
        dst.sync_dir(dst_parent)?;

        src.remove_file(from)?;
        let src_parent = from.rsplit_once('/').map_or("", |(p, _)| p);
        let _ = src.sync_dir(src_parent);
        drop(src);
        self.maybe_retire_empty_database(src_prefix);
        Ok(())
    }
}

static NEXT_XMOVE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/** Extract the encoded SQL database prefix from a `metadata/<db>...` path, if applicable. */
fn metadata_db_prefix(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("metadata/")?;
    let first = rest.split('/').next()?;
    let trimmed = first
        .split_once(".xmove.")
        .map_or(first, |(base, _)| base)
        .strip_suffix(".xmove.tmp")
        .unwrap_or_else(|| first.split_once(".xmove.").map_or(first, |(base, _)| base));
    let trimmed = trimmed
        .strip_suffix(".sql.tmp")
        .or_else(|| trimmed.strip_suffix(".sql"))
        .unwrap_or(trimmed);
    is_valid_db_prefix(trimmed).then_some(trimmed)
}

/** Extract the `<3hex>/<uuid>` table key from a `store/<3hex>/<uuid>...` path, if applicable. */
fn store_table_key(path: &str) -> Option<String> {
    let rest = path.strip_prefix("store/")?;
    let mut parts = rest.split('/');
    let bucket = parts.next()?;
    let table = parts.next()?;
    if bucket.is_empty() || table.is_empty() {
        return None;
    }
    Some(format!("{bucket}/{table}"))
}

/** Whether `path` is a `store/<3hex>` bucket directory (1 component under `store/`). */
fn is_store_bucket_dir(path: &str) -> bool {
    path.strip_prefix("store/")
        .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'))
}

/**
 * A locked database directory storing each SQL database in `<db>-head.cdb` and
 * lazy rolling 1 GiB `<db>-data-N.cdb` segments.
 */
#[derive(Debug, Clone)]
pub struct DatabaseDir {
    hub: Arc<DatabaseHub>,
    lock: Arc<DirectoryLock>,
}

impl DatabaseDir {
    /**
     * Open or create a database directory in `path` using the default 1 GiB data segment size.
     *
     * Sibling files such as `coordinatordb` or `config.xml` may coexist in the same directory.
     *
     * # Errors
     *
     * * `IO_ERROR` - filesystem failure or missing parent directory.
     * * `FORMAT_ERROR` - `path` is not a directory, or a `<db>-head.cdb` file is corrupt/foreign.
     * * `DATABASE_IN_USE` - another process holds the lock on `system-head.cdb`.
     */
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_segment_size(path, DEFAULT_MAX_SEGMENT_SIZE)
    }

    /**
     * Open or create a database directory in `path`, rolling each database's `<db>-data-N.cdb`
     * segments whenever a segment would exceed `max_segment_size` bytes.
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
        let hub = lock.open_hub(config)?;
        Ok(Self { hub, lock })
    }

    pub fn recover_once(&self, repair: impl FnOnce() -> Result<()>) -> Result<()> {
        self.lock.recover_once(repair)
    }

    pub fn dir(&self) -> &Path {
        self.lock.dir()
    }

    /** Flush pending WAL records and compact every open database container into a clean checkpoint. */
    pub fn flush_and_checkpoint(&self) -> Result<()> {
        self.hub.flush_and_checkpoint_all()
    }

    /** Return the internal inode id of `path` when it exists as a file. */
    pub fn inode_id(&self, path: &str) -> Option<u64> {
        self.hub
            .route_existing(path)
            .and_then(|(_, store)| store.inode_id(path))
    }

    /**
     * Return all `<db>-head.cdb` and `<db>-data-N.cdb` filenames currently belonging to
     * this directory in deterministic order (`<db>-head.cdb` followed by `<db>-data-N.cdb`).
     */
    pub fn segment_files(&self) -> Result<Vec<String>> {
        type DbSegments = (Option<String>, Vec<(u32, String)>);
        let mut by_db: BTreeMap<String, DbSegments> = BTreeMap::new();
        for entry in fs::read_dir(self.dir()).map_err(|e| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot list {}: {e}", self.dir().display()),
            )
        })? {
            let entry = entry.map_err(|e| {
                Error::new(
                    ErrorCode::IoError,
                    format!("cannot list {}: {e}", self.dir().display()),
                )
            })?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(prefix) = parse_head_file_name(&name).map(str::to_owned) {
                by_db.entry(prefix).or_default().0 = Some(name);
            } else if let Some((prefix, id)) =
                parse_data_segment_file_name(&name).map(|(p, id)| (p.to_owned(), id))
            {
                by_db.entry(prefix).or_default().1.push((id, name));
            }
        }
        let mut out = Vec::new();
        for (_, (head, mut data)) in by_db {
            if let Some(head) = head {
                out.push(head);
            }
            data.sort_unstable_by_key(|(id, _)| *id);
            out.extend(data.into_iter().map(|(_, name)| name));
        }
        Ok(out)
    }
}

impl FileStore for DatabaseDir {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let Some((_, store)) = self.hub.route_existing(path) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot open {path}: No such file or directory"),
            ));
        };
        store.open(path)
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        check_path(path, false)?;
        let Some((_, store)) = self.hub.route_existing(path) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot open {path}: No such file or directory"),
            ));
        };
        store.open_read(path)
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        check_path(path, false)?;
        let (_, store) = self.hub.route_for_write(path)?;
        store.create(path)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        if path.is_empty() || path == "metadata" || path == "store" || path == "metadata_dropped" {
            return Ok(true);
        }
        if is_store_bucket_dir(path) {
            for (_, store) in self.hub.all_containers() {
                if store.exists(path)? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let Some((_, store)) = self.hub.route_existing(path) else {
            return Ok(false);
        };
        store.exists(path)
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        check_path(path, true)?;
        if path.is_empty() || path == "metadata" || path == "store" || path == "metadata_dropped" {
            return Ok(true);
        }
        if is_store_bucket_dir(path) {
            for (_, store) in self.hub.all_containers() {
                if store.is_dir(path)? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let Some((_, store)) = self.hub.route_existing(path) else {
            return Ok(false);
        };
        store.is_dir(path)
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        if path.is_empty() || path == "metadata" || path == "store" || path == "metadata_dropped" {
            return self.hub.system.create_dir(path);
        }
        if is_store_bucket_dir(path) {
            return self.hub.system.create_dir(path);
        }
        let (_, store) = self.hub.route_for_write(path)?;
        store.create_dir(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        let Some((prefix, store)) = self.hub.route_existing(path) else {
            return Ok(());
        };
        store.remove_file(path)?;
        drop(store);
        self.hub.maybe_retire_empty_database(&prefix);
        Ok(())
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        check_path(path, false)?;
        if is_store_bucket_dir(path) {
            let bucket_prefix = format!("{}/", &path["store/".len()..]);
            for (prefix, store) in self.hub.all_containers() {
                store.remove_dir(path)?;
                drop(store);
                self.hub.maybe_retire_empty_database(&prefix);
            }
            self.hub
                .table_routes
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|k, _| !k.starts_with(&bucket_prefix));
            return Ok(());
        }
        let Some((prefix, store)) = self.hub.route_existing(path) else {
            return Ok(());
        };
        store.remove_dir(path)?;
        drop(store);
        if let Some(key) = store_table_key(path)
            && path == format!("store/{key}")
        {
            self.hub
                .table_routes
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key);
        }
        self.hub.maybe_retire_empty_database(&prefix);
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        check_path(path, true)?;
        if path.is_empty() || path == "metadata" || path == "store" || is_store_bucket_dir(path) {
            let mut merged = BTreeSet::new();
            for (_, store) in self.hub.all_containers() {
                for entry in store.list(path)? {
                    merged.insert(entry);
                }
            }
            return Ok(merged.into_iter().collect());
        }
        let Some((_, store)) = self.hub.route_existing(path) else {
            return Ok(Vec::new());
        };
        store.list(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let Some((src_prefix, src)) = self.hub.route_existing(from) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from}: No such file or directory"),
            ));
        };
        let (dst_prefix, dst) = self.hub.route_for_write(to)?;
        if src_prefix == dst_prefix {
            src.rename(from, to)
        } else {
            self.hub
                .cross_container_rename(&src_prefix, src, &dst, from, to, false)
        }
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let Some((src_prefix, src)) = self.hub.route_existing(from) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from}: No such file or directory"),
            ));
        };
        let (dst_prefix, dst) = self.hub.route_for_write(to)?;
        if src_prefix == dst_prefix {
            src.rename_new(from, to)
        } else {
            self.hub
                .cross_container_rename(&src_prefix, src, &dst, from, to, true)
        }
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let Some((src_prefix, src)) = self.hub.route_existing(from) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot hard link {from}: No such file or directory"),
            ));
        };
        let dst_prefix = self.hub.target_prefix_for_write(to);
        if src_prefix != dst_prefix {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot hard link {from} to {to}: Cross-database link"),
            ));
        }
        src.hard_link(from, to)
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        check_path(from, false)?;
        check_path(to, false)?;
        let Some((src_prefix, src)) = self.hub.route_existing(from) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from}: Not a directory"),
            ));
        };
        let dst_prefix = self.hub.target_prefix_for_write(to);
        if src_prefix != dst_prefix {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot rename {from} to {to}: Cross-database directory rename"),
            ));
        }
        src.rename_dir(from, to)
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        check_path(path, true)?;
        if path.is_empty() || path == "metadata" || path == "store" || is_store_bucket_dir(path) {
            for (_, store) in self.hub.all_containers() {
                if store.exists(path)? {
                    store.sync_dir(path)?;
                }
            }
            return Ok(());
        }
        if let Some((_, store)) = self.hub.route_existing(path) {
            store.sync_dir(path)?;
        }
        Ok(())
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        self.hub.system.space()
    }

    /** The pins of the process's lock: every connection to the database directory shares them. */
    fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.hub.snapshots
    }

    /** The engines' state of the process's lock: every connection to the directory shares it. */
    fn caches(&self) -> &Arc<StoreCaches> {
        &self.hub.caches
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        for path in &paths {
            check_path(path, false)?;
        }
        let hub = Arc::clone(&self.hub);
        self.hub.snapshots.retire_after_readers(move || {
            for path in &paths {
                let Some((prefix, store)) = hub.route_existing(path) else {
                    continue;
                };
                let _ = match store.is_dir(path) {
                    Ok(true) => {
                        let res = store.remove_dir(path);
                        if let Some(key) = store_table_key(path)
                            && path == &format!("store/{key}")
                        {
                            hub.table_routes
                                .write()
                                .unwrap_or_else(PoisonError::into_inner)
                                .remove(&key);
                        }
                        res
                    }
                    _ => store.remove_file(path),
                };
                drop(store);
                hub.maybe_retire_empty_database(&prefix);
            }
        });
        Ok(())
    }

    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        self.hub.assign_path_owner(path, db_prefix)
    }

    fn path_owner(&self, path: &str) -> Option<String> {
        self.hub.path_owner(path)
    }
}
