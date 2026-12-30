/*!
 * [`ObjectFileStore`]: full [`FileStore`] implementation backed by immutable S3 / Cloudflare R2
 * blobs, a local persistent metadata index, a sharded local NVMe block cache, parallel part
 * upload staging, remote `_meta/` snapshot sync, and background batch garbage collection.
 */

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use bytes::Bytes;
use coordinator_files::{
    DiskInfo, DiskSpace, DiskType, FileStore, MetadataStoreKind, ObjectStorageCommon,
    RemoteBlobRef, RemoteIoCounters, StorageCacheStats, StoreCaches, StoreFile,
    VIRTUAL_OBJECT_DISK_SPACE,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result, new_uuid};

use crate::backend::ObjectBackend;
use crate::cache::LocalBlockCache;
use crate::metadata::{
    BlobRecord, MetadataSyncState, ObjectMetadataIndex, RemoteManifestPointer, now_secs,
};

/** In-memory staging limit per file before spilling to a local temp file (4 MiB). */
const STAGING_MEM_LIMIT_BYTES: usize = 4 * 1024 * 1024;
/** Maximum remote blob keys deleted in one background GC sweep. */
const GC_BATCH_LIMIT: usize = 1_000;
/** Poll interval of the background GC thread. */
const GC_POLL_INTERVAL: Duration = Duration::from_secs(5);
/** Remote pointer key name inside `_meta/`. */
const REMOTE_LATEST_NAME: &str = "latest.json";

static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(1);

/** Explicit lifecycle state machine of a single file being written before remote upload. */
enum StagedWriteState {
    /** Small write kept in RAM up to [`STAGING_MEM_LIMIT_BYTES`]. */
    BufferingInMemory(Vec<u8>),
    /** Large write spilled to a temporary local file to keep RAM bounded. */
    SpilledToTempFile {
        file: File,
        temp_path: PathBuf,
        len: u64,
    },
    /** Uploaded to S3/R2 and committed to [`ObjectMetadataIndex`]. */
    Committed { size: u64 },
    /** Cancelled/removed before publish; never uploaded. */
    Aborted,
}

impl Drop for StagedWriteState {
    fn drop(&mut self) {
        if let Self::SpilledToTempFile { temp_path, .. } = self {
            let _ = fs::remove_file(temp_path);
        }
    }
}

struct StagedFile {
    path: String,
    staging_dir: PathBuf,
    commit_lock: Mutex<()>,
    write_gen: AtomicU64,
    state: Mutex<StagedWriteState>,
}

impl StagedFile {
    fn new(path: String, staging_dir: PathBuf) -> Self {
        Self {
            path,
            staging_dir,
            commit_lock: Mutex::new(()),
            write_gen: AtomicU64::new(0),
            state: Mutex::new(StagedWriteState::BufferingInMemory(Vec::new())),
        }
    }

    fn len(&self) -> u64 {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &*state {
            StagedWriteState::BufferingInMemory(buf) => buf.len() as u64,
            StagedWriteState::SpilledToTempFile { len, .. } => *len,
            StagedWriteState::Committed { size, .. } => *size,
            StagedWriteState::Aborted => 0,
        }
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| Error::new(ErrorCode::IoError, "staged write offset overflow"))?;

        // Committed objects are immutable; reject post-commit writes rather than silently
        // zeroing prior committed bytes or detaching from staging.
        if let StagedWriteState::Committed { .. } = &*state {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot write to already committed staged file {}",
                    self.path
                ),
            ));
        }
        self.write_gen.fetch_add(1, Ordering::AcqRel);

        if let StagedWriteState::BufferingInMemory(buf) = &mut *state {
            if (end as usize) <= STAGING_MEM_LIMIT_BYTES {
                let end_usize = end as usize;
                if buf.len() < end_usize {
                    buf.resize(end_usize, 0);
                }
                buf[offset as usize..end_usize].copy_from_slice(data);
                return Ok(());
            }
            // Spill to a temporary file on local staging directory.
            fs::create_dir_all(&self.staging_dir).map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "cannot create object staging dir {}: {err}",
                        self.staging_dir.display()
                    ),
                )
            })?;
            let id = NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed);
            let temp_path = self.staging_dir.join(format!("stage_{id}.tmp"));
            let file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&temp_path)
                .map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("cannot create staging file {}: {err}", temp_path.display()),
                    )
                })?;
            if !buf.is_empty() {
                file.write_all_at(buf, 0).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("failed spilling staged buffer to disk: {err}"),
                    )
                })?;
            }
            let existing_len = buf.len() as u64;
            *state = StagedWriteState::SpilledToTempFile {
                file,
                temp_path,
                len: existing_len,
            };
        }

        match &mut *state {
            StagedWriteState::SpilledToTempFile { file, len, .. } => {
                file.write_all_at(data, offset).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("failed writing to staged temp file: {err}"),
                    )
                })?;
                if end > *len {
                    *len = end;
                }
                Ok(())
            }
            StagedWriteState::Aborted => Err(Error::new(
                ErrorCode::IoError,
                format!("cannot write to aborted staged file {}", self.path),
            )),
            StagedWriteState::BufferingInMemory(_) | StagedWriteState::Committed { .. } => {
                unreachable!()
            }
        }
    }

    fn set_len(&self, new_len: u64) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            StagedWriteState::BufferingInMemory(buf) => {
                self.write_gen.fetch_add(1, Ordering::AcqRel);
                if usize::try_from(new_len).is_ok_and(|n| n <= STAGING_MEM_LIMIT_BYTES) {
                    buf.resize(new_len as usize, 0);
                    Ok(())
                } else {
                    fs::create_dir_all(&self.staging_dir).map_err(|err| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("cannot create staging dir: {err}"),
                        )
                    })?;
                    let id = NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed);
                    let temp_path = self.staging_dir.join(format!("stage_{id}.tmp"));
                    let file = OpenOptions::new()
                        .create(true)
                        .truncate(true)
                        .read(true)
                        .write(true)
                        .open(&temp_path)
                        .map_err(|err| {
                            Error::new(
                                ErrorCode::IoError,
                                format!("cannot create staging file: {err}"),
                            )
                        })?;
                    if !buf.is_empty() {
                        file.write_all_at(buf, 0).map_err(|err| {
                            Error::new(ErrorCode::IoError, format!("staging spill failed: {err}"))
                        })?;
                    }
                    file.set_len(new_len).map_err(|err| {
                        Error::new(ErrorCode::IoError, format!("staging set_len failed: {err}"))
                    })?;
                    *state = StagedWriteState::SpilledToTempFile {
                        file,
                        temp_path,
                        len: new_len,
                    };
                    Ok(())
                }
            }
            StagedWriteState::SpilledToTempFile { file, len, .. } => {
                self.write_gen.fetch_add(1, Ordering::AcqRel);
                file.set_len(new_len).map_err(|err| {
                    Error::new(ErrorCode::IoError, format!("staging set_len failed: {err}"))
                })?;
                *len = new_len;
                Ok(())
            }
            StagedWriteState::Committed { .. } => Err(Error::new(
                ErrorCode::IoError,
                format!("cannot resize already committed staged file {}", self.path),
            )),
            StagedWriteState::Aborted => Ok(()),
        }
    }

    fn read_exact_at(&self, dst: &mut [u8], offset: u64) -> Result<bool> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &*state {
            StagedWriteState::BufferingInMemory(buf) => {
                let start = usize::try_from(offset).map_err(|_| {
                    Error::format(format!(
                        "staged file {} read offset {offset} overflows",
                        self.path
                    ))
                })?;
                let end = start.checked_add(dst.len()).ok_or_else(|| {
                    Error::format(format!(
                        "staged file {} read range overflows at offset {offset}",
                        self.path
                    ))
                })?;
                if end > buf.len() {
                    return Err(Error::format(format!(
                        "staged file {} ends at byte {}, before {} bytes at {offset}",
                        self.path,
                        buf.len(),
                        dst.len()
                    )));
                }
                dst.copy_from_slice(&buf[start..end]);
                Ok(true)
            }
            StagedWriteState::SpilledToTempFile { file, len, .. } => {
                let end = offset.checked_add(dst.len() as u64).ok_or_else(|| {
                    Error::format(format!(
                        "staged file {} read range overflows at offset {offset}",
                        self.path
                    ))
                })?;
                if end > *len {
                    return Err(Error::format(format!(
                        "staged file {} ends at byte {len}, before {} bytes at {offset}",
                        self.path,
                        dst.len()
                    )));
                }
                file.read_exact_at(dst, offset).map_err(|err| {
                    Error::new(ErrorCode::IoError, format!("staged read failed: {err}"))
                })?;
                Ok(true)
            }
            StagedWriteState::Committed { .. } => Ok(false),
            StagedWriteState::Aborted => Err(Error::new(
                ErrorCode::IoError,
                format!("staged file {} was aborted", self.path),
            )),
        }
    }

    fn abort(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        *state = StagedWriteState::Aborted;
    }

    fn is_dirty(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        matches!(
            *state,
            StagedWriteState::BufferingInMemory(_) | StagedWriteState::SpilledToTempFile { .. }
        )
    }
}

struct GcControl {
    stop: Mutex<bool>,
    wake: Condvar,
}

struct ObjectStoreInner {
    disk_name: String,
    backend: Arc<ObjectBackend>,
    metadata: Arc<ObjectMetadataIndex>,
    cache: Option<Arc<LocalBlockCache>>,
    staging_dir: PathBuf,
    staging: RwLock<HashMap<String, Arc<StagedFile>>>,
    snapshots: Arc<SnapshotPins>,
    caches: Arc<StoreCaches>,
    read_only: bool,
    remote_metadata_sync: bool,
    shared_bucket: bool,
    gc_grace_period_sec: u64,
    gc_enabled: Arc<AtomicBool>,
    gc_control: Arc<GcControl>,
    gc_sweep_lock: Mutex<()>,
    sync_upload_lock: Mutex<()>,
    gc_thread: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for ObjectStoreInner {
    fn drop(&mut self) {
        // Stop background GC thread cleanly.
        {
            let mut stop = self
                .gc_control
                .stop
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *stop = true;
            self.gc_control.wake.notify_all();
        }
        if let Some(handle) = self
            .gc_thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            && handle.thread().id() != thread::current().id()
        {
            let _ = handle.join();
        }
        // Abort any uncommitted staged temporary files so `.staging` temp files are cleaned up.
        {
            let mut map = self.staging.write().unwrap_or_else(PoisonError::into_inner);
            for (_, staged) in map.drain() {
                staged.abort();
            }
        }
        // Best-effort flush remote metadata snapshot on graceful shutdown.
        if self.remote_metadata_sync
            && !self.read_only
            && matches!(
                self.metadata.sync_state(),
                MetadataSyncState::Dirty { .. } | MetadataSyncState::Failed { .. }
            )
        {
            let _ = self.upload_remote_metadata_snapshot();
        }
        let _ = self.metadata.checkpoint();
    }
}

impl ObjectStoreInner {
    fn check_writable(&self, op: &str) -> Result<()> {
        if self.read_only {
            return Err(Error::new(
                ErrorCode::ObjectStorageReadOnly,
                format!(
                    "object disk '{}' is configured as read_only (rejected {op})",
                    self.disk_name
                ),
            ));
        }
        Ok(())
    }

    /** Upload one staged file to S3/R2, commit it to local metadata, and warm local cache. */
    fn commit_staged_file(&self, staged: &Arc<StagedFile>) -> Result<()> {
        let _commit_guard = staged
            .commit_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Take a snapshot of what needs uploading under the file's lock, then upload without
        // blocking unrelated files.
        enum UploadSource {
            Memory(Bytes),
            File(File, u64),
            AlreadyDone,
        }

        let (source, gen_before) = {
            let state = staged.state.lock().unwrap_or_else(PoisonError::into_inner);
            let gen_before = staged.write_gen.load(Ordering::Acquire);
            let src = match &*state {
                StagedWriteState::BufferingInMemory(buf) => {
                    UploadSource::Memory(Bytes::copy_from_slice(buf))
                }
                StagedWriteState::SpilledToTempFile { file, len, .. } => {
                    let cloned = file.try_clone().map_err(|err| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("failed cloning staged file for upload: {err}"),
                        )
                    })?;
                    UploadSource::File(cloned, *len)
                }
                StagedWriteState::Committed { .. } | StagedWriteState::Aborted => {
                    UploadSource::AlreadyDone
                }
            };
            (src, gen_before)
        };

        let (blob_id, remote_key, size, crc) = match source {
            UploadSource::AlreadyDone => return Ok(()),
            UploadSource::Memory(bytes) => {
                let blob_id = new_uuid()?;
                let remote_key = self.backend.blob_key(blob_id);
                let size = bytes.len() as u64;
                let crc = crc32c::crc32c(&bytes);
                self.backend.put_single(&remote_key, bytes.clone())?;
                if let Some(cache) = &self.cache {
                    cache.populate_from_bytes(blob_id, &bytes);
                }
                (blob_id, remote_key, size, crc)
            }
            UploadSource::File(file, len) => {
                let blob_id = new_uuid()?;
                let remote_key = self.backend.blob_key(blob_id);
                let crc = compute_file_crc32c(&file, len)?;
                self.backend.put_file(&remote_key, &file, len)?;
                if let Some(cache) = &self.cache {
                    cache.populate_from_file(blob_id, &file, len);
                }
                (blob_id, remote_key, len, crc)
            }
        };

        // Re-check under `staged.state` before publishing metadata so a concurrent `abort()`
        // (from `remove_file`/`remove_dir`) or concurrent write never resurrects a deleted file
        // or publishes a torn upload/CRC32C; best-effort delete the orphan remote blob on failure.
        {
            let mut state = staged.state.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(*state, StagedWriteState::Aborted) {
                drop(state);
                let _ = self.backend.delete_batch(&[remote_key]);
                return Ok(());
            }
            if staged.write_gen.load(Ordering::Acquire) != gen_before {
                drop(state);
                let _ = self.backend.delete_batch(&[remote_key]);
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!(
                        "staged file {} was modified concurrently during commit",
                        staged.path
                    ),
                ));
            }
            if let Err(err) =
                self.metadata
                    .put_file(&staged.path, blob_id, remote_key.clone(), size, crc)
            {
                drop(state);
                let _ = self.backend.delete_batch(&[remote_key]);
                return Err(err);
            }
            *state = StagedWriteState::Committed { size };
        }
        {
            let mut map = self.staging.write().unwrap_or_else(PoisonError::into_inner);
            if map
                .get(&staged.path)
                .is_some_and(|cur| Arc::ptr_eq(cur, staged))
            {
                map.remove(&staged.path);
            }
        }
        Ok(())
    }

    /** Flush one staged path if currently dirty. */
    fn flush_path(&self, path: &str) -> Result<()> {
        let staged = self
            .staging
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)
            .cloned();
        if let Some(staged) = staged
            && staged.is_dirty()
        {
            self.commit_staged_file(&staged)?;
        }
        Ok(())
    }

    /**
     * Flush every dirty staged file at or beneath `dir` in parallel (bounded by
     * `backend.max_concurrency()`) before publishing via `rename_dir` or `sync_dir`.
     */
    fn flush_dir_parallel(self: &Arc<Self>, dir: &str) -> Result<()> {
        let prefix = if dir.is_empty() {
            String::new()
        } else {
            format!("{dir}/")
        };
        let dirty: Vec<Arc<StagedFile>> = {
            let map = self.staging.read().unwrap_or_else(PoisonError::into_inner);
            map.iter()
                .filter(|(p, f)| {
                    (dir.is_empty() || p.as_str() == dir || p.starts_with(&prefix)) && f.is_dirty()
                })
                .map(|(_, f)| Arc::clone(f))
                .collect()
        };
        if dirty.is_empty() {
            return Ok(());
        }
        if dirty.len() == 1 || self.backend.max_concurrency() <= 1 {
            for file in dirty {
                self.commit_staged_file(&file)?;
            }
            return Ok(());
        }

        // Upload dirty files concurrently across bounded scoped OS threads so part publish
        // saturates S3/R2 bandwidth without starving the Tokio reactor.
        let concurrency = self.backend.max_concurrency().min(dirty.len());
        let queue = Mutex::new(dirty);
        let first_err: Mutex<Option<Error>> = Mutex::new(None);
        thread::scope(|scope| {
            for _ in 0..concurrency {
                let inner = Arc::clone(self);
                let queue_ref = &queue;
                let err_ref = &first_err;
                scope.spawn(move || {
                    loop {
                        if err_ref
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .is_some()
                        {
                            break;
                        }
                        let next = queue_ref
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .pop();
                        let Some(staged) = next else {
                            break;
                        };
                        if let Err(err) = inner.commit_staged_file(&staged) {
                            let mut slot = err_ref.lock().unwrap_or_else(PoisonError::into_inner);
                            if slot.is_none() {
                                *slot = Some(err);
                            }
                            break;
                        }
                    }
                });
            }
        });

        if let Some(err) = first_err
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err(err);
        }
        Ok(())
    }

    /** Upload a compressed local metadata snapshot to `<prefix>/_meta/`. */
    fn upload_remote_metadata_snapshot(&self) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        // Serialize concurrent snapshot uploads so an older manifest can never overwrite
        // `_meta/latest.json` with a stale generation.
        let _upload_guard = self
            .sync_upload_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (generation, compressed, crc) = self.metadata.export_compressed_snapshot()?;
        let prev_synced_gen = self.metadata.begin_remote_sync(generation);

        let manifest_name = format!("manifest-{generation}.bin");
        let manifest_key = self.backend.meta_key(&manifest_name);
        let latest_key = self.backend.meta_key(REMOTE_LATEST_NAME);

        let upload_res = (|| -> Result<()> {
            self.backend
                .put_single(&manifest_key, Bytes::from(compressed))?;
            let pointer = RemoteManifestPointer {
                version: 1,
                generation,
                manifest_key: manifest_key.clone(),
                crc32c: crc,
                updated_at_secs: now_secs(),
            };
            let ptr_bytes = serde_json::to_vec(&pointer).map_err(|err| {
                Error::internal(format!("failed serializing remote metadata pointer: {err}"))
            })?;
            self.backend
                .put_single(&latest_key, Bytes::from(ptr_bytes))?;
            Ok(())
        })();

        self.metadata
            .finish_remote_sync(generation, prev_synced_gen, upload_res)
    }

    /** Hydrate local metadata from `<prefix>/_meta/latest.json` when starting from an empty dir. */
    fn try_hydrate_from_remote(&self) -> Result<bool> {
        let latest_key = self.backend.meta_key(REMOTE_LATEST_NAME);
        let Some(ptr_bytes) = self.backend.get_bytes(&latest_key)? else {
            return Ok(false);
        };
        let pointer: RemoteManifestPointer = serde_json::from_slice(&ptr_bytes).map_err(|err| {
            Error::format(format!(
                "corrupt remote metadata pointer {latest_key}: {err}"
            ))
        })?;
        let Some(snapshot_bytes) = self.backend.get_bytes(&pointer.manifest_key)? else {
            return Err(Error::new(
                ErrorCode::ObjectStorageError,
                format!(
                    "remote metadata snapshot {} referenced by latest.json is missing",
                    pointer.manifest_key
                ),
            ));
        };
        let generation = self
            .metadata
            .import_compressed_snapshot(&snapshot_bytes, pointer.crc32c)?;
        self.metadata
            .set_sync_state(MetadataSyncState::InSync { generation });
        Ok(true)
    }

    fn run_gc_sweep(&self) -> usize {
        if !self.gc_enabled.load(Ordering::Acquire) || self.read_only {
            return 0;
        }
        let _sweep_guard = self
            .gc_sweep_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let batch = self
            .metadata
            .begin_gc_batch(self.gc_grace_period_sec, GC_BATCH_LIMIT);
        if batch.is_empty() {
            return 0;
        }
        let keys: Vec<String> = batch.iter().map(|e| e.remote_key.clone()).collect();
        let ids: Vec<u128> = batch.iter().map(|e| e.blob_id).collect();
        let deleted = match self.backend.delete_batch(&keys) {
            Ok(deleted) => {
                let _ = self.metadata.mark_gc_done(ids.clone());
                deleted
            }
            Err(_) => 0,
        };
        self.metadata.finish_gc_batch(&ids);
        deleted
    }
}

/**
 * Cloneable handle to an object-storage-backed [`FileStore`] (AWS S3, Cloudflare R2,
 * S3-compatible, or in-memory test store).
 */
#[derive(Clone)]
pub struct ObjectFileStore {
    inner: Arc<ObjectStoreInner>,
}

impl ObjectFileStore {
    /**
     * Open an [`ObjectFileStore`] over `backend` and `common` configuration, performing
     * cold-start hydration from `_meta/` if `remote_metadata_sync` is enabled and local
     * metadata is empty.
     *
     * # Errors
     *
     * Returns `IO_ERROR`, `CONFIGURATION_ERROR`, or `OBJECT_STORAGE_ERROR` on startup failure.
     */
    pub fn open(
        disk_name: impl Into<String>,
        backend: Arc<ObjectBackend>,
        common: &ObjectStorageCommon,
        snapshots: Arc<SnapshotPins>,
        caches: Arc<StoreCaches>,
    ) -> Result<Self> {
        let disk_name = disk_name.into();
        let staging_dir = common.metadata_path.join(".staging");
        if staging_dir.exists() {
            // Clean up any uncommitted local staging files left behind by a previous crash.
            let _ = fs::remove_dir_all(&staging_dir);
        }
        fs::create_dir_all(&staging_dir).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot create object staging dir {}: {err}",
                    staging_dir.display()
                ),
            )
        })?;

        let metadata = Arc::new(ObjectMetadataIndex::open(
            &common.metadata_path,
            common.remote_metadata_sync,
        )?);
        let cache = match &common.cache {
            Some(cfg) => Some(Arc::new(LocalBlockCache::open(cfg)?)),
            None => None,
        };

        let gc_enabled = Arc::new(AtomicBool::new(!common.read_only));
        let gc_control = Arc::new(GcControl {
            stop: Mutex::new(false),
            wake: Condvar::new(),
        });

        let inner = Arc::new(ObjectStoreInner {
            disk_name: disk_name.clone(),
            backend: Arc::clone(&backend),
            metadata: Arc::clone(&metadata),
            cache,
            staging_dir,
            staging: RwLock::new(HashMap::new()),
            snapshots,
            caches,
            read_only: common.read_only,
            remote_metadata_sync: common.remote_metadata_sync,
            shared_bucket: common.shared_bucket,
            gc_grace_period_sec: common.effective_gc_grace_period_sec(),
            gc_enabled: Arc::clone(&gc_enabled),
            gc_control: Arc::clone(&gc_control),
            gc_sweep_lock: Mutex::new(()),
            sync_upload_lock: Mutex::new(()),
            gc_thread: Mutex::new(None),
        });

        // Cold-start hydration when local metadata directory is empty and remote sync is enabled.
        if common.remote_metadata_sync && metadata.is_empty() {
            let _ = inner.try_hydrate_from_remote()?;
        }

        // Start background batch GC worker. Sleep before each sweep without holding a strong
        // `Arc<ObjectStoreInner>` so `Drop` wakes and joins the thread promptly, and so
        // cold-start work or explicit `run_gc_now()` calls never race an immediate sweep.
        let weak = Arc::downgrade(&inner);
        let thread_gc_control = Arc::clone(&gc_control);
        let thread_name = format!("cdb-obj-gc-{disk_name}");
        let gc_handle = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                loop {
                    let stop_guard = thread_gc_control
                        .stop
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if *stop_guard {
                        break;
                    }
                    let (guard, _) = thread_gc_control
                        .wake
                        .wait_timeout(stop_guard, GC_POLL_INTERVAL)
                        .unwrap_or_else(PoisonError::into_inner);
                    if *guard {
                        break;
                    }
                    drop(guard);
                    let Some(store) = weak.upgrade() else {
                        break;
                    };
                    let _ = store.run_gc_sweep();
                }
            })
            .map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!("failed to spawn object GC thread: {err}"),
                )
            })?;
        *inner
            .gc_thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(gc_handle);

        Ok(Self { inner })
    }

    /** Run one immediate remote GC sweep (useful in tests and graceful maintenance). */
    pub fn run_gc_now(&self) -> usize {
        self.inner.run_gc_sweep()
    }

    /** Inspect the current [`MetadataSyncState`]. */
    pub fn metadata_sync_state(&self) -> MetadataSyncState {
        self.inner.metadata.sync_state()
    }

    /** Force a durable local metadata checkpoint. */
    pub fn checkpoint_metadata(&self) -> Result<()> {
        self.inner.metadata.checkpoint()
    }

    /** Reference to the underlying [`ObjectBackend`]. */
    pub fn backend(&self) -> &Arc<ObjectBackend> {
        &self.inner.backend
    }
}

/** Open read handle referencing an immutable remote blob (pinned against GC until dropped). */
struct ObjectReadFile {
    inner: Arc<ObjectStoreInner>,
    blob: BlobRecord,
}

impl Drop for ObjectReadFile {
    fn drop(&mut self) {
        self.inner.metadata.unpin_open_handle(self.blob.blob_id);
        self.inner.gc_control.wake.notify_one();
    }
}

impl StoreFile for ObjectReadFile {
    fn len(&self) -> Result<u64> {
        Ok(self.blob.size)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if let Some(io) = coordinator_files::QueryIo::current() {
            io.add_stream_read(buf.len());
        }
        if let Some(cache) = &self.inner.cache {
            cache.read_exact_at(
                self.blob.blob_id,
                &self.blob.remote_key,
                self.blob.size,
                offset,
                buf,
                &self.inner.backend,
            )
        } else {
            let end = offset
                .checked_add(buf.len() as u64)
                .ok_or_else(|| Error::format("object read offset overflow"))?;
            if end > self.blob.size {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "remote object {} ends at byte {}, before {} bytes at {offset}",
                        self.blob.remote_key,
                        self.blob.size,
                        buf.len()
                    ),
                ));
            }
            let bytes = self
                .inner
                .backend
                .get_range(&self.blob.remote_key, offset..end)?;
            if bytes.len() != buf.len() {
                return Err(Error::new(
                    ErrorCode::ObjectStorageError,
                    format!(
                        "short remote read for {}: expected {}, got {}",
                        self.blob.remote_key,
                        buf.len(),
                        bytes.len()
                    ),
                ));
            }
            buf.copy_from_slice(&bytes);
            Ok(())
        }
    }

    fn write_all_at(&self, _data: &[u8], _offset: u64) -> Result<()> {
        Err(Error::new(
            ErrorCode::IoError,
            "cannot write through a read-only object handle",
        ))
    }

    fn set_len(&self, _len: u64) -> Result<()> {
        Err(Error::new(
            ErrorCode::IoError,
            "cannot resize a read-only object handle",
        ))
    }

    fn sync(&self) -> Result<()> {
        Ok(())
    }
}

/** Open writable handle backed by a [`StagedFile`] that uploads to S3/R2 on `sync` or publish. */
struct ObjectWriteFile {
    inner: Arc<ObjectStoreInner>,
    staged: Arc<StagedFile>,
}

impl StoreFile for ObjectWriteFile {
    fn len(&self) -> Result<u64> {
        Ok(self.staged.len())
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if self.staged.read_exact_at(buf, offset)? {
            return Ok(());
        }
        // Already committed: delegate to a pinned read handle.
        let Some(blob) = self.inner.metadata.lookup_and_pin_file(&self.staged.path) else {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("committed file {} is missing", self.staged.path),
            ));
        };
        let reader = ObjectReadFile {
            inner: Arc::clone(&self.inner),
            blob,
        };
        reader.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.inner.check_writable("write_all_at")?;
        self.staged.write_all_at(data, offset)
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.inner.check_writable("set_len")?;
        self.staged.set_len(len)
    }

    fn sync(&self) -> Result<()> {
        self.inner.check_writable("sync")?;
        self.inner.commit_staged_file(&self.staged)?;
        self.inner.metadata.sync_wal()
    }
}

impl FileStore for ObjectFileStore {
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        validate_path(path, false)?;
        self.inner.flush_path(path)?;
        let blob = self
            .inner
            .metadata
            .lookup_and_pin_file(path)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "object file {path:?} does not exist on disk '{}'",
                        self.inner.disk_name
                    ),
                )
            })?;
        Ok(Box::new(ObjectReadFile {
            inner: Arc::clone(&self.inner),
            blob,
        }))
    }

    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        validate_path(path, false)?;
        self.inner.flush_path(path)?;
        let blob = self
            .inner
            .metadata
            .lookup_and_pin_file(path)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "object file {path:?} does not exist on disk '{}'",
                        self.inner.disk_name
                    ),
                )
            })?;
        Ok(Arc::new(ObjectReadFile {
            inner: Arc::clone(&self.inner),
            blob,
        }))
    }

    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        validate_path(path, false)?;
        self.inner.check_writable("create")?;
        if let Some((parent, _)) = path.rsplit_once('/')
            && !self.inner.metadata.is_dir(parent)
        {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("parent directory {parent:?} does not exist"),
            ));
        }
        if self.inner.metadata.is_dir(path) {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot create file {path:?}: a directory exists there"),
            ));
        }
        let staged = Arc::new(StagedFile::new(
            path.to_string(),
            self.inner.staging_dir.clone(),
        ));
        if let Some(prev) = self
            .inner
            .staging
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_string(), Arc::clone(&staged))
        {
            prev.abort();
        }
        Ok(Box::new(ObjectWriteFile {
            inner: Arc::clone(&self.inner),
            staged,
        }))
    }

    fn exists(&self, path: &str) -> Result<bool> {
        validate_path(path, true)?;
        if self
            .inner
            .staging
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(path)
        {
            return Ok(true);
        }
        Ok(self.inner.metadata.exists(path))
    }

    fn is_dir(&self, path: &str) -> Result<bool> {
        validate_path(path, true)?;
        Ok(self.inner.metadata.is_dir(path))
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        validate_path(path, true)?;
        self.inner.check_writable("create_dir")?;
        self.inner.metadata.create_dir(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        validate_path(path, false)?;
        self.inner.check_writable("remove_file")?;
        if let Some(staged) = self
            .inner
            .staging
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path)
        {
            staged.abort();
        }
        self.inner.metadata.remove_file(path)?;
        self.inner.gc_control.wake.notify_one();
        Ok(())
    }

    fn remove_dir(&self, path: &str) -> Result<()> {
        validate_path(path, false)?;
        self.inner.check_writable("remove_dir")?;
        let prefix = format!("{path}/");
        {
            let mut map = self
                .inner
                .staging
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let to_abort: Vec<String> = map
                .keys()
                .filter(|k| k.as_str() == path || k.starts_with(&prefix))
                .cloned()
                .collect();
            for key in to_abort {
                if let Some(staged) = map.remove(&key) {
                    staged.abort();
                }
            }
        }
        self.inner.metadata.remove_dir(path)?;
        self.inner.gc_control.wake.notify_one();
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>> {
        validate_path(path, true)?;
        let mut names = self.inner.metadata.list(path);
        let map = self
            .inner
            .staging
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        for key in map.keys() {
            if let Some(rest) = key.strip_prefix(&prefix)
                && !rest.is_empty()
                && !rest.contains('/')
            {
                names.push(rest.to_string());
            }
        }
        names.sort();
        names.dedup();
        Ok(names)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        validate_path(from, false)?;
        validate_path(to, false)?;
        self.inner.check_writable("rename")?;
        self.inner.flush_path(from)?;
        if from != to
            && let Some(stale) = self
                .inner
                .staging
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(to)
        {
            stale.abort();
        }
        self.inner.metadata.rename_file(from, to, true)?;
        self.inner.gc_control.wake.notify_one();
        Ok(())
    }

    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        validate_path(from, false)?;
        validate_path(to, false)?;
        self.inner.check_writable("rename_new")?;
        self.inner.flush_path(from)?;
        if self
            .inner
            .staging
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(to)
        {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("rename_new target {to:?} already exists"),
            ));
        }
        self.inner.metadata.rename_file(from, to, false)
    }

    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        validate_path(from, false)?;
        validate_path(to, false)?;
        self.inner.check_writable("hard_link")?;
        self.inner.flush_path(from)?;
        if self
            .inner
            .staging
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(to)
        {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("hard_link target {to:?} already exists"),
            ));
        }
        self.inner.metadata.hard_link(from, to)
    }

    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        validate_path(from, false)?;
        validate_path(to, false)?;
        self.inner.check_writable("rename_dir")?;
        // Flush and upload all dirty files in `from` concurrently BEFORE atomic publish!
        self.inner.flush_dir_parallel(from)?;
        self.inner.metadata.rename_dir(from, to)
    }

    fn sync_dir(&self, path: &str) -> Result<()> {
        validate_path(path, true)?;
        if self.inner.read_only {
            return Ok(());
        }
        self.inner.flush_dir_parallel(path)?;
        self.inner.metadata.sync_wal()
    }

    fn space(&self) -> Result<Option<DiskSpace>> {
        Ok(Some(DiskSpace {
            free: VIRTUAL_OBJECT_DISK_SPACE,
            total: VIRTUAL_OBJECT_DISK_SPACE,
        }))
    }

    fn snapshots(&self) -> &Arc<SnapshotPins> {
        &self.inner.snapshots
    }

    fn caches(&self) -> &Arc<StoreCaches> {
        &self.inner.caches
    }

    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        self.inner.check_writable("remove_after_readers")?;
        for path in &paths {
            validate_path(path, false)?;
        }
        let owned = self.clone();
        self.snapshots().retire_after_readers(move || {
            for path in &paths {
                let _ = match owned.is_dir(path) {
                    Ok(true) => owned.remove_dir(path),
                    _ => owned.remove_file(path),
                };
            }
        });
        Ok(())
    }

    fn disk_path(&self, _disk: &str) -> Result<String> {
        Ok(self.inner.backend.display_uri().to_string())
    }

    fn disk_info(&self, _disk: &str) -> Result<Option<DiskInfo>> {
        let metrics = self.inner.backend.metrics_snapshot();
        Ok(Some(DiskInfo {
            name: self.inner.disk_name.clone(),
            path: self.inner.backend.display_uri().to_string(),
            free_space: VIRTUAL_OBJECT_DISK_SPACE,
            total_space: VIRTUAL_OBJECT_DISK_SPACE,
            disk_type: DiskType::ObjectStorage,
            object_store_kind: self.inner.backend.kind(),
            metadata_store_kind: if self.inner.remote_metadata_sync {
                MetadataStoreKind::LocalWithRemoteSync
            } else {
                MetadataStoreKind::Local
            },
            encrypts_data: false,
            read_only: self.inner.read_only,
            write_once: false,
            uses_network: true,
            has_failed: metrics.has_failed,
            cache_directory: self
                .inner
                .cache
                .as_ref()
                .map(|c| c.directory().to_string_lossy().into_owned())
                .unwrap_or_default(),
        }))
    }

    fn storage_cache_stats(&self) -> Vec<StorageCacheStats> {
        let metrics = self.inner.backend.metrics_snapshot();
        if let Some(cache) = &self.inner.cache {
            vec![cache.stats_snapshot(&self.inner.disk_name, metrics)]
        } else {
            vec![StorageCacheStats {
                disk_name: self.inner.disk_name.clone(),
                cache_directory: String::new(),
                max_bytes: 0,
                used_bytes: 0,
                entries: 0,
                hits: 0,
                misses: 0,
                evictions: 0,
                remote_get_requests: metrics.get_requests,
                remote_get_bytes: metrics.get_bytes,
                remote_put_requests: metrics.put_requests,
                remote_put_bytes: metrics.put_bytes,
                remote_delete_requests: metrics.delete_requests,
                single_flight_dedups: 0,
            }]
        }
    }

    fn remote_io_counters(&self) -> Option<RemoteIoCounters> {
        let metrics = self.inner.backend.metrics_snapshot();
        let (cache_hits, cache_misses) = self
            .inner
            .cache
            .as_ref()
            .map_or((0, 0), |cache| cache.hit_miss_counters());
        Some(RemoteIoCounters {
            requests: metrics.get_requests,
            bytes_read: metrics.get_bytes,
            cache_hits,
            cache_misses,
        })
    }

    fn drop_storage_cache(&self, disk: Option<&str>) -> Result<u64> {
        if let Some(name) = disk
            && name != self.inner.disk_name
        {
            return Ok(0);
        }
        match &self.inner.cache {
            Some(cache) => cache.drop_all(),
            None => Ok(0),
        }
    }

    fn sync_remote_metadata(&self, disk: Option<&str>) -> Result<usize> {
        if let Some(name) = disk
            && name != self.inner.disk_name
        {
            return Ok(0);
        }
        if !self.inner.remote_metadata_sync || self.inner.read_only {
            return Ok(0);
        }
        self.inner.flush_dir_parallel("")?;
        self.inner.upload_remote_metadata_snapshot()?;
        Ok(1)
    }

    fn remote_blob_ref(&self, path: &str) -> Result<Option<RemoteBlobRef>> {
        if !self.inner.shared_bucket {
            return Ok(None);
        }
        validate_path(path, false)?;
        self.inner.flush_path(path)?;
        let Some(blob) = self.inner.metadata.lookup_file(path) else {
            return Ok(None);
        };
        Ok(Some(RemoteBlobRef {
            bucket_identity: self.inner.backend.bucket_identity().to_string(),
            disk_name: self.inner.disk_name.clone(),
            blob_id: blob.blob_id,
            remote_key: blob.remote_key,
            size: blob.size,
            crc32c: blob.crc32c,
        }))
    }

    fn attach_remote_blob(&self, path: &str, blob: &RemoteBlobRef) -> Result<bool> {
        if !self.inner.shared_bucket
            || self.inner.read_only
            || self.inner.backend.bucket_identity() != blob.bucket_identity
        {
            return Ok(false);
        }
        validate_path(path, false)?;
        let attached = self.inner.metadata.attach_external_blob(
            path,
            blob.blob_id,
            blob.remote_key.clone(),
            blob.size,
            blob.crc32c,
        )?;
        if attached
            && let Some(stale) = self
                .inner
                .staging
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(path)
        {
            stale.abort();
        }
        Ok(attached)
    }

    fn copy_remote_blob(
        &self,
        path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        if self.inner.read_only || self.inner.backend.bucket_root_identity() != src_bucket_root {
            return Ok(false);
        }
        validate_path(path, false)?;
        if let Some((parent, _)) = path.rsplit_once('/')
            && !self.inner.metadata.is_dir(parent)
        {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("parent directory for {path:?} does not exist"),
            ));
        }
        if self.inner.metadata.is_dir(path) {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot create file {path:?}: a directory exists there"),
            ));
        }
        let Some(meta) = self.inner.backend.head(src_key)? else {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!("Remote backup object {src_key:?} is missing"),
            ));
        };
        if meta.size != expected_size {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Remote backup object {src_key:?} size mismatch: expected {expected_size}, got {}",
                    meta.size
                ),
            ));
        }
        let blob_id = coordinator_types::new_uuid()?;
        let dst_key = self.inner.backend.blob_key(blob_id);
        self.inner.backend.copy_object(src_key, &dst_key)?;
        if let Err(err) =
            self.inner
                .metadata
                .put_file(path, blob_id, dst_key.clone(), expected_size, crc32c)
        {
            let _ = self.inner.backend.delete_batch(&[dst_key]);
            return Err(err);
        }
        if let Some(stale) = self
            .inner
            .staging
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path)
        {
            stale.abort();
        }
        Ok(true)
    }

    fn set_remote_gc_enabled(&self, enabled: bool) {
        if self.inner.shared_bucket {
            self.inner.gc_enabled.store(enabled, Ordering::Release);
            if enabled {
                self.inner.gc_control.wake.notify_one();
            }
        }
    }
}

fn compute_file_crc32c(file: &File, total_len: u64) -> Result<u32> {
    let mut buf = vec![0u8; 1024 * 1024];
    let mut offset = 0u64;
    let mut crc = 0u32;
    while offset < total_len {
        let len = (total_len - offset).min(buf.len() as u64) as usize;
        file.read_exact_at(&mut buf[..len], offset).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("failed computing CRC32C on staged file: {err}"),
            )
        })?;
        crc = crc32c::crc32c_append(crc, &buf[..len]);
        offset += len as u64;
    }
    Ok(crc)
}

fn validate_path(path: &str, allow_root: bool) -> Result<()> {
    if path.is_empty() {
        return if allow_root {
            Ok(())
        } else {
            Err(Error::internal(
                "the root of an object file store cannot be modified",
            ))
        };
    }
    let valid = !path.starts_with('/')
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..");
    if valid {
        Ok(())
    } else {
        Err(Error::internal(format!(
            "invalid object store path: {path:?}"
        )))
    }
}

#[cfg(test)]
mod staging_safety_tests {
    use super::*;
    use coordinator_files::ObjectStoreKind;
    use object_store::memory::InMemory;

    fn test_store(shared_bucket: bool) -> (tempfile::TempDir, Arc<InMemory>, ObjectFileStore) {
        let dir = tempfile::tempdir().unwrap();
        let mem = Arc::new(InMemory::new());
        let rt = crate::shared_object_runtime().unwrap();
        let backend = Arc::new(ObjectBackend::from_in_memory(
            ObjectStoreKind::S3,
            "s3:memory:test",
            "s3://test/",
            "",
            Arc::clone(&mem),
            rt,
            5 * 1024 * 1024,
            4,
        ));
        let common = ObjectStorageCommon {
            bucket: "test".to_string(),
            prefix: String::new(),
            metadata_path: dir.path().join("meta"),
            shared_bucket,
            ..ObjectStorageCommon::default()
        };
        let store = ObjectFileStore::open(
            "test",
            backend,
            &common,
            SnapshotPins::new(),
            Arc::new(StoreCaches::default()),
        )
        .unwrap();
        (dir, mem, store)
    }

    #[test]
    fn create_rejects_existing_dir_and_aborts_superseded_staged_file() {
        let (_dir, _mem, store) = test_store(false);
        store.create_dir("sub").unwrap();

        let err = store.create("sub").err().unwrap();
        assert_eq!(err.error_code(), ErrorCode::IoError);

        let f1 = store.create("sub/a.bin").unwrap();
        f1.write_all_at(b"stale", 0).unwrap();

        // Re-creating the same path aborts the superseded staged handle so a late sync
        // cannot overwrite the newer file.
        let f2 = store.create("sub/a.bin").unwrap();
        f2.write_all_at(b"fresh", 0).unwrap();
        f2.sync().unwrap();

        // Old handle was aborted; syncing it must not resurrect "stale".
        f1.sync().unwrap();
        let reader = store.open("sub/a.bin").unwrap();
        let mut out = vec![0u8; 5];
        reader.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"fresh");
    }

    #[test]
    fn copy_and_attach_remote_blob_clear_stale_staging_and_avoid_orphan_copies() {
        let (_dir, _mem, store) = test_store(true);
        store.create_dir("d").unwrap();

        let src = store.create("d/src.bin").unwrap();
        src.write_all_at(b"remote-ok", 0).unwrap();
        src.sync().unwrap();
        let blob_ref = store.remote_blob_ref("d/src.bin").unwrap().unwrap();

        // Leave a dirty staged file at `d/dst.bin`, then copy_remote_blob over it.
        let stale = store.create("d/dst.bin").unwrap();
        stale.write_all_at(b"dirty-old", 0).unwrap();
        let copied = store
            .copy_remote_blob(
                "d/dst.bin",
                store.backend().bucket_root_identity(),
                &blob_ref.remote_key,
                blob_ref.size,
                blob_ref.crc32c,
            )
            .unwrap();
        assert!(copied);
        let reader = store.open("d/dst.bin").unwrap();
        let mut out = vec![0u8; blob_ref.size as usize];
        reader.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"remote-ok");

        // Same for attach_remote_blob overwriting a dirty staged file.
        let stale2 = store.create("d/att.bin").unwrap();
        stale2.write_all_at(b"dirty-att", 0).unwrap();
        assert!(store.attach_remote_blob("d/att.bin", &blob_ref).unwrap());
        let reader2 = store.open("d/att.bin").unwrap();
        let mut out2 = vec![0u8; blob_ref.size as usize];
        reader2.read_exact_at(&mut out2, 0).unwrap();
        assert_eq!(&out2, b"remote-ok");

        // copy_remote_blob into a missing parent directory fails before copying any object.
        let before = store.backend().list_prefix("blobs", 100).unwrap().len();
        let err = store
            .copy_remote_blob(
                "missing_parent/x.bin",
                store.backend().bucket_root_identity(),
                &blob_ref.remote_key,
                blob_ref.size,
                blob_ref.crc32c,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);
        let after = store.backend().list_prefix("blobs", 100).unwrap().len();
        assert_eq!(before, after);
    }
}
