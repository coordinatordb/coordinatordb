/*!
 * Object storage backend crate for CoordinatorDB supporting AWS S3, S3-compatible providers
 * (MinIO, Ceph, Wasabi, Backblaze B2), and Cloudflare R2 with a persistent local disk block
 * cache, compact local metadata index, remote `_meta/` sync, and zero-copy shared-bucket
 * replication support.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod backend;
pub mod backup;
pub mod cache;
pub mod metadata;
pub mod provider;
pub mod store;

use std::sync::{Arc, OnceLock};

use coordinator_files::{
    DiskConfig, DiskKind, FileStore, ObjectConnectionConfig, ObjectConnectionKind,
    ObjectStorageCommon, ObjectStoreKind, StoreCaches,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};
pub use object_store::memory::InMemory;
use tokio::runtime::Handle as RuntimeHandle;

pub use backend::{
    BackendMetrics, BackendMetricsSnapshot, ObjectBackend, ObjectMultipartWriter,
    ObjectStreamReader, RemoteObjectMeta, RuntimeBridge,
};
pub use backup::{
    BandwidthLimiter, Crc32cReader, Crc32cWriter, ObjectBackupStorageKind, ObjectBackupSummary,
    ObjectBackupTarget, ObjectBaseBackup, ObjectRestoreSource, ObjectRestoreSummary,
    backup_object_disk, load_source_snapshot, local_blob_path, normalize_remote_prefix,
    prefixes_overlap_live_namespace, restore_object_disk,
};
pub use cache::LocalBlockCache;
pub use metadata::{
    BlobRecord, GcEntry, MetadataSyncState, ObjectMetadataIndex, ObjectMetadataSnapshot,
};
pub use provider::{
    ConnectionSnapshot, InlineConnectionParams, ObjectConnectionRegistry, RegisteredConnection,
    validate_inline_endpoint,
};
pub use store::ObjectFileStore;

/** Lazily initialized shared async I/O runtime for embedded connections without a server runtime. */
fn shared_object_runtime() -> Result<Arc<RuntimeBridge>> {
    static SHARED: OnceLock<Arc<RuntimeBridge>> = OnceLock::new();
    if let Some(rt) = SHARED.get() {
        return Ok(Arc::clone(rt));
    }
    let built = Arc::new(RuntimeBridge::new_owned(2)?);
    Ok(Arc::clone(SHARED.get_or_init(|| built)))
}

/**
 * Open a standalone [`ObjectBackend`] for a configured S3/R2 [`DiskConfig`] without opening
 * local metadata or spawning a background GC thread (used by offline backup and restore).
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` if `disk` is a local disk or fails client initialization.
 */
pub fn open_object_backend(
    disk: &DiskConfig,
    runtime_handle: Option<RuntimeHandle>,
) -> Result<Arc<ObjectBackend>> {
    let bridge = match runtime_handle {
        Some(handle) => Arc::new(RuntimeBridge::from_handle(handle)),
        None => shared_object_runtime()?,
    };
    let backend = match &disk.kind {
        DiskKind::S3(s3) => ObjectBackend::from_s3(s3, bridge)?,
        DiskKind::R2(r2) => ObjectBackend::from_r2(r2, bridge)?,
        DiskKind::Local { .. } => {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "disk '{}' is a local disk, not an object storage disk",
                    disk.name
                ),
            ));
        }
    };
    Ok(Arc::new(backend))
}

/**
 * Open a standalone [`ObjectBackend`] for a configured external `<connection>` (used by
 * cross-bucket offline backup and restore).
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` if client initialization fails.
 */
pub fn open_connection_backend(
    conn: &ObjectConnectionConfig,
    runtime_handle: Option<RuntimeHandle>,
) -> Result<Arc<ObjectBackend>> {
    let bridge = match runtime_handle {
        Some(handle) => Arc::new(RuntimeBridge::from_handle(handle)),
        None => shared_object_runtime()?,
    };
    let backend = match &conn.kind {
        ObjectConnectionKind::S3(s3) => ObjectBackend::from_s3_connection(s3, bridge)?,
        ObjectConnectionKind::R2(r2) => ObjectBackend::from_r2_connection(r2, bridge)?,
    };
    Ok(Arc::new(backend))
}

/**
 * Open an [`ObjectFileStore`] for a configured [`DiskConfig`] (`DiskKind::S3` or `DiskKind::R2`).
 *
 * When `runtime_handle` is `Some`, remote HTTP calls execute on that shared Tokio runtime;
 * otherwise a shared lightweight background object-I/O runtime is initialized automatically.
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR`, `IO_ERROR`, or `OBJECT_STORAGE_ERROR` when the disk is not an
 * object storage disk or fails to initialize.
 */
pub fn open_object_disk(
    disk: &DiskConfig,
    snapshots: Arc<SnapshotPins>,
    caches: Arc<StoreCaches>,
    runtime_handle: Option<RuntimeHandle>,
) -> Result<Arc<ObjectFileStore>> {
    let bridge = match runtime_handle {
        Some(handle) => Arc::new(RuntimeBridge::from_handle(handle)),
        None => shared_object_runtime()?,
    };
    let (backend, common): (Arc<ObjectBackend>, &ObjectStorageCommon) = match &disk.kind {
        DiskKind::S3(s3) => (Arc::new(ObjectBackend::from_s3(s3, bridge)?), &s3.common),
        DiskKind::R2(r2) => (Arc::new(ObjectBackend::from_r2(r2, bridge)?), &r2.common),
        DiskKind::Local { .. } => {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "disk '{}' is a local disk, not an object storage disk",
                    disk.name
                ),
            ));
        }
    };
    let store = ObjectFileStore::open(&disk.name, backend, common, snapshots, caches)?;
    Ok(Arc::new(store))
}

/**
 * Open an in-memory [`ObjectFileStore`] backed by a shared `Arc<InMemory>` bucket for
 * deterministic integration testing (including Cloudflare R2 semantics, caching, remote
 * metadata cold starts, and zero-copy shared-bucket replication).
 */
#[allow(clippy::too_many_arguments)]
pub fn open_in_memory_object_disk(
    disk_name: impl Into<String>,
    kind: ObjectStoreKind,
    bucket_identity: impl Into<String>,
    display_uri: impl Into<String>,
    common: &ObjectStorageCommon,
    memory: Arc<InMemory>,
    snapshots: Arc<SnapshotPins>,
    caches: Arc<StoreCaches>,
) -> Result<Arc<ObjectFileStore>> {
    let bridge = shared_object_runtime()?;
    let backend = Arc::new(ObjectBackend::from_in_memory(
        kind,
        bucket_identity,
        display_uri,
        common.normalized_prefix(),
        memory,
        bridge,
        common.multipart_chunk_size,
        common.max_concurrency,
    ));
    let store = ObjectFileStore::open(disk_name, backend, common, snapshots, caches)?;
    Ok(Arc::new(store))
}

/** Convenience helper to erase [`ObjectFileStore`] into `Arc<dyn FileStore>`. */
pub fn as_file_store(store: Arc<ObjectFileStore>) -> Arc<dyn FileStore> {
    store
}
