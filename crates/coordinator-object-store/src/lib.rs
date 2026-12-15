/*!
 * Object storage backend crate for CoordinatorDB supporting AWS S3, S3-compatible providers
 * (MinIO, Ceph, Wasabi, Backblaze B2), and Cloudflare R2 with a persistent local disk block
 * cache, compact local metadata index, remote `_meta/` sync, and zero-copy shared-bucket
 * replication support.
 */

pub mod backend;
pub mod cache;
pub mod metadata;
pub mod provider;
pub mod store;

use std::sync::{Arc, OnceLock};

use coordinator_files::{
    DiskConfig, DiskKind, FileStore, ObjectStorageCommon, ObjectStoreKind, StoreCaches,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};
use object_store::memory::InMemory;
use tokio::runtime::Handle as RuntimeHandle;

pub use backend::{
    BackendMetrics, BackendMetricsSnapshot, ObjectBackend, ObjectMultipartWriter,
    ObjectStreamReader, RemoteObjectMeta, RuntimeBridge,
};
pub use cache::LocalBlockCache;
pub use metadata::{BlobRecord, GcEntry, MetadataSyncState, ObjectMetadataIndex};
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
