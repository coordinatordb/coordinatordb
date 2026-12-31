/*! Root-relative file access, per-database `<db>-head.cdb` + `<db>-data-N.cdb` storage, shared caches, snapshot pins, and process locking. */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod caches;
mod config;
pub mod container;
mod database;
mod disk;
mod disks;
mod lock;
mod mem;
mod recovery;
mod store;
mod tx_log;

pub use caches::StoreCaches;
pub use config::{
    BackupsConfig, DEFAULT_BACKUP_HISTORY_LIMIT, DEFAULT_BACKUP_MAX_CONCURRENCY,
    DEFAULT_BACKUP_MAX_CONCURRENT_JOBS, DEFAULT_MULTIPART_CHUNK_SIZE,
    DEFAULT_OBJECT_CACHE_BLOCK_SIZE, DEFAULT_OBJECT_CACHE_MAX_SIZE, DEFAULT_OBJECT_MAX_CONCURRENCY,
    DEFAULT_OBJECT_MAX_RETRIES, DEFAULT_OBJECT_REQUEST_TIMEOUT_MS,
    DEFAULT_SHARED_GC_GRACE_PERIOD_SEC, DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT, DiskConfig,
    DiskKind, MAX_BACKUP_CONCURRENCY, MAX_OBJECT_CACHE_BLOCK_SIZE, MIN_MULTIPART_CHUNK_SIZE,
    MIN_OBJECT_CACHE_BLOCK_SIZE, ObjectCacheConfig, ObjectConnectionCommon, ObjectConnectionConfig,
    ObjectConnectionKind, ObjectStorageCommon, R2ConnectionConfig, R2DiskConfig, R2Jurisdiction,
    S3ConnectionConfig, S3DiskConfig, StorageConfig, VolumeConfig,
};
pub use container::format::{
    DEFAULT_MAX_SEGMENT_SIZE, HEAD_SEGMENT_ID, MIN_SEGMENT_SIZE, PRIMARY_DB_FILE, SYSTEM_DB_PREFIX,
    data_segment_file_name, encode_db_prefix, head_file_name, is_container_file_name,
    is_valid_db_prefix, parse_data_segment_file_name, parse_head_file_name, segment_file_name,
};
pub use container::{ContainerConfig, ContainerStore};
pub use database::DatabaseDir;
pub use disk::DiskFiles;
pub use disks::DiskRegistry;
pub use lock::{DirectoryLock, LOCK_FILE_NAME};
pub use mem::MemFiles;
pub use recovery::{RecoveryFiles, RecoveryJournal, restore_groups};
pub use store::{
    DiskInfo, DiskSpace, DiskType, FileStore, MetadataStoreKind, ObjectStoreKind, QueryIo,
    QueryIoScope, RemoteBlobRef, RemoteIoCounters, StorageCacheStats, StoragePolicyInfo, StoreFile,
    VIRTUAL_OBJECT_DISK_SPACE,
};
pub use tx_log::{
    RamPublishGuard, SnapshotLsnGuard, TX_COMMIT_LOG_PATH, TxCommitLog, checksum_crc32c,
};
