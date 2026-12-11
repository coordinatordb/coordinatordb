/*! Root-relative file access, per-database `<db>-head.cdb` + `<db>-data-N.cdb` storage, shared caches, snapshot pins, and process locking. */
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
pub use config::{DiskConfig, StorageConfig, VolumeConfig};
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
pub use store::{DiskSpace, FileStore, QueryIo, QueryIoScope, StoragePolicyInfo, StoreFile};
pub use tx_log::{
    RamPublishGuard, SnapshotLsnGuard, TX_COMMIT_LOG_PATH, TxCommitLog, checksum_crc32c,
};
