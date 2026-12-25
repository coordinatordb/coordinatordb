/*!
 * The two traits of file access ([`FileStore`], [`StoreFile`]), the capacity of a
 * disk-backed store ([`DiskSpace`]), and the rules implementations share: path validation
 * and the errors of a short read.
 */

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{Error, ErrorCode, Result};

use crate::StoreCaches;

/** File activity attributed to one statement across its execution threads. */
#[derive(Debug, Default)]
pub struct QueryIo {
    pub stream_read_bytes: AtomicU64,
    pub stream_blocks_decoded: AtomicU64,
    pub spill_written_bytes: AtomicU64,
    recovery_group: AtomicU64,
    recovery_dirty: std::sync::atomic::AtomicBool,
    recovery_avoid_sync: std::sync::atomic::AtomicBool,
    replicated_lsn: AtomicU64,
    suppress_replication: std::sync::atomic::AtomicBool,
}

thread_local! {
    static QUERY_IO: RefCell<Option<Arc<QueryIo>>> = const { RefCell::new(None) };
}

impl QueryIo {
    /** Get the active statement's counters on this execution thread. */
    pub fn current() -> Option<Arc<Self>> {
        QUERY_IO.with(|current| current.borrow().clone())
    }

    /** Attribute file activity to this statement until the thread leaves the scope. */
    pub fn enter(self: &Arc<Self>) -> QueryIoScope {
        QueryIoScope(
            QUERY_IO.with(|current| current.replace(Some(self.clone()))),
            std::marker::PhantomData,
        )
    }

    /** Count bytes requested from the file store, including read-ahead and OS cache hits. */
    pub fn add_stream_read(&self, bytes: usize) {
        self.stream_read_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /** Count blocks unpacked on a cache miss. */
    pub fn add_stream_block(&self) {
        self.stream_blocks_decoded.fetch_add(1, Ordering::Relaxed);
    }

    /** Attach this query's workers to one physical recovery group. */
    pub fn set_recovery_group(&self, group: u64) {
        self.recovery_group.store(group, Ordering::Release);
    }

    /** The physical recovery group shared by every worker of this query. */
    pub fn recovery_group(&self) -> u64 {
        self.recovery_group.load(Ordering::Acquire)
    }

    /** Mark that this query actually changed files, avoiding empty journal commits. */
    pub fn mark_recovery_dirty(&self) {
        self.recovery_dirty.store(true, Ordering::Release);
    }

    /** Whether any worker of this query changed files. */
    pub fn recovery_dirty(&self) -> bool {
        self.recovery_dirty.load(Ordering::Acquire)
    }

    /** Match asynchronous table writes instead of forcing extra recovery fsyncs. */
    pub fn set_recovery_avoid_sync(&self, avoid: bool) {
        self.recovery_avoid_sync.store(avoid, Ordering::Release);
    }

    /** Whether this query must synchronize its recovery commit before returning. */
    pub fn recovery_sync(&self) -> bool {
        !self.recovery_avoid_sync.load(Ordering::Acquire)
    }

    /** Count bytes written to temporary spill streams, including record framing. */
    pub fn add_spill_write(&self, bytes: usize) {
        self.spill_written_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /** Record the highest shard replication LSN produced by this statement. */
    pub fn note_replicated_lsn(&self, lsn: u64) {
        self.replicated_lsn.fetch_max(lsn, Ordering::AcqRel);
    }

    /** Highest shard replication LSN produced by this statement (`0` if none). */
    pub fn replicated_lsn(&self) -> u64 {
        self.replicated_lsn.load(Ordering::Acquire)
    }

    /** Suppress emitting new replication log entries while applying incoming replica work. */
    pub fn set_suppress_replication(&self, suppress: bool) {
        self.suppress_replication.store(suppress, Ordering::Release);
    }

    /** Whether storage/DDL commits inside this statement should skip the replication log. */
    pub fn suppress_replication(&self) -> bool {
        self.suppress_replication.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
pub struct QueryIoScope(
    Option<Arc<QueryIo>>,
    std::marker::PhantomData<std::rc::Rc<()>>,
);

impl Drop for QueryIoScope {
    fn drop(&mut self) {
        QUERY_IO.with(|current| current.replace(self.0.take()));
    }
}

/** The capacity and available bytes of the file system holding a disk-backed store. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    /** Bytes available to an unprivileged process. */
    pub free: u64,
    /** Total bytes in the file system. */
    pub total: u64,
}

/** Reported virtual capacity for effectively unbounded object storage disks (16 PiB). */
pub const VIRTUAL_OBJECT_DISK_SPACE: u64 = 16 * 1024 * 1024 * 1024 * 1024 * 1024;

/** Physical category of a configured storage target. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DiskType {
    /** Local POSIX filesystem / container store. */
    #[default]
    Local,
    /** Remote object storage (AWS S3, Cloudflare R2, S3-compatible). */
    ObjectStorage,
    /** In-memory temporary file store. */
    Ram,
}

impl DiskType {
    /** Canonical display string for `system.storage_targets.disk_type`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "Local",
            Self::ObjectStorage => "ObjectStorage",
            Self::Ram => "RAM",
        }
    }
}

/** Remote object store vendor classification for `system.storage_targets.object_store_kind`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ObjectStoreKind {
    /** Not an object storage disk. */
    #[default]
    None,
    /** Amazon S3 or S3-compatible endpoint (MinIO, Ceph, Wasabi, Backblaze B2). */
    S3,
    /** Cloudflare R2 object storage. */
    R2,
}

impl ObjectStoreKind {
    /** Canonical display string for `system.storage_targets.object_store_kind`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::S3 => "S3",
            Self::R2 => "R2",
        }
    }
}

/** How an object disk stores its logical-path-to-blob metadata index. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MetadataStoreKind {
    /** Not applicable (local disk). */
    #[default]
    None,
    /** Local WAL + checkpoint metadata index only. */
    Local,
    /** Local WAL + checkpoint mirrored periodically to remote `_meta/` manifest. */
    LocalWithRemoteSync,
}

impl MetadataStoreKind {
    /** Canonical display string for `system.storage_targets.metadata_store_kind`. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::Local => "Local",
            Self::LocalWithRemoteSync => "LocalWithRemoteSync",
        }
    }
}

/** Full introspection descriptor for one configured disk (`system.storage_targets`). */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiskInfo {
    pub name: String,
    pub path: String,
    pub free_space: u64,
    pub total_space: u64,
    pub disk_type: DiskType,
    pub object_store_kind: ObjectStoreKind,
    pub metadata_store_kind: MetadataStoreKind,
    pub encrypts_data: bool,
    pub read_only: bool,
    pub write_once: bool,
    pub uses_network: bool,
    pub has_failed: bool,
    pub cache_directory: String,
}

/** Live metrics snapshot for one object disk's local block cache and remote I/O (`system.storage_cache`). */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageCacheStats {
    pub disk_name: String,
    pub cache_directory: String,
    pub max_bytes: u64,
    pub used_bytes: u64,
    pub entries: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub remote_get_requests: u64,
    pub remote_get_bytes: u64,
    pub remote_put_requests: u64,
    pub remote_put_bytes: u64,
    pub remote_delete_requests: u64,
    pub single_flight_dedups: u64,
}

/**
 * Lightweight lock-free snapshot of cumulative remote object-store read counters and
 * local block cache hits/misses across all object disks backing a [`FileStore`].
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RemoteIoCounters {
    /** Cumulative remote HTTP/API read requests (GET / Range GET / HEAD). */
    pub requests: u64,
    /** Cumulative bytes read from remote object storage. */
    pub bytes_read: u64,
    /** Cumulative local block cache hits for remote blobs. */
    pub cache_hits: u64,
    /** Cumulative local block cache misses for remote blobs. */
    pub cache_misses: u64,
}

impl RemoteIoCounters {
    /** Saturating element-wise difference (`self - earlier`). */
    #[inline]
    pub const fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            requests: self.requests.saturating_sub(earlier.requests),
            bytes_read: self.bytes_read.saturating_sub(earlier.bytes_read),
            cache_hits: self.cache_hits.saturating_sub(earlier.cache_hits),
            cache_misses: self.cache_misses.saturating_sub(earlier.cache_misses),
        }
    }

    /** Saturating element-wise sum (`self + other`). */
    #[inline]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            requests: self.requests.saturating_add(other.requests),
            bytes_read: self.bytes_read.saturating_add(other.bytes_read),
            cache_hits: self.cache_hits.saturating_add(other.cache_hits),
            cache_misses: self.cache_misses.saturating_add(other.cache_misses),
        }
    }

    /** Return `true` when all four counters are zero. */
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.requests == 0 && self.bytes_read == 0 && self.cache_hits == 0 && self.cache_misses == 0
    }
}

/**
 * Compact, secret-free pointer to an immutable remote blob stored in S3/R2, used for
 * zero-copy shared-bucket replication and online bootstrap between primary and replicas.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteBlobRef {
    /** Canonical bucket+prefix identity (never contains credentials). */
    pub bucket_identity: String,
    /** Logical disk name on the originating node (informational fallback hint). */
    pub disk_name: String,
    /** Globally unique blob identifier. */
    pub blob_id: u128,
    /** Object key inside the bucket (including prefix). */
    pub remote_key: String,
    /** Exact byte length of the immutable blob. */
    pub size: u64,
    /** Full-object CRC32C checksum. */
    pub crc32c: u32,
}

/** One storage policy and the disks reachable through its volume. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoragePolicyInfo {
    /** The policy name. */
    pub name: String,
    /** Its volume name (one row per volume in a multi-volume policy, in priority order). */
    pub volume: String,
    /** Ordered disks of that volume. */
    pub disks: Vec<String>,
}

/**
 * A tree of directories and files that an engine reads and writes: the `tables/`
 * directory of a database, or its in-memory stand-in.
 *
 * Every path is relative to the store's root and checked by the store (see the crate
 * documentation); an invalid one is an engine bug and fails with `INTERNAL_ERROR`.
 * The root itself always exists, as the empty path `""`.
 *
 * Removal is idempotent: removing what does not exist succeeds, so a cleanup that runs
 * twice (once before a crash, once in recovery) is harmless. A file open in a
 * [`StoreFile`] stays readable after its path is removed, as on Unix.
 */
pub trait FileStore: Send + Sync {
    /**
     * Open the existing file `path` for reading and writing.
     *
     * # Errors
     *
     * * `IO_ERROR` - the file does not exist, or the OS refuses it.
     * * `INTERNAL_ERROR` - `path` is not a valid store path.
     */
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>>;

    /** Open an immutable file for positioned reads shared by query workers. */
    fn open_read(&self, path: &str) -> Result<Arc<dyn StoreFile>> {
        Ok(Arc::from(self.open(path)?))
    }

    /**
     * Create the file `path`, empty, replacing a file already there, and open it.
     *
     * # Errors
     *
     * * `IO_ERROR` - its directory does not exist, or the OS refuses it.
     * * `INTERNAL_ERROR` - `path` is not a valid store path.
     */
    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>>;

    /**
     * Whether a file or a directory exists at `path`.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for an invalid path; `IO_ERROR` when the OS cannot tell.
     */
    fn exists(&self, path: &str) -> Result<bool>;

    /**
     * Whether `path` is a directory: `false` for a file and for nothing at all. For a
     * cleanup that walks [`list`](FileStore::list) and must choose between
     * [`remove_file`](FileStore::remove_file) and [`remove_dir`](FileStore::remove_dir).
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses; `INTERNAL_ERROR` for an invalid path.
     */
    fn is_dir(&self, path: &str) -> Result<bool>;

    /**
     * Create the directory `path` and every missing directory above it. A store whose root
     * does not exist yet creates it here and makes it durable; the entry of `path` in the
     * directory above it is made durable by [`sync_dir`](FileStore::sync_dir).
     *
     * # Errors
     *
     * `IO_ERROR` when a file is in the way or the OS refuses; `INTERNAL_ERROR` for an
     * invalid path.
     */
    fn create_dir(&self, path: &str) -> Result<()>;

    /**
     * Remove the file `path`; nothing when there is none.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses (or `path` is a directory); `INTERNAL_ERROR` for an
     * invalid path.
     */
    fn remove_file(&self, path: &str) -> Result<()>;

    /**
     * Remove the directory `path` with everything in it; nothing when there is none.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses; `INTERNAL_ERROR` for an invalid or empty path (the
     * root is never removed).
     */
    fn remove_dir(&self, path: &str) -> Result<()>;

    /**
     * The names of the files and directories directly in the directory `path`, sorted;
     * empty when the directory does not exist.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses; `INTERNAL_ERROR` for an invalid path.
     */
    fn list(&self, path: &str) -> Result<Vec<String>>;

    /**
     * Move the file `from` to `to`, atomically replacing a file already at `to`: the
     * commit step of a write-then-rename.
     *
     * # Errors
     *
     * `IO_ERROR` when `from` does not exist or the OS refuses; `INTERNAL_ERROR` for an
     * invalid path.
     */
    fn rename(&self, from: &str, to: &str) -> Result<()>;

    /**
     * Move the file `from` to `to`, which must not exist: the commit step of a
     * write-then-rename that must not replace what another writer made. A crash leaves the
     * file under one name or the other; make the move durable with
     * [`sync_dir`](FileStore::sync_dir).
     *
     * # Errors
     *
     * * `IO_ERROR` - `from` does not exist, something already exists at `to`, or the OS
     *   refuses.
     * * `INTERNAL_ERROR` - a path is invalid.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::{FileStore, MemFiles};
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let files = MemFiles::new();
     * files.create_dir("7")?;
     * files.create("7/a.tmp")?;
     * files.rename_new("7/a.tmp", "7/a")?;
     * files.create("7/b.tmp")?;
     * assert!(files.rename_new("7/b.tmp", "7/a").is_err());
     * # Ok(())
     * # }
     * ```
     */
    fn rename_new(&self, from: &str, to: &str) -> Result<()>;

    /**
     * Make `to`, which must not exist, a second name of the file `from`: both names reach
     * one content, and the content lives until its last name is removed. How a new version
     * of a part shares the files it does not change. Make the new name durable with
     * [`sync_dir`](FileStore::sync_dir).
     *
     * # Errors
     *
     * * `IO_ERROR` - `from` does not exist or is a directory, something already exists at
     *   `to`, the directory that should hold `to` does not exist, or the OS refuses.
     * * `INTERNAL_ERROR` - a path is invalid.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::{FileStore, MemFiles};
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let files = MemFiles::new();
     * files.create_dir("7/v1")?;
     * files.create_dir("7/v2")?;
     * files.create("7/v1/a.bin")?.write_all_at(b"rows", 0)?;
     * files.hard_link("7/v1/a.bin", "7/v2/a.bin")?;
     * files.remove_dir("7/v1")?;
     * assert_eq!(files.open("7/v2/a.bin")?.len()?, 4);
     * # Ok(())
     * # }
     * ```
     */
    fn hard_link(&self, from: &str, to: &str) -> Result<()>;

    /**
     * Move the directory `from`, with everything in it, to `to`, which must not exist:
     * the step that publishes a directory written under a temporary name (a part of a
     * table, written in full, takes its final name). The move is atomic: a crash leaves
     * the directory under one name or the other. Files open in it stay open. Make the
     * move durable with [`sync_dir`](FileStore::sync_dir) on the directory that holds
     * both names.
     *
     * # Errors
     *
     * * `IO_ERROR` - `from` is not a directory, something already exists at `to`, the
     *   directory that should hold `to` does not exist, or the OS refuses.
     * * `INTERNAL_ERROR` - a path is invalid, or is the root.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::{FileStore, MemFiles};
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let files = MemFiles::new();
     * files.create_dir("7/tmp_part")?;
     * files.create("7/tmp_part/a.bin")?;
     * files.rename_dir("7/tmp_part", "7/part")?;
     * assert!(files.exists("7/part/a.bin")? && !files.exists("7/tmp_part")?);
     * # Ok(())
     * # }
     * ```
     */
    fn rename_dir(&self, from: &str, to: &str) -> Result<()>;

    /**
     * Make the creations, removals and renames in the directory `path` durable.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses; `INTERNAL_ERROR` for an invalid path.
     */
    fn sync_dir(&self, path: &str) -> Result<()>;

    /**
     * Whether what the store holds outlives the process. `true` (the default) for files on
     * disk; `false` for a store in memory, where a crash leaves nothing to recover and whatever
     * is kept in case of one only takes memory.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::{FileStore, MemFiles};
     *
     * assert!(!MemFiles::new().durable());
     * ```
     */
    fn durable(&self) -> bool {
        true
    }

    /**
     * The current capacity of the file system holding this store, or `None` when the
     * store has no underlying file system. The values are sampled on every call.
     *
     * # Errors
     *
     * `IO_ERROR` when the operating system cannot inspect the store's file system.
     */
    fn space(&self) -> Result<Option<DiskSpace>> {
        Ok(None)
    }

    /**
     * The snapshot pins of the database these files belong to: one set per database,
     * shared by every connection of the process that has it open (an in-memory store
     * has a set of its own, since only its one connection reads it).
     *
     * Each connection pins the set for the whole of every statement, before it takes its
     * snapshot of the page store. The files of a table may be read by any of them, so the
     * connection that drops the table removes them with
     * [`remove_after_readers`](FileStore::remove_after_readers) after the commit, never
     * at once.
     */
    fn snapshots(&self) -> &Arc<SnapshotPins>;

    /**
     * The in-memory state of the database these files belong to ([`StoreCaches`]): one
     * set per database, shared by every connection of the process that has it open, and
     * dropped with the last of them (an in-memory store has a set of its own). An engine
     * keeps there, under a type of its own, what it reads from its files and would read
     * again, or what it keeps in memory only (the rows of a table that has no files).
     *
     * What a cache of the files holds must stay true while the database is open in the
     * process: an engine caches only what its writes never change under the same key,
     * such as the files of a committed, immutable part. Nothing outside the process
     * changes the files meanwhile: the directory is locked.
     *
     * # Examples
     *
     * ```
     * use std::sync::atomic::{AtomicU64, Ordering};
     * use coordinator_files::{FileStore, MemFiles};
     *
     * let files = MemFiles::new();
     * files.caches().get::<AtomicU64>().fetch_add(1, Ordering::Relaxed);
     * let clone = files.clone(); // the same database
     * assert_eq!(clone.caches().get::<AtomicU64>().load(Ordering::Relaxed), 1);
     * ```
     */
    fn caches(&self) -> &Arc<StoreCaches>;

    /**
     * Remove each of `paths` (a file, or a directory with everything below it) once every
     * statement that pinned [`snapshots`](FileStore::snapshots) before this call has ended;
     * at once when none has. For a writer that has just made them unreachable: a reader
     * that pins from now on never looks for them.
     *
     * The removal happens on whichever thread ends the last such reader. A path it cannot
     * remove then, or that is still waiting when the process ends, is left behind; the
     * next open of the database removes a table directory no table names.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for an invalid path or the root, before anything is scheduled.
     *
     * # Examples
     *
     * ```
     * use coordinator_files::{FileStore, MemFiles};
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let files = MemFiles::new();
     * files.create_dir("7")?;
     * files.create("7/old.bin")?;
     * let reader = files.snapshots().pin(); // a statement that may still read old.bin
     * files.remove_after_readers(vec!["7/old.bin".to_string()])?;
     * assert!(files.exists("7/old.bin")?);
     * drop(reader);
     * assert!(!files.exists("7/old.bin")?);
     * # Ok(())
     * # }
     * ```
     */
    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()>;

    /** The configured disk that currently holds `path`, or `default` for a single-store database. */
    fn disk_of(&self, path: &str) -> Result<String> {
        let _ = path;
        Ok("default".to_string())
    }

    /** Configured disk names, with the default store first. */
    fn disk_names(&self) -> Vec<String> {
        vec!["default".to_string()]
    }

    /** Configured policies and the disks reachable through their volumes. */
    fn storage_policies(&self) -> Vec<StoragePolicyInfo> {
        vec![StoragePolicyInfo {
            name: "default".to_string(),
            volume: "default".to_string(),
            disks: self.disk_names(),
        }]
    }

    /** Filesystem path of one configured disk, empty for in-memory stores. */
    fn disk_path(&self, disk: &str) -> Result<String> {
        let _ = disk;
        Ok(String::new())
    }

    /** Capacity of one configured disk. */
    fn disk_space(&self, disk: &str) -> Result<Option<DiskSpace>> {
        if disk != "default" {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown disk {disk}"),
            ));
        }
        self.space()
    }

    /** Select a destination disk from a configured volume. */
    fn disk_for_volume(&self, volume: &str) -> Result<String> {
        let _ = volume;
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "this file store has no named volumes",
        ))
    }

    /** Select the volume of a named storage policy. */
    fn disk_for_policy(&self, policy: &str) -> Result<String> {
        if policy != "default" {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown storage policy {policy}"),
            ));
        }
        Ok("default".to_string())
    }

    /** Assign a new part directory to a disk before its files are written. */
    fn place_on_disk(&self, disk: &str, dir: &str) -> Result<()> {
        if disk != "default" {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "this file store has no named destination disks",
            ));
        }
        let _ = dir;
        Ok(())
    }

    /** Move a part directory to another configured disk, recovering through a durable intent. */
    fn move_dir_to_disk(&self, disk: &str, dir: &str) -> Result<()> {
        let _ = (disk, dir);
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "this file store has no named destination disks",
        ))
    }

    /** Finish a published move after its destination metadata is updated. */
    fn finish_move(&self, dir: &str) -> Result<()> {
        let _ = dir;
        Ok(())
    }

    /**
     * Associate a table storage path (such as `store/<3hex>/<uuid>`) with its owning
     * encoded SQL database prefix so multi-database stores route files into
     * `<db>-head.cdb` and `<db>-data-N.cdb`.
     */
    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        let _ = (path, db_prefix);
        Ok(())
    }

    /** Return the owning encoded SQL database prefix of `path`, when tracked by this store. */
    fn path_owner(&self, path: &str) -> Option<String> {
        let _ = path;
        None
    }

    /** Full metadata descriptor for one configured disk (`system.storage_targets`). */
    fn disk_info(&self, disk: &str) -> Result<Option<DiskInfo>> {
        let Some(space) = self.disk_space(disk)? else {
            return Ok(None);
        };
        Ok(Some(DiskInfo {
            name: disk.to_string(),
            path: self.disk_path(disk)?,
            free_space: space.free,
            total_space: space.total,
            disk_type: if self.durable() {
                DiskType::Local
            } else {
                DiskType::Ram
            },
            ..DiskInfo::default()
        }))
    }

    /** Live cache & remote I/O statistics across all object disks in this store. */
    fn storage_cache_stats(&self) -> Vec<StorageCacheStats> {
        Vec::new()
    }

    /**
     * Lightweight atomic snapshot of cumulative remote object-store read counters and
     * local block cache hits/misses, or `None` when this store has no remote object disks.
     */
    fn remote_io_counters(&self) -> Option<RemoteIoCounters> {
        None
    }

    /** Evict cached blocks for `disk` (or every object disk when `None`), returning evicted bytes. */
    fn drop_storage_cache(&self, disk: Option<&str>) -> Result<u64> {
        let _ = disk;
        Ok(0)
    }

    /** Force upload of remote metadata manifests for `disk` (or all synced object disks), returning synced disk count. */
    fn sync_remote_metadata(&self, disk: Option<&str>) -> Result<usize> {
        let _ = disk;
        Ok(0)
    }

    /**
     * When `current_disk` belongs to a local volume of `policy` that has reached its configured
     * `max_disk_usage_percent` threshold and a colder volume follows in `policy`, return the best
     * destination disk on that next volume for automatic hot-to-cold spillover.
     */
    fn spillover_disk_for(&self, policy: &str, current_disk: &str) -> Result<Option<String>> {
        let _ = (policy, current_disk);
        Ok(None)
    }

    /**
     * Return a zero-copy [`RemoteBlobRef`] when `path` resides on a shared-bucket object disk,
     * allowing replicas on the same bucket to attach it without transferring file bytes.
     */
    fn remote_blob_ref(&self, path: &str) -> Result<Option<RemoteBlobRef>> {
        let _ = path;
        Ok(None)
    }

    /**
     * Attach an existing remote blob at `path` if this store owns an object disk matching
     * `blob.bucket_identity`. Returns `Ok(true)` on zero-copy attach, `Ok(false)` to fall back
     * to streaming file bytes.
     */
    fn attach_remote_blob(&self, path: &str, blob: &RemoteBlobRef) -> Result<bool> {
        let _ = (path, blob);
        Ok(false)
    }

    /**
     * Server-side copy an existing remote object at `src_key` (in `src_bucket_root`) into a
     * fresh live-disk-owned blob registered at `path`, isolating live GC from external backup
     * objects while avoiding host data transfer.
     *
     * Returns `Ok(true)` if the target disk matches `src_bucket_root` and copied the object,
     * or `Ok(false)` to fall back to streaming bytes.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED` if `src_key` is missing or its size differs from
     * `expected_size`, or `OBJECT_STORAGE_ERROR` on remote failure.
     */
    fn copy_remote_blob(
        &self,
        path: &str,
        src_bucket_root: &str,
        src_key: &str,
        expected_size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        let _ = (path, src_bucket_root, src_key, expected_size, crc32c);
        Ok(false)
    }

    /**
     * Toggle remote object garbage collection across shared-bucket object disks.
     * Replicas disable remote GC so they never delete blobs owned by the shard primary;
     * failover promotion re-enables it on the new primary.
     */
    fn set_remote_gc_enabled(&self, enabled: bool) {
        let _ = enabled;
    }
}

/**
 * [`FileStore::remove_after_readers`] for a store whose clones share its files and its
 * snapshot pins: the cleanup owns a clone, since it may run after the caller is gone.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for an invalid path or the root.
 */
pub(crate) fn remove_after_readers<F: FileStore + Clone + 'static>(
    files: &F,
    paths: Vec<String>,
) -> Result<()> {
    for path in &paths {
        check_path(path, false)?;
    }
    let owned = files.clone();
    files.snapshots().retire_after_readers(move || {
        for path in &paths {
            // An error leaves the path to the next `recover` (see the trait method).
            let _ = match owned.is_dir(path) {
                Ok(true) => owned.remove_dir(path),
                _ => owned.remove_file(path),
            };
        }
    });
    Ok(())
}

/**
 * One open file of a [`FileStore`]. Reads and writes are positioned and take `&self`,
 * so a file needs no cursor and can be read from several places at once.
 */
pub trait StoreFile: Send + Sync {
    /**
     * The file's length in bytes.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS cannot tell.
     */
    fn len(&self) -> Result<u64>;

    /**
     * Whether the file is empty.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS cannot tell.
     */
    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /**
     * Fill `buf` with the bytes at `offset`.
     *
     * # Errors
     *
     * * `FORMAT_ERROR` - the file ends before `offset + buf.len()`: what the engine
     *   recorded about the file does not match it, so the file is damaged.
     * * `IO_ERROR` - the OS fails the read.
     */
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()>;

    /** Read up to `buf.len()` bytes, returning fewer only at the end of the file. */
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let len = self.len()?;
        if offset >= len {
            return Ok(0);
        }
        let count = buf.len().min((len - offset) as usize);
        self.read_exact_at(&mut buf[..count], offset)?;
        Ok(count)
    }

    /**
     * Write `data` at `offset`, growing the file as needed (a gap reads as zeros).
     *
     * # Errors
     *
     * `IO_ERROR` when the OS fails the write (a full disk included).
     */
    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()>;

    /**
     * Cut the file to `len` bytes, or extend it with zeros.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS refuses.
     */
    fn set_len(&self, len: u64) -> Result<()>;

    /**
     * Make the file's content and length durable.
     *
     * # Errors
     *
     * `IO_ERROR` when the OS fails the sync.
     */
    fn sync(&self) -> Result<()>;
}

/**
 * Check that `path` is a valid store path: relative, `/`-separated components that are
 * neither empty nor `.` or `..`. The empty path, the root, is valid only when
 * `allow_root` is set.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for an invalid path: engines build their paths themselves, so one
 * that is invalid is an engine bug, never the user's input.
 */
pub(crate) fn check_path(path: &str, allow_root: bool) -> Result<()> {
    if path.is_empty() {
        return if allow_root {
            Ok(())
        } else {
            Err(Error::internal(
                "the root of a file store cannot be changed",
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
            "invalid file store path: {path:?}"
        )))
    }
}

/**
 * The error of a read that runs past the end of `path`: the file is shorter than its
 * engine recorded, so it is damaged.
 */
pub(crate) fn short_read(path: &str, offset: u64, want: usize, len: u64) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!(
            "file {path} ends at byte {len}, before the {want} bytes at {offset} that were read"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_paths() {
        for path in ["a", "12/data.bin", "a/b/c", "a.b", "..a"] {
            check_path(path, false).unwrap_or_else(|e| panic!("{path}: {e}"));
        }
        assert!(check_path("", true).is_ok());
    }

    #[test]
    fn invalid_paths_are_internal_errors() {
        for path in ["", "/a", "a/", "a//b", "./a", "a/../b", "..", "a\\b", "a\0"] {
            let err = check_path(path, false).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InternalError, "{path:?}");
        }
    }
}
