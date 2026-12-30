/*!
 * Persistent local metadata index ([`ObjectMetadataIndex`]) mapping logical store paths
 * to immutable, reference-counted remote blobs (`<prefix>/blobs/<2hex>/<uuid>.blob`),
 * with CRC32C WAL + checkpointing, open-after-unlink pin tracking, crash-safe remote GC
 * queueing, and compressed `_meta/` snapshot export/import for zero-copy cold starts.
 */

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_types::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};

const CKPT_MAGIC: &[u8; 8] = b"CDBOBJM1";
const WAL_COMPACT_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024;
const CKPT_FILE: &str = "meta.ckpt";
const CKPT_TMP_FILE: &str = "meta.ckpt.tmp";
const WAL_FILE: &str = "meta.wal";

/** Explicit lifecycle state of remote `_meta/` snapshot synchronization. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataSyncState {
    /** Remote metadata sync is disabled in disk configuration. */
    Disabled,
    /** Remote `_meta/latest.json` matches local `generation`. */
    InSync { generation: u64 },
    /** Local metadata advanced ahead of the last uploaded snapshot. */
    Dirty {
        generation: u64,
        last_synced_generation: u64,
    },
    /** Snapshot upload is currently in progress. */
    Syncing { generation: u64 },
    /** Last sync attempt failed; will retry on next sync trigger. */
    Failed {
        last_synced_generation: u64,
        reason: String,
    },
}

/** Pointer stored at `_meta/latest.json` inside the remote bucket. */
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteManifestPointer {
    pub version: u32,
    pub generation: u64,
    pub manifest_key: String,
    pub crc32c: u32,
    pub updated_at_secs: u64,
}

/** One immutable remote blob tracked by [`ObjectMetadataIndex`]. */
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobRecord {
    pub blob_id: u128,
    pub remote_key: String,
    pub size: u64,
    pub crc32c: u32,
    pub refcount: u32,
}

/** One unreferenced blob scheduled for remote `DeleteObjects` after its grace window. */
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcEntry {
    pub blob_id: u128,
    pub remote_key: String,
    pub queued_at_secs: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct DirNode {
    files: BTreeMap<String, u128>,
    subdirs: BTreeMap<String, DirNode>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct MetaState {
    generation: u64,
    root: DirNode,
    blobs: HashMap<u128, BlobRecord>,
    gc_queue: BTreeMap<u128, GcEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum MetaWalOp {
    CreateDir {
        path: String,
    },
    PutFile {
        path: String,
        blob_id: u128,
        remote_key: String,
        size: u64,
        crc32c: u32,
    },
    AttachBlob {
        path: String,
        blob_id: u128,
        remote_key: String,
        size: u64,
        crc32c: u32,
    },
    HardLink {
        from: String,
        to: String,
    },
    RenameFile {
        from: String,
        to: String,
        allow_overwrite: bool,
    },
    RenameDir {
        from: String,
        to: String,
    },
    RemoveFile {
        path: String,
        now_secs: u64,
    },
    RemoveDir {
        path: String,
        now_secs: u64,
    },
    GcDone {
        blob_ids: Vec<u128>,
    },
}

struct WalWriter {
    file: File,
    bytes: u64,
}

/**
 * Immutable, GC-clean point-in-time snapshot of an [`ObjectMetadataIndex`] used for
 * self-contained offline backups, remote server-side copies, and restores.
 */
#[derive(Debug, Clone)]
pub struct ObjectMetadataSnapshot {
    state: MetaState,
}

impl ObjectMetadataSnapshot {
    /**
     * Load a clean metadata snapshot from `dir` (`meta.ckpt` + optional `meta.wal`)
     * strictly read-only without truncating WAL files or mutating live state.
     *
     * Any zero-refcount blobs and pending `gc_queue` entries are stripped so the resulting
     * snapshot represents only live referenced objects and never schedules stale remote deletes.
     *
     * # Errors
     *
     * Returns `IO_ERROR` on filesystem errors or `FORMAT_ERROR` / `CHECKSUM_DOESNT_MATCH`
     * when `meta.ckpt` is corrupt.
     */
    pub fn load_dir_read_only(dir: &Path) -> Result<Self> {
        let ckpt_path = dir.join(CKPT_FILE);
        let wal_path = dir.join(WAL_FILE);
        let mut state = if ckpt_path.exists() {
            read_checkpoint(&ckpt_path)?
        } else {
            MetaState::default()
        };
        let _ = replay_wal_inner(&wal_path, &mut state, false)?;
        let mut snapshot = Self { state };
        snapshot.strip_unreferenced();
        Ok(snapshot)
    }

    /**
     * Load a clean metadata snapshot directly from a `meta.ckpt` file.
     *
     * # Errors
     *
     * Returns `IO_ERROR`, `FORMAT_ERROR`, or `CHECKSUM_DOESNT_MATCH` on unreadable or corrupt files.
     */
    pub fn load_checkpoint_file(path: &Path) -> Result<Self> {
        let state = read_checkpoint(path)?;
        let mut snapshot = Self { state };
        snapshot.strip_unreferenced();
        Ok(snapshot)
    }

    /**
     * Decode a clean metadata snapshot from a zstd-compressed remote `_meta/manifest-<gen>.bin`
     * payload after verifying its CRC32C checksum.
     *
     * # Errors
     *
     * Returns `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS`, or `FORMAT_ERROR` on corruption.
     */
    pub fn from_compressed_remote(compressed: &[u8], expected_crc: u32) -> Result<Self> {
        let actual_crc = crc32c::crc32c(compressed);
        if actual_crc != expected_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                format!(
                    "remote metadata snapshot checksum mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
                ),
            ));
        }
        let raw = zstd::decode_all(compressed).map_err(|err| {
            Error::new(
                ErrorCode::CannotDecompress,
                format!("failed to decompress remote metadata snapshot: {err}"),
            )
        })?;
        let state = decode_checkpoint_bytes(&raw)?;
        let mut snapshot = Self { state };
        snapshot.strip_unreferenced();
        Ok(snapshot)
    }

    /** Whether this snapshot contains no directories, files, or live blobs. */
    pub fn is_empty(&self) -> bool {
        self.state.generation == 0
            && self.state.root.files.is_empty()
            && self.state.root.subdirs.is_empty()
            && self.state.blobs.is_empty()
    }

    /** All unique live [`BlobRecord`]s referenced by this snapshot, sorted by `blob_id`. */
    pub fn blobs(&self) -> Vec<BlobRecord> {
        let mut out: Vec<BlobRecord> = self.state.blobs.values().cloned().collect();
        out.sort_by_key(|rec| rec.blob_id);
        out
    }

    /** Look up one live [`BlobRecord`] by `blob_id`. */
    pub fn blob(&self, blob_id: u128) -> Option<&BlobRecord> {
        self.state.blobs.get(&blob_id)
    }

    /** Number of pending entries in `gc_queue` (always `0` for clean backup snapshots). */
    pub fn gc_queue_len(&self) -> usize {
        self.state.gc_queue.len()
    }

    /**
     * Rewrite every live blob's `remote_key` according to `new_keys` and clear `gc_queue`.
     *
     * # Errors
     *
     * Returns `FORMAT_ERROR` if any live `blob_id` in this snapshot has no entry in `new_keys`.
     */
    pub fn rewrite_remote_keys(&mut self, new_keys: &HashMap<u128, String>) -> Result<()> {
        for (&blob_id, rec) in &mut self.state.blobs {
            let Some(new_key) = new_keys.get(&blob_id) else {
                return Err(Error::format(format!(
                    "missing rewritten remote key for live blob {blob_id:032x}"
                )));
            };
            rec.remote_key = new_key.clone();
        }
        self.state.gc_queue.clear();
        Ok(())
    }

    /**
     * Atomically write a clean `meta.ckpt` (with empty `gc_queue`) into `dir` and remove any
     * stale `meta.wal` file.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if the directory or checkpoint file cannot be written.
     */
    pub fn write_clean_dir(&self, dir: &Path) -> Result<()> {
        fs::create_dir_all(dir).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot create object metadata dir {}: {err}", dir.display()),
            )
        })?;
        let mut clean = self.state.clone();
        clean.blobs.retain(|_, rec| rec.refcount > 0);
        clean.gc_queue.clear();
        write_checkpoint(dir, &clean)?;
        let wal_path = dir.join(WAL_FILE);
        if wal_path.exists() {
            fs::remove_file(&wal_path).map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "cannot remove stale metadata WAL {}: {err}",
                        wal_path.display()
                    ),
                )
            })?;
            sync_dir(dir)?;
        }
        Ok(())
    }

    fn strip_unreferenced(&mut self) {
        self.state.blobs.retain(|_, rec| rec.refcount > 0);
        self.state.gc_queue.clear();
    }
}

/**
 * Durable local path-to-blob metadata index with O(1) `hard_link`, atomic `rename_dir`,
 * open-after-unlink handle pinning, crash-safe `gc_queue`, and zstd snapshot export/import.
 */
pub struct ObjectMetadataIndex {
    dir: PathBuf,
    state: RwLock<MetaState>,
    open_handles: Mutex<HashMap<u128, u32>>,
    wal: Mutex<WalWriter>,
    in_flight_gc: Mutex<HashSet<u128>>,
    sync_state: RwLock<MetadataSyncState>,
}

impl ObjectMetadataIndex {
    /**
     * Open or create the local metadata index inside `dir`, replaying `meta.ckpt` + `meta.wal`
     * and truncating any torn trailing WAL frame cleanly.
     *
     * # Errors
     *
     * Returns `IO_ERROR` on filesystem failures or `FORMAT_ERROR` on a corrupt checkpoint.
     */
    pub fn open(dir: &Path, remote_sync_enabled: bool) -> Result<Self> {
        fs::create_dir_all(dir).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot create object metadata dir {}: {err}", dir.display()),
            )
        })?;

        let ckpt_path = dir.join(CKPT_FILE);
        let wal_path = dir.join(WAL_FILE);

        let mut state = if ckpt_path.exists() {
            read_checkpoint(&ckpt_path)?
        } else {
            MetaState::default()
        };

        let wal_bytes = replay_wal(&wal_path, &mut state)?;
        // Any blob left with `refcount == 0` was open in a crashed process; no handles exist
        // across restarts, so move it to `gc_queue` immediately to prevent remote storage leaks.
        let orphan_ids: Vec<u128> = state
            .blobs
            .iter()
            .filter_map(|(&id, rec)| (rec.refcount == 0).then_some(id))
            .collect();
        let now = now_secs();
        for id in orphan_ids {
            if let Some(removed) = state.blobs.remove(&id) {
                state.gc_queue.insert(
                    id,
                    GcEntry {
                        blob_id: id,
                        remote_key: removed.remote_key,
                        queued_at_secs: now,
                    },
                );
            }
        }
        let mut wal_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&wal_path)
            .map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "cannot open object metadata WAL {}: {err}",
                        wal_path.display()
                    ),
                )
            })?;
        wal_file.seek(SeekFrom::End(0)).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("failed to seek metadata WAL: {err}"),
            )
        })?;

        let sync_state = if remote_sync_enabled {
            MetadataSyncState::InSync {
                generation: state.generation,
            }
        } else {
            MetadataSyncState::Disabled
        };

        Ok(Self {
            dir: dir.to_path_buf(),
            state: RwLock::new(state),
            open_handles: Mutex::new(HashMap::new()),
            wal: Mutex::new(WalWriter {
                file: wal_file,
                bytes: wal_bytes,
            }),
            in_flight_gc: Mutex::new(HashSet::new()),
            sync_state: RwLock::new(sync_state),
        })
    }

    /** Whether the index contains no directories, files, or blobs (eligible for cold-start hydrate). */
    pub fn is_empty(&self) -> bool {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        state.generation == 0
            && state.root.files.is_empty()
            && state.root.subdirs.is_empty()
            && state.blobs.is_empty()
    }

    /** Current monotonic metadata generation number. */
    pub fn generation(&self) -> u64 {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .generation
    }

    /** Current [`MetadataSyncState`]. */
    pub fn sync_state(&self) -> MetadataSyncState {
        self.sync_state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Update [`MetadataSyncState`] explicitly. */
    pub fn set_sync_state(&self, next: MetadataSyncState) {
        *self
            .sync_state
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next;
    }

    /**
     * Transition into [`MetadataSyncState::Syncing`] for `generation` and return the previously
     * synced generation so a failed upload can preserve it.
     */
    pub fn begin_remote_sync(&self, generation: u64) -> u64 {
        let mut sync = self
            .sync_state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let prev = match *sync {
            MetadataSyncState::Disabled => return 0,
            MetadataSyncState::InSync {
                generation: synced_gen,
            } => synced_gen,
            MetadataSyncState::Dirty {
                last_synced_generation,
                ..
            }
            | MetadataSyncState::Failed {
                last_synced_generation,
                ..
            } => last_synced_generation,
            MetadataSyncState::Syncing { .. } => 0,
        };
        *sync = MetadataSyncState::Syncing { generation };
        prev
    }

    /**
     * Finalize a remote metadata snapshot upload atomically against live `state.generation`:
     * if newer local commits landed while the upload was in flight, transition directly to
     * [`MetadataSyncState::Dirty`] instead of falsely reporting [`MetadataSyncState::InSync`].
     */
    pub fn finish_remote_sync(
        &self,
        synced_generation: u64,
        previous_synced_generation: u64,
        result: Result<()>,
    ) -> Result<()> {
        // Lock `state` before `sync_state` (never reversed anywhere) so a concurrent `apply_op`
        // cannot increment `generation` without either this call or `apply_op` marking `Dirty`.
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let mut sync = self
            .sync_state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*sync, MetadataSyncState::Disabled) {
            return result;
        }
        match result {
            Ok(()) => {
                if state.generation > synced_generation {
                    *sync = MetadataSyncState::Dirty {
                        generation: state.generation,
                        last_synced_generation: synced_generation,
                    };
                } else {
                    *sync = MetadataSyncState::InSync {
                        generation: synced_generation,
                    };
                }
                Ok(())
            }
            Err(err) => {
                *sync = MetadataSyncState::Failed {
                    last_synced_generation: previous_synced_generation,
                    reason: err.message().to_string(),
                };
                Err(err)
            }
        }
    }

    /** Increment the active reader handle count for `blob_id` (prevents GC while open). */
    pub fn pin_open_handle(&self, blob_id: u128) {
        let mut handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *handles.entry(blob_id).or_insert(0) += 1;
    }

    /**
     * Decrement the active reader handle count for `blob_id`; if no handles and no path
     * references remain, enqueue the blob for remote deletion.
     */
    pub fn unpin_open_handle(&self, blob_id: u128) {
        let last_handle = {
            let mut handles = self
                .open_handles
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match handles.get_mut(&blob_id) {
                Some(cnt) if *cnt > 1 => {
                    *cnt -= 1;
                    false
                }
                Some(_) => {
                    handles.remove(&blob_id);
                    true
                }
                None => true,
            }
        };
        if !last_handle {
            return;
        }
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        // Re-check `open_handles` under `state -> open_handles` lock order so a concurrent
        // re-attach + open pin cannot be stripped from `state.blobs` and queued for GC.
        let still_pinned = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&blob_id);
        if still_pinned {
            return;
        }
        if let Some(rec) = state.blobs.get(&blob_id)
            && rec.refcount == 0
        {
            let removed = state.blobs.remove(&blob_id).expect("checked");
            state.gc_queue.insert(
                blob_id,
                GcEntry {
                    blob_id,
                    remote_key: removed.remote_key,
                    queued_at_secs: now_secs(),
                },
            );
        }
    }

    /** Look up the [`BlobRecord`] currently bound to `path`. */
    pub fn lookup_file(&self, path: &str) -> Option<BlobRecord> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let (parent, name) = split_parent(path);
        let dir = find_dir(&state.root, parent)?;
        let blob_id = dir.files.get(name)?;
        state.blobs.get(blob_id).cloned()
    }

    /**
     * Atomically look up `path` and pin an open reader handle under `state.read() -> open_handles`
     * so concurrent `remove_file`/`remove_dir` + GC cannot reclaim the blob in between.
     */
    pub fn lookup_and_pin_file(&self, path: &str) -> Option<BlobRecord> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let (parent, name) = split_parent(path);
        let dir = find_dir(&state.root, parent)?;
        let blob_id = *dir.files.get(name)?;
        let record = state.blobs.get(&blob_id)?.clone();
        let mut handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *handles.entry(blob_id).or_insert(0) += 1;
        Some(record)
    }

    /** Whether `path` exists as a file or directory. */
    pub fn exists(&self, path: &str) -> bool {
        if path.is_empty() {
            return true;
        }
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let (parent, name) = split_parent(path);
        let Some(dir) = find_dir(&state.root, parent) else {
            return false;
        };
        dir.files.contains_key(name) || dir.subdirs.contains_key(name)
    }

    /** Whether `path` exists and is a directory. */
    pub fn is_dir(&self, path: &str) -> bool {
        if path.is_empty() {
            return true;
        }
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        find_dir(&state.root, path).is_some()
    }

    /** Sorted direct children (files and subdirectories) of `path`, empty if missing. */
    pub fn list(&self, path: &str) -> Vec<String> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let Some(dir) = find_dir(&state.root, path) else {
            return Vec::new();
        };
        let mut names: Vec<String> = dir
            .files
            .keys()
            .chain(dir.subdirs.keys())
            .cloned()
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /** Create directory `path` and all missing ancestors. */
    pub fn create_dir(&self, path: &str) -> Result<()> {
        self.apply_op(MetaWalOp::CreateDir {
            path: path.to_string(),
        })
    }

    /** Commit a freshly uploaded immutable blob at `path`, replacing any previous file there. */
    pub fn put_file(
        &self,
        path: &str,
        blob_id: u128,
        remote_key: String,
        size: u64,
        crc32c: u32,
    ) -> Result<()> {
        self.apply_op(MetaWalOp::PutFile {
            path: path.to_string(),
            blob_id,
            remote_key,
            size,
            crc32c,
        })
    }

    /**
     * Attach an existing shared-bucket remote blob at `path` (creating parent dirs as needed),
     * incrementing refcount if already tracked locally or inserting a new [`BlobRecord`].
     *
     * Returns `Ok(false)` if `blob_id` is currently being deleted by an in-flight GC sweep so
     * the caller can fall back to copying bytes rather than attaching a blob mid-deletion.
     */
    pub fn attach_external_blob(
        &self,
        path: &str,
        blob_id: u128,
        remote_key: String,
        size: u64,
        crc32c: u32,
    ) -> Result<bool> {
        let op = MetaWalOp::AttachBlob {
            path: path.to_string(),
            blob_id,
            remote_key,
            size,
            crc32c,
        };
        let encoded = serde_json::to_vec(&op).map_err(|err| {
            Error::internal(format!("failed to encode object metadata WAL op: {err}"))
        })?;
        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        {
            let in_flight = self
                .in_flight_gc
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if in_flight.contains(&blob_id) {
                return Ok(false);
            }
        }
        validate_op(&state, &op)?;
        append_wal_frame(&mut wal, &encoded)?;
        apply_op_to_state(&mut state, &op, Some(&handles))?;
        drop(handles);
        if wal.bytes >= WAL_COMPACT_THRESHOLD_BYTES {
            write_checkpoint(&self.dir, &state)?;
            reset_wal(&self.dir, &mut wal)?;
        }
        let generation = state.generation;
        drop(state);
        drop(wal);
        self.mark_sync_dirty(generation);
        Ok(true)
    }

    /** O(1) zero-copy hard link incrementing the blob's reference count without touching S3/R2. */
    pub fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.apply_op(MetaWalOp::HardLink {
            from: from.to_string(),
            to: to.to_string(),
        })
    }

    /** Atomically move file `from` to `to`. */
    pub fn rename_file(&self, from: &str, to: &str, allow_overwrite: bool) -> Result<()> {
        self.apply_op(MetaWalOp::RenameFile {
            from: from.to_string(),
            to: to.to_string(),
            allow_overwrite,
        })
    }

    /** Atomically move directory `from` (and all its descendants) to `to`. */
    pub fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.apply_op(MetaWalOp::RenameDir {
            from: from.to_string(),
            to: to.to_string(),
        })
    }

    /** Remove file `path` (idempotent when missing), enqueuing its blob for GC if unreferenced. */
    pub fn remove_file(&self, path: &str) -> Result<()> {
        self.apply_op(MetaWalOp::RemoveFile {
            path: path.to_string(),
            now_secs: now_secs(),
        })
    }

    /** Remove directory `path` recursively (idempotent when missing). */
    pub fn remove_dir(&self, path: &str) -> Result<()> {
        self.apply_op(MetaWalOp::RemoveDir {
            path: path.to_string(),
            now_secs: now_secs(),
        })
    }

    /** Collect up to `limit` pending GC entries whose age meets `grace_period_sec`. */
    pub fn eligible_gc_batch(&self, grace_period_sec: u64, limit: usize) -> Vec<GcEntry> {
        let now = now_secs();
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let in_flight = self
            .in_flight_gc
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state
            .gc_queue
            .values()
            .filter(|entry| {
                !handles.contains_key(&entry.blob_id)
                    && !in_flight.contains(&entry.blob_id)
                    && now.saturating_sub(entry.queued_at_secs) >= grace_period_sec
            })
            .take(limit)
            .cloned()
            .collect()
    }

    /**
     * Reserve up to `limit` eligible GC entries as in-flight so concurrent `attach_external_blob`
     * cannot re-attach a blob while `delete_batch` is removing it from remote storage.
     */
    pub fn begin_gc_batch(&self, grace_period_sec: u64, limit: usize) -> Vec<GcEntry> {
        let now = now_secs();
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut in_flight = self
            .in_flight_gc
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let batch: Vec<GcEntry> = state
            .gc_queue
            .values()
            .filter(|entry| {
                !handles.contains_key(&entry.blob_id)
                    && !in_flight.contains(&entry.blob_id)
                    && now.saturating_sub(entry.queued_at_secs) >= grace_period_sec
            })
            .take(limit)
            .cloned()
            .collect();
        for entry in &batch {
            in_flight.insert(entry.blob_id);
        }
        batch
    }

    /** Release in-flight GC reservations after `delete_batch` finishes (succeeded or failed). */
    pub fn finish_gc_batch(&self, blob_ids: &[u128]) {
        if blob_ids.is_empty() {
            return;
        }
        let mut in_flight = self
            .in_flight_gc
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for id in blob_ids {
            in_flight.remove(id);
        }
    }

    /** Record that `blob_ids` have been deleted from remote storage. */
    pub fn mark_gc_done(&self, blob_ids: Vec<u128>) -> Result<()> {
        if blob_ids.is_empty() {
            return Ok(());
        }
        self.apply_op(MetaWalOp::GcDone { blob_ids })
    }

    /** Force a durable local checkpoint (`meta.ckpt` + truncate `meta.wal`). */
    pub fn checkpoint(&self) -> Result<()> {
        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        write_checkpoint(&self.dir, &state)?;
        reset_wal(&self.dir, &mut wal)?;
        Ok(())
    }

    /** Flush the local WAL file to disk (`sync_data`). */
    pub fn sync_wal(&self) -> Result<()> {
        let wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        wal.file.sync_data().map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("failed to sync object metadata WAL: {err}"),
            )
        })
    }

    /**
     * Export a zstd-compressed, CRC32C-verified snapshot of the current index for upload to
     * `<prefix>/_meta/manifest-<gen>.bin`.
     */
    pub fn export_compressed_snapshot(&self) -> Result<(u64, Vec<u8>, u32)> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let generation = state.generation;
        let raw = encode_checkpoint_bytes(&state)?;
        let compressed = zstd::encode_all(raw.as_slice(), 3).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("failed to compress metadata snapshot: {err}"),
            )
        })?;
        let crc = crc32c::crc32c(&compressed);
        Ok((generation, compressed, crc))
    }

    /**
     * Hydrate this index from a compressed remote snapshot downloaded from `_meta/`.
     * Persists `meta.ckpt` locally and resets `meta.wal`.
     */
    pub fn import_compressed_snapshot(&self, compressed: &[u8], expected_crc: u32) -> Result<u64> {
        let actual_crc = crc32c::crc32c(compressed);
        if actual_crc != expected_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                format!(
                    "remote metadata snapshot checksum mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
                ),
            ));
        }
        let raw = zstd::decode_all(compressed).map_err(|err| {
            Error::new(
                ErrorCode::CannotDecompress,
                format!("failed to decompress remote metadata snapshot: {err}"),
            )
        })?;
        let imported = decode_checkpoint_bytes(&raw)?;
        let generation = imported.generation;

        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        write_checkpoint(&self.dir, &imported)?;
        reset_wal(&self.dir, &mut wal)?;
        *state = imported;
        Ok(generation)
    }

    fn apply_op(&self, op: MetaWalOp) -> Result<()> {
        let encoded = serde_json::to_vec(&op).map_err(|err| {
            Error::internal(format!("failed to encode object metadata WAL op: {err}"))
        })?;
        let mut wal = self.wal.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let handles = self
            .open_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        // Validate preconditions read-only before touching the WAL, then persist the WAL frame
        // BEFORE mutating in-memory state so a WAL I/O failure never leaves memory diverged.
        validate_op(&state, &op)?;
        append_wal_frame(&mut wal, &encoded)?;
        apply_op_to_state(&mut state, &op, Some(&handles))?;
        drop(handles);

        if wal.bytes >= WAL_COMPACT_THRESHOLD_BYTES {
            write_checkpoint(&self.dir, &state)?;
            reset_wal(&self.dir, &mut wal)?;
        }

        let generation = state.generation;
        drop(state);
        drop(wal);

        self.mark_sync_dirty(generation);
        Ok(())
    }

    fn mark_sync_dirty(&self, generation: u64) {
        let mut sync = self
            .sync_state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        match *sync {
            MetadataSyncState::Disabled => {}
            MetadataSyncState::InSync {
                generation: synced_gen,
            } => {
                *sync = MetadataSyncState::Dirty {
                    generation,
                    last_synced_generation: synced_gen,
                };
            }
            MetadataSyncState::Dirty {
                last_synced_generation,
                ..
            }
            | MetadataSyncState::Failed {
                last_synced_generation,
                ..
            } => {
                *sync = MetadataSyncState::Dirty {
                    generation,
                    last_synced_generation,
                };
            }
            MetadataSyncState::Syncing { .. } => {}
        }
    }
}

fn is_descendant_path(ancestor: &str, candidate: &str) -> bool {
    !ancestor.is_empty()
        && candidate.len() > ancestor.len()
        && candidate.starts_with(ancestor)
        && candidate.as_bytes()[ancestor.len()] == b'/'
}

fn validate_dir_creatable(root: &DirNode, path: &str) -> Result<()> {
    if path.is_empty() {
        return Ok(());
    }
    let mut cur = root;
    for comp in path.split('/') {
        if cur.files.contains_key(comp) {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot create directory {path:?}: file exists at component {comp:?}"),
            ));
        }
        let Some(next) = cur.subdirs.get(comp) else {
            return Ok(());
        };
        cur = next;
    }
    Ok(())
}

fn validate_op(state: &MetaState, op: &MetaWalOp) -> Result<()> {
    match op {
        MetaWalOp::CreateDir { path } => validate_dir_creatable(&state.root, path),
        MetaWalOp::PutFile { path, .. } => {
            let (parent, name) = split_parent(path);
            let dir = find_dir(&state.root, parent).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("parent directory for {path:?} does not exist"),
                )
            })?;
            if dir.subdirs.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot create file {path:?}: a directory exists there"),
                ));
            }
            Ok(())
        }
        MetaWalOp::AttachBlob { path, .. } => {
            let (parent, name) = split_parent(path);
            validate_dir_creatable(&state.root, parent)?;
            if let Some(dir) = find_dir(&state.root, parent)
                && dir.subdirs.contains_key(name)
            {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot attach remote blob at {path:?}: directory exists"),
                ));
            }
            Ok(())
        }
        MetaWalOp::HardLink { from, to } => {
            let (fp, fn_) = split_parent(from);
            let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("hard_link source {from:?} does not exist"),
                )
            })?;
            if !fdir.files.contains_key(fn_) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("hard_link source {from:?} does not exist or is a directory"),
                ));
            }
            let (tp, tn) = split_parent(to);
            let tdir = find_dir(&state.root, tp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("hard_link target directory for {to:?} does not exist"),
                )
            })?;
            if tdir.files.contains_key(tn) || tdir.subdirs.contains_key(tn) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("hard_link target {to:?} already exists"),
                ));
            }
            Ok(())
        }
        MetaWalOp::RenameFile {
            from,
            to,
            allow_overwrite,
        } => {
            if from == to {
                return Ok(());
            }
            let (fp, fn_) = split_parent(from);
            let (tp, tn) = split_parent(to);
            let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("rename source {from:?} missing"),
                )
            })?;
            if !fdir.files.contains_key(fn_) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("rename source {from:?} missing or is directory"),
                ));
            }
            let tdir = find_dir(&state.root, tp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("rename target directory for {to:?} missing"),
                )
            })?;
            if tdir.subdirs.contains_key(tn) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("rename target {to:?} is a directory"),
                ));
            }
            if !allow_overwrite && tdir.files.contains_key(tn) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("rename_new target {to:?} already exists"),
                ));
            }
            Ok(())
        }
        MetaWalOp::RenameDir { from, to } => {
            if from == to {
                return Ok(());
            }
            if is_descendant_path(from, to) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot rename directory {from:?} into its own subdirectory {to:?}"),
                ));
            }
            let (fp, fn_) = split_parent(from);
            let (tp, tn) = split_parent(to);
            let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("rename_dir source {from:?} does not exist"),
                )
            })?;
            if !fdir.subdirs.contains_key(fn_) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("rename_dir source {from:?} is not a directory"),
                ));
            }
            let tdir = find_dir(&state.root, tp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("rename_dir target directory for {to:?} does not exist"),
                )
            })?;
            if tdir.files.contains_key(tn) || tdir.subdirs.contains_key(tn) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("rename_dir target {to:?} already exists"),
                ));
            }
            Ok(())
        }
        MetaWalOp::RemoveFile { path, .. } => {
            let (parent, name) = split_parent(path);
            if let Some(dir) = find_dir(&state.root, parent)
                && dir.subdirs.contains_key(name)
            {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot remove_file {path:?}: it is a directory"),
                ));
            }
            Ok(())
        }
        MetaWalOp::RemoveDir { .. } | MetaWalOp::GcDone { .. } => Ok(()),
    }
}

fn apply_op_to_state(
    state: &mut MetaState,
    op: &MetaWalOp,
    open_handles: Option<&HashMap<u128, u32>>,
) -> Result<()> {
    match op {
        MetaWalOp::CreateDir { path } => {
            ensure_dir(&mut state.root, path)?;
        }
        MetaWalOp::PutFile {
            path,
            blob_id,
            remote_key,
            size,
            crc32c,
        } => {
            let (parent, name) = split_parent(path);
            let dir = find_dir_mut(&mut state.root, parent).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("parent directory for {path:?} does not exist"),
                )
            })?;
            if dir.subdirs.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot create file {path:?}: a directory exists there"),
                ));
            }
            let replaced = dir.files.insert(name.to_string(), *blob_id);
            state
                .blobs
                .entry(*blob_id)
                .and_modify(|rec| rec.refcount += 1)
                .or_insert_with(|| BlobRecord {
                    blob_id: *blob_id,
                    remote_key: remote_key.clone(),
                    size: *size,
                    crc32c: *crc32c,
                    refcount: 1,
                });
            state.gc_queue.remove(blob_id);
            if let Some(old_id) = replaced {
                dec_ref(state, old_id, now_secs(), open_handles);
            }
        }
        MetaWalOp::AttachBlob {
            path,
            blob_id,
            remote_key,
            size,
            crc32c,
        } => {
            let (parent, name) = split_parent(path);
            ensure_dir(&mut state.root, parent)?;
            let dir = find_dir_mut(&mut state.root, parent).expect("ensured above");
            if dir.subdirs.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot attach remote blob at {path:?}: directory exists"),
                ));
            }
            let replaced = dir.files.insert(name.to_string(), *blob_id);
            state
                .blobs
                .entry(*blob_id)
                .and_modify(|rec| rec.refcount += 1)
                .or_insert_with(|| BlobRecord {
                    blob_id: *blob_id,
                    remote_key: remote_key.clone(),
                    size: *size,
                    crc32c: *crc32c,
                    refcount: 1,
                });
            state.gc_queue.remove(blob_id);
            if let Some(old_id) = replaced {
                dec_ref(state, old_id, now_secs(), open_handles);
            }
        }
        MetaWalOp::HardLink { from, to } => {
            let blob_id = {
                let (fp, fn_) = split_parent(from);
                let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("hard_link source {from:?} does not exist"),
                    )
                })?;
                *fdir.files.get(fn_).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("hard_link source {from:?} does not exist or is a directory"),
                    )
                })?
            };
            let (tp, tn) = split_parent(to);
            let tdir = find_dir_mut(&mut state.root, tp).ok_or_else(|| {
                Error::new(
                    ErrorCode::IoError,
                    format!("hard_link target directory for {to:?} does not exist"),
                )
            })?;
            if tdir.files.contains_key(tn) || tdir.subdirs.contains_key(tn) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("hard_link target {to:?} already exists"),
                ));
            }
            tdir.files.insert(tn.to_string(), blob_id);
            if let Some(rec) = state.blobs.get_mut(&blob_id) {
                rec.refcount += 1;
            }
        }
        MetaWalOp::RenameFile {
            from,
            to,
            allow_overwrite,
        } => {
            if from == to {
                return Ok(());
            }
            let (fp, fn_) = split_parent(from);
            let (tp, tn) = split_parent(to);
            // Validate target directory & overwrite rule before removing source.
            {
                let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("rename source {from:?} missing"),
                    )
                })?;
                if !fdir.files.contains_key(fn_) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("rename source {from:?} missing or is directory"),
                    ));
                }
                let tdir = find_dir(&state.root, tp).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("rename target directory for {to:?} missing"),
                    )
                })?;
                if tdir.subdirs.contains_key(tn) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("rename target {to:?} is a directory"),
                    ));
                }
                if !allow_overwrite && tdir.files.contains_key(tn) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("rename_new target {to:?} already exists"),
                    ));
                }
            }
            let blob_id = find_dir_mut(&mut state.root, fp)
                .expect("checked")
                .files
                .remove(fn_)
                .expect("checked");
            let replaced = find_dir_mut(&mut state.root, tp)
                .expect("checked")
                .files
                .insert(tn.to_string(), blob_id);
            if let Some(old_id) = replaced {
                dec_ref(state, old_id, now_secs(), open_handles);
            }
        }
        MetaWalOp::RenameDir { from, to } => {
            if from == to {
                return Ok(());
            }
            if is_descendant_path(from, to) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot rename directory {from:?} into its own subdirectory {to:?}"),
                ));
            }
            let (fp, fn_) = split_parent(from);
            let (tp, tn) = split_parent(to);
            {
                let fdir = find_dir(&state.root, fp).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("rename_dir source {from:?} does not exist"),
                    )
                })?;
                if !fdir.subdirs.contains_key(fn_) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("rename_dir source {from:?} is not a directory"),
                    ));
                }
                let tdir = find_dir(&state.root, tp).ok_or_else(|| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("rename_dir target directory for {to:?} does not exist"),
                    )
                })?;
                if tdir.files.contains_key(tn) || tdir.subdirs.contains_key(tn) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("rename_dir target {to:?} already exists"),
                    ));
                }
            }
            let moved = find_dir_mut(&mut state.root, fp)
                .expect("checked")
                .subdirs
                .remove(fn_)
                .expect("checked");
            find_dir_mut(&mut state.root, tp)
                .expect("checked")
                .subdirs
                .insert(tn.to_string(), moved);
        }
        MetaWalOp::RemoveFile { path, now_secs } => {
            let (parent, name) = split_parent(path);
            let Some(dir) = find_dir_mut(&mut state.root, parent) else {
                return Ok(());
            };
            if dir.subdirs.contains_key(name) {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("cannot remove_file {path:?}: it is a directory"),
                ));
            }
            if let Some(blob_id) = dir.files.remove(name) {
                dec_ref(state, blob_id, *now_secs, open_handles);
            }
        }
        MetaWalOp::RemoveDir { path, now_secs } => {
            let (parent, name) = split_parent(path);
            let Some(dir) = find_dir_mut(&mut state.root, parent) else {
                return Ok(());
            };
            if let Some(removed) = dir.subdirs.remove(name) {
                let mut released = Vec::new();
                collect_dir_blobs(&removed, &mut released);
                for blob_id in released {
                    dec_ref(state, blob_id, *now_secs, open_handles);
                }
            }
        }
        MetaWalOp::GcDone { blob_ids } => {
            for id in blob_ids {
                state.gc_queue.remove(id);
            }
        }
    }
    state.generation = state.generation.saturating_add(1);
    Ok(())
}

fn dec_ref(
    state: &mut MetaState,
    blob_id: u128,
    queued_at_secs: u64,
    open_handles: Option<&HashMap<u128, u32>>,
) {
    let mut should_remove = false;
    if let Some(rec) = state.blobs.get_mut(&blob_id) {
        rec.refcount = rec.refcount.saturating_sub(1);
        if rec.refcount == 0 {
            should_remove = true;
        }
    }
    if should_remove {
        let pinned = open_handles.is_some_and(|h| h.get(&blob_id).copied().unwrap_or(0) > 0);
        if !pinned && let Some(removed) = state.blobs.remove(&blob_id) {
            state.gc_queue.insert(
                blob_id,
                GcEntry {
                    blob_id,
                    remote_key: removed.remote_key,
                    queued_at_secs,
                },
            );
        }
    }
}

fn collect_dir_blobs(node: &DirNode, out: &mut Vec<u128>) {
    out.extend(node.files.values().copied());
    for sub in node.subdirs.values() {
        collect_dir_blobs(sub, out);
    }
}

fn split_parent(path: &str) -> (&str, &str) {
    match path.rsplit_once('/') {
        Some((parent, name)) => (parent, name),
        None => ("", path),
    }
}

fn find_dir<'a>(root: &'a DirNode, path: &str) -> Option<&'a DirNode> {
    if path.is_empty() {
        return Some(root);
    }
    let mut cur = root;
    for comp in path.split('/') {
        cur = cur.subdirs.get(comp)?;
    }
    Some(cur)
}

fn find_dir_mut<'a>(root: &'a mut DirNode, path: &str) -> Option<&'a mut DirNode> {
    if path.is_empty() {
        return Some(root);
    }
    let mut cur = root;
    for comp in path.split('/') {
        cur = cur.subdirs.get_mut(comp)?;
    }
    Some(cur)
}

fn ensure_dir(root: &mut DirNode, path: &str) -> Result<()> {
    if path.is_empty() {
        return Ok(());
    }
    let mut cur = root;
    for comp in path.split('/') {
        if cur.files.contains_key(comp) {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("cannot create directory {path:?}: file exists at component {comp:?}"),
            ));
        }
        cur = cur.subdirs.entry(comp.to_string()).or_default();
    }
    Ok(())
}

fn encode_checkpoint_bytes(state: &MetaState) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(state).map_err(|err| {
        Error::internal(format!(
            "failed to serialize object metadata checkpoint: {err}"
        ))
    })?;
    let crc = crc32c::crc32c(&payload);
    let mut out = Vec::with_capacity(CKPT_MAGIC.len() + 4 + payload.len() + 4);
    out.extend_from_slice(CKPT_MAGIC);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&payload);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

fn decode_checkpoint_bytes(bytes: &[u8]) -> Result<MetaState> {
    if bytes.len() < CKPT_MAGIC.len() + 8 || &bytes[..8] != CKPT_MAGIC {
        return Err(Error::format("invalid object metadata checkpoint header"));
    }
    let len = u32::from_be_bytes(bytes[8..12].try_into().expect("4 bytes")) as usize;
    if bytes.len() != 12 + len + 4 {
        return Err(Error::format("truncated object metadata checkpoint"));
    }
    let payload = &bytes[12..12 + len];
    let expected_crc = u32::from_be_bytes(bytes[12 + len..].try_into().expect("4 bytes"));
    let actual_crc = crc32c::crc32c(payload);
    if actual_crc != expected_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            format!(
                "object metadata checkpoint CRC32C mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            ),
        ));
    }
    serde_json::from_slice(payload)
        .map_err(|err| Error::format(format!("corrupt object metadata checkpoint payload: {err}")))
}

fn read_checkpoint(path: &Path) -> Result<MetaState> {
    let bytes = fs::read(path).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!("cannot read metadata checkpoint {}: {err}", path.display()),
        )
    })?;
    decode_checkpoint_bytes(&bytes)
}

fn write_checkpoint(dir: &Path, state: &MetaState) -> Result<()> {
    let bytes = encode_checkpoint_bytes(state)?;
    let tmp = dir.join(CKPT_TMP_FILE);
    let final_path = dir.join(CKPT_FILE);
    {
        let mut file = File::create(&tmp).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot create temp metadata checkpoint {}: {err}",
                    tmp.display()
                ),
            )
        })?;
        file.write_all(&bytes).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot write metadata checkpoint: {err}"),
            )
        })?;
        file.sync_all().map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot sync metadata checkpoint: {err}"),
            )
        })?;
    }
    fs::rename(&tmp, &final_path).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!("cannot publish metadata checkpoint: {err}"),
        )
    })?;
    sync_dir(dir)?;
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let handle = File::open(dir).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot open metadata dir {} for sync: {err}", dir.display()),
            )
        })?;
        handle.sync_all().map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot sync metadata dir {}: {err}", dir.display()),
            )
        })?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn append_wal_frame(wal: &mut WalWriter, payload: &[u8]) -> Result<()> {
    let crc = crc32c::crc32c(payload);
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&crc.to_be_bytes());
    frame.extend_from_slice(payload);
    let prev_bytes = wal.bytes;
    if let Err(err) = wal.file.write_all(&frame) {
        // Roll back any partially written frame so subsequent WAL appends remain aligned.
        let _ = wal.file.set_len(prev_bytes);
        let _ = wal.file.seek(SeekFrom::End(0));
        return Err(Error::new(
            ErrorCode::IoError,
            format!("failed writing metadata WAL frame: {err}"),
        ));
    }
    wal.bytes = wal.bytes.saturating_add(frame.len() as u64);
    Ok(())
}

fn reset_wal(dir: &Path, wal: &mut WalWriter) -> Result<()> {
    let wal_path = dir.join(WAL_FILE);
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&wal_path)
        .map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("cannot truncate metadata WAL {}: {err}", wal_path.display()),
            )
        })?;
    file.sync_all().map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!("cannot sync truncated metadata WAL: {err}"),
        )
    })?;
    wal.file = file;
    wal.bytes = 0;
    Ok(())
}

fn replay_wal(wal_path: &Path, state: &mut MetaState) -> Result<u64> {
    replay_wal_inner(wal_path, state, true)
}

fn replay_wal_inner(
    wal_path: &Path,
    state: &mut MetaState,
    truncate_torn_tail: bool,
) -> Result<u64> {
    if !wal_path.exists() {
        return Ok(0);
    }
    let mut file = if truncate_torn_tail {
        OpenOptions::new().read(true).write(true).open(wal_path)
    } else {
        File::open(wal_path)
    }
    .map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!(
                "cannot open metadata WAL {} for replay: {err}",
                wal_path.display()
            ),
        )
    })?;
    let total_len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let mut valid_offset = 0u64;
    let mut header = [0u8; 8];
    loop {
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(err) => {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!("error reading metadata WAL: {err}"),
                ));
            }
        }
        let len = u32::from_be_bytes(header[..4].try_into().expect("4 bytes")) as usize;
        let expected_crc = u32::from_be_bytes(header[4..8].try_into().expect("4 bytes"));
        // Bound the frame length by the remaining file bytes before allocating so a corrupt
        // torn header cannot trigger a multi-GiB allocation on startup.
        let remaining = total_len.saturating_sub(valid_offset.saturating_add(8));
        if (len as u64) > remaining {
            break;
        }
        let mut payload = vec![0u8; len];
        if file.read_exact(&mut payload).is_err() {
            // Torn tail from crash: stop at the last valid frame boundary.
            break;
        }
        if crc32c::crc32c(&payload) != expected_crc {
            break;
        }
        let Ok(op) = serde_json::from_slice::<MetaWalOp>(&payload) else {
            break;
        };
        let _ = apply_op_to_state(state, &op, None);
        valid_offset += 8 + len as u64;
    }
    if truncate_torn_tail && total_len > valid_offset {
        let _ = file.set_len(valid_offset);
        let _ = file.sync_all();
    }
    Ok(valid_offset)
}

/** Current Unix timestamp in seconds. */
pub(crate) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
