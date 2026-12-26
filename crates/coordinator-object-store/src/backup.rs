/*!
 * Self-contained local and cloud-native remote backup and restore for S3 / Cloudflare R2
 * object storage disks.
 *
 * Every backup captures a GC-clean [`ObjectMetadataSnapshot`] alongside durable copies of all
 * live immutable blobs so background compaction, mutations, `DROP TABLE`, or remote GC on the
 * live database can never invalidate a backup:
 *
 * - **Local self-contained mode ([`ObjectBackupTarget::Local`]):** downloads every referenced
 *   blob into `<disk_backup_dir>/blobs/<2hex>/<uuid>.blob` with CRC32C verification, optionally
 *   hard-linking unchanged blobs from a previous local base backup.
 * - **Remote server-side copy mode ([`ObjectBackupTarget::Remote`]):** copies referenced blobs
 *   into an isolated remote prefix (same bucket via native `CopyObject` without transferring
 *   bytes through the host, or cross-bucket via bounded-memory streaming with CRC32C
 *   verification), optionally reusing unchanged keys from a previous remote base backup.
 */

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use coordinator_types::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};

use crate::backend::ObjectBackend;
use crate::metadata::{BlobRecord, ObjectMetadataSnapshot, RemoteManifestPointer};

/** Streaming transfer chunk size (256 KiB) keeping per-worker RAM strictly bounded. */
const STREAM_BUF_BYTES: usize = 256 * 1024;
/** Maximum concurrent blob transfer workers per backup/restore call. */
const MAX_TRANSFER_WORKERS: usize = 32;
/** Remote metadata pointer filename inside `_meta/`. */
const REMOTE_LATEST_NAME: &str = "latest.json";

/** Where an object storage backup stored its immutable blobs. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectBackupStorageKind {
    /** Blobs are stored locally inside `<backup>/disks/<disk>/blobs/<2hex>/<uuid>.blob`. */
    Local,
    /** Blobs were copied server-side into an isolated prefix of the same S3/R2 bucket. */
    RemoteSameBucket,
    /** Blobs were copied into an external named S3/R2 `<connection>` bucket/prefix. */
    RemoteConnection,
}

/** Destination strategy for backing up one object storage disk. */
pub enum ObjectBackupTarget<'a> {
    /** Download every live blob into `<disk_backup_dir>/blobs/` so the backup folder is self-contained. */
    Local,
    /**
     * Copy live blobs into an isolated remote prefix on `target_backend` (server-side `CopyObject`
     * when sharing the same bucket root, or bounded-memory streaming across different buckets).
     */
    Remote {
        target_backend: &'a Arc<ObjectBackend>,
        /** Normalized non-empty prefix for this disk's backup blobs (e.g. `backups/2026-12-19/r2_cold`). */
        target_prefix: &'a str,
        /** Optional named `<connection>` identifier when targeting an external bucket. */
        target_connection: Option<&'a str>,
    },
}

/** Optional previous backup used to skip re-downloading or re-copying unchanged immutable blobs. */
pub enum ObjectBaseBackup<'a> {
    /** Previous self-contained local backup directory for this disk (`<base>/disks/<disk>`). */
    Local { disk_dir: &'a Path },
    /** Previous remote backup metadata directory for this disk and its remote bucket root identity. */
    Remote {
        disk_dir: &'a Path,
        bucket_root: &'a str,
    },
}

/** Summary returned by [`backup_object_disk`] for manifest recording and rollback cleanup. */
#[derive(Debug, Clone)]
pub struct ObjectBackupSummary {
    pub blob_storage: ObjectBackupStorageKind,
    pub source_bucket_root: String,
    pub remote_bucket_root: Option<String>,
    pub remote_prefix: Option<String>,
    pub remote_connection: Option<String>,
    pub blob_count: usize,
    pub blob_bytes: u64,
    pub reused_blobs: usize,
    pub copied_blobs: usize,
    /** Remote keys newly created during this backup (for best-effort cleanup if a later disk fails). */
    pub newly_created_remote_keys: Vec<String>,
}

/** Source of immutable blobs when restoring one object storage disk. */
pub enum ObjectRestoreSource<'a> {
    /** Upload blobs from `<disk_backup_dir>/blobs/<2hex>/<uuid>.blob` to `target_backend`. */
    Local,
    /** Copy blobs from `source_backend` (same-bucket `CopyObject` or cross-bucket streaming). */
    Remote {
        source_backend: &'a Arc<ObjectBackend>,
        backup_bucket_root: &'a str,
    },
}

/** Summary returned by [`restore_object_disk`]. */
#[derive(Debug, Clone, Default)]
pub struct ObjectRestoreSummary {
    pub blob_count: usize,
    pub blob_bytes: u64,
    pub skipped_existing_blobs: usize,
    pub restored_blobs: usize,
    pub native_copied_blobs: usize,
}

/**
 * Validate and normalize a user-supplied remote backup prefix (e.g. `backups/2026-12-19`).
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` if the prefix is empty or contains invalid path segments
 * (`..`, `.`, `\`, `\0`, or repeated slashes).
 */
pub fn normalize_remote_prefix(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "remote backup prefix must not be empty",
        ));
    }
    if trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("invalid remote backup prefix {raw:?}"),
        ));
    }
    Ok(trimmed.to_string())
}

/**
 * Check whether `backup_disk_prefix` collides with a live object disk's `<prefix>` namespace
 * (`<live_prefix>/blobs/...` and `<live_prefix>/_meta/...`).
 */
pub fn prefixes_overlap_live_namespace(live_prefix: &str, backup_disk_prefix: &str) -> bool {
    let live = live_prefix.trim_matches('/');
    let backup = backup_disk_prefix.trim_matches('/');
    if live == backup {
        return true;
    }
    if live.is_empty() {
        return backup == "blobs"
            || backup.starts_with("blobs/")
            || backup == "_meta"
            || backup.starts_with("_meta/");
    }
    backup.starts_with(&format!("{live}/")) || live.starts_with(&format!("{backup}/"))
}

/** Relative local path of one backed-up blob inside a disk backup directory (`blobs/<2hex>/<uuid>.blob`). */
pub fn local_blob_path(disk_backup_dir: &Path, blob_id: u128) -> PathBuf {
    let hex = format!("{blob_id:032x}");
    let shard = &hex[..2];
    disk_backup_dir
        .join("blobs")
        .join(shard)
        .join(format!("{hex}.blob"))
}

/**
 * Load a clean read-only metadata snapshot for `source_metadata_dir`, falling back to
 * `<prefix>/_meta/latest.json` when local metadata is empty and `remote_metadata_sync` is enabled.
 *
 * # Errors
 *
 * Returns `IO_ERROR`, `FORMAT_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `OBJECT_STORAGE_ERROR`
 * if local or remote metadata cannot be read or fails verification.
 */
pub fn load_source_snapshot(
    source_metadata_dir: &Path,
    source_backend: &ObjectBackend,
    remote_metadata_sync: bool,
) -> Result<ObjectMetadataSnapshot> {
    let local = ObjectMetadataSnapshot::load_dir_read_only(source_metadata_dir)?;
    if !local.is_empty() || !remote_metadata_sync {
        return Ok(local);
    }
    let latest_key = source_backend.meta_key(REMOTE_LATEST_NAME);
    let Some(ptr_bytes) = source_backend.get_bytes(&latest_key)? else {
        return Ok(local);
    };
    let pointer: RemoteManifestPointer = serde_json::from_slice(&ptr_bytes).map_err(|err| {
        Error::format(format!(
            "corrupt remote metadata pointer {latest_key}: {err}"
        ))
    })?;
    let Some(snapshot_bytes) = source_backend.get_bytes(&pointer.manifest_key)? else {
        return Err(Error::new(
            ErrorCode::ObjectStorageError,
            format!(
                "remote metadata snapshot {} referenced by latest.json is missing",
                pointer.manifest_key
            ),
        ));
    };
    ObjectMetadataSnapshot::from_compressed_remote(&snapshot_bytes, pointer.crc32c)
}

/**
 * Back up one object storage disk's clean metadata snapshot and all live referenced blobs into
 * either `disk_backup_dir/blobs/` (self-contained local backup) or an isolated remote prefix.
 *
 * Any newly created remote objects are cleaned up best-effort if the backup fails partway through.
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` if a remote backup prefix overlaps the live disk namespace,
 * `OBJECT_STORAGE_ERROR` on remote transport failures, `CHECKSUM_DOESNT_MATCH` on blob
 * corruption, or `IO_ERROR` on local filesystem failures.
 */
pub fn backup_object_disk(
    source_metadata_dir: &Path,
    source_backend: &Arc<ObjectBackend>,
    remote_metadata_sync: bool,
    disk_backup_dir: &Path,
    target: ObjectBackupTarget<'_>,
    base_backup: Option<ObjectBaseBackup<'_>>,
) -> Result<ObjectBackupSummary> {
    let mut snapshot =
        load_source_snapshot(source_metadata_dir, source_backend, remote_metadata_sync)?;
    let blobs = snapshot.blobs();
    let blob_count = blobs.len();
    let blob_bytes: u64 = blobs.iter().map(|b| b.size).sum();

    match target {
        ObjectBackupTarget::Local => {
            let base_info = match base_backup {
                Some(ObjectBaseBackup::Local { disk_dir }) => {
                    let ckpt = disk_dir.join("meta.ckpt");
                    if ckpt.is_file() {
                        Some((
                            disk_dir.to_path_buf(),
                            ObjectMetadataSnapshot::load_checkpoint_file(&ckpt)?,
                        ))
                    } else {
                        None
                    }
                }
                _ => None,
            };

            fs::create_dir_all(disk_backup_dir).map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "cannot create object backup dir {}: {err}",
                        disk_backup_dir.display()
                    ),
                )
            })?;

            let reused = AtomicUsize::new(0);
            let copied = AtomicUsize::new(0);
            let concurrency = source_backend
                .max_concurrency()
                .clamp(1, MAX_TRANSFER_WORKERS);

            run_parallel(blobs, concurrency, |blob| {
                let dst_path = local_blob_path(disk_backup_dir, blob.blob_id);
                if let Some(parent) = dst_path.parent() {
                    fs::create_dir_all(parent).map_err(|err| {
                        Error::new(
                            ErrorCode::IoError,
                            format!(
                                "cannot create local backup blob dir {}: {err}",
                                parent.display()
                            ),
                        )
                    })?;
                }
                if let Some((base_dir, base_snap)) = &base_info
                    && can_reuse_local_blob(base_dir, base_snap, &blob)
                {
                    let base_path = local_blob_path(base_dir, blob.blob_id);
                    link_or_copy_file(&base_path, &dst_path)?;
                    reused.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                download_blob_to_file(
                    source_backend,
                    &blob.remote_key,
                    &dst_path,
                    blob.size,
                    blob.crc32c,
                )?;
                copied.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })?;

            snapshot.write_clean_dir(disk_backup_dir)?;

            Ok(ObjectBackupSummary {
                blob_storage: ObjectBackupStorageKind::Local,
                source_bucket_root: source_backend.bucket_root_identity().to_string(),
                remote_bucket_root: None,
                remote_prefix: None,
                remote_connection: None,
                blob_count,
                blob_bytes,
                reused_blobs: reused.load(Ordering::Relaxed),
                copied_blobs: copied.load(Ordering::Relaxed),
                newly_created_remote_keys: Vec::new(),
            })
        }
        ObjectBackupTarget::Remote {
            target_backend,
            target_prefix,
            target_connection,
        } => {
            let normalized_target_prefix = normalize_remote_prefix(target_prefix)?;
            let same_bucket =
                source_backend.bucket_root_identity() == target_backend.bucket_root_identity();
            if same_bucket
                && prefixes_overlap_live_namespace(
                    source_backend.prefix(),
                    &normalized_target_prefix,
                )
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "remote backup prefix {:?} overlaps live object disk prefix {:?}",
                        normalized_target_prefix,
                        source_backend.prefix()
                    ),
                ));
            }

            let base_snap = match base_backup {
                Some(ObjectBaseBackup::Remote {
                    disk_dir,
                    bucket_root,
                }) if bucket_root == target_backend.bucket_root_identity() => {
                    let ckpt = disk_dir.join("meta.ckpt");
                    if ckpt.is_file() {
                        Some(ObjectMetadataSnapshot::load_checkpoint_file(&ckpt)?)
                    } else {
                        None
                    }
                }
                _ => None,
            };

            let reused = AtomicUsize::new(0);
            let copied = AtomicUsize::new(0);
            let rewritten_keys: Mutex<HashMap<u128, String>> =
                Mutex::new(HashMap::with_capacity(blob_count));
            let created_keys: Mutex<Vec<String>> = Mutex::new(Vec::new());
            let concurrency = source_backend
                .max_concurrency()
                .min(target_backend.max_concurrency())
                .clamp(1, MAX_TRANSFER_WORKERS);

            let transfer_result = run_parallel(blobs, concurrency, |blob| {
                // Incremental reuse: if the previous remote backup in the same bucket already
                // holds this immutable blob (outside the live namespace) and `HEAD` confirms it
                // is still present with the exact size, reuse its key without copying.
                if let Some(base) = &base_snap
                    && let Some(base_blob) = base.blob(blob.blob_id)
                    && base_blob.size == blob.size
                    && base_blob.crc32c == blob.crc32c
                    && (!same_bucket
                        || !key_in_live_namespace(source_backend.prefix(), &base_blob.remote_key))
                    && target_backend
                        .head(&base_blob.remote_key)?
                        .is_some_and(|meta| meta.size == blob.size)
                {
                    rewritten_keys
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(blob.blob_id, base_blob.remote_key.clone());
                    reused.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }

                let dst_key =
                    ObjectBackend::blob_key_under(&normalized_target_prefix, blob.blob_id);
                let already_present = target_backend
                    .head(&dst_key)?
                    .is_some_and(|meta| meta.size == blob.size);
                if !already_present {
                    if same_bucket {
                        target_backend.copy_object(&blob.remote_key, &dst_key)?;
                    } else {
                        stream_copy_blob(
                            source_backend,
                            &blob.remote_key,
                            target_backend,
                            &dst_key,
                            blob.size,
                            blob.crc32c,
                        )?;
                    }
                    created_keys
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(dst_key.clone());
                }
                rewritten_keys
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(blob.blob_id, dst_key);
                copied.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });

            if let Err(err) = transfer_result {
                let to_delete = created_keys
                    .into_inner()
                    .unwrap_or_else(PoisonError::into_inner);
                let _ = target_backend.delete_batch(&to_delete);
                return Err(err);
            }

            let new_keys = rewritten_keys
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner);
            let newly_created_remote_keys = created_keys
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner);

            if let Err(err) = (|| -> Result<()> {
                snapshot.rewrite_remote_keys(&new_keys)?;
                snapshot.write_clean_dir(disk_backup_dir)?;
                Ok(())
            })() {
                let _ = target_backend.delete_batch(&newly_created_remote_keys);
                return Err(err);
            }

            let blob_storage = if target_connection.is_some() {
                ObjectBackupStorageKind::RemoteConnection
            } else {
                ObjectBackupStorageKind::RemoteSameBucket
            };

            Ok(ObjectBackupSummary {
                blob_storage,
                source_bucket_root: source_backend.bucket_root_identity().to_string(),
                remote_bucket_root: Some(target_backend.bucket_root_identity().to_string()),
                remote_prefix: Some(normalized_target_prefix),
                remote_connection: target_connection.map(ToString::to_string),
                blob_count,
                blob_bytes,
                reused_blobs: reused.load(Ordering::Relaxed),
                copied_blobs: copied.load(Ordering::Relaxed),
                newly_created_remote_keys,
            })
        }
    }
}

/**
 * Restore one object storage disk from `disk_backup_dir` into `target_metadata_dir` and
 * `target_backend` (rewriting every live blob's `remote_key` to `target_backend.prefix()`
 * and writing a clean `meta.ckpt` with an empty `gc_queue`).
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` if a remote backup's bucket root does not match `source_backend`,
 * `CHECKSUM_DOESNT_MATCH` if any local or streamed blob fails CRC32C verification,
 * `OBJECT_STORAGE_ERROR` on remote transport failures, or `IO_ERROR` / `FORMAT_ERROR` on
 * missing or corrupt backup files.
 */
pub fn restore_object_disk(
    disk_backup_dir: &Path,
    target_metadata_dir: &Path,
    target_backend: &Arc<ObjectBackend>,
    source: ObjectRestoreSource<'_>,
) -> Result<ObjectRestoreSummary> {
    let ckpt_path = disk_backup_dir.join("meta.ckpt");
    let mut snapshot = if ckpt_path.is_file() {
        ObjectMetadataSnapshot::load_checkpoint_file(&ckpt_path)?
    } else {
        ObjectMetadataSnapshot::load_dir_read_only(disk_backup_dir)?
    };
    let blobs = snapshot.blobs();
    let blob_count = blobs.len();
    let blob_bytes: u64 = blobs.iter().map(|b| b.size).sum();

    let skipped_existing = AtomicUsize::new(0);
    let restored = AtomicUsize::new(0);
    let native_copied = AtomicUsize::new(0);
    let rewritten_keys: Mutex<HashMap<u128, String>> =
        Mutex::new(HashMap::with_capacity(blob_count));

    match source {
        ObjectRestoreSource::Local => {
            let concurrency = target_backend
                .max_concurrency()
                .clamp(1, MAX_TRANSFER_WORKERS);
            run_parallel(blobs, concurrency, |blob| {
                let src_path = local_blob_path(disk_backup_dir, blob.blob_id);
                let dst_key = target_backend.blob_key(blob.blob_id);
                let uploaded = verify_local_blob_and_upload(
                    &src_path,
                    target_backend,
                    &dst_key,
                    blob.size,
                    blob.crc32c,
                )?;
                if uploaded {
                    restored.fetch_add(1, Ordering::Relaxed);
                } else {
                    skipped_existing.fetch_add(1, Ordering::Relaxed);
                }
                rewritten_keys
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(blob.blob_id, dst_key);
                Ok(())
            })?;
        }
        ObjectRestoreSource::Remote {
            source_backend,
            backup_bucket_root,
        } => {
            if !backup_bucket_root.is_empty()
                && source_backend.bucket_root_identity() != backup_bucket_root
            {
                return Err(Error::new(
                    ErrorCode::ConfigurationError,
                    format!(
                        "remote backup bucket {} does not match configured restore source bucket {}; pass --remote-connection pointing to the backup bucket",
                        backup_bucket_root,
                        source_backend.bucket_root_identity()
                    ),
                ));
            }
            let same_bucket =
                source_backend.bucket_root_identity() == target_backend.bucket_root_identity();
            let concurrency = source_backend
                .max_concurrency()
                .min(target_backend.max_concurrency())
                .clamp(1, MAX_TRANSFER_WORKERS);
            run_parallel(blobs, concurrency, |blob| {
                let dst_key = target_backend.blob_key(blob.blob_id);
                if same_bucket && dst_key == blob.remote_key {
                    let exists = target_backend
                        .head(&dst_key)?
                        .is_some_and(|meta| meta.size == blob.size);
                    if !exists {
                        return Err(Error::new(
                            ErrorCode::ObjectStorageError,
                            format!(
                                "remote backup blob {:?} is missing or has unexpected size",
                                blob.remote_key
                            ),
                        ));
                    }
                    skipped_existing.fetch_add(1, Ordering::Relaxed);
                } else if target_backend
                    .head(&dst_key)?
                    .is_some_and(|meta| meta.size == blob.size)
                {
                    skipped_existing.fetch_add(1, Ordering::Relaxed);
                } else if same_bucket {
                    target_backend.copy_object(&blob.remote_key, &dst_key)?;
                    restored.fetch_add(1, Ordering::Relaxed);
                    native_copied.fetch_add(1, Ordering::Relaxed);
                } else {
                    stream_copy_blob(
                        source_backend,
                        &blob.remote_key,
                        target_backend,
                        &dst_key,
                        blob.size,
                        blob.crc32c,
                    )?;
                    restored.fetch_add(1, Ordering::Relaxed);
                }
                rewritten_keys
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(blob.blob_id, dst_key);
                Ok(())
            })?;
        }
    }

    let new_keys = rewritten_keys
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    snapshot.rewrite_remote_keys(&new_keys)?;
    snapshot.write_clean_dir(target_metadata_dir)?;

    Ok(ObjectRestoreSummary {
        blob_count,
        blob_bytes,
        skipped_existing_blobs: skipped_existing.load(Ordering::Relaxed),
        restored_blobs: restored.load(Ordering::Relaxed),
        native_copied_blobs: native_copied.load(Ordering::Relaxed),
    })
}

fn key_in_live_namespace(live_prefix: &str, key: &str) -> bool {
    let live = live_prefix.trim_matches('/');
    if live.is_empty() {
        key.starts_with("blobs/") || key.starts_with("_meta/")
    } else {
        key.starts_with(&format!("{live}/"))
    }
}

fn can_reuse_local_blob(
    base_disk_dir: &Path,
    base_snapshot: &ObjectMetadataSnapshot,
    blob: &BlobRecord,
) -> bool {
    let Some(base_blob) = base_snapshot.blob(blob.blob_id) else {
        return false;
    };
    if base_blob.size != blob.size || base_blob.crc32c != blob.crc32c {
        return false;
    }
    let path = local_blob_path(base_disk_dir, blob.blob_id);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return false;
    };
    meta.is_file() && !meta.file_type().is_symlink() && meta.len() == blob.size
}

fn link_or_copy_file(src: &Path, dst: &Path) -> Result<()> {
    match fs::hard_link(src, dst) {
        Ok(()) => Ok(()),
        Err(_) => {
            let tmp = dst.with_extension("blob.tmp");
            let copy_res = (|| -> Result<()> {
                let mut reader = File::open(src).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed opening incremental backup blob {}: {err}",
                            src.display()
                        ),
                    )
                })?;
                let mut writer = File::create(&tmp).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed creating temp incremental backup blob {}: {err}",
                            tmp.display()
                        ),
                    )
                })?;
                std::io::copy(&mut reader, &mut writer).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed copying incremental backup blob {} to {}: {err}",
                            src.display(),
                            dst.display()
                        ),
                    )
                })?;
                writer.sync_all().map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed syncing incremental backup blob {}: {err}",
                            tmp.display()
                        ),
                    )
                })?;
                fs::rename(&tmp, dst).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed publishing incremental backup blob {}: {err}",
                            dst.display()
                        ),
                    )
                })?;
                Ok(())
            })();
            if copy_res.is_err() {
                let _ = fs::remove_file(&tmp);
            }
            copy_res
        }
    }
}

fn download_blob_to_file(
    backend: &ObjectBackend,
    remote_key: &str,
    dest_path: &Path,
    expected_size: u64,
    expected_crc32c: u32,
) -> Result<()> {
    let tmp_path = dest_path.with_extension("blob.tmp");
    let result = (|| -> Result<()> {
        let mut reader = backend.open_stream(remote_key)?;
        let mut file = File::create(&tmp_path).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot create backup blob file {}: {err}",
                    tmp_path.display()
                ),
            )
        })?;
        let mut buf = vec![0u8; STREAM_BUF_BYTES];
        let mut crc = 0u32;
        let mut total = 0u64;
        loop {
            let n = reader
                .read(&mut buf)
                .map_err(|err| map_stream_io_error("reading remote blob", remote_key, err))?;
            if n == 0 {
                break;
            }
            total = total.saturating_add(n as u64);
            if total > expected_size {
                return Err(Error::format(format!(
                    "backup blob {remote_key:?} exceeds expected size of {expected_size} bytes"
                )));
            }
            crc = crc32c::crc32c_append(crc, &buf[..n]);
            file.write_all(&buf[..n]).map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "failed writing backup blob file {}: {err}",
                        tmp_path.display()
                    ),
                )
            })?;
        }
        verify_size_and_crc(remote_key, total, expected_size, crc, expected_crc32c)?;
        file.sync_all().map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed syncing backup blob file {}: {err}",
                    tmp_path.display()
                ),
            )
        })?;
        drop(file);
        fs::rename(&tmp_path, dest_path).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed publishing backup blob file {}: {err}",
                    dest_path.display()
                ),
            )
        })?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

fn stream_copy_blob(
    source_backend: &ObjectBackend,
    source_key: &str,
    target_backend: &Arc<ObjectBackend>,
    target_key: &str,
    expected_size: u64,
    expected_crc32c: u32,
) -> Result<()> {
    let mut reader = source_backend.open_stream(source_key)?;
    let mut writer = target_backend.open_writer(target_key, false)?;
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    let mut crc = 0u32;
    let mut total = 0u64;
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|err| map_stream_io_error("reading remote blob", source_key, err))?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > expected_size {
            return Err(Error::format(format!(
                "backup blob {source_key:?} exceeds expected size of {expected_size} bytes"
            )));
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
        writer
            .write_all(&buf[..n])
            .map_err(|err| map_stream_io_error("writing remote backup blob", target_key, err))?;
    }
    verify_size_and_crc(source_key, total, expected_size, crc, expected_crc32c)?;
    writer.finish()
}

fn verify_local_blob_and_upload(
    src_path: &Path,
    target_backend: &ObjectBackend,
    target_key: &str,
    expected_size: u64,
    expected_crc32c: u32,
) -> Result<bool> {
    let meta = fs::symlink_metadata(src_path).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!("missing local backup blob {}: {err}", src_path.display()),
        )
    })?;
    if meta.file_type().is_symlink() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!(
                "restore does not follow symbolic link {}",
                src_path.display()
            ),
        ));
    }
    if !meta.is_file() {
        return Err(Error::format(format!(
            "backup blob {} is not a regular file",
            src_path.display()
        )));
    }
    let mut file = File::open(src_path).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!(
                "cannot open local backup blob {}: {err}",
                src_path.display()
            ),
        )
    })?;
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    let mut crc = 0u32;
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed reading local backup blob {}: {err}",
                    src_path.display()
                ),
            )
        })?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > expected_size {
            return Err(Error::format(format!(
                "backup blob {:?} exceeds expected size of {expected_size} bytes",
                src_path.display().to_string()
            )));
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
    }
    let label = src_path.display().to_string();
    verify_size_and_crc(&label, total, expected_size, crc, expected_crc32c)?;

    if target_backend
        .head(target_key)?
        .is_some_and(|remote| remote.size == expected_size)
    {
        return Ok(false);
    }
    target_backend.put_file(target_key, &file, expected_size)?;
    Ok(true)
}

fn verify_size_and_crc(
    label: &str,
    actual_size: u64,
    expected_size: u64,
    actual_crc: u32,
    expected_crc: u32,
) -> Result<()> {
    if actual_size != expected_size {
        return Err(Error::format(format!(
            "backup blob {label:?} size mismatch: expected {expected_size} bytes, got {actual_size}"
        )));
    }
    if actual_crc != expected_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            format!(
                "backup blob {label:?} CRC32C mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            ),
        ));
    }
    Ok(())
}

fn map_stream_io_error(context: &str, key: &str, err: io::Error) -> Error {
    if let Some(inner) = err.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        return inner.clone();
    }
    Error::new(
        ErrorCode::ObjectStorageError,
        format!("{context} {key:?} failed: {err}"),
    )
}

fn run_parallel<T, F>(items: Vec<T>, concurrency: usize, f: F) -> Result<()>
where
    T: Send,
    F: Fn(T) -> Result<()> + Sync,
{
    if items.is_empty() {
        return Ok(());
    }
    let workers = concurrency.clamp(1, MAX_TRANSFER_WORKERS).min(items.len());
    if workers <= 1 {
        for item in items {
            f(item)?;
        }
        return Ok(());
    }
    let queue = Mutex::new(items);
    let first_err: Mutex<Option<Error>> = Mutex::new(None);
    thread::scope(|scope| {
        for _ in 0..workers {
            let queue_ref = &queue;
            let err_ref = &first_err;
            let f_ref = &f;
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
                    let Some(item) = next else {
                        break;
                    };
                    if let Err(err) = f_ref(item) {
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

/** Maximum sleep slice while waiting for bandwidth tokens so cancellation wakes up promptly. */
const THROTTLE_POLL_SLICE: Duration = Duration::from_millis(20);

/**
 * Thread-safe token-bucket I/O bandwidth limiter shared across concurrent workers of a
 * backup or restore job.
 *
 * When `bytes_per_sec == 0`, [`Self::acquire`] is a zero-lock fast path that only checks
 * the cancellation flag.
 */
#[derive(Debug)]
pub struct BandwidthLimiter {
    bytes_per_sec: u64,
    state: Mutex<TokenBucketState>,
}

#[derive(Debug)]
struct TokenBucketState {
    tokens: f64,
    capacity: f64,
    last_refill: Instant,
}

impl BandwidthLimiter {
    /** Create a limiter capped at `bytes_per_sec` (`0` disables throttling). */
    pub fn new(bytes_per_sec: u64) -> Self {
        let capacity = if bytes_per_sec == 0 {
            0.0
        } else {
            // Allow up to 1 second burst (at least 256 KiB) so 256 KiB chunks never stall forever.
            (bytes_per_sec as f64).max(STREAM_BUF_BYTES as f64)
        };
        Self {
            bytes_per_sec,
            state: Mutex::new(TokenBucketState {
                // Start empty so `max_bandwidth` paces transfers smoothly from the first byte
                // instead of permitting an unthrottled 1-second initial burst.
                tokens: 0.0,
                capacity,
                last_refill: Instant::now(),
            }),
        }
    }

    /** Configured bandwidth limit in bytes per second (`0` = unlimited). */
    pub const fn bytes_per_sec(&self) -> u64 {
        self.bytes_per_sec
    }

    /**
     * Acquire permission to transfer `bytes` bytes, sleeping in short 20 ms slices while
     * checking `cancel` so `KILL BACKUP` interrupts throttled jobs promptly.
     *
     * # Errors
     *
     * Returns `BACKUP_WAS_CANCELLED` if `cancel` becomes `true`.
     */
    pub fn acquire(&self, bytes: usize, cancel: &AtomicBool) -> Result<()> {
        if cancel.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorCode::BackupWasCancelled,
                "backup or restore job was cancelled",
            ));
        }
        if self.bytes_per_sec == 0 || bytes == 0 {
            return Ok(());
        }
        let rate = self.bytes_per_sec as f64;
        let mut remaining = bytes as f64;
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err(Error::new(
                    ErrorCode::BackupWasCancelled,
                    "backup or restore job was cancelled",
                ));
            }
            let wait = {
                let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                let now = Instant::now();
                let elapsed = now.duration_since(guard.last_refill).as_secs_f64();
                if elapsed > 0.0 {
                    guard.tokens = (guard.tokens + elapsed * rate).min(guard.capacity);
                    guard.last_refill = now;
                }
                if guard.tokens >= remaining {
                    guard.tokens -= remaining;
                    return Ok(());
                }
                if guard.tokens > 0.0 {
                    remaining -= guard.tokens;
                    guard.tokens = 0.0;
                }
                let needed_secs = (remaining / rate).min(THROTTLE_POLL_SLICE.as_secs_f64());
                Duration::from_secs_f64(needed_secs.max(0.001))
            };
            thread::sleep(wait);
        }
    }
}

/**
 * Streaming [`Write`] adapter that incrementally computes CRC32C, counts bytes written,
 * and optionally enforces a [`BandwidthLimiter`] and cooperative cancellation flag.
 */
pub struct Crc32cWriter<W: Write> {
    inner: W,
    crc: u32,
    bytes: u64,
    limiter: Option<Arc<BandwidthLimiter>>,
    cancel: Option<Arc<AtomicBool>>,
}

impl<W: Write> Crc32cWriter<W> {
    /** Wrap `inner` with incremental CRC32C accounting and optional throttling/cancellation. */
    pub fn new(
        inner: W,
        limiter: Option<Arc<BandwidthLimiter>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Self {
        Self {
            inner,
            crc: 0,
            bytes: 0,
            limiter,
            cancel,
        }
    }

    /** Current cumulative CRC32C checksum over all bytes written so far. */
    pub const fn crc32c(&self) -> u32 {
        self.crc
    }

    /** Total number of bytes written so far. */
    pub const fn bytes_written(&self) -> u64 {
        self.bytes
    }

    /** Consume the adapter and return `(inner, bytes_written, crc32c)`. */
    pub fn into_parts(self) -> (W, u64, u32) {
        (self.inner, self.bytes, self.crc)
    }
}

impl<W: Write> Write for Crc32cWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(cancel) = &self.cancel
            && cancel.load(Ordering::Relaxed)
        {
            return Err(io::Error::other(Error::new(
                ErrorCode::BackupWasCancelled,
                "backup or restore job was cancelled",
            )));
        }
        let n = self.inner.write(buf)?;
        if n > 0 {
            if let Some(limiter) = &self.limiter {
                static NO_CANCEL: AtomicBool = AtomicBool::new(false);
                let flag = self.cancel.as_deref().unwrap_or(&NO_CANCEL);
                limiter.acquire(n, flag).map_err(io::Error::other)?;
            }
            self.crc = crc32c::crc32c_append(self.crc, &buf[..n]);
            self.bytes = self.bytes.saturating_add(n as u64);
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/**
 * Streaming [`Read`] adapter that incrementally computes CRC32C, counts bytes read,
 * and optionally enforces a [`BandwidthLimiter`] and cooperative cancellation flag.
 */
pub struct Crc32cReader<R: Read> {
    inner: R,
    crc: u32,
    bytes: u64,
    limiter: Option<Arc<BandwidthLimiter>>,
    cancel: Option<Arc<AtomicBool>>,
}

impl<R: Read> Crc32cReader<R> {
    /** Wrap `inner` with incremental CRC32C accounting and optional throttling/cancellation. */
    pub fn new(
        inner: R,
        limiter: Option<Arc<BandwidthLimiter>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Self {
        Self {
            inner,
            crc: 0,
            bytes: 0,
            limiter,
            cancel,
        }
    }

    /** Current cumulative CRC32C checksum over all bytes read so far. */
    pub const fn crc32c(&self) -> u32 {
        self.crc
    }

    /** Total number of bytes read so far. */
    pub const fn bytes_read(&self) -> u64 {
        self.bytes
    }

    /** Consume the adapter and return `(inner, bytes_read, crc32c)`. */
    pub fn into_parts(self) -> (R, u64, u32) {
        (self.inner, self.bytes, self.crc)
    }
}

impl<R: Read> Read for Crc32cReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(cancel) = &self.cancel
            && cancel.load(Ordering::Relaxed)
        {
            return Err(io::Error::other(Error::new(
                ErrorCode::BackupWasCancelled,
                "backup or restore job was cancelled",
            )));
        }
        let n = self.inner.read(buf)?;
        if n > 0 {
            if let Some(limiter) = &self.limiter {
                static NO_CANCEL: AtomicBool = AtomicBool::new(false);
                let flag = self.cancel.as_deref().unwrap_or(&NO_CANCEL);
                limiter.acquire(n, flag).map_err(io::Error::other)?;
            }
            self.crc = crc32c::crc32c_append(self.crc, &buf[..n]);
            self.bytes = self.bytes.saturating_add(n as u64);
        }
        Ok(n)
    }
}

#[cfg(test)]
mod online_helper_tests {
    use super::*;
    use bytes::Bytes;
    use coordinator_files::ObjectStoreKind;
    use object_store::memory::InMemory;

    #[test]
    fn bandwidth_limiter_fast_path_and_cancellation() {
        let unlimited = BandwidthLimiter::new(0);
        let cancel = AtomicBool::new(false);
        assert!(unlimited.acquire(1024 * 1024, &cancel).is_ok());

        cancel.store(true, Ordering::Relaxed);
        let err = unlimited.acquire(16, &cancel).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::BackupWasCancelled);

        let limited = BandwidthLimiter::new(1024 * 1024);
        let active = AtomicBool::new(false);
        assert!(limited.acquire(1024, &active).is_ok());
    }

    #[test]
    fn crc32c_reader_and_writer_match_full_checksum() {
        let payload = b"online backup streaming payload with crc32c verification";
        let expected = crc32c::crc32c(payload);

        let mut writer = Crc32cWriter::new(Vec::new(), None, None);
        writer.write_all(payload).unwrap();
        let (buf, written, write_crc) = writer.into_parts();
        assert_eq!(written, payload.len() as u64);
        assert_eq!(write_crc, expected);
        assert_eq!(buf, payload);

        let mut reader = Crc32cReader::new(&buf[..], None, None);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        let (_, read_len, read_crc) = reader.into_parts();
        assert_eq!(read_len, payload.len() as u64);
        assert_eq!(read_crc, expected);
    }

    #[test]
    fn atomic_create_and_delete_prefix_on_in_memory_backend() {
        let rt = crate::shared_object_runtime().unwrap();
        let mem = Arc::new(InMemory::new());
        let backend = ObjectBackend::from_in_memory(
            ObjectStoreKind::S3,
            "s3:memory:test",
            "s3://test/",
            "",
            mem,
            rt,
            5 * 1024 * 1024,
            4,
        );
        assert!(
            backend
                .put_atomic_create("b1/backup.json", Bytes::from_static(b"{}"))
                .unwrap()
        );
        assert!(
            !backend
                .put_atomic_create("b1/backup.json", Bytes::from_static(b"{}"))
                .unwrap()
        );
        backend
            .put_single("b1/data/a.bin", Bytes::from_static(b"1234"))
            .unwrap();
        assert_eq!(backend.delete_prefix("b1", 100).unwrap(), 2);
        assert!(backend.head("b1/backup.json").unwrap().is_none());
    }
}
