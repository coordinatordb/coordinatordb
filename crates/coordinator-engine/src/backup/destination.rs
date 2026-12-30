/*!
 * Unified, security-validated backup destination I/O abstraction over local filesystem
 * paths (`File(...)`, `Disk(...)`) and remote object storage (`S3(...)`, `R2(...)`).
 *
 * Enforces:
 * - `<backups><allowed_path>` and `<backups><allowed_disk>` containment with canonical
 *   ancestor verification (preventing symlink escapes and `..` path traversal);
 * - Read-only connection rejection on write (`OBJECT_STORAGE_READ_ONLY`);
 * - Live object-disk namespace collision rejection (`BACKUP_DESTINATION_NOT_ALLOWED`);
 * - SSRF validation for inline endpoints via `ObjectConnectionRegistry::open_inline`;
 * - Atomic lock acquisition and manifest publication (local `tmp + fsync + rename`, remote
 *   `PutMode::Create`);
 * - Tracked creation cleanup on failure or `KILL BACKUP` cancellation.
 */

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use coordinator_files::{
    BackupsConfig, DEFAULT_MULTIPART_CHUNK_SIZE, DEFAULT_OBJECT_MAX_CONCURRENCY,
    DEFAULT_OBJECT_MAX_RETRIES, DEFAULT_OBJECT_REQUEST_TIMEOUT_MS, DiskConfig, DiskKind, FileStore,
    ObjectStoreKind, R2Jurisdiction, StorageConfig,
};
use coordinator_object_store::{
    InlineConnectionParams, ObjectBackend, ObjectMultipartWriter, normalize_remote_prefix,
    prefixes_overlap_live_namespace,
};
use coordinator_sql::BackupDestination;
use coordinator_types::{Error, ErrorCode, Result};

use crate::backup::manifest::{BACKUP_MANIFEST_FILE, CLUSTER_MANIFEST_FILE};
use crate::object_storage::EngineObjectStorage;

/** Lock marker file preventing concurrent backup writes to the exact same destination. */
const BACKUP_LOCK_FILE: &str = ".backup.lock";

/** Context needed to resolve and security-check any [`BackupDestination`]. */
pub(crate) struct DestinationResolveCtx<'a> {
    pub files: &'a dyn FileStore,
    pub backups_config: &'a BackupsConfig,
    pub storage_config: &'a StorageConfig,
    pub object_storage: &'a EngineObjectStorage,
    pub for_write: bool,
}

/** Unified handle over a validated local or remote backup destination root. */
pub(crate) struct BackupDestinationIO {
    inner: DestinationBackend,
    redacted: String,
    /** Newly created local files or remote keys recorded for cleanup on error/cancel. */
    created: Mutex<CreatedTracker>,
}

enum DestinationBackend {
    Local {
        root_dir: PathBuf,
        allowed_roots: Vec<PathBuf>,
        /** Whether `root_dir` did not exist before this write job created it. */
        created_root: AtomicBool,
    },
    Remote {
        backend: Arc<ObjectBackend>,
        base_prefix: String,
    },
}

#[derive(Default)]
struct CreatedTracker {
    local_files: Vec<PathBuf>,
    remote_keys: Vec<String>,
}

/** RAII lock guard owning `.backup.lock` for the duration of a write job. */
pub struct DestinationLockGuard {
    dest: Arc<BackupDestinationIO>,
    released: AtomicBool,
}

impl DestinationLockGuard {
    /** Explicitly remove `.backup.lock` after atomic manifest publication succeeds. */
    pub fn release(&self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.dest.remove_lock_file();
        }
    }
}

impl Drop for DestinationLockGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/**
 * Streaming file writer returned by [`BackupDestinationIO::open_writer`].
 *
 * Dropping without calling [`Self::finish`] aborts/deletes the partial output cleanly.
 */
pub(crate) enum DestinationFileWriter {
    Local {
        tmp_path: PathBuf,
        final_path: PathBuf,
        file: Option<File>,
        finished: bool,
    },
    Remote {
        writer: Option<ObjectMultipartWriter>,
        finished: bool,
    },
}

impl Write for DestinationFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Local { file, .. } => file
                .as_mut()
                .ok_or_else(|| io::Error::other("backup writer already closed"))?
                .write(buf),
            Self::Remote { writer, .. } => writer
                .as_mut()
                .ok_or_else(|| io::Error::other("backup writer already closed"))?
                .write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Local { file, .. } => file
                .as_mut()
                .ok_or_else(|| io::Error::other("backup writer already closed"))?
                .flush(),
            Self::Remote { writer, .. } => writer
                .as_mut()
                .ok_or_else(|| io::Error::other("backup writer already closed"))?
                .flush(),
        }
    }
}

impl DestinationFileWriter {
    /** Flush, sync (local), and atomically publish the written file. */
    pub(crate) fn finish(mut self) -> Result<()> {
        match &mut self {
            Self::Local {
                tmp_path,
                final_path,
                file,
                finished,
            } => {
                if let Some(mut f) = file.take() {
                    f.flush().map_err(|e| {
                        Error::io(format!("failed flushing {}: {e}", tmp_path.display()))
                    })?;
                    f.sync_all().map_err(|e| {
                        Error::io(format!("failed syncing {}: {e}", tmp_path.display()))
                    })?;
                }
                fs::rename(&*tmp_path, &*final_path).map_err(|e| {
                    Error::io(format!(
                        "failed publishing backup file {}: {e}",
                        final_path.display()
                    ))
                })?;
                *finished = true;
                Ok(())
            }
            Self::Remote { writer, finished } => {
                if let Some(w) = writer.take() {
                    w.finish()?;
                }
                *finished = true;
                Ok(())
            }
        }
    }

    fn cleanup_incomplete(&mut self) {
        match self {
            Self::Local {
                tmp_path,
                file,
                finished,
                ..
            } if !*finished => {
                let _ = file.take();
                let _ = fs::remove_file(&*tmp_path);
                *finished = true;
            }
            Self::Remote { writer, finished } if !*finished => {
                if let Some(mut w) = writer.take() {
                    w.abort();
                }
                *finished = true;
            }
            _ => {}
        }
    }
}

impl Drop for DestinationFileWriter {
    fn drop(&mut self) {
        self.cleanup_incomplete();
    }
}

/**
 * Resolve and security-validate `dest` under `ctx`, returning an [`Arc<BackupDestinationIO>`].
 *
 * # Errors
 *
 * - `BACKUP_DESTINATION_NOT_ALLOWED` if a local path/disk is outside configured allowlists,
 *   contains traversal segments, or overlaps a live object disk prefix.
 * - `UNKNOWN_STORAGE_CONNECTION` / `OBJECT_STORAGE_READ_ONLY` / `ACCESS_DENIED` /
 *   `INVALID_ARGUMENT` for invalid or unauthorized object storage destinations.
 */
pub(crate) fn resolve_destination(
    dest: &BackupDestination,
    ctx: &DestinationResolveCtx<'_>,
) -> Result<Arc<BackupDestinationIO>> {
    let redacted = dest.display_redacted();
    let allowed_roots = collect_allowed_local_roots(ctx.files, ctx.backups_config)?;

    match dest {
        BackupDestination::File { path } => {
            if path.trim().is_empty() || path.contains('\0') {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    "Backup File(...) path must not be empty or contain NUL bytes",
                ));
            }
            if ctx.backups_config.allowed_paths.is_empty() {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    "Local File(...) backups are disabled; configure <backups><allowed_path> in config.xml",
                ));
            }
            let allowed_file_roots = canonicalize_allowed_paths(&ctx.backups_config.allowed_paths)?;
            let resolved = resolve_and_check_local_path(Path::new(path), &allowed_file_roots)?;
            Ok(Arc::new(BackupDestinationIO {
                inner: DestinationBackend::Local {
                    root_dir: resolved,
                    allowed_roots,
                    created_root: AtomicBool::new(false),
                },
                redacted,
                created: Mutex::new(CreatedTracker::default()),
            }))
        }
        BackupDestination::Disk { disk, subpath } => {
            if disk.trim().is_empty() || disk.contains('\0') {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    "Backup Disk(...) name must not be empty",
                ));
            }
            if !ctx.backups_config.allowed_disks.contains(disk) {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    format!(
                        "Disk '{disk}' is not allowed for backups; configure <backups><allowed_disk>{disk}</allowed_disk>"
                    ),
                ));
            }
            let norm_sub = normalize_subpath(subpath)?;
            let disk_root_str = ctx.files.disk_path(disk)?;
            if disk_root_str.is_empty() {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    format!("Disk '{disk}' is not a configured local filesystem disk"),
                ));
            }
            let disk_root = resolve_canonical_existing_or_ancestor(Path::new(&disk_root_str))?;
            let candidate = disk_root.join(&norm_sub);
            let resolved =
                resolve_and_check_local_path(&candidate, std::slice::from_ref(&disk_root))?;
            Ok(Arc::new(BackupDestinationIO {
                inner: DestinationBackend::Local {
                    root_dir: resolved,
                    allowed_roots,
                    created_root: AtomicBool::new(false),
                },
                redacted,
                created: Mutex::new(CreatedTracker::default()),
            }))
        }
        BackupDestination::S3Named { connection, prefix } => {
            resolve_named_object_destination(ObjectStoreKind::S3, connection, prefix, redacted, ctx)
        }
        BackupDestination::R2Named { connection, prefix } => {
            resolve_named_object_destination(ObjectStoreKind::R2, connection, prefix, redacted, ctx)
        }
        BackupDestination::S3Inline {
            url,
            access_key,
            secret_key,
            session_token,
        } => resolve_inline_object_destination(
            ObjectStoreKind::S3,
            url,
            access_key.as_deref(),
            secret_key.as_deref(),
            session_token.as_deref(),
            redacted,
            ctx,
        ),
        BackupDestination::R2Inline {
            url,
            access_key,
            secret_key,
            session_token,
        } => resolve_inline_object_destination(
            ObjectStoreKind::R2,
            url,
            access_key.as_deref(),
            secret_key.as_deref(),
            session_token.as_deref(),
            redacted,
            ctx,
        ),
    }
}

fn resolve_named_object_destination(
    expected_kind: ObjectStoreKind,
    connection: &str,
    prefix: &str,
    redacted: String,
    ctx: &DestinationResolveCtx<'_>,
) -> Result<Arc<BackupDestinationIO>> {
    let norm_prefix = normalize_remote_prefix(prefix).map_err(|e| {
        Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid remote backup prefix: {}", e.message()),
        )
    })?;
    let entry = ctx
        .object_storage
        .registry()
        .get(connection)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownStorageConnection,
                format!("Unknown storage connection '{connection}'"),
            )
        })?;
    if entry.snapshot.store_kind != expected_kind {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Storage connection '{connection}' is configured as '{}', not '{}'",
                entry.snapshot.store_kind.as_str(),
                expected_kind.as_str()
            ),
        ));
    }
    if ctx.for_write && entry.snapshot.read_only {
        return Err(Error::new(
            ErrorCode::ObjectStorageReadOnly,
            format!("Storage connection '{connection}' is read-only and cannot accept backups"),
        ));
    }
    let full_prefix = join_remote_prefix(entry.backend.prefix(), &norm_prefix);
    if ctx.for_write {
        check_live_object_disk_overlap(
            &ctx.storage_config.disks,
            entry.backend.bucket_root_identity(),
            &full_prefix,
        )?;
    }
    Ok(Arc::new(BackupDestinationIO {
        inner: DestinationBackend::Remote {
            backend: entry.backend,
            base_prefix: full_prefix,
        },
        redacted,
        created: Mutex::new(CreatedTracker::default()),
    }))
}

fn resolve_inline_object_destination(
    kind: ObjectStoreKind,
    raw_url: &str,
    access_key: Option<&str>,
    secret_key: Option<&str>,
    session_token: Option<&str>,
    redacted: String,
    ctx: &DestinationResolveCtx<'_>,
) -> Result<Arc<BackupDestinationIO>> {
    let (params, prefix) =
        parse_inline_backup_url(kind, raw_url, access_key, secret_key, session_token)?;
    let norm_prefix = normalize_remote_prefix(&prefix).map_err(|e| {
        Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid remote backup URL prefix: {}", e.message()),
        )
    })?;
    let backend = ctx.object_storage.registry().open_inline(&params)?;
    if ctx.for_write {
        check_live_object_disk_overlap(
            &ctx.storage_config.disks,
            backend.bucket_root_identity(),
            &norm_prefix,
        )?;
    }
    Ok(Arc::new(BackupDestinationIO {
        inner: DestinationBackend::Remote {
            backend,
            base_prefix: norm_prefix,
        },
        redacted,
        created: Mutex::new(CreatedTracker::default()),
    }))
}

impl BackupDestinationIO {
    /** Redacted destination label safe for logs, `system.backups`, and query results. */
    pub(crate) fn redacted(&self) -> &str {
        &self.redacted
    }

    /** Create a scoped view under a relative subpath (e.g. `shards/shard-1`). */
    pub(crate) fn with_subpath(&self, subpath: &str) -> Result<Arc<Self>> {
        let trimmed = subpath.trim_matches('/');
        if trimmed.is_empty() {
            return Ok(Arc::new(Self {
                inner: match &self.inner {
                    DestinationBackend::Local {
                        root_dir,
                        allowed_roots,
                        ..
                    } => DestinationBackend::Local {
                        root_dir: root_dir.clone(),
                        allowed_roots: allowed_roots.clone(),
                        created_root: AtomicBool::new(false),
                    },
                    DestinationBackend::Remote {
                        backend,
                        base_prefix,
                    } => DestinationBackend::Remote {
                        backend: Arc::clone(backend),
                        base_prefix: base_prefix.clone(),
                    },
                },
                redacted: self.redacted.clone(),
                created: Mutex::new(CreatedTracker::default()),
            }));
        }
        let norm = normalize_subpath(trimmed)?;
        match &self.inner {
            DestinationBackend::Local {
                root_dir,
                allowed_roots,
                ..
            } => {
                let candidate = root_dir.join(&norm);
                let resolved =
                    resolve_and_check_local_path(&candidate, std::slice::from_ref(root_dir))?;
                Ok(Arc::new(Self {
                    inner: DestinationBackend::Local {
                        root_dir: resolved,
                        allowed_roots: allowed_roots.clone(),
                        created_root: AtomicBool::new(false),
                    },
                    redacted: format!("{}/{norm}", self.redacted),
                    created: Mutex::new(CreatedTracker::default()),
                }))
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let new_prefix = join_remote_prefix(base_prefix, &norm);
                Ok(Arc::new(Self {
                    inner: DestinationBackend::Remote {
                        backend: Arc::clone(backend),
                        base_prefix: new_prefix,
                    },
                    redacted: format!("{}/{norm}", self.redacted),
                    created: Mutex::new(CreatedTracker::default()),
                }))
            }
        }
    }

    /** Canonical remote bucket root identity when this destination is S3/R2. */
    pub(crate) fn remote_bucket_root(&self) -> Option<&str> {
        match &self.inner {
            DestinationBackend::Remote { backend, .. } => Some(backend.bucket_root_identity()),
            DestinationBackend::Local { .. } => None,
        }
    }

    /** Full remote key for `rel_path` when this destination is S3/R2. */
    pub(crate) fn full_remote_key(&self, rel_path: &str) -> Option<String> {
        match &self.inner {
            DestinationBackend::Remote { base_prefix, .. } => {
                Some(join_remote_prefix(base_prefix, rel_path))
            }
            DestinationBackend::Local { .. } => None,
        }
    }

    /** Absolute filesystem path for `rel_path` when this destination is local (`File`/`Disk`). */
    pub(crate) fn local_abs_path(&self, rel_path: &str) -> Option<PathBuf> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => Some(root_dir.join(rel_path)),
            DestinationBackend::Remote { .. } => None,
        }
    }

    /**
     * Acquire an exclusive `.backup.lock` after verifying no `backup.json` or
     * `cluster_backup.json` already exists at this destination.
     *
     * # Errors
     *
     * Returns `BACKUP_ALREADY_EXISTS` if a completed backup or active lock already exists.
     */
    pub(crate) fn acquire_write_lock(self: &Arc<Self>) -> Result<DestinationLockGuard> {
        if self.exists_file(BACKUP_MANIFEST_FILE)? || self.exists_file(CLUSTER_MANIFEST_FILE)? {
            return Err(Error::new(
                ErrorCode::BackupAlreadyExists,
                format!("Backup already exists at {}", self.redacted),
            ));
        }
        match &self.inner {
            DestinationBackend::Local {
                root_dir,
                allowed_roots,
                created_root,
            } => {
                match fs::symlink_metadata(root_dir) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(Error::new(
                                ErrorCode::BackupDestinationNotAllowed,
                                format!(
                                    "Backup destination {} is a symbolic link and will not be followed",
                                    root_dir.display()
                                ),
                            ));
                        }
                        if !meta.is_dir() {
                            return Err(Error::new(
                                ErrorCode::BackupDestinationNotAllowed,
                                format!(
                                    "Backup destination {} exists and is not a directory",
                                    root_dir.display()
                                ),
                            ));
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        fs::create_dir_all(root_dir).map_err(|e| {
                            Error::io(format!(
                                "cannot create backup directory {}: {e}",
                                root_dir.display()
                            ))
                        })?;
                        created_root.store(true, Ordering::Release);
                    }
                    Err(e) => {
                        return Err(Error::io(format!(
                            "cannot inspect backup directory {}: {e}",
                            root_dir.display()
                        )));
                    }
                }
                let canonical_root = fs::canonicalize(root_dir).map_err(|e| {
                    Error::io(format!(
                        "cannot canonicalize backup directory {}: {e}",
                        root_dir.display()
                    ))
                })?;
                if !allowed_roots
                    .iter()
                    .any(|root| canonical_root.starts_with(root))
                {
                    if created_root.load(Ordering::Acquire) {
                        let _ = fs::remove_dir_all(root_dir);
                    }
                    return Err(Error::new(
                        ErrorCode::BackupDestinationNotAllowed,
                        format!(
                            "Backup destination {} escapes configured allowed backup roots",
                            canonical_root.display()
                        ),
                    ));
                }
                let lock_path = canonical_root.join(BACKUP_LOCK_FILE);
                if let Ok(meta) = fs::symlink_metadata(&lock_path)
                    && meta.file_type().is_symlink()
                {
                    return Err(Error::new(
                        ErrorCode::BackupDestinationNotAllowed,
                        format!(
                            "Backup lock path {} is a symbolic link and will not be followed",
                            lock_path.display()
                        ),
                    ));
                }
                match OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&lock_path)
                {
                    Ok(mut file) => {
                        let _ = writeln!(file, "pid={}", std::process::id());
                        let _ = file.sync_all();
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        return Err(Error::new(
                            ErrorCode::BackupAlreadyExists,
                            format!(
                                "Another backup is already writing to {} ({BACKUP_LOCK_FILE} exists)",
                                self.redacted
                            ),
                        ));
                    }
                    Err(e) => {
                        return Err(Error::io(format!(
                            "cannot create backup lock {}: {e}",
                            lock_path.display()
                        )));
                    }
                }
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let lock_key = join_remote_prefix(base_prefix, BACKUP_LOCK_FILE);
                let created = backend.put_atomic_create(
                    &lock_key,
                    Bytes::from(format!("pid={}\n", std::process::id())),
                )?;
                if !created {
                    return Err(Error::new(
                        ErrorCode::BackupAlreadyExists,
                        format!(
                            "Another backup is already writing to {} ({BACKUP_LOCK_FILE} exists)",
                            self.redacted
                        ),
                    ));
                }
            }
        }
        let guard = DestinationLockGuard {
            dest: Arc::clone(self),
            released: AtomicBool::new(false),
        };
        // Re-check manifest existence after acquiring `.backup.lock` to close the TOCTOU window
        // where a concurrent backup finished and released its lock right after our pre-check.
        if self.exists_file(BACKUP_MANIFEST_FILE)? || self.exists_file(CLUSTER_MANIFEST_FILE)? {
            return Err(Error::new(
                ErrorCode::BackupAlreadyExists,
                format!("Backup already exists at {}", self.redacted),
            ));
        }
        Ok(guard)
    }

    fn remove_lock_file(&self) {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let _ = fs::remove_file(root_dir.join(BACKUP_LOCK_FILE));
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let lock_key = join_remote_prefix(base_prefix, BACKUP_LOCK_FILE);
                let _ = backend.delete_batch(&[lock_key]);
            }
        }
    }

    /** Check whether a regular file or remote object exists at `rel_path`. */
    pub(crate) fn exists_file(&self, rel_path: &str) -> Result<bool> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                match resolve_local_file_within_root(root_dir, rel_path, false)? {
                    Some(_) => Ok(true),
                    None => Ok(false),
                }
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let key = join_remote_prefix(base_prefix, rel_path);
                Ok(backend.head(&key)?.is_some())
            }
        }
    }

    /** Read all bytes of `rel_path`, returning `Ok(None)` if absent. */
    pub(crate) fn read_bytes(&self, rel_path: &str) -> Result<Option<Vec<u8>>> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let Some(canonical) = resolve_local_file_within_root(root_dir, rel_path, false)?
                else {
                    return Ok(None);
                };
                let bytes = fs::read(&canonical).map_err(|e| {
                    Error::io(format!("failed reading {}: {e}", canonical.display()))
                })?;
                Ok(Some(bytes))
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let key = join_remote_prefix(base_prefix, rel_path);
                Ok(backend.get_bytes(&key)?.map(|b| b.to_vec()))
            }
        }
    }

    /** Write a small buffer directly to `rel_path` (recording it for rollback cleanup). */
    pub(crate) fn write_bytes(&self, rel_path: &str, bytes: &[u8]) -> Result<()> {
        let mut writer = self.open_writer(rel_path)?;
        writer
            .write_all(bytes)
            .map_err(|e| Error::io(format!("failed writing backup file {rel_path:?}: {e}")))?;
        writer.finish()
    }

    /**
     * Atomically publish a manifest file (`backup.json` or `cluster_backup.json`).
     *
     * # Errors
     *
     * Returns `BACKUP_ALREADY_EXISTS` if the manifest already exists on remote storage,
     * or `IO_ERROR` / `OBJECT_STORAGE_ERROR` on write failure.
     */
    pub(crate) fn publish_manifest_atomic(&self, rel_path: &str, bytes: &[u8]) -> Result<()> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let final_path = prepare_local_write_path(root_dir, rel_path, true)?;
                if fs::symlink_metadata(&final_path).is_ok() {
                    return Err(Error::new(
                        ErrorCode::BackupAlreadyExists,
                        format!("Manifest already exists at {}", self.redacted),
                    ));
                }
                let unique = NEXT_TMP_FILE.fetch_add(1, Ordering::Relaxed);
                let tmp_name = format!(
                    ".{}.tmp.{}.{unique}",
                    final_path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("manifest"),
                    std::process::id()
                );
                let tmp_path = final_path.with_file_name(tmp_name);
                let result = (|| -> Result<()> {
                    let mut file = OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&tmp_path)
                        .map_err(|e| {
                            Error::io(format!(
                                "cannot create temporary manifest {}: {e}",
                                tmp_path.display()
                            ))
                        })?;
                    file.write_all(bytes).map_err(|e| {
                        Error::io(format!(
                            "failed writing temporary manifest {}: {e}",
                            tmp_path.display()
                        ))
                    })?;
                    file.sync_all().map_err(|e| {
                        Error::io(format!(
                            "failed syncing temporary manifest {}: {e}",
                            tmp_path.display()
                        ))
                    })?;
                    drop(file);
                    fs::rename(&tmp_path, &final_path).map_err(|e| {
                        Error::io(format!(
                            "failed publishing manifest {}: {e}",
                            final_path.display()
                        ))
                    })?;
                    if let Some(parent) = final_path.parent()
                        && let Ok(dir) = File::open(parent)
                    {
                        let _ = dir.sync_all();
                    }
                    Ok(())
                })();
                if result.is_err() {
                    let _ = fs::remove_file(&tmp_path);
                }
                result
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let key = join_remote_prefix(base_prefix, rel_path);
                let created = backend.put_atomic_create(&key, Bytes::copy_from_slice(bytes))?;
                if !created {
                    return Err(Error::new(
                        ErrorCode::BackupAlreadyExists,
                        format!("Manifest already exists at {}", self.redacted),
                    ));
                }
                Ok(())
            }
        }
    }

    /** Open a streaming writer for `rel_path` (recording it for cleanup on failure). */
    pub(crate) fn open_writer(&self, rel_path: &str) -> Result<DestinationFileWriter> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let final_path = prepare_local_write_path(root_dir, rel_path, true)?;
                let unique = NEXT_TMP_FILE.fetch_add(1, Ordering::Relaxed);
                let tmp_name = format!(
                    ".{}.tmp.{unique}",
                    final_path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("part")
                );
                let tmp_path = final_path.with_file_name(tmp_name);
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&tmp_path)
                    .map_err(|e| {
                        Error::io(format!(
                            "cannot create temporary backup file {}: {e}",
                            tmp_path.display()
                        ))
                    })?;
                self.created
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .local_files
                    .push(final_path.clone());
                Ok(DestinationFileWriter::Local {
                    tmp_path,
                    final_path,
                    file: Some(file),
                    finished: false,
                })
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let key = join_remote_prefix(base_prefix, rel_path);
                let writer = backend.open_writer(&key, false)?;
                self.created
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remote_keys
                    .push(key);
                Ok(DestinationFileWriter::Remote {
                    writer: Some(writer),
                    finished: false,
                })
            }
        }
    }

    /** Open a streaming reader for `rel_path` inside this backup destination. */
    pub(crate) fn open_reader(&self, rel_path: &str) -> Result<Box<dyn Read + Send>> {
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let canonical = resolve_local_file_within_root(root_dir, rel_path, true)?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::BackupCorrupted,
                            format!("Missing backup file {}", root_dir.join(rel_path).display()),
                        )
                    })?;
                let file = File::open(&canonical).map_err(|e| {
                    Error::io(format!(
                        "cannot open backup file {}: {e}",
                        canonical.display()
                    ))
                })?;
                Ok(Box::new(file))
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let key = join_remote_prefix(base_prefix, rel_path);
                Ok(Box::new(backend.open_stream(&key)?))
            }
        }
    }

    /**
     * Open a streaming reader for an external incremental reference (`storage == "reference"`),
     * enforcing local allowlist containment or same-bucket remote validation.
     */
    pub(crate) fn open_reference_reader(
        &self,
        origin_location: Option<&str>,
        origin_key: Option<&str>,
        expected_bucket_root: Option<&str>,
    ) -> Result<Box<dyn Read + Send>> {
        match &self.inner {
            DestinationBackend::Local { allowed_roots, .. } => {
                let raw = origin_location.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        "Reference file entry is missing origin_location",
                    )
                })?;
                let raw_path = Path::new(raw);
                let resolved = resolve_and_check_local_path(raw_path, allowed_roots)?;
                ensure_local_reference_not_symlink(raw_path, allowed_roots)?;
                open_local_file_checked(&resolved, allowed_roots)
            }
            DestinationBackend::Remote { backend, .. } => {
                let key = origin_key.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        "Remote reference file entry is missing origin_key",
                    )
                })?;
                if let Some(bucket_root) = expected_bucket_root
                    && bucket_root != backend.bucket_root_identity()
                {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Remote reference bucket '{}' does not match restore destination bucket '{}'",
                            bucket_root,
                            backend.bucket_root_identity()
                        ),
                    ));
                }
                Ok(Box::new(backend.open_stream(key)?))
            }
        }
    }

    /**
     * Validate that a reference target is allowed and exists before mutating any catalog
     * state during `RESTORE`.
     */
    pub(crate) fn validate_reference(
        &self,
        origin_location: Option<&str>,
        origin_key: Option<&str>,
        expected_bucket_root: Option<&str>,
        expected_size: u64,
    ) -> Result<()> {
        match &self.inner {
            DestinationBackend::Local { allowed_roots, .. } => {
                let raw = origin_location.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        "Reference file entry is missing origin_location",
                    )
                })?;
                let raw_path = Path::new(raw);
                let resolved = resolve_and_check_local_path(raw_path, allowed_roots)?;
                ensure_local_reference_not_symlink(raw_path, allowed_roots)?;
                let meta = fs::symlink_metadata(&resolved).map_err(|e| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Referenced base backup file {} is missing: {e}",
                            resolved.display()
                        ),
                    )
                })?;
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Referenced base backup file {} is not a regular file",
                            resolved.display()
                        ),
                    ));
                }
                if meta.len() != expected_size {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Referenced base backup file {} size mismatch: expected {expected_size}, got {}",
                            resolved.display(),
                            meta.len()
                        ),
                    ));
                }
                Ok(())
            }
            DestinationBackend::Remote { backend, .. } => {
                let key = origin_key.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        "Remote reference file entry is missing origin_key",
                    )
                })?;
                if let Some(bucket_root) = expected_bucket_root
                    && bucket_root != backend.bucket_root_identity()
                {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Remote reference bucket '{}' does not match restore destination bucket '{}'",
                            bucket_root,
                            backend.bucket_root_identity()
                        ),
                    ));
                }
                let Some(meta) = backend.head(key)? else {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("Referenced remote base backup object {key:?} is missing"),
                    ));
                };
                if meta.size != expected_size {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Referenced remote base backup object {key:?} size mismatch: expected {expected_size}, got {}",
                            meta.size
                        ),
                    ));
                }
                Ok(())
            }
        }
    }

    /**
     * Validate a local `base_backup` candidate file before hardlinking or referencing it in
     * an incremental backup.
     *
     * Enforces that `base_path` has no `..` traversal, resolves inside `<backups><allowed_path>`
     * or `<backups><allowed_disk>`, does not traverse symlinks, is a regular file, and matches
     * `expected_size` bytes. Returns the validated canonical path on success, or `None` when the
     * candidate cannot safely be reused (causing the caller to fall back to a fresh copy).
     */
    pub(crate) fn validate_local_base_file(
        &self,
        base_path: &Path,
        expected_size: u64,
    ) -> Option<PathBuf> {
        let DestinationBackend::Local { allowed_roots, .. } = &self.inner else {
            return None;
        };
        let resolved = resolve_and_check_local_path(base_path, allowed_roots).ok()?;
        let raw_meta = fs::symlink_metadata(base_path).ok()?;
        if raw_meta.file_type().is_symlink() || !raw_meta.is_file() {
            return None;
        }
        for root in allowed_roots {
            if let Ok(rel) = base_path.strip_prefix(root)
                && let Some(rel_str) = rel.to_str()
                && !rel_str.is_empty()
            {
                let checked = resolve_local_file_within_root(root, rel_str, false)
                    .ok()
                    .flatten()?;
                let meta = fs::symlink_metadata(&checked).ok()?;
                if meta.file_type().is_symlink() || !meta.is_file() || meta.len() != expected_size {
                    return None;
                }
                return Some(checked);
            }
        }
        let meta = fs::symlink_metadata(&resolved).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() != expected_size {
            return None;
        }
        Some(resolved)
    }

    /**
     * Attempt to hardlink `base_abs` into `rel_path` on a local destination.
     * Returns `Ok(true)` on success, `Ok(false)` when cross-device (`EXDEV`) or non-local.
     */
    pub(crate) fn try_hardlink_from(&self, base_abs: &Path, rel_path: &str) -> Result<bool> {
        let DestinationBackend::Local { root_dir, .. } = &self.inner else {
            return Ok(false);
        };
        let final_path = prepare_local_write_path(root_dir, rel_path, true)?;
        match fs::hard_link(base_abs, &final_path) {
            Ok(()) => {
                self.created
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .local_files
                    .push(final_path);
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    }

    /**
     * Attempt zero-host-transfer server-side `CopyObject` when a source blob or base object
     * lives in the exact same remote S3/R2 bucket as this destination.
     */
    pub(crate) fn try_copy_same_bucket(
        &self,
        src_bucket_root: &str,
        src_key: &str,
        rel_path: &str,
    ) -> Result<bool> {
        let DestinationBackend::Remote {
            backend,
            base_prefix,
        } = &self.inner
        else {
            return Ok(false);
        };
        if backend.bucket_root_identity() != src_bucket_root {
            return Ok(false);
        }
        let dst_key = join_remote_prefix(base_prefix, rel_path);
        backend.copy_object(src_key, &dst_key)?;
        self.created
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remote_keys
            .push(dst_key);
        Ok(true)
    }

    /** Check remote object size via `HEAD` for incremental base verification. */
    pub(crate) fn head_remote_key(&self, full_key: &str) -> Result<Option<u64>> {
        match &self.inner {
            DestinationBackend::Remote { backend, .. } => {
                Ok(backend.head(full_key)?.map(|m| m.size))
            }
            DestinationBackend::Local { .. } => Ok(None),
        }
    }

    /** Best-effort removal of a relative prefix (used by cluster coordinator abort cleanup). */
    pub(crate) fn remove_prefix(&self, rel_prefix: &str) -> Result<()> {
        let trimmed = rel_prefix.trim_matches('/');
        if trimmed.is_empty() {
            return Ok(());
        }
        let norm = normalize_subpath(trimmed)?;
        match &self.inner {
            DestinationBackend::Local { root_dir, .. } => {
                let canonical_root = match fs::canonicalize(root_dir) {
                    Ok(p) => p,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(e) => {
                        return Err(Error::io(format!(
                            "cannot canonicalize backup root {}: {e}",
                            root_dir.display()
                        )));
                    }
                };
                // Walk every component without following symlinks so an intermediate or leaf
                // symlink under `root_dir` can never redirect recursive deletion outside the root.
                let mut cursor = canonical_root.clone();
                for comp in Path::new(&norm).components() {
                    let Component::Normal(seg) = comp else {
                        continue;
                    };
                    cursor.push(seg);
                    match fs::symlink_metadata(&cursor) {
                        Ok(meta) => {
                            if meta.file_type().is_symlink() {
                                return Err(Error::new(
                                    ErrorCode::BackupDestinationNotAllowed,
                                    format!(
                                        "Backup prefix {} traverses a symbolic link and will not be removed",
                                        cursor.display()
                                    ),
                                ));
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                        Err(e) => {
                            return Err(Error::io(format!(
                                "failed inspecting backup prefix {}: {e}",
                                cursor.display()
                            )));
                        }
                    }
                }
                let canonical_target = fs::canonicalize(&cursor).map_err(|e| {
                    Error::io(format!(
                        "cannot canonicalize backup prefix {}: {e}",
                        cursor.display()
                    ))
                })?;
                if !canonical_target.starts_with(&canonical_root)
                    || canonical_target == canonical_root
                {
                    return Err(Error::new(
                        ErrorCode::BackupDestinationNotAllowed,
                        format!(
                            "Backup prefix {} escapes backup root {}",
                            canonical_target.display(),
                            canonical_root.display()
                        ),
                    ));
                }
                if canonical_target.is_dir() {
                    let _ = fs::remove_dir_all(&canonical_target);
                } else {
                    let _ = fs::remove_file(&canonical_target);
                }
                Ok(())
            }
            DestinationBackend::Remote {
                backend,
                base_prefix,
            } => {
                let full = join_remote_prefix(base_prefix, &norm);
                let _ = backend.delete_prefix(&full, 100_000)?;
                Ok(())
            }
        }
    }

    /**
     * Best-effort cleanup of every file/object written by this job on failure or `KILL BACKUP`.
     */
    pub(crate) fn cleanup_created(&self) {
        self.remove_lock_file();
        let tracker =
            std::mem::take(&mut *self.created.lock().unwrap_or_else(PoisonError::into_inner));
        match &self.inner {
            DestinationBackend::Local {
                root_dir,
                created_root,
                ..
            } => {
                for file in &tracker.local_files {
                    let _ = fs::remove_file(file);
                }
                if created_root.load(Ordering::Acquire) {
                    let _ = fs::remove_dir_all(root_dir);
                } else {
                    // Prune only empty directories under `root_dir` that held files created by
                    // this job; never recursively delete pre-existing contents in `root_dir`.
                    for file in &tracker.local_files {
                        let mut dir = file.parent();
                        while let Some(cur) = dir {
                            if cur == root_dir || !cur.starts_with(root_dir) {
                                break;
                            }
                            if fs::remove_dir(cur).is_err() {
                                break;
                            }
                            dir = cur.parent();
                        }
                    }
                }
            }
            DestinationBackend::Remote { backend, .. } => {
                if !tracker.remote_keys.is_empty() {
                    let _ = backend.delete_batch(&tracker.remote_keys);
                }
            }
        }
    }
}

static NEXT_TMP_FILE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn resolve_local_file_within_root(
    root_dir: &Path,
    rel_path: &str,
    error_on_missing: bool,
) -> Result<Option<PathBuf>> {
    if rel_path.is_empty()
        || rel_path.contains('\0')
        || Path::new(rel_path).is_absolute()
        || Path::new(rel_path).components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid backup relative path {rel_path:?}"),
        ));
    }

    let canonical_root = match fs::canonicalize(root_dir) {
        Ok(p) => p,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return if error_on_missing {
                Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Missing backup file {}: {e}",
                        root_dir.join(rel_path).display()
                    ),
                ))
            } else {
                Ok(None)
            };
        }
        Err(e) => {
            return Err(Error::io(format!(
                "cannot canonicalize backup root {}: {e}",
                root_dir.display()
            )));
        }
    };

    // Walk every intermediate segment under `canonical_root` to reject symbolic links in any
    // ancestor directory as well as the leaf file, then confirm the canonical path stays inside
    // `canonical_root`.
    let mut cursor = canonical_root.clone();
    let mut components = Path::new(rel_path).components().peekable();
    while let Some(comp) = components.next() {
        let Component::Normal(seg) = comp else {
            continue;
        };
        cursor.push(seg);
        let is_leaf = components.peek().is_none();
        match fs::symlink_metadata(&cursor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(Error::new(
                        ErrorCode::BackupDestinationNotAllowed,
                        format!(
                            "Backup path {} traverses a symbolic link and will not be followed",
                            cursor.display()
                        ),
                    ));
                }
                if is_leaf && !meta.is_file() {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("Backup path {} is not a regular file", cursor.display()),
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return if error_on_missing {
                    Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("Missing backup file {}: {e}", cursor.display()),
                    ))
                } else {
                    Ok(None)
                };
            }
            Err(e) => {
                return Err(Error::io(format!(
                    "failed inspecting backup path {}: {e}",
                    cursor.display()
                )));
            }
        }
    }

    let canonical = fs::canonicalize(&cursor).map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Missing backup file {}: {e}", cursor.display()),
            )
        } else {
            Error::io(format!("cannot canonicalize {}: {e}", cursor.display()))
        }
    })?;
    if !canonical.starts_with(&canonical_root) {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!(
                "Backup path {} escapes backup root {}",
                canonical.display(),
                canonical_root.display()
            ),
        ));
    }
    Ok(Some(canonical))
}

fn open_local_file_checked(path: &Path, allowed_roots: &[PathBuf]) -> Result<Box<dyn Read + Send>> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Missing backup file {}: {e}", path.display()),
        )
    })?;
    if meta.file_type().is_symlink() {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!(
                "Backup file {} is a symbolic link and will not be followed",
                path.display()
            ),
        ));
    }
    if !meta.is_file() {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!("Backup path {} is not a regular file", path.display()),
        ));
    }
    let canonical = fs::canonicalize(path).map_err(|e| {
        Error::io(format!(
            "cannot canonicalize backup file {}: {e}",
            path.display()
        ))
    })?;
    if !allowed_roots.iter().any(|root| canonical.starts_with(root)) {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!(
                "Backup file {} escapes configured allowed backup roots",
                canonical.display()
            ),
        ));
    }
    let file = File::open(&canonical).map_err(|e| {
        Error::io(format!(
            "cannot open backup file {}: {e}",
            canonical.display()
        ))
    })?;
    Ok(Box::new(file))
}

fn collect_allowed_local_roots(
    files: &dyn FileStore,
    backups_config: &BackupsConfig,
) -> Result<Vec<PathBuf>> {
    let mut roots = canonicalize_allowed_paths(&backups_config.allowed_paths)?;
    for disk_name in &backups_config.allowed_disks {
        if let Ok(disk_path) = files.disk_path(disk_name)
            && !disk_path.is_empty()
            && let Ok(canon) = resolve_canonical_existing_or_ancestor(Path::new(&disk_path))
        {
            roots.push(canon);
        }
    }
    Ok(roots)
}

fn canonicalize_allowed_paths(paths: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        out.push(resolve_canonical_existing_or_ancestor(p)?);
    }
    Ok(out)
}

/**
 * Validate `rel_path` under `root_dir` for local backup writes (streaming file output,
 * hardlinks, atomic manifest publication), rejecting traversal segments and any symlink in
 * intermediate directories or at the leaf, optionally creating missing parent directories
 * one component at a time.
 *
 * # Errors
 *
 * Returns `BACKUP_DESTINATION_NOT_ALLOWED` on unsafe paths or symbolic links, or `IO_ERROR`
 * on filesystem failures.
 */
fn prepare_local_write_path(
    root_dir: &Path,
    rel_path: &str,
    create_parents: bool,
) -> Result<PathBuf> {
    if rel_path.is_empty()
        || rel_path.contains('\0')
        || rel_path.contains('\\')
        || Path::new(rel_path).is_absolute()
        || Path::new(rel_path).components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid backup relative path {rel_path:?}"),
        ));
    }

    let canonical_root = fs::canonicalize(root_dir).map_err(|e| {
        Error::io(format!(
            "cannot canonicalize backup root {}: {e}",
            root_dir.display()
        ))
    })?;

    let mut cursor = canonical_root.clone();
    let mut components = Path::new(rel_path).components().peekable();
    let mut saw_component = false;
    while let Some(comp) = components.next() {
        let Component::Normal(seg) = comp else {
            continue;
        };
        saw_component = true;
        cursor.push(seg);
        let is_leaf = components.peek().is_none();
        match fs::symlink_metadata(&cursor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(Error::new(
                        ErrorCode::BackupDestinationNotAllowed,
                        format!(
                            "Backup write path {} traverses a symbolic link and will not be followed",
                            cursor.display()
                        ),
                    ));
                }
                if !is_leaf && !meta.is_dir() {
                    return Err(Error::io(format!(
                        "cannot create backup parent directory {}: non-directory exists",
                        cursor.display()
                    )));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !is_leaf && create_parents {
                    match fs::create_dir(&cursor) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                            let meta = fs::symlink_metadata(&cursor).map_err(|inspect_err| {
                                Error::io(format!(
                                    "failed inspecting backup directory {}: {inspect_err}",
                                    cursor.display()
                                ))
                            })?;
                            if meta.file_type().is_symlink() {
                                return Err(Error::new(
                                    ErrorCode::BackupDestinationNotAllowed,
                                    format!(
                                        "Backup write path {} traverses a symbolic link and will not be followed",
                                        cursor.display()
                                    ),
                                ));
                            }
                            if !meta.is_dir() {
                                return Err(Error::io(format!(
                                    "cannot create backup parent directory {}: non-directory exists",
                                    cursor.display()
                                )));
                            }
                        }
                        Err(err) => {
                            return Err(Error::io(format!(
                                "cannot create backup parent directory {}: {err}",
                                cursor.display()
                            )));
                        }
                    }
                }
            }
            Err(e) => {
                return Err(Error::io(format!(
                    "failed inspecting backup write path {}: {e}",
                    cursor.display()
                )));
            }
        }
    }

    if !saw_component {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid backup relative path {rel_path:?}"),
        ));
    }

    if let Some(parent) = cursor.parent() {
        let canonical_parent = fs::canonicalize(parent).map_err(|e| {
            Error::io(format!(
                "cannot canonicalize backup parent directory {}: {e}",
                parent.display()
            ))
        })?;
        if !canonical_parent.starts_with(&canonical_root) {
            return Err(Error::new(
                ErrorCode::BackupDestinationNotAllowed,
                format!(
                    "Backup write path {} escapes backup root {}",
                    canonical_parent.display(),
                    canonical_root.display()
                ),
            ));
        }
    }

    Ok(cursor)
}

/** Reject a local reference path if the leaf or any path segment inside an allowed root is a symlink. */
fn ensure_local_reference_not_symlink(raw_path: &Path, allowed_roots: &[PathBuf]) -> Result<()> {
    match fs::symlink_metadata(raw_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(Error::new(
                ErrorCode::BackupDestinationNotAllowed,
                format!(
                    "Referenced backup file {} is a symbolic link and will not be followed",
                    raw_path.display()
                ),
            ));
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Referenced base backup file {} is missing: {e}",
                    raw_path.display()
                ),
            ));
        }
        Err(e) => {
            return Err(Error::io(format!(
                "failed inspecting referenced backup file {}: {e}",
                raw_path.display()
            )));
        }
    }
    for root in allowed_roots {
        if let Ok(rel) = raw_path.strip_prefix(root)
            && let Some(rel_str) = rel.to_str()
            && !rel_str.is_empty()
        {
            let _ = resolve_local_file_within_root(root, rel_str, true)?;
            return Ok(());
        }
    }
    Ok(())
}

/**
 * Normalize `path` by canonicalizing its deepest existing ancestor and lexically resolving
 * the remaining suffix, explicitly rejecting dangling symbolic links rather than treating
 * them as nonexistent paths.
 */
fn resolve_canonical_existing_or_ancestor(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| Error::io(format!("cannot determine current directory: {e}")))?
            .join(path)
    };
    let mut existing = abs.clone();
    let mut suffix = Vec::new();
    let mut existing_meta = None;
    loop {
        match fs::symlink_metadata(&existing) {
            Ok(meta) => {
                existing_meta = Some(meta);
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    break;
                };
                suffix.push(name.to_os_string());
                if !existing.pop() {
                    break;
                }
            }
            Err(e) => {
                return Err(Error::io(format!(
                    "cannot inspect path {}: {e}",
                    existing.display()
                )));
            }
        }
    }
    let base = if let Some(meta) = existing_meta {
        match fs::canonicalize(&existing) {
            Ok(canon) => canon,
            Err(e) if e.kind() == io::ErrorKind::NotFound && meta.file_type().is_symlink() => {
                return Err(Error::new(
                    ErrorCode::BackupDestinationNotAllowed,
                    format!(
                        "Backup path {} traverses a dangling symbolic link and will not be followed",
                        existing.display()
                    ),
                ));
            }
            Err(e) => {
                return Err(Error::io(format!(
                    "cannot canonicalize path {}: {e}",
                    existing.display()
                )));
            }
        }
    } else {
        existing
    };
    let mut result = base;
    for comp in suffix.into_iter().rev() {
        result.push(comp);
    }
    Ok(lexical_normalize(&result))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    out
}

fn resolve_and_check_local_path(raw: &Path, allowed_roots: &[PathBuf]) -> Result<PathBuf> {
    if raw.as_os_str().is_empty() {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            "Backup path must not be empty",
        ));
    }
    if raw.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!(
                "Backup path {} must not contain '..' path traversal segments",
                raw.display()
            ),
        ));
    }
    let resolved = resolve_canonical_existing_or_ancestor(raw)?;
    if allowed_roots.iter().any(|root| resolved.starts_with(root)) {
        Ok(resolved)
    } else {
        Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!(
                "Backup path {} is outside configured <backups><allowed_path> / <allowed_disk>",
                raw.display()
            ),
        ))
    }
}

fn normalize_subpath(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty()
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Invalid backup subpath {raw:?}"),
        ));
    }
    Ok(trimmed.to_owned())
}

fn join_remote_prefix(base: &str, rel: &str) -> String {
    let b = base.trim_matches('/');
    let r = rel.trim_matches('/');
    match (b.is_empty(), r.is_empty()) {
        (true, true) => String::new(),
        (true, false) => r.to_owned(),
        (false, true) => b.to_owned(),
        (false, false) => format!("{b}/{r}"),
    }
}

/** Reject backup prefixes that collide with any live S3/R2 object disk namespace. */
fn check_live_object_disk_overlap(
    disks: &[DiskConfig],
    dest_bucket_root: &str,
    dest_prefix: &str,
) -> Result<()> {
    for disk in disks {
        let (disk_bucket_root, live_prefix) = match &disk.kind {
            DiskKind::S3(s3) => {
                let id = s3.bucket_identity();
                let p = s3.common.normalized_prefix();
                (strip_identity_prefix(&id, p), p)
            }
            DiskKind::R2(r2) => {
                let id = r2.bucket_identity();
                let p = r2.common.normalized_prefix();
                (strip_identity_prefix(&id, p), p)
            }
            DiskKind::Local { .. } => continue,
        };
        if disk_bucket_root == dest_bucket_root
            && prefixes_overlap_live_namespace(live_prefix, dest_prefix)
        {
            return Err(Error::new(
                ErrorCode::BackupDestinationNotAllowed,
                format!(
                    "Backup prefix {dest_prefix:?} overlaps live object storage disk '{}' namespace",
                    disk.name
                ),
            ));
        }
    }
    Ok(())
}

/** Strip a `/prefix` suffix from a canonical `bucket_identity` to get `bucket_root_identity`. */
pub(crate) fn strip_identity_prefix(bucket_identity: &str, prefix: &str) -> String {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        bucket_identity.to_owned()
    } else {
        bucket_identity
            .strip_suffix(&format!("/{trimmed}"))
            .unwrap_or(bucket_identity)
            .to_owned()
    }
}

/**
 * Extract `bucket_root_identity` from a `RemoteBlobRef::bucket_identity` which may carry a
 * `/prefix` suffix (e.g. `s3:aws:us-east-1:my-bucket/live`).
 */
pub(crate) fn remote_blob_bucket_root(bucket_identity: &str, remote_key: &str) -> String {
    // `bucket_identity` format is `<scheme>:<ep>:<region>:<bucket>[/<prefix>]` (for S3) or
    // `<scheme>:<ep>:<bucket>[/<prefix>]` (for R2), where `remote_key` starts with `<prefix>/blobs/...`
    // or `blobs/...`.
    if let Some((prefix_part, _)) = remote_key.split_once("/blobs/") {
        return strip_identity_prefix(bucket_identity, prefix_part);
    }
    bucket_identity.to_owned()
}

/** Parse an inline `S3(...)` or `R2(...)` URL into [`InlineConnectionParams`] and key prefix. */
fn parse_inline_backup_url(
    kind: ObjectStoreKind,
    raw_url: &str,
    access_key: Option<&str>,
    secret_key: Option<&str>,
    session_token: Option<&str>,
) -> Result<(InlineConnectionParams, String)> {
    let (scheme, rest) = raw_url.split_once("://").ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid object backup URL {raw_url:?}"),
        )
    })?;
    let scheme_lower = scheme.to_ascii_lowercase();

    let bucket: String;
    let prefix: String;
    let mut region = "us-east-1".to_owned();
    let mut endpoint: Option<String> = None;
    let mut force_path_style = false;
    let mut account_id = String::new();
    let mut jurisdiction = R2Jurisdiction::Default;
    let allow_http = scheme_lower == "http";

    match (kind, scheme_lower.as_str()) {
        (ObjectStoreKind::S3, "s3") | (ObjectStoreKind::R2, "r2") => {
            let (b, k) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Object backup URL {raw_url:?} must include both bucket and prefix"),
                )
            })?;
            bucket = b.to_owned();
            prefix = k.trim_matches('/').to_owned();
            if kind == ObjectStoreKind::R2 {
                region = "auto".to_owned();
                force_path_style = true;
            }
        }
        (ObjectStoreKind::S3, "http" | "https") => {
            let (authority, path) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Object backup URL {raw_url:?} is missing a prefix path"),
                )
            })?;
            let host = authority.split(':').next().unwrap_or(authority);
            if let Some(host_prefix) = host.strip_suffix(".amazonaws.com") {
                if let Some((b, s3_part)) = host_prefix.split_once(".s3.") {
                    bucket = b.to_owned();
                    if !s3_part.is_empty() {
                        region = s3_part.to_owned();
                    }
                    prefix = path.trim_matches('/').to_owned();
                } else if let Some(b) = host_prefix.strip_suffix(".s3") {
                    bucket = b.to_owned();
                    prefix = path.trim_matches('/').to_owned();
                } else if let Some(reg) = host_prefix.strip_prefix("s3.") {
                    let (b, k) = path
                        .trim_start_matches('/')
                        .split_once('/')
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::InvalidArgument,
                                format!(
                                    "Path-style S3 backup URL {raw_url:?} must include /<bucket>/<prefix>"
                                ),
                            )
                        })?;
                    bucket = b.to_owned();
                    prefix = k.trim_matches('/').to_owned();
                    if !reg.is_empty() {
                        region = reg.to_owned();
                    }
                    force_path_style = true;
                } else {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("Unrecognized AWS S3 host in backup URL {raw_url:?}"),
                    ));
                }
            } else {
                let (b, k) = path
                    .trim_start_matches('/')
                    .split_once('/')
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "Custom S3 backup URL {raw_url:?} must include /<bucket>/<prefix>"
                            ),
                        )
                    })?;
                bucket = b.to_owned();
                prefix = k.trim_matches('/').to_owned();
                endpoint = Some(format!("{scheme_lower}://{authority}"));
                force_path_style = true;
            }
        }
        (ObjectStoreKind::R2, "http" | "https") => {
            let (authority, path) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("R2 backup URL {raw_url:?} must include /<bucket>/<prefix>"),
                )
            })?;
            let (b, k) = path
                .trim_start_matches('/')
                .split_once('/')
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!("R2 backup URL {raw_url:?} must include /<bucket>/<prefix>"),
                    )
                })?;
            bucket = b.to_owned();
            prefix = k.trim_matches('/').to_owned();
            region = "auto".to_owned();
            force_path_style = true;
            if let Some(sub) = authority.strip_suffix(".r2.cloudflarestorage.com") {
                if let Some(acct) = sub.strip_suffix(".eu") {
                    account_id = acct.to_owned();
                    jurisdiction = R2Jurisdiction::Eu;
                } else if let Some(acct) = sub.strip_suffix(".fedramp") {
                    account_id = acct.to_owned();
                    jurisdiction = R2Jurisdiction::FedRamp;
                } else {
                    account_id = sub.to_owned();
                }
            } else {
                endpoint = Some(format!("{scheme_lower}://{authority}"));
            }
        }
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Unsupported URL scheme '{scheme}://' for {} backup destination",
                    kind.as_str()
                ),
            ));
        }
    }

    if bucket.trim().is_empty() || prefix.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::BackupDestinationNotAllowed,
            format!("Object backup URL {raw_url:?} must include a non-empty bucket and prefix"),
        ));
    }

    let nosign = access_key.is_none() && secret_key.is_none();
    let params = InlineConnectionParams {
        kind,
        bucket,
        region,
        endpoint,
        force_path_style,
        allow_http,
        account_id,
        jurisdiction,
        access_key_id: access_key.map(ToOwned::to_owned),
        secret_access_key: secret_key.map(ToOwned::to_owned),
        session_token: session_token.map(ToOwned::to_owned),
        nosign,
        request_timeout_ms: DEFAULT_OBJECT_REQUEST_TIMEOUT_MS,
        max_retries: DEFAULT_OBJECT_MAX_RETRIES,
        multipart_chunk_size: DEFAULT_MULTIPART_CHUNK_SIZE,
        max_concurrency: DEFAULT_OBJECT_MAX_CONCURRENCY,
    };
    Ok((params, prefix))
}
