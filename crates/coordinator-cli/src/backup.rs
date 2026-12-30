/*!
 * Consistent offline backups and physical point-in-time restore over per-database
 * `<db>-head.cdb` / `<db>-data-N.cdb` container files and S3 / Cloudflare R2 object storage disks.
 *
 * Object storage disks are always backed up durably (never as bare pointers into live prefixes
 * that background compaction or remote GC could later delete):
 *
 * - **Local self-contained mode (default):** downloads every live referenced blob into
 *   `<backup>/disks/<disk>/blobs/<2hex>/<uuid>.blob` with CRC32C verification (optionally
 *   hard-linking unchanged blobs from `--base-backup`).
 * - **Remote server-side copy mode (`--remote-prefix`):** copies live referenced blobs inside the
 *   same S3/R2 bucket into an isolated `<prefix>/<disk>/blobs/...` namespace using native
 *   server-side `CopyObject` without transferring bytes through the CoordinatorDB host.
 * - **Cross-bucket remote mode (`--remote-connection`):** copies live referenced blobs into a
 *   named `<connection>` from `config.xml` (using `CopyObject` when sharing a bucket or
 *   bounded-memory streaming with CRC32C verification across buckets).
 */

use crate::{CliResult, config, server};
use coordinator::{EngineConfig, Error, ErrorCode};
use coordinator_files::{
    DatabaseDir, DiskConfig, DiskKind, DiskRegistry, FileStore, ObjectConnectionConfig,
    PRIMARY_DB_FILE, StorageConfig, is_container_file_name,
};
use coordinator_object_store::{
    ObjectBackend, ObjectBackupStorageKind, ObjectBackupSummary, ObjectBackupTarget,
    ObjectBaseBackup, ObjectRestoreSource, backup_object_disk, normalize_remote_prefix,
    open_connection_backend, open_object_backend, restore_object_disk,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const FORMAT_V3: &str = "CDBBACKUP3";
const LEGACY_FORMAT_V2: &str = "CDBBACKUP2";

/** Options controlling object-storage placement and incremental deduplication during `backup`. */
#[derive(Debug, Default, Clone)]
pub(crate) struct BackupOptions {
    /** Isolated remote prefix for server-side S3/R2 backup blobs (`<prefix>/<disk>/blobs/...`). */
    pub remote_prefix: Option<String>,
    /** Named S3/R2 `<connection>` from `config.xml` for cross-bucket backups. */
    pub remote_connection: Option<String>,
    /** Previous `CDBBACKUP3` backup directory for incremental object-blob reuse. */
    pub base_backup: Option<PathBuf>,
}

/** Options controlling object-storage source/target resolution during `restore`. */
#[derive(Debug, Default, Clone)]
pub(crate) struct RestoreOptions {
    /** Optional target prefix override (`<prefix>/<disk>`) for restored object storage disks. */
    pub remote_prefix: Option<String>,
    /** Optional named S3/R2 `<connection>` holding remote backup blobs when restoring across buckets. */
    pub remote_connection: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackupManifest {
    format: String,
    timestamp_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_backup: Option<String>,
    disks: Vec<BackupDiskEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum BackupDiskEntry {
    Local {
        name: String,
    },
    ObjectStorage {
        name: String,
        blob_storage: ObjectBackupStorageKind,
        source_bucket_root: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        remote_bucket_root: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        remote_prefix: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        remote_connection: Option<String>,
        blob_count: usize,
        blob_bytes: u64,
        reused_blobs: usize,
        copied_blobs: usize,
    },
}

/**
 * Write a consistent offline base backup: checkpoint and copy every local `.cdb` container file,
 * and back up every S3 / R2 object storage disk durably according to `options`.
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` if `destination` already exists or a remote prefix is invalid/unsafe,
 * `CONFIGURATION_ERROR` if remote options do not match configured disks/connections,
 * `OBJECT_STORAGE_ERROR` / `CHECKSUM_DOESNT_MATCH` on remote blob failures, or `IO_ERROR` on
 * local filesystem errors. Any partial local directory and newly created remote backup blobs are
 * cleaned up automatically on failure.
 */
pub(crate) fn backup(
    database: &Path,
    destination: &Path,
    storage: &StorageConfig,
    options: &BackupOptions,
) -> CliResult<()> {
    if destination.exists() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "backup destination {} already exists",
                destination.display()
            ),
        ));
    }
    storage.validate()?;

    let has_object_disks = storage
        .disks
        .iter()
        .any(|d| matches!(d.kind, DiskKind::S3(_) | DiskKind::R2(_)));
    if (options.remote_prefix.is_some() || options.remote_connection.is_some()) && !has_object_disks
    {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            "--remote-prefix and --remote-connection require at least one S3 or R2 disk in --config",
        ));
    }

    let normalized_remote_prefix = options
        .remote_prefix
        .as_deref()
        .map(normalize_remote_prefix)
        .transpose()?;

    let remote_conn = match options.remote_connection.as_deref() {
        Some(name) => {
            let conn = find_connection(storage, name)?;
            if conn.common().read_only {
                return Err(Error::new(
                    ErrorCode::ObjectStorageReadOnly,
                    format!("backup target connection '{name}' is configured as read_only"),
                ));
            }
            let backend = open_connection_backend(conn, None)?;
            Some((name.to_string(), backend))
        }
        None => None,
    };

    let base_manifest = match options.base_backup.as_deref() {
        Some(base_dir) => Some((base_dir.to_path_buf(), read_manifest(base_dir)?)),
        None => None,
    };

    // Acquire the exclusive lock on `system-head.cdb` and checkpoint all local `.cdb` containers.
    // Object disks are inspected read-only via `ObjectBackend` + `ObjectMetadataSnapshot` without
    // starting background GC threads or mutating live remote metadata.
    let (owner, extra_containers) = open_local_containers(database, storage)?;
    owner.flush_and_checkpoint()?;
    for container in &extra_containers {
        container.flush_and_checkpoint()?;
    }

    std::fs::create_dir(destination)?;
    let mut created_remote_batches: Vec<(Arc<ObjectBackend>, Vec<String>)> = Vec::new();
    let result = (|| -> CliResult<(u64, usize, usize, usize)> {
        let mut disk_entries = Vec::new();
        let mut total_blobs = 0usize;
        let mut total_reused = 0usize;
        let mut total_copied = 0usize;

        copy_segments(database, &destination.join("disks").join("default"))?;
        disk_entries.push(BackupDiskEntry::Local {
            name: "default".to_string(),
        });

        for disk in &storage.disks {
            let disk_dest = destination.join("disks").join(&disk.name);
            match &disk.kind {
                DiskKind::Local { path } => {
                    copy_segments(path, &disk_dest)?;
                    disk_entries.push(BackupDiskEntry::Local {
                        name: disk.name.clone(),
                    });
                }
                DiskKind::S3(_) | DiskKind::R2(_) => {
                    let common = disk
                        .object_common()
                        .expect("object disk has ObjectStorageCommon");
                    let source_backend = open_object_backend(disk, None)?;

                    let base_disk_dir = base_manifest
                        .as_ref()
                        .map(|(dir, _)| dir.join("disks").join(&disk.name));
                    let base_backup = find_object_base_backup(
                        base_manifest.as_ref().map(|(_, m)| m),
                        base_disk_dir.as_deref(),
                        &disk.name,
                    );

                    let summary: ObjectBackupSummary =
                        if let Some((conn_name, conn_backend)) = &remote_conn {
                            let target_prefix = combine_remote_disk_prefix(
                                conn_backend.prefix(),
                                normalized_remote_prefix.as_deref(),
                                &disk.name,
                            )?;
                            backup_object_disk(
                                &common.metadata_path,
                                &source_backend,
                                common.remote_metadata_sync,
                                &disk_dest,
                                ObjectBackupTarget::Remote {
                                    target_backend: conn_backend,
                                    target_prefix: &target_prefix,
                                    target_connection: Some(conn_name.as_str()),
                                },
                                base_backup,
                            )?
                        } else if let Some(prefix) = normalized_remote_prefix.as_deref() {
                            let target_prefix = format!("{prefix}/{}", disk.name);
                            backup_object_disk(
                                &common.metadata_path,
                                &source_backend,
                                common.remote_metadata_sync,
                                &disk_dest,
                                ObjectBackupTarget::Remote {
                                    target_backend: &source_backend,
                                    target_prefix: &target_prefix,
                                    target_connection: None,
                                },
                                base_backup,
                            )?
                        } else {
                            backup_object_disk(
                                &common.metadata_path,
                                &source_backend,
                                common.remote_metadata_sync,
                                &disk_dest,
                                ObjectBackupTarget::Local,
                                base_backup,
                            )?
                        };

                    if !summary.newly_created_remote_keys.is_empty() {
                        let cleanup_backend = remote_conn
                            .as_ref()
                            .map(|(_, b)| Arc::clone(b))
                            .unwrap_or_else(|| Arc::clone(&source_backend));
                        created_remote_batches
                            .push((cleanup_backend, summary.newly_created_remote_keys.clone()));
                    }

                    total_blobs += summary.blob_count;
                    total_reused += summary.reused_blobs;
                    total_copied += summary.copied_blobs;
                    disk_entries.push(BackupDiskEntry::ObjectStorage {
                        name: disk.name.clone(),
                        blob_storage: summary.blob_storage,
                        source_bucket_root: summary.source_bucket_root,
                        remote_bucket_root: summary.remote_bucket_root,
                        remote_prefix: summary.remote_prefix,
                        remote_connection: summary.remote_connection,
                        blob_count: summary.blob_count,
                        blob_bytes: summary.blob_bytes,
                        reused_blobs: summary.reused_blobs,
                        copied_blobs: summary.copied_blobs,
                    });
                }
            }
        }

        let timestamp = now_ns();
        let manifest = BackupManifest {
            format: FORMAT_V3.to_string(),
            timestamp_ns: timestamp,
            base_backup: options
                .base_backup
                .as_ref()
                .map(|p| p.display().to_string()),
            disks: disk_entries,
        };
        write_manifest(&destination.join("manifest"), &manifest)?;
        Ok((timestamp, total_blobs, total_reused, total_copied))
    })();

    drop(extra_containers);
    drop(owner);

    match result {
        Ok((timestamp, total_blobs, total_reused, total_copied)) => {
            if has_object_disks {
                println!(
                    "Backup created at {timestamp}: {} ({total_blobs} object blob(s): {total_copied} copied, {total_reused} reused)",
                    destination.display()
                );
            } else {
                println!("Backup created at {timestamp}: {}", destination.display());
            }
            Ok(())
        }
        Err(error) => {
            let _ = std::fs::remove_dir_all(destination);
            for (backend, keys) in created_remote_batches {
                let _ = backend.delete_batch(&keys);
            }
            Err(error)
        }
    }
}

/**
 * Restore a `CDBBACKUP3` base image (local containers and durable object-storage blobs),
 * replay optional committed PITR groups up to `at_ns`, and validate recovery.
 *
 * # Errors
 *
 * Returns `FORMAT_ERROR` on unknown or legacy manifests, `INVALID_ARGUMENT` if `at_ns` precedes
 * the backup or `database` already contains `system-head.cdb`, `CONFIGURATION_ERROR` if configured
 * disks/connections do not match the backup, `CHECKSUM_DOESNT_MATCH` on corrupt backup blobs,
 * or `OBJECT_STORAGE_ERROR` / `IO_ERROR` on transfer failures.
 */
pub(crate) fn restore(
    backup: &Path,
    database: &Path,
    journal: Option<&Path>,
    at_ns: Option<u64>,
    mut storage: StorageConfig,
    options: &RestoreOptions,
) -> CliResult<()> {
    let manifest = read_manifest(backup)?;
    let base_ns = manifest.timestamp_ns;
    let at_ns = at_ns.unwrap_or_else(now_ns);
    if at_ns < base_ns {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "restore time must not precede the base backup",
        ));
    }
    if database.join(PRIMARY_DB_FILE).exists() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "restore destination {} already contains a database",
                database.display()
            ),
        ));
    }

    let prefix_override = options
        .remote_prefix
        .as_deref()
        .map(normalize_remote_prefix)
        .transpose()?;

    if let Some(prefix) = prefix_override.as_deref() {
        for disk in &mut storage.disks {
            match &mut disk.kind {
                DiskKind::S3(s3) => s3.common.prefix = format!("{prefix}/{}", disk.name),
                DiskKind::R2(r2) => r2.common.prefix = format!("{prefix}/{}", disk.name),
                DiskKind::Local { .. } => {}
            }
        }
    }
    storage.validate()?;

    // Pre-validate every disk entry in the manifest before creating destination files.
    for entry in &manifest.disks {
        match entry {
            BackupDiskEntry::Local { name } if name == "default" => {}
            BackupDiskEntry::Local { name } => {
                let cfg = find_disk(&storage, name)?;
                if !matches!(cfg.kind, DiskKind::Local { .. }) {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!(
                            "backup disk '{name}' is local, but restore configuration defines it as object storage"
                        ),
                    ));
                }
            }
            BackupDiskEntry::ObjectStorage { name, .. } => {
                let cfg = find_disk(&storage, name)?;
                if !matches!(cfg.kind, DiskKind::S3(_) | DiskKind::R2(_)) {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!(
                            "backup disk '{name}' is object storage, but restore configuration defines it as local"
                        ),
                    ));
                }
            }
        }
    }

    let created_database_dir = !database.exists();
    let pre_existing_entries: HashSet<OsString> = if created_database_dir {
        HashSet::new()
    } else {
        std::fs::read_dir(database)?
            .map(|entry| entry.map(|e| e.file_name()))
            .collect::<std::io::Result<HashSet<_>>>()?
    };
    std::fs::create_dir_all(database)?;
    let restore_outcome = (|| -> CliResult<(u64, usize, usize, usize, bool)> {
        for disk in &mut storage.disks {
            match &mut disk.kind {
                DiskKind::Local { path } => {
                    *path = database.join("disks").join(&disk.name);
                    std::fs::create_dir_all(path)?;
                }
                DiskKind::S3(s3) => {
                    s3.common.metadata_path = database.join("disks").join(&disk.name);
                    std::fs::create_dir_all(&s3.common.metadata_path)?;
                }
                DiskKind::R2(r2) => {
                    r2.common.metadata_path = database.join("disks").join(&disk.name);
                    std::fs::create_dir_all(&r2.common.metadata_path)?;
                }
            }
        }

        let mut total_restored_blobs = 0usize;
        let mut total_native_copied = 0usize;
        let mut total_skipped_blobs = 0usize;
        let mut had_object_disks = false;

        // Copy local segment files and restore object-storage blobs + clean metadata checkpoints
        // before opening `DatabaseDir` so the container loads the restored image.
        for entry in &manifest.disks {
            match entry {
                BackupDiskEntry::Local { name } if name == "default" => {
                    copy_segments(&backup.join("disks").join(name), database)?;
                }
                BackupDiskEntry::Local { name } => {
                    let cfg = find_disk(&storage, name)?;
                    if let DiskKind::Local { path } = &cfg.kind {
                        copy_segments(&backup.join("disks").join(name), path)?;
                    }
                }
                BackupDiskEntry::ObjectStorage {
                    name,
                    blob_storage,
                    remote_bucket_root,
                    remote_connection,
                    ..
                } => {
                    had_object_disks = true;
                    let cfg = find_disk(&storage, name)?;
                    let common = cfg.object_common().expect("validated object storage disk");
                    let target_backend = open_object_backend(cfg, None)?;
                    let disk_backup_dir = backup.join("disks").join(name);

                    let summary = match blob_storage {
                        ObjectBackupStorageKind::Local => restore_object_disk(
                            &disk_backup_dir,
                            &common.metadata_path,
                            &target_backend,
                            ObjectRestoreSource::Local,
                        )?,
                        ObjectBackupStorageKind::RemoteSameBucket => {
                            let backup_root = remote_bucket_root.as_deref().unwrap_or_default();
                            if let Some(conn_name) = options.remote_connection.as_deref() {
                                let conn = find_connection(&storage, conn_name)?;
                                let source_backend = open_connection_backend(conn, None)?;
                                restore_object_disk(
                                    &disk_backup_dir,
                                    &common.metadata_path,
                                    &target_backend,
                                    ObjectRestoreSource::Remote {
                                        source_backend: &source_backend,
                                        backup_bucket_root: backup_root,
                                    },
                                )?
                            } else {
                                restore_object_disk(
                                    &disk_backup_dir,
                                    &common.metadata_path,
                                    &target_backend,
                                    ObjectRestoreSource::Remote {
                                        source_backend: &target_backend,
                                        backup_bucket_root: backup_root,
                                    },
                                )?
                            }
                        }
                        ObjectBackupStorageKind::RemoteConnection => {
                            let backup_root = remote_bucket_root.as_deref().unwrap_or_default();
                            let conn_name = options
                                .remote_connection
                                .as_deref()
                                .or(remote_connection.as_deref())
                                .ok_or_else(|| {
                                    Error::new(
                                        ErrorCode::ConfigurationError,
                                        format!(
                                            "backup disk '{name}' stored blobs in a remote connection; pass --remote-connection NAME"
                                        ),
                                    )
                                })?;
                            let conn = find_connection(&storage, conn_name)?;
                            let source_backend = open_connection_backend(conn, None)?;
                            restore_object_disk(
                                &disk_backup_dir,
                                &common.metadata_path,
                                &target_backend,
                                ObjectRestoreSource::Remote {
                                    source_backend: &source_backend,
                                    backup_bucket_root: backup_root,
                                },
                            )?
                        }
                    };
                    total_restored_blobs += summary.restored_blobs;
                    total_native_copied += summary.native_copied_blobs;
                    total_skipped_blobs += summary.skipped_existing_blobs;
                }
            }
        }

        let journal_path = journal
            .map(Path::to_path_buf)
            .unwrap_or_else(|| backup.join("recovery"));
        let applied = if journal_path.join("groups").is_dir() {
            let mut replay_storage = storage.clone();
            disable_remote_metadata_sync(&mut replay_storage);
            let (owner, extra_containers, files) = open_store(database, &replay_storage)?;
            let applied =
                coordinator_files::restore_groups(&*files, &journal_path, base_ns, at_ns)?;
            if applied > 0 {
                owner.flush_and_checkpoint()?;
                for container in &extra_containers {
                    container.flush_and_checkpoint()?;
                }
            }
            drop(files);
            drop(extra_containers);
            drop(owner);
            applied
        } else {
            0
        };

        // Verify recovery by opening the restored database once without mutating remote `_meta/`.
        let mut verify_storage = storage.clone();
        disable_remote_metadata_sync(&mut verify_storage);
        let config = EngineConfig {
            storage: verify_storage,
            ..EngineConfig::default()
        };
        let engine = coordinator::Connection::open_with_config(database, config)?;
        drop(engine);

        Ok((
            applied,
            total_restored_blobs,
            total_native_copied,
            total_skipped_blobs,
            had_object_disks,
        ))
    })();

    let (applied, total_restored_blobs, total_native_copied, total_skipped_blobs, had_object_disks) =
        match restore_outcome {
            Ok(summary) => summary,
            Err(error) => {
                if created_database_dir {
                    let _ = std::fs::remove_dir_all(database);
                } else {
                    cleanup_new_entries(database, &pre_existing_entries);
                }
                return Err(error);
            }
        };

    if had_object_disks {
        if let Some(prefix) = prefix_override.as_deref() {
            println!(
                "Restored at {at_ns} with {applied} committed groups ({total_restored_blobs} object blob(s) restored, {total_native_copied} native-copied, {total_skipped_blobs} already present; remote prefix override: {prefix}/<disk>): {}",
                database.display()
            );
        } else {
            println!(
                "Restored at {at_ns} with {applied} committed groups ({total_restored_blobs} object blob(s) restored, {total_native_copied} native-copied, {total_skipped_blobs} already present): {}",
                database.display()
            );
        }
    } else {
        println!(
            "Restored at {at_ns} with {applied} committed groups: {}",
            database.display()
        );
    }
    Ok(())
}

/** Remove only entries created inside a pre-existing restore target directory on failure. */
fn cleanup_new_entries(dir: &Path, pre_existing: &HashSet<OsString>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if pre_existing.contains(&entry.file_name()) {
            continue;
        }
        let path = entry.path();
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            let _ = std::fs::remove_dir_all(path);
        } else {
            let _ = std::fs::remove_file(path);
        }
    }
}

type OpenedStore = (Arc<DatabaseDir>, Vec<Arc<DatabaseDir>>, Arc<dyn FileStore>);

/** Open only the local database containers (acquiring exclusive locks without spawning object GC). */
fn open_local_containers(
    database: &Path,
    storage: &StorageConfig,
) -> CliResult<(Arc<DatabaseDir>, Vec<Arc<DatabaseDir>>)> {
    let owner = Arc::new(DatabaseDir::open(database)?);
    let mut extra_containers = Vec::new();
    for disk in &storage.disks {
        if let DiskKind::Local { path } = &disk.kind {
            std::fs::create_dir_all(path)?;
            extra_containers.push(Arc::new(DatabaseDir::open(path)?));
        }
    }
    Ok((owner, extra_containers))
}

/** Open one locked database directory and its full configured disk registry (used for PITR replay). */
fn open_store(database: &Path, storage: &StorageConfig) -> CliResult<OpenedStore> {
    storage.validate()?;
    let owner = Arc::new(DatabaseDir::open(database)?);
    let mut additional = std::collections::BTreeMap::new();
    let mut disk_paths = std::collections::BTreeMap::new();
    let mut extra_containers = Vec::new();
    for disk in &storage.disks {
        match &disk.kind {
            DiskKind::Local { path } => {
                std::fs::create_dir_all(path)?;
                disk_paths.insert(disk.name.clone(), path.clone());
                let dir = Arc::new(DatabaseDir::open(path)?);
                extra_containers.push(Arc::clone(&dir));
                additional.insert(disk.name.clone(), dir as Arc<dyn FileStore>);
            }
            DiskKind::S3(_) | DiskKind::R2(_) => {
                let obj_store = coordinator_object_store::open_object_disk(
                    disk,
                    Arc::clone(owner.snapshots()),
                    Arc::clone(owner.caches()),
                    None,
                )?;
                additional.insert(disk.name.clone(), obj_store as Arc<dyn FileStore>);
            }
        }
    }
    let files = DiskRegistry::new(owner.clone() as Arc<dyn FileStore>, additional)?
        .with_disk_paths(database.to_path_buf(), disk_paths)
        .with_volumes(storage.volumes())?
        .with_volume_thresholds(storage.volume_thresholds())
        .with_policies(storage.policies())?;
    Ok((owner, extra_containers, Arc::new(files)))
}

fn disable_remote_metadata_sync(storage: &mut StorageConfig) {
    for disk in &mut storage.disks {
        match &mut disk.kind {
            DiskKind::S3(s3) => s3.common.remote_metadata_sync = false,
            DiskKind::R2(r2) => r2.common.remote_metadata_sync = false,
            DiskKind::Local { .. } => {}
        }
    }
}

fn find_disk<'a>(storage: &'a StorageConfig, name: &str) -> CliResult<&'a DiskConfig> {
    storage
        .disks
        .iter()
        .find(|d| d.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("restore configuration has no disk {name}"),
            )
        })
}

fn find_connection<'a>(
    storage: &'a StorageConfig,
    name: &str,
) -> CliResult<&'a ObjectConnectionConfig> {
    storage
        .connections
        .iter()
        .find(|c| c.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("configuration has no <connection> named {name:?}"),
            )
        })
}

fn combine_remote_disk_prefix(
    conn_prefix: &str,
    cli_prefix: Option<&str>,
    disk_name: &str,
) -> CliResult<String> {
    let conn_trimmed = conn_prefix.trim_matches('/');
    let base = match (conn_trimmed.is_empty(), cli_prefix) {
        (true, None) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "--remote-connection requires --remote-prefix when the connection has no <prefix>",
            ));
        }
        (true, Some(cli)) => cli.to_string(),
        (false, None) => conn_trimmed.to_string(),
        (false, Some(cli)) => format!("{conn_trimmed}/{cli}"),
    };
    normalize_remote_prefix(&format!("{base}/{disk_name}"))
}

fn find_object_base_backup<'a>(
    base_manifest: Option<&'a BackupManifest>,
    base_disk_dir: Option<&'a Path>,
    disk_name: &str,
) -> Option<ObjectBaseBackup<'a>> {
    let manifest = base_manifest?;
    let disk_dir = base_disk_dir?;
    manifest.disks.iter().find_map(|entry| match entry {
        BackupDiskEntry::ObjectStorage {
            name,
            blob_storage: ObjectBackupStorageKind::Local,
            ..
        } if name == disk_name => Some(ObjectBaseBackup::Local { disk_dir }),
        BackupDiskEntry::ObjectStorage {
            name,
            blob_storage:
                ObjectBackupStorageKind::RemoteSameBucket
                | ObjectBackupStorageKind::RemoteConnection,
            remote_bucket_root: Some(bucket_root),
            ..
        } if name == disk_name => Some(ObjectBaseBackup::Remote {
            disk_dir,
            bucket_root: bucket_root.as_str(),
        }),
        _ => None,
    })
}

fn write_manifest(path: &Path, manifest: &BackupManifest) -> CliResult<()> {
    let json = serde_json::to_string_pretty(manifest)
        .map_err(|err| Error::internal(format!("failed serializing backup manifest: {err}")))?;
    let mut file = std::fs::File::create_new(path)?;
    std::io::Write::write_all(&mut file, json.as_bytes())?;
    std::io::Write::write_all(&mut file, b"\n")?;
    file.sync_all()?;
    Ok(())
}

fn read_manifest(backup: &Path) -> CliResult<BackupManifest> {
    let path = backup.join("manifest");
    let raw = std::fs::read_to_string(&path).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!("cannot read backup manifest {}: {err}", path.display()),
        )
    })?;
    if raw.starts_with(LEGACY_FORMAT_V2) {
        return Err(Error::new(
            ErrorCode::FormatError,
            "backup manifest uses unsupported legacy format CDBBACKUP2; create a fresh backup with the current coordinatordb",
        ));
    }
    let manifest: BackupManifest = serde_json::from_str(&raw).map_err(|err| {
        Error::new(
            ErrorCode::FormatError,
            format!(
                "backup manifest {} has an unknown format: {err}",
                path.display()
            ),
        )
    })?;
    if manifest.format != FORMAT_V3 {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!(
                "backup manifest has unsupported format {:?} (expected {FORMAT_V3:?})",
                manifest.format
            ),
        ));
    }
    Ok(manifest)
}

/** Copy every `<db>-head.cdb` and `<db>-data-N.cdb` file from `source` to `destination`. */
fn copy_segments(source: &Path, destination: &Path) -> CliResult<()> {
    if !source.exists() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("backup source {} does not exist", source.display()),
        ));
    }
    std::fs::create_dir_all(destination)?;
    let mut copied = 0usize;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        if !is_container_file_name(&name) {
            continue;
        }
        let source_path = entry.path();
        let metadata = std::fs::symlink_metadata(&source_path)?;
        if metadata.file_type().is_symlink() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "backup does not follow symbolic link {}",
                    source_path.display()
                ),
            ));
        }
        if metadata.is_file() {
            std::fs::copy(&source_path, destination.join(&name))?;
            copied += 1;
        }
    }
    if copied == 0 {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("no database segment files found in {}", source.display()),
        ));
    }
    Ok(())
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

/** Load an optional server configuration and select its storage policies. */
pub(crate) fn storage(path: Option<&Path>) -> CliResult<StorageConfig> {
    match path {
        Some(path) => Ok(config::load(path)?.storage.layout),
        None => Ok(StorageConfig::default()),
    }
}

/** Resolve a configured database directory, explicit command-line path, or binary directory. */
pub(crate) fn database(path: Option<PathBuf>, config: Option<&Path>) -> CliResult<PathBuf> {
    if let Some(path) = path {
        return Ok(path);
    }
    if let Some(config) = config
        && let Some(dir) = config::load(config)?.storage.data_dir
    {
        return Ok(dir);
    }
    server::default_database()
}

/** Parse Unix nanoseconds or an RFC 3339 timestamp for point-in-time restore. */
pub(crate) fn timestamp(value: &str) -> CliResult<u64> {
    if let Ok(timestamp) = value.parse::<u64>() {
        return Ok(timestamp);
    }
    let parsed = time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                "restore time must be Unix nanoseconds or RFC 3339",
            )
        })?;
    u64::try_from(parsed.unix_timestamp_nanos()).map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            "restore time must be after the Unix epoch",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_round_trip_and_legacy_v2_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = BackupManifest {
            format: FORMAT_V3.to_string(),
            timestamp_ns: 123_456_789,
            base_backup: Some("/backups/prev".to_string()),
            disks: vec![
                BackupDiskEntry::Local {
                    name: "default".to_string(),
                },
                BackupDiskEntry::ObjectStorage {
                    name: "r2_cold".to_string(),
                    blob_storage: ObjectBackupStorageKind::RemoteSameBucket,
                    source_bucket_root: "r2:https://acct.r2.cloudflarestorage.com:prod".to_string(),
                    remote_bucket_root: Some(
                        "r2:https://acct.r2.cloudflarestorage.com:prod".to_string(),
                    ),
                    remote_prefix: Some("backups/2026-12-19/r2_cold".to_string()),
                    remote_connection: None,
                    blob_count: 10,
                    blob_bytes: 4096,
                    reused_blobs: 7,
                    copied_blobs: 3,
                },
            ],
        };
        write_manifest(&dir.path().join("manifest"), &manifest).unwrap();
        let loaded = read_manifest(dir.path()).unwrap();
        assert_eq!(loaded.format, FORMAT_V3);
        assert_eq!(loaded.timestamp_ns, 123_456_789);
        assert_eq!(loaded.disks.len(), 2);

        let legacy_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            legacy_dir.path().join("manifest"),
            "CDBBACKUP2\n123456\ndefault\n",
        )
        .unwrap();
        let err = read_manifest(legacy_dir.path()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        assert!(err.message().contains("CDBBACKUP2"));
    }

    #[test]
    fn combine_remote_disk_prefix_enforces_non_empty_namespace() {
        assert_eq!(
            combine_remote_disk_prefix("", Some("daily/2026-12-19"), "r2_cold").unwrap(),
            "daily/2026-12-19/r2_cold"
        );
        assert_eq!(
            combine_remote_disk_prefix("dr-root/", Some("daily/2026-12-19"), "r2_cold").unwrap(),
            "dr-root/daily/2026-12-19/r2_cold"
        );
        assert_eq!(
            combine_remote_disk_prefix("dr-root/2026-12-19", None, "r2_cold").unwrap(),
            "dr-root/2026-12-19/r2_cold"
        );
        let err = combine_remote_disk_prefix("", None, "r2_cold").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn local_only_backup_and_restore_round_trip() {
        let root = tempfile::tempdir().unwrap();
        let src_db = root.path().join("src_db");
        let backup_dir = root.path().join("backup_1");
        let restored_db = root.path().join("restored_db");

        {
            let mut conn = coordinator::Connection::open(&src_db).unwrap();
            conn.execute(
                "CREATE TABLE items (id UInt64, name String) ENGINE = ColumnStore ORDER BY id",
            )
            .unwrap();
            conn.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')")
                .unwrap();
        }

        backup(
            &src_db,
            &backup_dir,
            &StorageConfig::default(),
            &BackupOptions::default(),
        )
        .unwrap();

        let manifest = read_manifest(&backup_dir).unwrap();
        assert_eq!(manifest.format, FORMAT_V3);
        assert_eq!(manifest.disks.len(), 1);

        restore(
            &backup_dir,
            &restored_db,
            None,
            None,
            StorageConfig::default(),
            &RestoreOptions::default(),
        )
        .unwrap();

        let mut conn = coordinator::Connection::open(&restored_db).unwrap();
        let result = conn.query("SELECT count() FROM items").unwrap();
        assert_eq!(result.rows.len(), 1);
    }

    #[test]
    fn failed_restore_into_existing_dir_cleans_up_partial_state() {
        let root = tempfile::tempdir().unwrap();
        let src_db = root.path().join("src_db");
        let backup_dir = root.path().join("backup_partial");
        let restored_db = root.path().join("existing_target");
        std::fs::create_dir_all(&restored_db).unwrap();
        let sentinel = restored_db.join("keep.txt");
        std::fs::write(&sentinel, b"preserve").unwrap();

        {
            let mut conn = coordinator::Connection::open(&src_db).unwrap();
            conn.execute("CREATE TABLE items (id UInt64) ENGINE = ColumnStore ORDER BY id")
                .unwrap();
            conn.execute("INSERT INTO items VALUES (1)").unwrap();
        }

        backup(
            &src_db,
            &backup_dir,
            &StorageConfig::default(),
            &BackupOptions::default(),
        )
        .unwrap();

        // Append a second disk entry whose backup subdirectory is missing so restore fails
        // AFTER copying `disks/default` (including `system-head.cdb`) into `restored_db`.
        let mut manifest = read_manifest(&backup_dir).unwrap();
        manifest.disks.push(BackupDiskEntry::Local {
            name: "cold".to_string(),
        });
        let manifest_path = backup_dir.join("manifest");
        std::fs::remove_file(&manifest_path).unwrap();
        write_manifest(&manifest_path, &manifest).unwrap();

        let storage = StorageConfig {
            disks: vec![DiskConfig::local("cold", root.path().join("unused_cold"))],
            ..StorageConfig::default()
        };

        let err = restore(
            &backup_dir,
            &restored_db,
            None,
            None,
            storage,
            &RestoreOptions::default(),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);
        assert!(!restored_db.join(PRIMARY_DB_FILE).exists());
        assert!(!restored_db.join("disks").exists());
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"preserve");
    }
}
