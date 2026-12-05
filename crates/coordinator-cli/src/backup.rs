/*! Consistent offline base backups and physical point-in-time restore. */

use crate::{CliResult, config};
use coordinator::{EngineConfig, Error, ErrorCode};
use coordinator_files::{DatabaseDir, DiskFiles, DiskRegistry, FileStore, StorageConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: &str = "CDBBACKUP1\n";

/** Write a consistent base image, never replacing an existing backup or copying obsolete journal groups. */
pub(crate) fn backup(
    database: &Path,
    destination: &Path,
    storage: &StorageConfig,
) -> CliResult<()> {
    if destination.exists() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("backup destination {} already exists", destination.display()),
        ));
    }
    let (_owner, files) = open_store(database, storage, false)?;
    std::fs::create_dir(destination)?;
    let result = (|| {
        let mut disks = Vec::new();
        for disk in files.disk_names() {
            let source = PathBuf::from(files.disk_path(&disk)?);
            copy_tree_filtered(&source, &destination.join("disks").join(&disk), true)?;
            disks.push(disk);
        }
        let timestamp = now_ns();
        let mut manifest = MAGIC.to_string();
        manifest.push_str(&format!("{timestamp}\n"));
        for disk in disks {
            manifest.push_str(&disk);
            manifest.push('\n');
        }
        let manifest_path = destination.join("manifest");
        let mut file = std::fs::File::create_new(manifest_path)?;
        std::io::Write::write_all(&mut file, manifest.as_bytes())?;
        file.sync_all()?;
        Ok(timestamp)
    })();
    match result {
        Ok(timestamp) => {
            println!("Backup created at {timestamp}: {}", destination.display());
            Ok(())
        }
        Err(error) => {
            let _ = std::fs::remove_dir_all(destination);
            Err(error)
        }
    }
}

/** Restore a base image, replay committed groups up to `at_ns`, and validate native recovery. */
pub(crate) fn restore(
    backup: &Path,
    database: &Path,
    journal: Option<&Path>,
    at_ns: Option<u64>,
    mut storage: StorageConfig,
) -> CliResult<()> {
    let manifest = std::fs::read_to_string(backup.join("manifest"))?;
    let mut lines = manifest.lines();
    if lines.next() != Some(MAGIC.trim_end()) {
        return Err(Error::new(
            ErrorCode::FormatError,
            "backup manifest has an unknown format",
        ));
    }
    let base_ns = lines
        .next()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| Error::new(ErrorCode::FormatError, "backup timestamp is invalid"))?;
    let at_ns = at_ns.unwrap_or_else(now_ns);
    if at_ns < base_ns {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "restore time must not precede the base backup",
        ));
    }
    let disks: Vec<&str> = lines.collect();
    if database.exists() && std::fs::read_dir(database)?.next().is_some() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("restore destination {} is not empty", database.display()),
        ));
    }
    for disk in &mut storage.disks {
        disk.path = database.join("disks").join(&disk.name);
    }
    let (_owner, files) = open_store(database, &storage, true)?;
    for disk in disks {
        if !files.disk_names().iter().any(|name| name == disk) {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                format!("restore configuration has no disk {disk}"),
            ));
        }
        let target = PathBuf::from(files.disk_path(disk)?);
        copy_tree_filtered(&backup.join("disks").join(disk), &target, false)?;
    }
    let journal = journal
        .map(Path::to_path_buf)
        .unwrap_or_else(|| backup.join("recovery"));
    let applied = coordinator_files::restore_groups(&*files, &journal, base_ns, at_ns)?;
    drop(files);
    let config = EngineConfig {
        storage,
        ..EngineConfig::default()
    };
    let engine = coordinator::Connection::open_with_config(database, config)?;
    drop(engine);
    println!("Restored at {at_ns} with {applied} committed groups: {}", database.display());
    Ok(())
}

/** Open one locked data directory and its configured disk registry. */
fn open_store(
    database: &Path,
    storage: &StorageConfig,
    restoring: bool,
) -> CliResult<(Arc<DatabaseDir>, Arc<dyn FileStore>)> {
    storage.validate()?;
    let owner = Arc::new(DatabaseDir::open(database)?);
    let mut additional = std::collections::BTreeMap::new();
    let mut disk_paths = std::collections::BTreeMap::new();
    for disk in &storage.disks {
        std::fs::create_dir_all(&disk.path)?;
        disk_paths.insert(disk.name.clone(), disk.path.clone());
        additional.insert(
            disk.name.clone(),
            Arc::new(DiskFiles::sharing(
                &disk.path,
                Arc::clone(owner.snapshots()),
                Arc::clone(owner.caches()),
            )) as Arc<dyn FileStore>,
        );
    }
    let files = DiskRegistry::new(owner.clone() as Arc<dyn FileStore>, additional)?
        .with_disk_paths(database.to_path_buf(), disk_paths)
        .with_volumes(storage.volumes())?
        .with_policies(storage.policies())?;
    let _ = restoring;
    Ok((owner, Arc::new(files)))
}

/** Copy a directory without following links; the base image excludes runtime and journal state. */
fn copy_tree_filtered(source: &Path, destination: &Path, base: bool) -> CliResult<()> {
    if !source.exists() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("backup source {} does not exist", source.display()),
        ));
    }
    std::fs::create_dir_all(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        if base && matches!(name.to_str(), Some("LOCK" | "tmp" | "recovery")) {
            continue;
        }
        let source_path = entry.path();
        let destination_path = destination.join(name);
        let metadata = std::fs::symlink_metadata(&source_path)?;
        if metadata.file_type().is_symlink() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("backup does not follow symbolic link {}", source_path.display()),
            ));
        }
        if metadata.is_dir() {
            copy_tree_filtered(&source_path, &destination_path, false)?;
        } else if metadata.is_file() {
            std::fs::copy(&source_path, &destination_path)?;
        }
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
        Some(path) => Ok(config::load(path)?.storage),
        None => Ok(StorageConfig::default()),
    }
}

/** Resolve a configured data directory or an explicit command-line path. */
pub(crate) fn database(path: Option<PathBuf>, config: Option<&Path>) -> CliResult<PathBuf> {
    if let Some(path) = path {
        return Ok(path);
    }
    if let Some(config) = config {
        return Ok(config::load(config)?
            .data_dir
            .unwrap_or_else(|| PathBuf::from("data")));
    }
    Ok(PathBuf::from("data"))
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
