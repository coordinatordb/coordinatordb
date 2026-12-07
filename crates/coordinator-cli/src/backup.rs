/*! Consistent offline base backups and physical point-in-time restore over segmented `data-N.cdb` files. */

use crate::{CliResult, config, server};
use coordinator::{EngineConfig, Error, ErrorCode};
use coordinator_files::{
    ContainerConfig, ContainerStore, DEFAULT_MAX_SEGMENT_SIZE, DatabaseDir, DiskRegistry,
    FileStore, PRIMARY_DB_FILE, StorageConfig, parse_segment_file_name,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: &str = "CDBBACKUP2\n";

/** Write a consistent base image by checkpointing and copying every `data-N.cdb` segment. */
pub(crate) fn backup(
    database: &Path,
    destination: &Path,
    storage: &StorageConfig,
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
    let (owner, extra_containers, files) = open_store(database, storage)?;
    owner.flush_and_checkpoint()?;
    for container in &extra_containers {
        container.flush_and_checkpoint()?;
    }
    std::fs::create_dir(destination)?;
    let result = (|| {
        let mut disks = Vec::new();
        for disk in files.disk_names() {
            let source = PathBuf::from(files.disk_path(&disk)?);
            copy_segments(&source, &destination.join("disks").join(&disk))?;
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

/** Restore a base image, replay optional committed groups up to `at_ns`, and validate recovery. */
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
    if database.join(PRIMARY_DB_FILE).exists() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "restore destination {} already contains a database",
                database.display()
            ),
        ));
    }
    std::fs::create_dir_all(database)?;
    for disk in &mut storage.disks {
        disk.path = database.join("disks").join(&disk.name);
        std::fs::create_dir_all(&disk.path)?;
    }

    // Copy segment files before opening `DatabaseDir` so the container loads the restored image.
    for disk in &disks {
        let target = if *disk == "default" {
            database.to_path_buf()
        } else {
            storage
                .disks
                .iter()
                .find(|d| d.name == *disk)
                .map(|d| d.path.clone())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ConfigurationError,
                        format!("restore configuration has no disk {disk}"),
                    )
                })?
        };
        copy_segments(&backup.join("disks").join(disk), &target)?;
    }

    let (owner, extra_containers, files) = open_store(database, &storage)?;
    let journal = journal
        .map(Path::to_path_buf)
        .unwrap_or_else(|| backup.join("recovery"));
    let applied = coordinator_files::restore_groups(&*files, &journal, base_ns, at_ns)?;
    if applied > 0 {
        owner.flush_and_checkpoint()?;
        for container in &extra_containers {
            container.flush_and_checkpoint()?;
        }
    }
    drop(files);
    drop(extra_containers);
    drop(owner);
    let config = EngineConfig {
        storage,
        ..EngineConfig::default()
    };
    let engine = coordinator::Connection::open_with_config(database, config)?;
    drop(engine);
    println!(
        "Restored at {at_ns} with {applied} committed groups: {}",
        database.display()
    );
    Ok(())
}

/** Open one locked database directory and its configured disk registry. */
fn open_store(
    database: &Path,
    storage: &StorageConfig,
) -> CliResult<(Arc<DatabaseDir>, Vec<ContainerStore>, Arc<dyn FileStore>)> {
    storage.validate()?;
    let owner = Arc::new(DatabaseDir::open(database)?);
    let mut additional = std::collections::BTreeMap::new();
    let mut disk_paths = std::collections::BTreeMap::new();
    let mut extra_containers = Vec::new();
    for disk in &storage.disks {
        std::fs::create_dir_all(&disk.path)?;
        disk_paths.insert(disk.name.clone(), disk.path.clone());
        let container = ContainerStore::open(
            &disk.path,
            ContainerConfig {
                max_segment_size: DEFAULT_MAX_SEGMENT_SIZE,
            },
            Arc::clone(owner.snapshots()),
            Arc::clone(owner.caches()),
        )?;
        extra_containers.push(container.clone());
        additional.insert(disk.name.clone(), Arc::new(container) as Arc<dyn FileStore>);
    }
    let files = DiskRegistry::new(owner.clone() as Arc<dyn FileStore>, additional)?
        .with_disk_paths(database.to_path_buf(), disk_paths)
        .with_volumes(storage.volumes())?
        .with_policies(storage.policies())?;
    Ok((owner, extra_containers, Arc::new(files)))
}

/** Copy every `data-N.cdb` segment file from `source` to `destination`. */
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
        if parse_segment_file_name(&name).is_none() {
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
        Some(path) => Ok(config::load(path)?.storage),
        None => Ok(StorageConfig::default()),
    }
}

/** Resolve a configured database directory, explicit command-line path, or binary directory. */
pub(crate) fn database(path: Option<PathBuf>, config: Option<&Path>) -> CliResult<PathBuf> {
    if let Some(path) = path {
        return Ok(path);
    }
    if let Some(config) = config
        && let Some(dir) = config::load(config)?.data_dir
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
