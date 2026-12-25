/*!
 * Canonical JSON manifest schemas for online single-node (`CDBONLINEBACKUP1`, `backup.json`)
 * and distributed cluster (`CDBCLUSTERBACKUP1`, `cluster_backup.json`) backups, plus
 * engine-neutral shard backup/restore report contracts for Phase 6 cluster orchestration.
 */

use coordinator_types::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};

/** Canonical manifest format tag for single-node / per-shard `backup.json`. */
pub const ONLINE_BACKUP_FORMAT: &str = "CDBONLINEBACKUP1";
/** Canonical manifest format tag for coordinator-level `cluster_backup.json`. */
pub const CLUSTER_BACKUP_FORMAT: &str = "CDBCLUSTERBACKUP1";
/** Current manifest schema version. */
pub const BACKUP_MANIFEST_VERSION: u32 = 1;
/** Manifest filename written atomically as the final step of a node/shard backup. */
pub const BACKUP_MANIFEST_FILE: &str = "backup.json";
/** Manifest filename written atomically as the final step of a cluster backup. */
pub const CLUSTER_MANIFEST_FILE: &str = "cluster_backup.json";

/** Scope selector serialized into manifests. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupScopeManifest {
    /** `"table"`, `"database"`, or `"all"`. */
    pub kind: String,
    pub database: Option<String>,
    pub table: Option<String>,
    pub partition_id: Option<String>,
}

/** Aggregate transfer statistics recorded in manifests. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupStatsManifest {
    pub files_total: u64,
    pub files_copied: u64,
    pub files_reused: u64,
    pub bytes_total: u64,
    pub bytes_written: u64,
}

/** Storage representation of one backed-up file entry inside `backup.json`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupFileStorage {
    /** File bytes were physically written at `backup_path` inside this backup. */
    Copied,
    /** File at `backup_path` is a local hardlink pointing to an immutable base backup file. */
    Hardlink,
    /** File bytes live in an immutable ancestor backup (`origin_location` or `origin_key`). */
    Reference,
}

/** One physical file inside a backed-up unit (columnar part or search segment). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupFileEntry {
    /** Relative path within the unit (POSIX `/`). */
    pub rel_path: String,
    /** Relative path within the backup root (`data/<db>/<table>/<unit>/<rel_path>`). */
    pub backup_path: String,
    /** Exact file size in bytes. */
    pub size: u64,
    /** CRC32C checksum over stored file bytes. */
    pub crc32c: u32,
    /** Whether bytes are copied, hardlinked, or referenced from a base backup. */
    pub storage: BackupFileStorage,
    /** Canonical local path of the origin file when `storage == Reference` on local destinations. */
    pub origin_location: Option<String>,
    /** Full remote object key of the origin object when `storage == Reference` on S3/R2. */
    pub origin_key: Option<String>,
    /** Canonical bucket root identity when stored on S3/R2 (for same-bucket validation/copy). */
    pub remote_bucket_root: Option<String>,
}

/** One synthetic inline file emitted from a pinned table snapshot (e.g. `manifest.bin`). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupInlineFileEntry {
    pub rel_path: String,
    pub backup_path: String,
    pub size: u64,
    pub crc32c: u32,
}

/** One immutable unit (columnar part directory or search segment directory) in a table backup. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupUnitEntry {
    pub name: String,
    pub partition_id: Option<String>,
    pub metadata_json: Option<String>,
    pub files: Vec<BackupFileEntry>,
}

/** One self-contained binary snapshot file for `SnapshotStream` tables. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupSnapshotFileEntry {
    pub backup_path: String,
    /** Stored byte length (compressed if `compression == "zstd"`). */
    pub size: u64,
    /** Uncompressed binary image length. */
    pub uncompressed_size: u64,
    /** CRC32C checksum over the stored bytes (compressed stream when `zstd` is active). */
    pub crc32c: u32,
    /** Monotonic snapshot sequence number for incremental reuse detection. */
    pub sequence: u64,
    /** `"none"` or `"zstd"`. */
    pub compression: String,
    pub storage: BackupFileStorage,
    pub origin_location: Option<String>,
    pub origin_key: Option<String>,
    pub remote_bucket_root: Option<String>,
}

/** One database definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupDatabaseEntry {
    pub name: String,
    pub uuid: String,
    pub create_sql: String,
}

/** One persistent user-defined function (scalar, aggregate, or table) stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupFunctionEntry {
    pub name: String,
    /** `"scalar"`, `"aggregate"`, or `"table"`. */
    pub kind: String,
    pub create_sql: String,
}

/** One persistent sequence definition and point-in-time counter state stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupSequenceEntry {
    pub database: String,
    pub name: String,
    pub uuid: String,
    pub owned: bool,
    #[serde(default)]
    pub owned_by_table: Option<String>,
    #[serde(default)]
    pub owned_by_column: Option<String>,
    pub create_sql: String,
    pub last_value: i128,
    pub is_called: bool,
    pub generation: u64,
}

/** One backed-up table definition and payload inventory stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupTableEntry {
    pub database: String,
    pub name: String,
    pub uuid: String,
    pub engine: String,
    pub create_sql: String,
    pub data_dir: String,
    /** `"units"` or `"snapshot_stream"`. */
    pub payload_kind: String,
    #[serde(default)]
    pub units: Vec<BackupUnitEntry>,
    #[serde(default)]
    pub inline_files: Vec<BackupInlineFileEntry>,
    #[serde(default)]
    pub snapshot_file: Option<BackupSnapshotFileEntry>,
}

/** One persistent SQL view definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupViewEntry {
    pub database: String,
    pub name: String,
    pub create_sql: String,
}

/** One persistent materialized view definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupMaterializedViewEntry {
    pub database: String,
    pub name: String,
    pub uuid: String,
    pub owns_inner_table: bool,
    pub inner_table_uuid: Option<String>,
    pub create_sql: String,
}

/** One persistent dictionary definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupDictionaryEntry {
    pub database: String,
    pub name: String,
    pub create_sql: String,
}

/** One persistent trigger definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupTriggerEntry {
    pub database: String,
    pub name: String,
    pub table: String,
    pub enabled: bool,
    pub create_sql: String,
}

/** One persistent stored procedure definition stored in `backup.json`. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupProcedureEntry {
    pub database: String,
    pub name: String,
    pub create_sql: String,
}

/** Complete catalog snapshot embedded in `backup.json` and `cluster_backup.json`. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCatalogManifest {
    #[serde(default)]
    pub databases: Vec<BackupDatabaseEntry>,
    #[serde(default)]
    pub functions: Vec<BackupFunctionEntry>,
    #[serde(default)]
    pub sequences: Vec<BackupSequenceEntry>,
    #[serde(default)]
    pub tables: Vec<BackupTableEntry>,
    #[serde(default)]
    pub views: Vec<BackupViewEntry>,
    #[serde(default)]
    pub materialized_views: Vec<BackupMaterializedViewEntry>,
    #[serde(default)]
    pub dictionaries: Vec<BackupDictionaryEntry>,
    #[serde(default)]
    pub triggers: Vec<BackupTriggerEntry>,
    #[serde(default)]
    pub procedures: Vec<BackupProcedureEntry>,
}

/** Canonical single-node / per-shard online backup manifest (`backup.json`). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format: String,
    pub version: u32,
    pub backup_id: String,
    pub created_at_ms: i64,
    pub server_version: String,
    pub scope: BackupScopeManifest,
    pub snapshot_lsn: u64,
    pub base_backup: Option<String>,
    pub compression: String,
    pub stats: BackupStatsManifest,
    pub catalog: BackupCatalogManifest,
}

impl BackupManifest {
    /**
     * Parse and validate a `backup.json` manifest payload.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED` on invalid JSON, unsupported format/version, or unsafe paths.
     */
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        let manifest: Self = serde_json::from_slice(bytes).map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Corrupt backup manifest JSON: {err}"),
            )
        })?;
        manifest.validate()?;
        Ok(manifest)
    }

    /**
     * Verify format tag, version, and path hygiene of every entry in this manifest.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED` if any structural invariant is violated.
     */
    pub fn validate(&self) -> Result<()> {
        if self.format != ONLINE_BACKUP_FORMAT {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Unsupported backup manifest format {:?}; expected {:?}",
                    self.format, ONLINE_BACKUP_FORMAT
                ),
            ));
        }
        if self.version != BACKUP_MANIFEST_VERSION {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Unsupported backup manifest version {}; expected {}",
                    self.version, BACKUP_MANIFEST_VERSION
                ),
            ));
        }
        for table in &self.catalog.tables {
            if table.payload_kind != "units" && table.payload_kind != "snapshot_stream" {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Unknown backup payload kind {:?} for table {}.{}",
                        table.payload_kind, table.database, table.name
                    ),
                ));
            }
            for inline in &table.inline_files {
                validate_manifest_rel_path(&inline.rel_path)?;
                validate_manifest_rel_path(&inline.backup_path)?;
            }
            for unit in &table.units {
                validate_manifest_rel_path(&unit.name)?;
                for file in &unit.files {
                    validate_manifest_rel_path(&file.rel_path)?;
                    if file.storage != BackupFileStorage::Reference {
                        validate_manifest_rel_path(&file.backup_path)?;
                    }
                }
            }
            if let Some(snap) = &table.snapshot_file {
                if snap.compression != "none" && snap.compression != "zstd" {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Unsupported snapshot compression {:?} for table {}.{}",
                            snap.compression, table.database, table.name
                        ),
                    ));
                }
                if snap.storage != BackupFileStorage::Reference {
                    validate_manifest_rel_path(&snap.backup_path)?;
                }
            }
        }
        Ok(())
    }
}

/** One shard slice recorded in `cluster_backup.json` (Stage 3). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterShardManifestEntry {
    pub shard_id: String,
    pub primary_node_id: String,
    pub subpath: String,
    pub manifest_path: String,
    pub snapshot_lsn: u64,
    pub files_copied: u64,
    pub files_reused: u64,
    pub bytes_total: u64,
    pub bytes_written: u64,
}

/** Coordinator-level distributed cluster backup manifest (`cluster_backup.json`). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBackupManifest {
    pub format: String,
    pub version: u32,
    pub backup_id: String,
    pub created_at_ms: i64,
    pub server_version: String,
    pub coordinator_node_id: String,
    pub catalog_version: u64,
    pub topology_version: u64,
    pub scope: BackupScopeManifest,
    pub base_backup: Option<String>,
    pub canonical_catalog: BackupCatalogManifest,
    pub shards: Vec<ClusterShardManifestEntry>,
    pub stats: BackupStatsManifest,
}

impl ClusterBackupManifest {
    /**
     * Parse and validate a `cluster_backup.json` manifest payload.
     *
     * # Errors
     *
     * Returns `BACKUP_CORRUPTED` on invalid JSON, unsupported format/version, or unsafe subpaths.
     */
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        let manifest: Self = serde_json::from_slice(bytes).map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Corrupt cluster backup manifest JSON: {err}"),
            )
        })?;
        manifest.validate()?;
        Ok(manifest)
    }

    /** Verify format tag, version, and shard subpaths of this cluster manifest. */
    pub fn validate(&self) -> Result<()> {
        if self.format != CLUSTER_BACKUP_FORMAT {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Unsupported cluster backup manifest format {:?}; expected {:?}",
                    self.format, CLUSTER_BACKUP_FORMAT
                ),
            ));
        }
        if self.version != BACKUP_MANIFEST_VERSION {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Unsupported cluster backup manifest version {}; expected {}",
                    self.version, BACKUP_MANIFEST_VERSION
                ),
            ));
        }
        for shard in &self.shards {
            validate_manifest_rel_path(&shard.subpath)?;
            validate_manifest_rel_path(&shard.manifest_path)?;
        }
        Ok(())
    }
}

/** Per-shard backup execution options passed by cluster coordinators (Phase 6 hook). */
#[derive(Debug, Clone, Default)]
pub struct ShardBackupOptions {
    /** Explicit cluster-wide backup identifier shared across shards. */
    pub backup_id: String,
    /** Relative subpath under destination (e.g. `shards/shard-1`). */
    pub subpath: String,
    /** Optional relative subpath under `base_backup` for incremental shard backup. */
    pub base_subpath: Option<String>,
}

/** Per-shard backup completion report returned to cluster coordinators (Phase 6 hook). */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardBackupReport {
    pub backup_id: String,
    pub snapshot_lsn: u64,
    pub files_total: u64,
    pub files_copied: u64,
    pub files_reused: u64,
    pub bytes_total: u64,
    pub bytes_written: u64,
    pub sequences: Vec<BackupSequenceEntry>,
}

/** Per-shard restore execution options passed by cluster coordinators (Phase 6 hook). */
#[derive(Debug, Clone, Default)]
pub struct ShardRestoreOptions {
    /** Explicit cluster-wide restore identifier shared across shards. */
    pub restore_id: String,
    /** Ordered backup slice subpaths to restore onto this shard (`""` for single-node backup). */
    pub subpaths: Vec<String>,
    /** Skip applying catalog DDL (already applied cluster-wide via Raft metastore). */
    pub skip_ddl: bool,
}

/** Per-shard restore completion report returned to cluster coordinators (Phase 6 hook). */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRestoreReport {
    pub restore_id: String,
    pub files_copied: u64,
    pub bytes_written: u64,
}

/**
 * Validate a relative POSIX path stored inside a backup manifest.
 *
 * Rejects empty paths, leading/trailing slashes, backslashes, NUL bytes, and `.`/`..`
 * traversal segments.
 */
pub(crate) fn validate_manifest_rel_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!("Invalid relative path {path:?} in backup manifest"),
        ));
    }
    Ok(())
}
