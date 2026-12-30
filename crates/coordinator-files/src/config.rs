/*!
 * Declarative local and object-storage disks (AWS S3, Cloudflare R2, S3-compatible),
 * multi-tier volumes, local block cache settings, and ordered table storage policies.
 */

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Component, Path, PathBuf};

use coordinator_types::{Error, ErrorCode, Result};

/** Default maximum local disk utilization percent before a volume spills over to the next tier. */
pub const DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT: u8 = 85;
/** Default local disk block cache budget per object disk (10 GiB). */
pub const DEFAULT_OBJECT_CACHE_MAX_SIZE: u64 = 10 * 1024 * 1024 * 1024;
/** Default aligned block size inside the local disk cache (1 MiB). */
pub const DEFAULT_OBJECT_CACHE_BLOCK_SIZE: u64 = 1024 * 1024;
/** Minimum allowed aligned block size for the local disk cache (64 KiB). */
pub const MIN_OBJECT_CACHE_BLOCK_SIZE: u64 = 64 * 1024;
/** Maximum allowed aligned block size for the local disk cache (16 MiB). */
pub const MAX_OBJECT_CACHE_BLOCK_SIZE: u64 = 16 * 1024 * 1024;
/** Default multipart upload part size (8 MiB, satisfies S3 and Cloudflare R2 >= 5 MiB rule). */
pub const DEFAULT_MULTIPART_CHUNK_SIZE: u64 = 8 * 1024 * 1024;
/** Minimum S3/R2 multipart upload chunk size (5 MiB). */
pub const MIN_MULTIPART_CHUNK_SIZE: u64 = 5 * 1024 * 1024;
/** Default maximum concurrent remote object uploads/downloads per object disk. */
pub const DEFAULT_OBJECT_MAX_CONCURRENCY: usize = 8;
/** Default per-request HTTP timeout for object storage operations (30 seconds). */
pub const DEFAULT_OBJECT_REQUEST_TIMEOUT_MS: u64 = 30_000;
/** Default retry count for transient object storage errors. */
pub const DEFAULT_OBJECT_MAX_RETRIES: usize = 3;
/** Default remote GC grace period in seconds when `shared_bucket` is enabled (1 hour). */
pub const DEFAULT_SHARED_GC_GRACE_PERIOD_SEC: u64 = 3_600;
/** Default maximum concurrent active online backup/restore jobs. */
pub const DEFAULT_BACKUP_MAX_CONCURRENT_JOBS: usize = 4;
/** Default per-job worker concurrency for online backup/restore transfers. */
pub const DEFAULT_BACKUP_MAX_CONCURRENCY: usize = 4;
/** Upper bound on per-job worker concurrency for online backup/restore transfers. */
pub const MAX_BACKUP_CONCURRENCY: usize = 64;
/** Default number of completed/failed/cancelled backup jobs retained in `system.backups`. */
pub const DEFAULT_BACKUP_HISTORY_LIMIT: usize = 1024;

/** Jurisdiction selector for Cloudflare R2 S3-compatible endpoints. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum R2Jurisdiction {
    /** Global default endpoint (`https://<account_id>.r2.cloudflarestorage.com`). */
    #[default]
    Default,
    /** European Union jurisdiction (`https://<account_id>.eu.r2.cloudflarestorage.com`). */
    Eu,
    /** FedRAMP jurisdiction (`https://<account_id>.fedramp.r2.cloudflarestorage.com`). */
    FedRamp,
}

impl R2Jurisdiction {
    /** Parse a case-insensitive jurisdiction label (`default`, `eu`, `fedramp`). */
    pub fn from_name(value: &str) -> Option<Self> {
        if value.eq_ignore_ascii_case("default") || value.is_empty() {
            Some(Self::Default)
        } else if value.eq_ignore_ascii_case("eu") {
            Some(Self::Eu)
        } else if value.eq_ignore_ascii_case("fedramp") {
            Some(Self::FedRamp)
        } else {
            None
        }
    }

    /** Canonical lowercase string representation. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Eu => "eu",
            Self::FedRamp => "fedramp",
        }
    }

    /** Build the canonical Cloudflare R2 S3-API endpoint URL for `account_id`. */
    pub fn endpoint_url(self, account_id: &str) -> String {
        match self {
            Self::Default => format!("https://{account_id}.r2.cloudflarestorage.com"),
            Self::Eu => format!("https://{account_id}.eu.r2.cloudflarestorage.com"),
            Self::FedRamp => format!("https://{account_id}.fedramp.r2.cloudflarestorage.com"),
        }
    }
}

/** Persistent local disk block cache configuration attached to an object storage disk. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectCacheConfig {
    /** Directory on local NVMe/SSD storing cached aligned blocks. */
    pub path: PathBuf,
    /** Maximum disk bytes used by cached blocks (`0` disables the local disk cache). */
    pub max_size: u64,
    /** Fixed aligned block size in bytes (power of two in `64 KiB..=16 MiB`, default `1 MiB`). */
    pub block_size: u64,
    /** Whether freshly written blobs also populate the local cache immediately. */
    pub write_through: bool,
    /** Whether cached blocks verify CRC32C checksums on read and self-heal on corruption. */
    pub verify_checksums: bool,
}

impl ObjectCacheConfig {
    /** Create a cache configuration at `path` with sensible defaults. */
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            max_size: DEFAULT_OBJECT_CACHE_MAX_SIZE,
            block_size: DEFAULT_OBJECT_CACHE_BLOCK_SIZE,
            write_through: true,
            verify_checksums: true,
        }
    }
}

/** Shared object storage configuration common to AWS S3, S3-compatible, and Cloudflare R2 disks. */
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectStorageCommon {
    /** Target bucket name. */
    pub bucket: String,
    /** Optional key prefix inside the bucket (leading/trailing `/` normalized away). */
    pub prefix: String,
    /** Access key ID (redacted in `Debug`). */
    pub access_key_id: Option<String>,
    /** Secret access key (redacted in `Debug`). */
    pub secret_access_key: Option<String>,
    /** Optional temporary session token (redacted in `Debug`). */
    pub session_token: Option<String>,
    /** Whether to load credentials from process environment variables when not set explicitly. */
    pub credentials_from_env: bool,
    /** Local directory storing compact metadata index (`meta.ckpt` + `meta.wal`) and staging files. */
    pub metadata_path: PathBuf,
    /** Optional persistent local disk block cache configuration. */
    pub cache: Option<ObjectCacheConfig>,
    /** Refuse writes/mutations on this disk (useful for stateless read-only compute nodes). */
    pub read_only: bool,
    /** Periodically and on shutdown sync compressed metadata snapshot to `<prefix>/_meta/`. */
    pub remote_metadata_sync: bool,
    /**
     * Whether multiple cluster replicas share this exact bucket/prefix for zero-copy replication.
     * When true, replicas skip remote GC and primary defers remote deletes by `gc_grace_period_sec`.
     */
    pub shared_bucket: bool,
    /** Delay in seconds before primary deletes unreferenced remote blobs (`None` = auto: 3600s if shared, else 0s). */
    pub gc_grace_period_sec: Option<u64>,
    /** Uniform multipart upload part size in bytes (minimum 5 MiB, default 8 MiB). */
    pub multipart_chunk_size: u64,
    /** Maximum concurrent remote uploads/downloads issued by this disk. */
    pub max_concurrency: usize,
    /** Per-request HTTP timeout in milliseconds. */
    pub request_timeout_ms: u64,
    /** Maximum retry attempts for transient remote errors. */
    pub max_retries: usize,
}

impl Default for ObjectStorageCommon {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            prefix: String::new(),
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            credentials_from_env: false,
            metadata_path: PathBuf::new(),
            cache: None,
            read_only: false,
            remote_metadata_sync: true,
            shared_bucket: false,
            gc_grace_period_sec: None,
            multipart_chunk_size: DEFAULT_MULTIPART_CHUNK_SIZE,
            max_concurrency: DEFAULT_OBJECT_MAX_CONCURRENCY,
            request_timeout_ms: DEFAULT_OBJECT_REQUEST_TIMEOUT_MS,
            max_retries: DEFAULT_OBJECT_MAX_RETRIES,
        }
    }
}

impl ObjectStorageCommon {
    /** Effective remote GC grace period in seconds. */
    pub fn effective_gc_grace_period_sec(&self) -> u64 {
        self.gc_grace_period_sec.unwrap_or(if self.shared_bucket {
            DEFAULT_SHARED_GC_GRACE_PERIOD_SEC
        } else {
            0
        })
    }

    /** Normalized prefix without leading or trailing slashes. */
    pub fn normalized_prefix(&self) -> &str {
        self.prefix.trim_matches('/')
    }
}

impl fmt::Debug for ObjectStorageCommon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorageCommon")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("credentials_from_env", &self.credentials_from_env)
            .field("metadata_path", &self.metadata_path)
            .field("cache", &self.cache)
            .field("read_only", &self.read_only)
            .field("remote_metadata_sync", &self.remote_metadata_sync)
            .field("shared_bucket", &self.shared_bucket)
            .field("gc_grace_period_sec", &self.gc_grace_period_sec)
            .field("multipart_chunk_size", &self.multipart_chunk_size)
            .field("max_concurrency", &self.max_concurrency)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

/** Configuration for an AWS S3 or S3-compatible object storage disk (MinIO, Ceph, Wasabi, B2). */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3DiskConfig {
    /** AWS region (e.g. `us-east-1`). */
    pub region: String,
    /** Optional custom S3 endpoint URL (required for MinIO/Ceph/LocalStack). */
    pub endpoint: Option<String>,
    /** Force path-style addressing (`https://endpoint/bucket/key`). */
    pub force_path_style: bool,
    /** Allow unencrypted HTTP endpoints (for local development / MinIO). */
    pub allow_http: bool,
    /** Common bucket, auth, metadata, cache, and concurrency settings. */
    pub common: ObjectStorageCommon,
}

impl Default for S3DiskConfig {
    fn default() -> Self {
        Self {
            region: "us-east-1".to_string(),
            endpoint: None,
            force_path_style: false,
            allow_http: false,
            common: ObjectStorageCommon::default(),
        }
    }
}

impl S3DiskConfig {
    /** Canonical non-secret identity string for shared-bucket matching across replicas. */
    pub fn bucket_identity(&self) -> String {
        let ep = self
            .endpoint
            .as_deref()
            .unwrap_or("aws")
            .trim_end_matches('/');
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("s3:{ep}:{}:{}", self.region, self.common.bucket)
        } else {
            format!("s3:{ep}:{}:{}/{prefix}", self.region, self.common.bucket)
        }
    }

    /** Human-readable display root URI (`s3://bucket[/prefix]`). */
    pub fn display_uri(&self) -> String {
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("s3://{}/", self.common.bucket)
        } else {
            format!("s3://{}/{prefix}/", self.common.bucket)
        }
    }
}

/** Configuration for a Cloudflare R2 object storage disk. */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct R2DiskConfig {
    /** Cloudflare Account ID (32-hex identifier used to construct the R2 endpoint). */
    pub account_id: String,
    /** Jurisdiction (`default`, `eu`, `fedramp`). */
    pub jurisdiction: R2Jurisdiction,
    /** Optional explicit endpoint override (for custom proxy or local emulator tests). */
    pub endpoint: Option<String>,
    /** Allow unencrypted HTTP endpoint (only when custom `endpoint` is provided for dev/testing). */
    pub allow_http: bool,
    /** Common bucket, auth, metadata, cache, and concurrency settings. */
    pub common: ObjectStorageCommon,
}

impl R2DiskConfig {
    /** Effective R2 S3-compatible endpoint URL. */
    pub fn resolved_endpoint(&self) -> String {
        if let Some(ep) = &self.endpoint {
            ep.trim_end_matches('/').to_string()
        } else {
            self.jurisdiction.endpoint_url(&self.account_id)
        }
    }

    /** Canonical non-secret identity string for shared-bucket matching across replicas. */
    pub fn bucket_identity(&self) -> String {
        let ep = self.resolved_endpoint();
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("r2:{ep}:{}", self.common.bucket)
        } else {
            format!("r2:{ep}:{}/{prefix}", self.common.bucket)
        }
    }

    /** Human-readable display root URI (`r2://bucket[/prefix]`). */
    pub fn display_uri(&self) -> String {
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("r2://{}/", self.common.bucket)
        } else {
            format!("r2://{}/{prefix}/", self.common.bucket)
        }
    }
}

/**
 * Common bucket, authentication, timeout, and concurrency settings shared by external
 * `<connections>` entries (S3 and Cloudflare R2) used by `s3()` / `r2()` table functions.
 */
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectConnectionCommon {
    /** Remote bucket name (must be non-empty). */
    pub bucket: String,
    /** Optional key prefix inside the bucket (normalized without leading/trailing `/`). */
    pub prefix: String,
    /** Explicit access key ID (redacted in `Debug`). */
    pub access_key_id: Option<String>,
    /** Explicit secret access key (redacted in `Debug`). */
    pub secret_access_key: Option<String>,
    /** Optional temporary session token (redacted in `Debug`). */
    pub session_token: Option<String>,
    /** Read credentials from environment (`AWS_*` / `R2_*`) when explicit keys are omitted. */
    pub credentials_from_env: bool,
    /** Reject `INSERT INTO FUNCTION` writes against this connection with `OBJECT_STORAGE_READ_ONLY`. */
    pub read_only: bool,
    /** Uniform multipart upload chunk size in bytes (minimum `5 MiB`, default `8 MiB`). */
    pub multipart_chunk_size: u64,
    /** Maximum concurrent remote part uploads/downloads for this connection. */
    pub max_concurrency: usize,
    /** Per-request HTTP timeout in milliseconds. */
    pub request_timeout_ms: u64,
    /** Maximum retry attempts for transient remote errors. */
    pub max_retries: usize,
}

impl Default for ObjectConnectionCommon {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            prefix: String::new(),
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            credentials_from_env: false,
            read_only: false,
            multipart_chunk_size: DEFAULT_MULTIPART_CHUNK_SIZE,
            max_concurrency: DEFAULT_OBJECT_MAX_CONCURRENCY,
            request_timeout_ms: DEFAULT_OBJECT_REQUEST_TIMEOUT_MS,
            max_retries: DEFAULT_OBJECT_MAX_RETRIES,
        }
    }
}

impl ObjectConnectionCommon {
    /** Normalized prefix without leading or trailing slashes. */
    pub fn normalized_prefix(&self) -> &str {
        self.prefix.trim_matches('/')
    }

    /** Human-readable authentication mode label exposed by `system.storage_connections`. */
    pub fn auth_mode(&self) -> &'static str {
        if self.access_key_id.is_some() || self.secret_access_key.is_some() {
            "static"
        } else if self.credentials_from_env {
            "env"
        } else {
            "anonymous"
        }
    }
}

impl fmt::Debug for ObjectConnectionCommon {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectConnectionCommon")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("credentials_from_env", &self.credentials_from_env)
            .field("read_only", &self.read_only)
            .field("multipart_chunk_size", &self.multipart_chunk_size)
            .field("max_concurrency", &self.max_concurrency)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

/** Named external AWS S3 or S3-compatible connection configured under `<connections>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ConnectionConfig {
    /** AWS region (e.g. `us-east-1`). */
    pub region: String,
    /** Optional custom S3 endpoint URL (for MinIO, Ceph, Wasabi, Backblaze B2, LocalStack). */
    pub endpoint: Option<String>,
    /** Force path-style addressing (`https://endpoint/bucket/key`). */
    pub force_path_style: bool,
    /** Allow unencrypted HTTP endpoints (for local development / MinIO). */
    pub allow_http: bool,
    /** Common bucket, authentication, and transport parameters. */
    pub common: ObjectConnectionCommon,
}

impl Default for S3ConnectionConfig {
    fn default() -> Self {
        Self {
            region: "us-east-1".to_string(),
            endpoint: None,
            force_path_style: false,
            allow_http: false,
            common: ObjectConnectionCommon::default(),
        }
    }
}

impl S3ConnectionConfig {
    /** Non-secret display root URI (`s3://bucket[/prefix]/`). */
    pub fn display_uri(&self) -> String {
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("s3://{}/", self.common.bucket)
        } else {
            format!("s3://{}/{prefix}/", self.common.bucket)
        }
    }
}

/** Named external Cloudflare R2 connection configured under `<connections>`. */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct R2ConnectionConfig {
    /** Cloudflare Account ID (32-hex identifier used to build the canonical R2 endpoint). */
    pub account_id: String,
    /** Jurisdiction (`default`, `eu`, `fedramp`). */
    pub jurisdiction: R2Jurisdiction,
    /** Optional explicit endpoint override (for custom proxy or local emulator tests). */
    pub endpoint: Option<String>,
    /** Allow unencrypted HTTP endpoint (only with explicit custom `endpoint`). */
    pub allow_http: bool,
    /** Common bucket, authentication, and transport parameters. */
    pub common: ObjectConnectionCommon,
}

impl R2ConnectionConfig {
    /** Effective R2 S3-compatible endpoint URL. */
    pub fn resolved_endpoint(&self) -> String {
        if let Some(ep) = &self.endpoint {
            ep.trim_end_matches('/').to_string()
        } else {
            self.jurisdiction.endpoint_url(&self.account_id)
        }
    }

    /** Non-secret display root URI (`r2://bucket[/prefix]/`). */
    pub fn display_uri(&self) -> String {
        let prefix = self.common.normalized_prefix();
        if prefix.is_empty() {
            format!("r2://{}/", self.common.bucket)
        } else {
            format!("r2://{}/{prefix}/", self.common.bucket)
        }
    }
}

/** Backend kind of one named external object storage connection (`<connections>`). */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectConnectionKind {
    /** Amazon S3 or S3-compatible bucket connection. */
    S3(S3ConnectionConfig),
    /** Cloudflare R2 bucket connection. */
    R2(R2ConnectionConfig),
}

/** One named external object storage connection declared under `<connections>` in `config.xml`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectConnectionConfig {
    /** Unique connection name referenced from SQL (`s3('name', ...)` / `r2('name', ...)`). */
    pub name: String,
    /** Provider kind and connection-specific parameters. */
    pub kind: ObjectConnectionKind,
}

impl ObjectConnectionConfig {
    /** Construct an S3 or S3-compatible external connection. */
    pub fn s3(name: impl Into<String>, config: S3ConnectionConfig) -> Self {
        Self {
            name: name.into(),
            kind: ObjectConnectionKind::S3(config),
        }
    }

    /** Construct a Cloudflare R2 external connection. */
    pub fn r2(name: impl Into<String>, config: R2ConnectionConfig) -> Self {
        Self {
            name: name.into(),
            kind: ObjectConnectionKind::R2(config),
        }
    }

    /** Common bucket, auth, and transport settings for this connection. */
    pub fn common(&self) -> &ObjectConnectionCommon {
        match &self.kind {
            ObjectConnectionKind::S3(cfg) => &cfg.common,
            ObjectConnectionKind::R2(cfg) => &cfg.common,
        }
    }
}

/** Storage backend type of one configured disk. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskKind {
    /** Local filesystem directory backed by per-database `ContainerStore`. */
    Local { path: PathBuf },
    /** Amazon S3 or S3-compatible object storage. */
    S3(S3DiskConfig),
    /** Cloudflare R2 object storage. */
    R2(R2DiskConfig),
}

/** One named disk entry in `<storage><disks>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskConfig {
    /** Name used by volumes, lifecycle rules, and introspection. */
    pub name: String,
    /** Backend-specific configuration (local directory, AWS S3, or Cloudflare R2). */
    pub kind: DiskKind,
}

impl DiskConfig {
    /** Construct a local filesystem disk entry. */
    pub fn local(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            kind: DiskKind::Local { path: path.into() },
        }
    }

    /** Construct an AWS S3 / S3-compatible object disk entry. */
    pub fn s3(name: impl Into<String>, config: S3DiskConfig) -> Self {
        Self {
            name: name.into(),
            kind: DiskKind::S3(config),
        }
    }

    /** Construct a Cloudflare R2 object disk entry. */
    pub fn r2(name: impl Into<String>, config: R2DiskConfig) -> Self {
        Self {
            name: name.into(),
            kind: DiskKind::R2(config),
        }
    }

    /** Local filesystem path if this is a local disk. */
    pub fn local_path(&self) -> Option<&Path> {
        match &self.kind {
            DiskKind::Local { path } => Some(path.as_path()),
            DiskKind::S3(_) | DiskKind::R2(_) => None,
        }
    }

    /** Common object storage settings if this is an S3 or R2 disk. */
    pub fn object_common(&self) -> Option<&ObjectStorageCommon> {
        match &self.kind {
            DiskKind::Local { .. } => None,
            DiskKind::S3(cfg) => Some(&cfg.common),
            DiskKind::R2(cfg) => Some(&cfg.common),
        }
    }
}

/** One named ordered list of disks with an optional local-disk overflow threshold. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeConfig {
    /** Name used by storage policies and lifecycle move rules. */
    pub name: String,
    /** Candidate destination disks in tie-breaking order. */
    pub disks: Vec<String>,
    /**
     * Local disk utilization ceiling (`1..=100`, default `85`). Once every local disk in this
     * volume reaches this percentage, a multi-volume policy spills new writes and oldest parts
     * to the next volume in the policy chain. Ignored for object storage disks.
     */
    pub max_disk_usage_percent: u8,
}

impl VolumeConfig {
    /** Construct a volume with the default `85%` overflow threshold. */
    pub fn new(name: impl Into<String>, disks: Vec<String>) -> Self {
        Self {
            name: name.into(),
            disks,
            max_disk_usage_percent: DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT,
        }
    }
}

/** Storage layout configuration shared by every database opened by one engine. */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageConfig {
    /** Additional disks; the database directory is always the `default` disk. */
    pub disks: Vec<DiskConfig>,
    /** Volumes available to policies and lifecycle move rules. */
    pub volumes: Vec<VolumeConfig>,
    /** Named policy to ordered list of volumes (e.g. `hot_nvme` -> `cold_r2`). */
    pub policies: BTreeMap<String, Vec<String>>,
    /** Policy used by tables without an explicit `storage_policy` setting. */
    pub default_policy: String,
    /** Named external S3/R2 connections (`<connections>`) for `s3()` / `r2()` table functions. */
    pub connections: Vec<ObjectConnectionConfig>,
}

impl StorageConfig {
    /**
     * Validate names, object-storage parameters, cache bounds, and cross-references.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` when any disk, volume, cache, or policy entry is invalid.
     */
    pub fn validate(&self) -> Result<()> {
        let mut names = BTreeSet::from(["default".to_string()]);
        let mut local_dirs: BTreeSet<PathBuf> = BTreeSet::new();

        for disk in &self.disks {
            validate_disk_name(&disk.name)?;
            if !names.insert(disk.name.clone()) {
                return Err(config_error(format!("disk {} is repeated", disk.name)));
            }
            match &disk.kind {
                DiskKind::Local { path } => {
                    if path.as_os_str().is_empty() {
                        return Err(config_error(format!(
                            "local disk {} path must not be empty",
                            disk.name
                        )));
                    }
                    if !local_dirs.insert(path.clone()) {
                        return Err(config_error(format!(
                            "disk {} reuses local directory {}",
                            disk.name,
                            path.display()
                        )));
                    }
                }
                DiskKind::S3(s3) => {
                    if s3.region.trim().is_empty() {
                        return Err(config_error(format!(
                            "S3 disk {} requires a non-empty region",
                            disk.name
                        )));
                    }
                    if let Some(ep) = &s3.endpoint {
                        if ep.trim().is_empty() {
                            return Err(config_error(format!(
                                "S3 disk {} endpoint must not be empty",
                                disk.name
                            )));
                        }
                        if is_plain_http_endpoint(ep) && !s3.allow_http {
                            return Err(config_error(format!(
                                "S3 disk {} uses http:// endpoint without allow_http = true",
                                disk.name
                            )));
                        }
                    }
                    validate_object_common(&disk.name, &s3.common, &mut local_dirs)?;
                }
                DiskKind::R2(r2) => {
                    if r2.account_id.trim().is_empty() && r2.endpoint.is_none() {
                        return Err(config_error(format!(
                            "R2 disk {} requires <account_id> (or explicit <endpoint>)",
                            disk.name
                        )));
                    }
                    if let Some(ep) = &r2.endpoint {
                        if ep.trim().is_empty() {
                            return Err(config_error(format!(
                                "R2 disk {} endpoint must not be empty",
                                disk.name
                            )));
                        }
                        if is_plain_http_endpoint(ep) && !r2.allow_http {
                            return Err(config_error(format!(
                                "R2 disk {} uses http:// endpoint without allow_http = true",
                                disk.name
                            )));
                        }
                    }
                    validate_object_common(&disk.name, &r2.common, &mut local_dirs)?;
                }
            }
        }

        let mut volumes = BTreeSet::from(["default".to_string()]);
        for volume in &self.volumes {
            if volume.name.is_empty() || volume.disks.is_empty() {
                return Err(config_error(
                    "volume names and disk lists must not be empty",
                ));
            }
            if volume.max_disk_usage_percent == 0 || volume.max_disk_usage_percent > 100 {
                return Err(config_error(format!(
                    "volume {} max_disk_usage_percent must be in 1..=100, got {}",
                    volume.name, volume.max_disk_usage_percent
                )));
            }
            if !volumes.insert(volume.name.clone()) {
                return Err(config_error(format!("volume {} is repeated", volume.name)));
            }
            for disk in &volume.disks {
                if !names.contains(disk) {
                    return Err(config_error(format!(
                        "volume {} references unknown disk {disk}",
                        volume.name
                    )));
                }
            }
        }

        let default_policy = if self.default_policy.is_empty() {
            "default"
        } else {
            &self.default_policy
        };
        if let Some(vols) = self.policies.get("default")
            && (vols.len() != 1 || vols[0] != "default")
        {
            return Err(config_error(
                "the default policy must use the default volume",
            ));
        }
        if !self.policies.is_empty() || !self.default_policy.is_empty() {
            match self.policies.get(default_policy) {
                Some(vols) if !vols.is_empty() => {
                    for volume in vols {
                        if volume != "default" && !volumes.contains(volume) {
                            return Err(config_error(format!(
                                "default policy references unknown volume {volume}"
                            )));
                        }
                    }
                }
                None if default_policy == "default" => {}
                _ => {
                    return Err(config_error(format!(
                        "unknown default storage policy {default_policy}"
                    )));
                }
            }
        }
        for (policy, vols) in &self.policies {
            if vols.is_empty() {
                return Err(config_error(format!(
                    "policy {policy} must reference at least one volume"
                )));
            }
            let mut seen_vols = BTreeSet::new();
            for volume in vols {
                if !seen_vols.insert(volume) {
                    return Err(config_error(format!(
                        "policy {policy} repeats volume {volume}"
                    )));
                }
                if volume != "default" && !volumes.contains(volume) {
                    return Err(config_error(format!(
                        "policy {policy} references unknown volume {volume}"
                    )));
                }
            }
        }
        let mut conn_names = BTreeSet::new();
        for conn in &self.connections {
            if conn.name.trim().is_empty() {
                return Err(config_error("connection names must not be empty"));
            }
            if conn.name.contains("://") {
                return Err(config_error(format!(
                    "connection name '{}' must not contain '://'",
                    conn.name
                )));
            }
            if !conn_names.insert(conn.name.clone()) {
                return Err(config_error(format!(
                    "connection '{}' is repeated",
                    conn.name
                )));
            }
            match &conn.kind {
                ObjectConnectionKind::S3(s3) => {
                    if s3.region.trim().is_empty() {
                        return Err(config_error(format!(
                            "S3 connection '{}' requires a non-empty <region>",
                            conn.name
                        )));
                    }
                    if let Some(ep) = &s3.endpoint {
                        if ep.trim().is_empty() {
                            return Err(config_error(format!(
                                "S3 connection '{}' endpoint must not be empty",
                                conn.name
                            )));
                        }
                        if is_plain_http_endpoint(ep) && !s3.allow_http {
                            return Err(config_error(format!(
                                "S3 connection '{}' uses http:// endpoint without allow_http = true",
                                conn.name
                            )));
                        }
                    }
                    validate_connection_common(&conn.name, &s3.common)?;
                }
                ObjectConnectionKind::R2(r2) => {
                    if r2.account_id.trim().is_empty() && r2.endpoint.is_none() {
                        return Err(config_error(format!(
                            "R2 connection '{}' requires <account_id> (or explicit <endpoint>)",
                            conn.name
                        )));
                    }
                    if let Some(ep) = &r2.endpoint {
                        if ep.trim().is_empty() {
                            return Err(config_error(format!(
                                "R2 connection '{}' endpoint must not be empty",
                                conn.name
                            )));
                        }
                        if is_plain_http_endpoint(ep) && !r2.allow_http {
                            return Err(config_error(format!(
                                "R2 connection '{}' uses http:// endpoint without allow_http = true",
                                conn.name
                            )));
                        }
                    }
                    validate_connection_common(&conn.name, &r2.common)?;
                }
            }
        }
        Ok(())
    }

    /** Volumes (with disk lists) including the implicit `default` volume. */
    pub fn volumes(&self) -> BTreeMap<String, Vec<String>> {
        let mut volumes = BTreeMap::from([("default".to_string(), vec!["default".to_string()])]);
        for volume in &self.volumes {
            volumes.insert(volume.name.clone(), volume.disks.clone());
        }
        volumes
    }

    /** Per-volume local disk usage thresholds (`1..=100`), including `default`. */
    pub fn volume_thresholds(&self) -> BTreeMap<String, u8> {
        let mut thresholds =
            BTreeMap::from([("default".to_string(), DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT)]);
        for volume in &self.volumes {
            thresholds.insert(volume.name.clone(), volume.max_disk_usage_percent);
        }
        thresholds
    }

    /** Ordered volume chains for all policies, including the implicit `default` policy alias. */
    pub fn policies(&self) -> BTreeMap<String, Vec<String>> {
        let mut policies = BTreeMap::from([("default".to_string(), vec!["default".to_string()])]);
        policies.extend(self.policies.clone());
        if !self.default_policy.is_empty()
            && let Some(vols) = policies.get(&self.default_policy).cloned()
        {
            policies.insert("default".to_string(), vols);
        }
        policies
    }
}

fn validate_object_common(
    disk_name: &str,
    common: &ObjectStorageCommon,
    used_dirs: &mut BTreeSet<PathBuf>,
) -> Result<()> {
    if common.bucket.trim().is_empty() {
        return Err(config_error(format!(
            "object disk {disk_name} requires a non-empty <bucket>"
        )));
    }
    validate_object_prefix(&format!("object disk {disk_name}"), &common.prefix)?;
    if common.metadata_path.as_os_str().is_empty() {
        return Err(config_error(format!(
            "object disk {disk_name} requires a non-empty <metadata_path>"
        )));
    }
    if !used_dirs.insert(common.metadata_path.clone()) {
        return Err(config_error(format!(
            "object disk {disk_name} reuses local directory {}",
            common.metadata_path.display()
        )));
    }
    if common.multipart_chunk_size < MIN_MULTIPART_CHUNK_SIZE {
        return Err(config_error(format!(
            "object disk {disk_name} multipart_chunk_size must be at least {MIN_MULTIPART_CHUNK_SIZE} bytes"
        )));
    }
    if common.max_concurrency == 0 {
        return Err(config_error(format!(
            "object disk {disk_name} max_concurrency must be at least 1"
        )));
    }
    if common.request_timeout_ms == 0 {
        return Err(config_error(format!(
            "object disk {disk_name} request_timeout_ms must be greater than 0"
        )));
    }
    if let Some(cache) = &common.cache {
        if cache.path.as_os_str().is_empty() {
            return Err(config_error(format!(
                "object disk {disk_name} cache path must not be empty"
            )));
        }
        if !used_dirs.insert(cache.path.clone()) {
            return Err(config_error(format!(
                "object disk {disk_name} cache path {} conflicts with another configured directory",
                cache.path.display()
            )));
        }
        if !cache.block_size.is_power_of_two()
            || !(MIN_OBJECT_CACHE_BLOCK_SIZE..=MAX_OBJECT_CACHE_BLOCK_SIZE)
                .contains(&cache.block_size)
        {
            return Err(config_error(format!(
                "object disk {disk_name} cache block_size must be a power of two between {MIN_OBJECT_CACHE_BLOCK_SIZE} and {MAX_OBJECT_CACHE_BLOCK_SIZE}, got {}",
                cache.block_size
            )));
        }
    }
    Ok(())
}

fn validate_connection_common(name: &str, common: &ObjectConnectionCommon) -> Result<()> {
    if common.bucket.trim().is_empty() {
        return Err(config_error(format!(
            "object connection '{name}' requires a non-empty <bucket>"
        )));
    }
    validate_object_prefix(&format!("object connection '{name}'"), &common.prefix)?;
    if common.multipart_chunk_size < MIN_MULTIPART_CHUNK_SIZE {
        return Err(config_error(format!(
            "object connection '{name}' multipart_chunk_size must be at least {MIN_MULTIPART_CHUNK_SIZE} bytes"
        )));
    }
    if common.max_concurrency == 0 {
        return Err(config_error(format!(
            "object connection '{name}' max_concurrency must be at least 1"
        )));
    }
    if common.request_timeout_ms == 0 {
        return Err(config_error(format!(
            "object connection '{name}' request_timeout_ms must be greater than 0"
        )));
    }
    Ok(())
}

/**
 * Validate that a disk name is a single safe path segment.
 *
 * Disk names are joined directly into local backup/restore directories (`<dir>/disks/<name>`)
 * and remote backup prefixes (`<prefix>/<name>`), so path separators, traversal segments,
 * NUL bytes, and whitespace-only names must be rejected at configuration time.
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` if `name` is empty, whitespace-only, or not a single normal
 * path component free of `/`, `\`, and NUL.
 */
fn validate_disk_name(name: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(config_error("disk names must not be empty"));
    }
    if name.contains('/') || name.contains('\\') || name.contains('\0') {
        return Err(config_error(format!(
            "disk name '{name}' must not contain path separators or NUL bytes"
        )));
    }
    let mut components = Path::new(name).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(config_error(format!(
            "disk name '{name}' must be a single path segment"
        )));
    }
    Ok(())
}

/**
 * Validate an object-storage key prefix shared by disks and named connections.
 *
 * Empty prefixes (including bare `/`) select the bucket root. Non-empty prefixes must not
 * contain traversal segments (`.` or `..`), empty interior segments (`//`), backslashes, or
 * NUL bytes, which object-storage path parsers reject at runtime.
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` when `prefix` contains an invalid character or path segment.
 */
fn validate_object_prefix(owner: &str, prefix: &str) -> Result<()> {
    if prefix.contains('\\') || prefix.contains('\0') {
        return Err(config_error(format!(
            "{owner} prefix must not contain '\\' or NUL bytes"
        )));
    }
    let trimmed = prefix.trim_matches('/');
    if !trimmed.is_empty()
        && trimmed
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(config_error(format!(
            "{owner} prefix must not contain '..', '.', or empty path segments"
        )));
    }
    Ok(())
}

/** Return `true` if `endpoint` uses an unencrypted `http://` scheme (case-insensitively). */
fn is_plain_http_endpoint(endpoint: &str) -> bool {
    endpoint
        .trim()
        .as_bytes()
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"http://"))
}

/** Construct one configuration error with a stable cause code. */
fn config_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ConfigurationError, message.into())
}

/**
 * Server-level `<backups>` configuration governing online SQL `BACKUP` and `RESTORE`.
 *
 * # Examples
 *
 * ```
 * use coordinator_files::{BackupsConfig, StorageConfig};
 *
 * let cfg = BackupsConfig::default();
 * assert!(cfg.validate(&StorageConfig::default()).is_ok());
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupsConfig {
    /** Allowed local filesystem root directories for `File('<path>')` destinations. */
    pub allowed_paths: Vec<PathBuf>,
    /** Allowed local disk names (from `<storage><disks>`) for `Disk('<disk>', '<subpath>')`. */
    pub allowed_disks: BTreeSet<String>,
    /** Maximum concurrent active backup/restore jobs (`>= 1`, default `4`). */
    pub max_concurrent_jobs: usize,
    /** Default per-job worker concurrency (`1..=64`, default `4`). */
    pub default_max_concurrency: usize,
    /** Default per-job bandwidth cap in bytes/sec (`0` = unlimited). */
    pub default_max_bandwidth: u64,
    /** Maximum completed/cancelled/failed job entries retained in `system.backups` (default `1024`). */
    pub history_limit: usize,
}

impl Default for BackupsConfig {
    fn default() -> Self {
        Self {
            allowed_paths: Vec::new(),
            allowed_disks: BTreeSet::new(),
            max_concurrent_jobs: DEFAULT_BACKUP_MAX_CONCURRENT_JOBS,
            default_max_concurrency: DEFAULT_BACKUP_MAX_CONCURRENCY,
            default_max_bandwidth: 0,
            history_limit: DEFAULT_BACKUP_HISTORY_LIMIT,
        }
    }
}

impl BackupsConfig {
    /**
     * Validate concurrency bounds, allowed local paths, and allowed local disks against `storage`.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if any bound is out of range, an allowed path is empty,
     * or an allowed disk does not exist as a local disk in `storage`.
     */
    pub fn validate(&self, storage: &StorageConfig) -> Result<()> {
        if self.max_concurrent_jobs == 0 {
            return Err(config_error(
                "backups.max_concurrent_jobs must be at least 1",
            ));
        }
        if self.default_max_concurrency == 0
            || self.default_max_concurrency > MAX_BACKUP_CONCURRENCY
        {
            return Err(config_error(format!(
                "backups.default_max_concurrency must be between 1 and {MAX_BACKUP_CONCURRENCY}, got {}",
                self.default_max_concurrency
            )));
        }
        for path in &self.allowed_paths {
            if path.as_os_str().is_empty() {
                return Err(config_error("backups.allowed_path must not be empty"));
            }
        }
        for disk_name in &self.allowed_disks {
            if disk_name.trim().is_empty() {
                return Err(config_error("backups.allowed_disk must not be empty"));
            }
            if disk_name == "default" {
                continue;
            }
            match storage.disks.iter().find(|d| d.name == *disk_name) {
                Some(disk) if matches!(disk.kind, DiskKind::Local { .. }) => {}
                Some(_) => {
                    return Err(config_error(format!(
                        "backups.allowed_disk '{disk_name}' must be a local disk, not an object storage disk"
                    )));
                }
                None => {
                    return Err(config_error(format!(
                        "backups.allowed_disk references unknown disk '{disk_name}'"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_s3_disk(name: &str, prefix: &str) -> DiskConfig {
        let mut s3 = S3DiskConfig::default();
        s3.common.bucket = "analytics".to_string();
        s3.common.prefix = prefix.to_string();
        s3.common.metadata_path = PathBuf::from("/var/lib/cdb/s3-meta");
        DiskConfig::s3(name, s3)
    }

    fn valid_s3_connection(name: &str, prefix: &str) -> ObjectConnectionConfig {
        let mut s3 = S3ConnectionConfig::default();
        s3.common.bucket = "analytics".to_string();
        s3.common.prefix = prefix.to_string();
        ObjectConnectionConfig::s3(name, s3)
    }

    #[test]
    fn rejects_unsafe_disk_names() {
        for bad_name in ["", "   ", ".", "..", "../escape", "a/b", r"a\b", "a\0b"] {
            let cfg = StorageConfig {
                disks: vec![DiskConfig::local(bad_name, "/var/lib/cdb/cold")],
                ..StorageConfig::default()
            };
            let err = cfg
                .validate()
                .expect_err(&format!("expected disk name {bad_name:?} to fail"));
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        }

        let valid = StorageConfig {
            disks: vec![DiskConfig::local("nvme_2", "/var/lib/cdb/cold")],
            ..StorageConfig::default()
        };
        assert!(valid.validate().is_ok());
    }

    #[test]
    fn rejects_invalid_object_disk_and_connection_prefixes() {
        for bad_prefix in [
            "..",
            "cluster/../other",
            ".",
            "cluster/./shard",
            "cluster//shard",
            r"cluster\shard",
            "cluster\0shard",
        ] {
            let disk_cfg = StorageConfig {
                disks: vec![valid_s3_disk("s3_cold", bad_prefix)],
                ..StorageConfig::default()
            };
            let err = disk_cfg
                .validate()
                .expect_err(&format!("expected disk prefix {bad_prefix:?} to fail"));
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

            let conn_cfg = StorageConfig {
                connections: vec![valid_s3_connection("s3_conn", bad_prefix)],
                ..StorageConfig::default()
            };
            let err = conn_cfg.validate().expect_err(&format!(
                "expected connection prefix {bad_prefix:?} to fail"
            ));
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        }

        for good_prefix in ["", "/", "/prod/", "cluster-a/shard-1"] {
            let disk_cfg = StorageConfig {
                disks: vec![valid_s3_disk("s3_cold", good_prefix)],
                ..StorageConfig::default()
            };
            assert!(
                disk_cfg.validate().is_ok(),
                "expected disk prefix {good_prefix:?} to succeed"
            );

            let conn_cfg = StorageConfig {
                connections: vec![valid_s3_connection("s3_conn", good_prefix)],
                ..StorageConfig::default()
            };
            assert!(
                conn_cfg.validate().is_ok(),
                "expected connection prefix {good_prefix:?} to succeed"
            );
        }
    }

    #[test]
    fn rejects_case_insensitive_plain_http_endpoint_without_allow_http() {
        let mut s3 = S3DiskConfig::default();
        s3.common.bucket = "analytics".to_string();
        s3.common.metadata_path = PathBuf::from("/var/lib/cdb/s3-meta");
        s3.endpoint = Some("HTTP://127.0.0.1:9000".to_string());
        s3.allow_http = false;
        let cfg = StorageConfig {
            disks: vec![DiskConfig::s3("s3_cold", s3)],
            ..StorageConfig::default()
        };
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
    }
}
