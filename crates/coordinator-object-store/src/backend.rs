/*!
 * Remote object storage transport ([`ObjectBackend`]) over Apache Arrow's `object_store`,
 * supporting AWS S3, S3-compatible providers (MinIO, Ceph, Wasabi, B2), Cloudflare R2,
 * and an in-memory backend for deterministic unit and integration testing.
 */

use std::fmt;
use std::fs::File;
use std::future::Future;
use std::io::{self, Read, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use coordinator_files::{
    ObjectConnectionCommon, ObjectStoreKind, R2ConnectionConfig, R2DiskConfig, R2Jurisdiction,
    S3ConnectionConfig, S3DiskConfig,
};
use coordinator_types::{Error, ErrorCode, Result};
use futures::stream::{self, StreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    ClientOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    RetryConfig,
};
use tokio::runtime::{Builder as RuntimeBuilder, Handle as RuntimeHandle, Runtime};

/** Snapshot of remote HTTP/API counters exposed through `system.storage_cache`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackendMetricsSnapshot {
    pub get_requests: u64,
    pub get_bytes: u64,
    pub put_requests: u64,
    pub put_bytes: u64,
    pub delete_requests: u64,
    pub has_failed: bool,
}

/** Lock-free atomic telemetry counters for one [`ObjectBackend`]. */
#[derive(Debug, Default)]
pub struct BackendMetrics {
    pub get_requests: AtomicU64,
    pub get_bytes: AtomicU64,
    pub put_requests: AtomicU64,
    pub put_bytes: AtomicU64,
    pub delete_requests: AtomicU64,
    pub has_failed: AtomicBool,
}

impl BackendMetrics {
    /** Read an approximate point-in-time snapshot of all counters. */
    pub fn snapshot(&self) -> BackendMetricsSnapshot {
        BackendMetricsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            put_bytes: self.put_bytes.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            has_failed: self.has_failed.load(Ordering::Relaxed),
        }
    }
}

/**
 * Sync-to-async bridge allowing synchronous [`FileStore`](coordinator_files::FileStore)
 * implementations to execute async `object_store` I/O safely from both OS worker threads
 * and Tokio runtime threads without deadlocking.
 */
pub struct RuntimeBridge {
    handle: RuntimeHandle,
    _owned: Option<Runtime>,
}

impl fmt::Debug for RuntimeBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeBridge")
            .field("owned", &self._owned.is_some())
            .finish()
    }
}

impl RuntimeBridge {
    /** Attach to an existing multi-threaded Tokio runtime handle. */
    pub fn from_handle(handle: RuntimeHandle) -> Self {
        Self {
            handle,
            _owned: None,
        }
    }

    /**
     * Spawn a dedicated lightweight multi-threaded Tokio runtime for object I/O.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if OS worker threads cannot be created.
     */
    pub fn new_owned(worker_threads: usize) -> Result<Self> {
        let rt = RuntimeBuilder::new_multi_thread()
            .worker_threads(worker_threads.clamp(2, 8))
            .thread_name("cdb-obj-io")
            .enable_all()
            .build()
            .map_err(|err| {
                Error::new(
                    ErrorCode::IoError,
                    format!("failed to start object storage async runtime: {err}"),
                )
            })?;
        let handle = rt.handle().clone();
        Ok(Self {
            handle,
            _owned: Some(rt),
        })
    }

    /** Run an async future to completion safely from any calling thread context. */
    pub fn block_on<F>(&self, fut: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        match RuntimeHandle::try_current() {
            Ok(current) => match current.runtime_flavor() {
                tokio::runtime::RuntimeFlavor::MultiThread => {
                    tokio::task::block_in_place(|| self.handle.block_on(fut))
                }
                _ => std::thread::scope(|scope| {
                    let handle = self.handle.clone();
                    scope
                        .spawn(move || handle.block_on(fut))
                        .join()
                        .expect("object storage bridge thread panicked")
                }),
            },
            Err(_) => self.handle.block_on(fut),
        }
    }
}

/**
 * Concrete remote object storage client wrapping `Arc<dyn ObjectStore>`, vendor metadata,
 * key prefixing, multipart upload helpers, and atomic I/O counters.
 */
pub struct ObjectBackend {
    kind: ObjectStoreKind,
    bucket_identity: String,
    bucket_root_identity: String,
    display_uri: String,
    prefix: String,
    store: Arc<dyn ObjectStore>,
    runtime: Arc<RuntimeBridge>,
    metrics: Arc<BackendMetrics>,
    multipart_chunk_size: u64,
    max_concurrency: usize,
}

impl fmt::Debug for ObjectBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectBackend")
            .field("kind", &self.kind)
            .field("bucket_identity", &self.bucket_identity)
            .field("bucket_root_identity", &self.bucket_root_identity)
            .field("display_uri", &self.display_uri)
            .field("prefix", &self.prefix)
            .field("multipart_chunk_size", &self.multipart_chunk_size)
            .field("max_concurrency", &self.max_concurrency)
            .finish()
    }
}

impl ObjectBackend {
    /**
     * Build an AWS S3 or S3-compatible backend from [`S3DiskConfig`].
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if credentials, endpoint, or builder options are invalid.
     */
    pub fn from_s3(cfg: &S3DiskConfig, runtime: Arc<RuntimeBridge>) -> Result<Self> {
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&cfg.common.bucket)
            .with_region(&cfg.region)
            .with_virtual_hosted_style_request(!cfg.force_path_style)
            .with_allow_http(cfg.allow_http)
            .with_client_options(client_options(
                cfg.common.request_timeout_ms,
                cfg.allow_http,
            ))
            .with_retry(retry_config(cfg.common.max_retries));

        if let Some(endpoint) = &cfg.endpoint {
            builder = builder.with_endpoint(endpoint);
        }

        let (ak, sk, tok) = resolve_s3_credentials(cfg);
        if let (Some(ak), Some(sk)) = (ak, sk) {
            builder = builder.with_access_key_id(ak).with_secret_access_key(sk);
            if let Some(token) = tok {
                builder = builder.with_token(token);
            }
        } else if cfg.common.credentials_from_env {
            builder = AmazonS3Builder::from_env()
                .with_bucket_name(&cfg.common.bucket)
                .with_region(&cfg.region)
                .with_virtual_hosted_style_request(!cfg.force_path_style)
                .with_allow_http(cfg.allow_http)
                .with_client_options(client_options(
                    cfg.common.request_timeout_ms,
                    cfg.allow_http,
                ))
                .with_retry(retry_config(cfg.common.max_retries));
            if let Some(endpoint) = &cfg.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
        }

        let store = builder.build().map_err(|err| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "failed to initialize S3 client for bucket {}: {err}",
                    cfg.common.bucket
                ),
            )
        })?;

        let bucket_identity = cfg.bucket_identity();
        let prefix = cfg.common.normalized_prefix().to_string();
        let bucket_root_identity = strip_identity_prefix(&bucket_identity, &prefix);

        Ok(Self {
            kind: ObjectStoreKind::S3,
            bucket_identity,
            bucket_root_identity,
            display_uri: cfg.display_uri(),
            prefix,
            store: Arc::new(store),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size: cfg.common.multipart_chunk_size,
            max_concurrency: cfg.common.max_concurrency,
        })
    }

    /**
     * Build a Cloudflare R2 backend from [`R2DiskConfig`].
     *
     * Automatically configures the jurisdiction-specific R2 endpoint, `region = "auto"`,
     * path-style addressing, and R2-compatible multipart upload settings.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if endpoint or credentials cannot be configured.
     */
    pub fn from_r2(cfg: &R2DiskConfig, runtime: Arc<RuntimeBridge>) -> Result<Self> {
        let endpoint = cfg.resolved_endpoint();
        let mut builder = AmazonS3Builder::new()
            .with_endpoint(&endpoint)
            .with_bucket_name(&cfg.common.bucket)
            .with_region("auto")
            .with_virtual_hosted_style_request(false)
            .with_allow_http(cfg.allow_http)
            .with_client_options(client_options(
                cfg.common.request_timeout_ms,
                cfg.allow_http,
            ))
            .with_retry(retry_config(cfg.common.max_retries));

        let (ak, sk, tok) = resolve_r2_credentials(cfg);
        if let (Some(ak), Some(sk)) = (ak, sk) {
            builder = builder.with_access_key_id(ak).with_secret_access_key(sk);
            if let Some(token) = tok {
                builder = builder.with_token(token);
            }
        } else {
            builder = builder.with_skip_signature(true);
        }

        let store = builder.build().map_err(|err| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "failed to initialize Cloudflare R2 client for bucket {}: {err}",
                    cfg.common.bucket
                ),
            )
        })?;

        let bucket_identity = cfg.bucket_identity();
        let prefix = cfg.common.normalized_prefix().to_string();
        let bucket_root_identity = strip_identity_prefix(&bucket_identity, &prefix);

        Ok(Self {
            kind: ObjectStoreKind::R2,
            bucket_identity,
            bucket_root_identity,
            display_uri: cfg.display_uri(),
            prefix,
            store: Arc::new(store),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size: cfg.common.multipart_chunk_size,
            max_concurrency: cfg.common.max_concurrency,
        })
    }

    /** Build an AWS S3 or S3-compatible backend from [`S3ConnectionConfig`]. */
    pub fn from_s3_connection(
        cfg: &S3ConnectionConfig,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        Self::build_s3(
            &cfg.common.bucket,
            &cfg.region,
            cfg.endpoint.as_deref(),
            cfg.force_path_style,
            cfg.allow_http,
            None,
            cfg.common.normalized_prefix(),
            resolve_connection_s3_credentials(&cfg.common),
            cfg.common.credentials_from_env,
            !cfg.common.credentials_from_env
                && cfg.common.access_key_id.is_none()
                && cfg.common.secret_access_key.is_none(),
            cfg.common.request_timeout_ms,
            cfg.common.max_retries,
            cfg.common.multipart_chunk_size,
            cfg.common.max_concurrency,
            cfg.display_uri(),
            runtime,
        )
    }

    /** Build a Cloudflare R2 backend from [`R2ConnectionConfig`]. */
    pub fn from_r2_connection(
        cfg: &R2ConnectionConfig,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        let endpoint = cfg.resolved_endpoint();
        Self::build_r2(
            &cfg.common.bucket,
            &endpoint,
            cfg.allow_http,
            None,
            cfg.common.normalized_prefix(),
            resolve_connection_r2_credentials(&cfg.common),
            cfg.common.request_timeout_ms,
            cfg.common.max_retries,
            cfg.common.multipart_chunk_size,
            cfg.common.max_concurrency,
            cfg.display_uri(),
            runtime,
        )
    }

    /** Build an ad-hoc S3 backend from inline SQL parameters. */
    #[allow(clippy::too_many_arguments)]
    pub fn from_inline_s3(
        bucket: &str,
        region: &str,
        endpoint: Option<&str>,
        force_path_style: bool,
        allow_http: bool,
        block_private_networks: bool,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        session_token: Option<String>,
        nosign: bool,
        request_timeout_ms: u64,
        max_retries: usize,
        multipart_chunk_size: u64,
        max_concurrency: usize,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        let display_uri = format!("s3://{bucket}/");
        let skip_sig = nosign || (access_key_id.is_none() && secret_access_key.is_none());
        Self::build_s3(
            bucket,
            region,
            endpoint,
            force_path_style,
            allow_http,
            Some(block_private_networks),
            "",
            (access_key_id, secret_access_key, session_token),
            false,
            skip_sig,
            request_timeout_ms,
            max_retries,
            multipart_chunk_size,
            max_concurrency,
            display_uri,
            runtime,
        )
    }

    /** Build an ad-hoc Cloudflare R2 backend from inline SQL parameters. */
    #[allow(clippy::too_many_arguments)]
    pub fn from_inline_r2(
        bucket: &str,
        account_id: &str,
        jurisdiction: R2Jurisdiction,
        endpoint_override: Option<&str>,
        allow_http: bool,
        block_private_networks: bool,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        session_token: Option<String>,
        nosign: bool,
        request_timeout_ms: u64,
        max_retries: usize,
        multipart_chunk_size: u64,
        max_concurrency: usize,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        let endpoint = endpoint_override
            .map(|ep| ep.trim_end_matches('/').to_string())
            .unwrap_or_else(|| jurisdiction.endpoint_url(account_id));
        let display_uri = format!("r2://{bucket}/");
        let creds = if nosign {
            (None, None, None)
        } else {
            (access_key_id, secret_access_key, session_token)
        };
        Self::build_r2(
            bucket,
            &endpoint,
            allow_http,
            Some(block_private_networks),
            "",
            creds,
            request_timeout_ms,
            max_retries,
            multipart_chunk_size,
            max_concurrency,
            display_uri,
            runtime,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_s3(
        bucket: &str,
        region: &str,
        endpoint: Option<&str>,
        force_path_style: bool,
        allow_http: bool,
        inline_ssrf_block_private: Option<bool>,
        prefix: &str,
        creds: (Option<String>, Option<String>, Option<String>),
        credentials_from_env: bool,
        skip_signature: bool,
        request_timeout_ms: u64,
        max_retries: usize,
        multipart_chunk_size: u64,
        max_concurrency: usize,
        display_uri: String,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_virtual_hosted_style_request(!force_path_style)
            .with_allow_http(allow_http)
            .with_client_options(client_options(request_timeout_ms, allow_http))
            .with_retry(retry_config(max_retries));

        if let Some(block_private) = inline_ssrf_block_private {
            builder = builder.with_http_connector(InlineHttpConnector {
                block_private_networks: block_private,
                timeout_ms: request_timeout_ms,
                allow_http,
            });
        }

        if let Some(ep) = endpoint {
            builder = builder.with_endpoint(ep);
        }

        let (ak, sk, tok) = creds;
        if skip_signature {
            builder = builder.with_skip_signature(true);
        } else if let (Some(ak), Some(sk)) = (ak, sk) {
            builder = builder.with_access_key_id(ak).with_secret_access_key(sk);
            if let Some(token) = tok {
                builder = builder.with_token(token);
            }
        } else if credentials_from_env {
            builder = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_region(region)
                .with_virtual_hosted_style_request(!force_path_style)
                .with_allow_http(allow_http)
                .with_client_options(client_options(request_timeout_ms, allow_http))
                .with_retry(retry_config(max_retries));
            if let Some(ep) = endpoint {
                builder = builder.with_endpoint(ep);
            }
        } else {
            builder = builder.with_skip_signature(true);
        }

        let store = builder.build().map_err(|err| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("failed to initialize S3 client for bucket {bucket}: {err}"),
            )
        })?;

        let ep_id = endpoint.unwrap_or("aws").trim_end_matches('/');
        let bucket_root_identity = format!("s3:{ep_id}:{region}:{bucket}");
        let bucket_identity = if prefix.is_empty() {
            bucket_root_identity.clone()
        } else {
            format!("{bucket_root_identity}/{prefix}")
        };

        Ok(Self {
            kind: ObjectStoreKind::S3,
            bucket_identity,
            bucket_root_identity,
            display_uri,
            prefix: prefix.to_string(),
            store: Arc::new(store),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size,
            max_concurrency: max_concurrency.max(1),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn build_r2(
        bucket: &str,
        endpoint: &str,
        allow_http: bool,
        inline_ssrf_block_private: Option<bool>,
        prefix: &str,
        creds: (Option<String>, Option<String>, Option<String>),
        request_timeout_ms: u64,
        max_retries: usize,
        multipart_chunk_size: u64,
        max_concurrency: usize,
        display_uri: String,
        runtime: Arc<RuntimeBridge>,
    ) -> Result<Self> {
        let mut builder = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region("auto")
            .with_virtual_hosted_style_request(false)
            .with_allow_http(allow_http)
            .with_client_options(client_options(request_timeout_ms, allow_http))
            .with_retry(retry_config(max_retries));

        if let Some(block_private) = inline_ssrf_block_private {
            builder = builder.with_http_connector(InlineHttpConnector {
                block_private_networks: block_private,
                timeout_ms: request_timeout_ms,
                allow_http,
            });
        }

        let (ak, sk, tok) = creds;
        if let (Some(ak), Some(sk)) = (ak, sk) {
            builder = builder.with_access_key_id(ak).with_secret_access_key(sk);
            if let Some(token) = tok {
                builder = builder.with_token(token);
            }
        } else {
            builder = builder.with_skip_signature(true);
        }

        let store = builder.build().map_err(|err| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("failed to initialize Cloudflare R2 client for bucket {bucket}: {err}"),
            )
        })?;

        let bucket_root_identity = format!("r2:{endpoint}:{bucket}");
        let bucket_identity = if prefix.is_empty() {
            bucket_root_identity.clone()
        } else {
            format!("{bucket_root_identity}/{prefix}")
        };

        Ok(Self {
            kind: ObjectStoreKind::R2,
            bucket_identity,
            bucket_root_identity,
            display_uri,
            prefix: prefix.to_string(),
            store: Arc::new(store),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size,
            max_concurrency: max_concurrency.max(1),
        })
    }

    /**
     * Build an in-memory [`ObjectBackend`] backed by a shared `Arc<InMemory>` bucket.
     * Useful for deterministic unit tests, multi-node zero-copy replication tests, and
     * cold-start recovery tests without external network dependencies.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn from_in_memory(
        kind: ObjectStoreKind,
        bucket_identity: impl Into<String>,
        display_uri: impl Into<String>,
        prefix: impl Into<String>,
        memory: Arc<InMemory>,
        runtime: Arc<RuntimeBridge>,
        multipart_chunk_size: u64,
        max_concurrency: usize,
    ) -> Self {
        let bucket_identity = bucket_identity.into();
        let prefix = prefix.into().trim_matches('/').to_string();
        let bucket_root_identity = strip_identity_prefix(&bucket_identity, &prefix);
        Self {
            kind,
            bucket_identity,
            bucket_root_identity,
            display_uri: display_uri.into(),
            prefix,
            store: memory,
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size: multipart_chunk_size.max(64 * 1024),
            max_concurrency: max_concurrency.max(1),
        }
    }

    /** Vendor kind (`S3` or `R2`). */
    pub const fn kind(&self) -> ObjectStoreKind {
        self.kind
    }

    /** Canonical non-secret bucket identity used for shared-bucket replica matching. */
    pub fn bucket_identity(&self) -> &str {
        &self.bucket_identity
    }

    /** Canonical non-secret bucket root identity without prefix (for same-bucket `CopyObject` checks). */
    pub fn bucket_root_identity(&self) -> &str {
        &self.bucket_root_identity
    }

    /** Display URI (`s3://...` or `r2://...`) for `system.storage_targets.root_path`. */
    pub fn display_uri(&self) -> &str {
        &self.display_uri
    }

    /** Configured normalized prefix inside the bucket (empty if root). */
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /** Configured uniform multipart chunk size in bytes. */
    pub const fn multipart_chunk_size(&self) -> u64 {
        self.multipart_chunk_size
    }

    /** Configured maximum concurrency for parallel uploads/deletes. */
    pub const fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    /** Reference to the shared runtime bridge. */
    pub fn runtime(&self) -> &Arc<RuntimeBridge> {
        &self.runtime
    }

    /** Point-in-time snapshot of remote I/O counters. */
    pub fn metrics_snapshot(&self) -> BackendMetricsSnapshot {
        self.metrics.snapshot()
    }

    /** Build the full remote object key for an immutable blob UUID under an arbitrary prefix. */
    pub fn blob_key_under(prefix: &str, blob_id: u128) -> String {
        let hex = format!("{blob_id:032x}");
        let shard = &hex[..2];
        let trimmed = prefix.trim_matches('/');
        if trimmed.is_empty() {
            format!("blobs/{shard}/{hex}.blob")
        } else {
            format!("{trimmed}/blobs/{shard}/{hex}.blob")
        }
    }

    /** Build the full remote object key for an immutable blob UUID. */
    pub fn blob_key(&self, blob_id: u128) -> String {
        Self::blob_key_under(&self.prefix, blob_id)
    }

    /** Build a remote object key under `<prefix>/_meta/<name>`. */
    pub fn meta_key(&self, name: &str) -> String {
        if self.prefix.is_empty() {
            format!("_meta/{name}")
        } else {
            format!("{}/_meta/{name}", self.prefix)
        }
    }

    /** Upload a whole immutable buffer in a single `PUT` request. */
    pub fn put_single(&self, key: &str, data: Bytes) -> Result<()> {
        self.put_single_mode(key, data, false)
    }

    /**
     * Upload a single buffer with optional `if_not_exists` (`PutMode::Create`) guard.
     *
     * # Errors
     *
     * Returns `OBJECT_STORAGE_ERROR` when the key already exists under `if_not_exists = true`
     * or when the remote `PUT` fails.
     */
    pub fn put_single_mode(&self, key: &str, data: Bytes, if_not_exists: bool) -> Result<()> {
        let obj_path = parse_key(key)?;
        let len = data.len() as u64;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        let mode = if if_not_exists {
            PutMode::Create
        } else {
            PutMode::Overwrite
        };
        self.runtime.block_on(async move {
            match store
                .put_opts(
                    &obj_path,
                    PutPayload::from(data),
                    PutOptions {
                        mode,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    metrics.put_requests.fetch_add(1, Ordering::Relaxed);
                    metrics.put_bytes.fetch_add(len, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(())
                }
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("PUT", key, err))
                }
            }
        })
    }

    /**
     * Atomically create a new remote object with `PutMode::Create`, returning `Ok(true)` if
     * the object was created or `Ok(false)` if an object already exists at `key`.
     *
     * Used for atomic manifest publication (`backup.json` / `cluster_backup.json`) so callers
     * can map `Ok(false)` directly to `BACKUP_ALREADY_EXISTS` without inspecting error text.
     *
     * # Errors
     *
     * Returns `OBJECT_STORAGE_ERROR` on invalid keys or remote transport/permission failures.
     */
    pub fn put_atomic_create(&self, key: &str, data: Bytes) -> Result<bool> {
        let obj_path = parse_key(key)?;
        let len = data.len() as u64;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store
                .put_opts(
                    &obj_path,
                    PutPayload::from(data),
                    PutOptions {
                        mode: PutMode::Create,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    metrics.put_requests.fetch_add(1, Ordering::Relaxed);
                    metrics.put_bytes.fetch_add(len, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(true)
                }
                Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("PUT(Create)", key, err))
                }
            }
        })
    }

    /**
     * Fetch object metadata (`HEAD`), returning `Ok(None)` when the key does not exist.
     *
     * # Errors
     *
     * Returns `OBJECT_STORAGE_ERROR` on invalid keys or remote transport/permission failures.
     */
    pub fn head(&self, key: &str) -> Result<Option<RemoteObjectMeta>> {
        let obj_path = parse_key(key)?;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store.head(&obj_path).await {
                Ok(meta) => {
                    metrics.get_requests.fetch_add(1, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(Some(RemoteObjectMeta {
                        key: meta.location.to_string(),
                        size: meta.size,
                        e_tag: meta.e_tag,
                        last_modified_secs: Some(meta.last_modified.timestamp()),
                    }))
                }
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("HEAD", key, err))
                }
            }
        })
    }

    /**
     * List remote objects under `prefix`, sorted lexicographically by key and bounded by
     * `max_entries`.
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` if more than `max_entries` objects match, or
     * `OBJECT_STORAGE_ERROR` on remote list failures.
     */
    pub fn list_prefix(&self, prefix: &str, max_entries: usize) -> Result<Vec<RemoteObjectMeta>> {
        let prefix_path = if prefix.trim_matches('/').is_empty() {
            None
        } else {
            Some(parse_key(prefix.trim_matches('/'))?)
        };
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        let mut entries = self.runtime.block_on(async move {
            let mut stream = store.list(prefix_path.as_ref());
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                match item {
                    Ok(meta) => {
                        if out.len() >= max_entries {
                            return Err(Error::new(
                                ErrorCode::SqlLimitExceeded,
                                format!(
                                    "Object storage listing exceeds the limit of {max_entries} objects"
                                ),
                            ));
                        }
                        out.push(RemoteObjectMeta {
                            key: meta.location.to_string(),
                            size: meta.size,
                            e_tag: meta.e_tag,
                            last_modified_secs: Some(meta.last_modified.timestamp()),
                        });
                    }
                    Err(err) => {
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        return Err(obj_err("LIST", prefix, err));
                    }
                }
            }
            metrics.get_requests.fetch_add(1, Ordering::Relaxed);
            metrics.has_failed.store(false, Ordering::Relaxed);
            Ok(out)
        })?;
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(entries)
    }

    /**
     * Open a bounded-memory streaming reader over a remote object (`GET` streamed chunk by chunk).
     *
     * # Errors
     *
     * Returns `OBJECT_STORAGE_ERROR` if opening the remote stream fails.
     */
    pub fn open_stream(&self, key: &str) -> Result<ObjectStreamReader> {
        let obj_path = parse_key(key)?;
        let key_owned = key.to_string();
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        let result = self.runtime.block_on(async move {
            match store.get(&obj_path).await {
                Ok(res) => {
                    metrics.get_requests.fetch_add(1, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(res)
                }
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("GetObject", &key_owned, err))
                }
            }
        })?;
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(4);
        let metrics_stream = Arc::clone(&self.metrics);
        let key_err = key.to_string();
        self.runtime.handle.spawn(async move {
            let mut body = result.into_stream();
            while let Some(chunk) = body.next().await {
                match chunk {
                    Ok(bytes) => {
                        metrics_stream
                            .get_bytes
                            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        if tx.send(Ok(bytes)).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        metrics_stream.has_failed.store(true, Ordering::Relaxed);
                        let _ = tx
                            .send(Err(obj_err("GetObjectStream", &key_err, err)))
                            .await;
                        break;
                    }
                }
            }
        });
        Ok(ObjectStreamReader {
            runtime: Arc::clone(&self.runtime),
            rx,
            current: Bytes::new(),
            offset: 0,
            finished: false,
        })
    }

    /**
     * Open a streaming object writer (`PUT` for small objects, uniform-part Multipart Upload for
     * large objects, with automatic abort on drop if not finished).
     */
    pub fn open_writer(
        self: &Arc<Self>,
        key: &str,
        if_not_exists: bool,
    ) -> Result<ObjectMultipartWriter> {
        let _ = parse_key(key)?;
        Ok(ObjectMultipartWriter::new(
            Arc::clone(self),
            key.to_string(),
            if_not_exists,
        ))
    }

    /**
     * Stream a staged local file to remote storage using single `PUT` (when smaller than
     * `multipart_chunk_size`) or uniform-part Multipart Upload (bounded concurrency, aborted
     * automatically on error).
     */
    pub fn put_file(&self, key: &str, file: &File, total_len: u64) -> Result<()> {
        if total_len <= self.multipart_chunk_size {
            let mut buf = vec![0u8; total_len as usize];
            if total_len > 0 {
                file.read_exact_at(&mut buf, 0).map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("failed to read staged file for {key}: {err}"),
                    )
                })?;
            }
            return self.put_single(key, Bytes::from(buf));
        }

        let obj_path = parse_key(key)?;
        let chunk_size = self.multipart_chunk_size;
        let max_inflight = self.max_concurrency.max(1);
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        let file = file.try_clone().map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!("failed to clone staged file handle for {key}: {err}"),
            )
        })?;

        self.runtime.block_on(async move {
            let mut upload = store.put_multipart(&obj_path).await.map_err(|err| {
                metrics.has_failed.store(true, Ordering::Relaxed);
                obj_err("CreateMultipartUpload", key, err)
            })?;

            let mut offset = 0u64;
            let mut parts_uploaded = 0u64;
            let mut in_flight: tokio::task::JoinSet<std::result::Result<(), object_store::Error>> =
                tokio::task::JoinSet::new();

            while offset < total_len {
                // Keep at most `max_inflight` UploadPart tasks running concurrently using a
                // sliding window so parts upload in parallel without buffering extra chunks.
                while in_flight.len() >= max_inflight {
                    match in_flight.join_next().await {
                        Some(Ok(Ok(()))) => {}
                        Some(Ok(Err(err))) => {
                            in_flight.abort_all();
                            while in_flight.join_next().await.is_some() {}
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(obj_err("UploadPart", key, err));
                        }
                        Some(Err(join_err)) => {
                            in_flight.abort_all();
                            while in_flight.join_next().await.is_some() {}
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(Error::new(
                                ErrorCode::ObjectStorageError,
                                format!("multipart UploadPart task failed for {key}: {join_err}"),
                            ));
                        }
                        None => break,
                    }
                }

                let len = (total_len - offset).min(chunk_size) as usize;
                let mut buf = vec![0u8; len];
                if let Err(err) = file.read_exact_at(&mut buf, offset) {
                    in_flight.abort_all();
                    while in_flight.join_next().await.is_some() {}
                    let _ = upload.abort().await;
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed to read staged multipart slice at {offset} for {key}: {err}"
                        ),
                    ));
                }
                offset += len as u64;
                // `MultipartUpload::put_part` returns a lazy future; spawn it immediately so
                // multiple parts execute concurrently on the object-I/O runtime.
                let fut = upload.put_part(PutPayload::from(Bytes::from(buf)));
                in_flight.spawn(fut);
                parts_uploaded += 1;
            }

            while let Some(res) = in_flight.join_next().await {
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        in_flight.abort_all();
                        while in_flight.join_next().await.is_some() {}
                        let _ = upload.abort().await;
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        return Err(obj_err("UploadPart", key, err));
                    }
                    Err(join_err) => {
                        in_flight.abort_all();
                        while in_flight.join_next().await.is_some() {}
                        let _ = upload.abort().await;
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        return Err(Error::new(
                            ErrorCode::ObjectStorageError,
                            format!("multipart UploadPart task failed for {key}: {join_err}"),
                        ));
                    }
                }
            }

            if let Err(err) = upload.complete().await {
                let _ = upload.abort().await;
                metrics.has_failed.store(true, Ordering::Relaxed);
                return Err(obj_err("CompleteMultipartUpload", key, err));
            }

            metrics
                .put_requests
                .fetch_add(parts_uploaded + 2, Ordering::Relaxed);
            metrics.put_bytes.fetch_add(total_len, Ordering::Relaxed);
            metrics.has_failed.store(false, Ordering::Relaxed);
            Ok(())
        })
    }

    /** Fetch an exact byte range `[range.start, range.end)` from a remote immutable object. */
    pub fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let obj_path = parse_key(key)?;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store.get_range(&obj_path, range).await {
                Ok(bytes) => {
                    metrics.get_requests.fetch_add(1, Ordering::Relaxed);
                    metrics
                        .get_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(bytes)
                }
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("GetRange", key, err))
                }
            }
        })
    }

    /** Fetch a whole small object (e.g. `_meta/latest.json`), returning `Ok(None)` if not found. */
    pub fn get_bytes(&self, key: &str) -> Result<Option<Bytes>> {
        let obj_path = parse_key(key)?;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store.get(&obj_path).await {
                Ok(res) => match res.bytes().await {
                    Ok(bytes) => {
                        metrics.get_requests.fetch_add(1, Ordering::Relaxed);
                        metrics
                            .get_bytes
                            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        metrics.has_failed.store(false, Ordering::Relaxed);
                        Ok(Some(bytes))
                    }
                    Err(err) => {
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        Err(obj_err("GetObjectBody", key, err))
                    }
                },
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("GetObject", key, err))
                }
            }
        })
    }

    /**
     * Issue a server-side `CopyObject` within the same bucket from `from_key` to `to_key`
     * without transferring object bytes through the CoordinatorDB host.
     *
     * # Errors
     *
     * Returns `OBJECT_STORAGE_ERROR` if either key is invalid, the source object does not exist,
     * or the remote server-side copy request fails.
     */
    pub fn copy_object(&self, from_key: &str, to_key: &str) -> Result<()> {
        let src = parse_key(from_key)?;
        let dst = parse_key(to_key)?;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store.copy(&src, &dst).await {
                Ok(()) => {
                    metrics.put_requests.fetch_add(1, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(())
                }
                Err(err) => {
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    Err(obj_err("CopyObject", to_key, err))
                }
            }
        })
    }

    /**
     * Delete a batch of remote object keys using `delete_stream` (up to 1000 per S3/R2 batch).
     * Missing objects (`NotFound`) are treated as already deleted.
     */
    pub fn delete_batch(&self, keys: &[String]) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut parsed = Vec::with_capacity(keys.len());
        for key in keys {
            parsed.push(parse_key(key)?);
        }
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            let locations = stream::iter(parsed.into_iter().map(Ok)).boxed();
            let mut results = store.delete_stream(locations);
            let mut deleted = 0usize;
            while let Some(res) = results.next().await {
                match res {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {
                        deleted += 1;
                    }
                    Err(err) => {
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        return Err(Error::new(
                            ErrorCode::ObjectStorageError,
                            format!("object storage batch delete failed: {err}"),
                        ));
                    }
                }
            }
            metrics
                .delete_requests
                .fetch_add(deleted as u64, Ordering::Relaxed);
            metrics.has_failed.store(false, Ordering::Relaxed);
            Ok(deleted)
        })
    }

    /**
     * List up to `max_entries` objects under `prefix` and delete them in batches.
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` if the prefix holds more than `max_entries` objects, or
     * `OBJECT_STORAGE_ERROR` on remote list/delete failures.
     */
    pub fn delete_prefix(&self, prefix: &str, max_entries: usize) -> Result<usize> {
        let entries = self.list_prefix(prefix, max_entries)?;
        if entries.is_empty() {
            return Ok(0);
        }
        let keys: Vec<String> = entries.into_iter().map(|m| m.key).collect();
        self.delete_batch(&keys)
    }
}

fn strip_identity_prefix(identity: &str, prefix: &str) -> String {
    if prefix.is_empty() {
        return identity.to_string();
    }
    let suffix = format!("/{prefix}");
    identity
        .strip_suffix(&suffix)
        .unwrap_or(identity)
        .to_string()
}

fn parse_key(key: &str) -> Result<ObjectPath> {
    ObjectPath::parse(key).map_err(|err| {
        Error::new(
            ErrorCode::ObjectStorageError,
            format!("invalid remote object key {key:?}: {err}"),
        )
    })
}

fn obj_err(op: &str, key: &str, err: object_store::Error) -> Error {
    Error::new(
        ErrorCode::ObjectStorageError,
        format!("object storage {op} failed for key {key:?}: {err}"),
    )
}

fn client_options(timeout_ms: u64, allow_http: bool) -> ClientOptions {
    ClientOptions::new()
        .with_timeout(Duration::from_millis(timeout_ms))
        .with_allow_http(allow_http)
}

/**
 * Custom [`object_store::client::HttpConnector`] for inline SQL S3/R2 endpoints that:
 * 1. Disables automatic HTTP 30x redirects so an attacker endpoint cannot redirect into
 *    cloud metadata or internal services.
 * 2. Validates every DNS-resolved IP address at connect time via [`ValidatingReqwestResolver`]
 *    to close DNS rebinding TOCTOU windows.
 */
#[derive(Debug)]
struct InlineHttpConnector {
    block_private_networks: bool,
    timeout_ms: u64,
    allow_http: bool,
}

#[derive(Debug)]
struct ValidatingReqwestResolver {
    block_private_networks: bool,
}

impl reqwest::dns::Resolve for ValidatingReqwestResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        let block_private = self.block_private_networks;
        Box::pin(async move {
            use std::net::{SocketAddr, ToSocketAddrs};
            let resolved: std::result::Result<Vec<SocketAddr>, std::io::Error> =
                tokio::task::spawn_blocking(move || {
                    let addrs: Vec<SocketAddr> = (host.as_str(), 0).to_socket_addrs()?.collect();
                    if addrs.is_empty() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::AddrNotAvailable,
                            format!("host {host:?} resolved to no IP addresses"),
                        ));
                    }
                    for addr in &addrs {
                        crate::provider::check_ip(addr.ip(), block_private).map_err(|err| {
                            std::io::Error::new(std::io::ErrorKind::PermissionDenied, err)
                        })?;
                    }
                    Ok(addrs)
                })
                .await
                .map_err(|err| std::io::Error::other(format!("DNS resolver task failed: {err}")))?;
            let addrs = resolved?;
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

impl object_store::client::HttpConnector for InlineHttpConnector {
    fn connect(
        &self,
        _options: &ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        let client = reqwest::ClientBuilder::new()
            .redirect(reqwest::redirect::Policy::none())
            .https_only(!self.allow_http)
            .timeout(Duration::from_millis(self.timeout_ms))
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .dns_resolver(Arc::new(ValidatingReqwestResolver {
                block_private_networks: self.block_private_networks,
            }))
            .build()
            .map_err(|err| object_store::Error::Generic {
                store: "inline-object-store",
                source: Box::new(err),
            })?;
        Ok(object_store::client::HttpClient::new(client))
    }
}

fn retry_config(max_retries: usize) -> RetryConfig {
    RetryConfig {
        max_retries,
        ..RetryConfig::default()
    }
}

fn resolve_s3_credentials(cfg: &S3DiskConfig) -> (Option<String>, Option<String>, Option<String>) {
    if cfg.common.access_key_id.is_some() || cfg.common.secret_access_key.is_some() {
        return (
            cfg.common.access_key_id.clone(),
            cfg.common.secret_access_key.clone(),
            cfg.common.session_token.clone(),
        );
    }
    if cfg.common.credentials_from_env {
        return (
            std::env::var("AWS_ACCESS_KEY_ID").ok(),
            std::env::var("AWS_SECRET_ACCESS_KEY").ok(),
            std::env::var("AWS_SESSION_TOKEN").ok(),
        );
    }
    (None, None, None)
}

fn resolve_r2_credentials(cfg: &R2DiskConfig) -> (Option<String>, Option<String>, Option<String>) {
    if cfg.common.access_key_id.is_some() || cfg.common.secret_access_key.is_some() {
        return (
            cfg.common.access_key_id.clone(),
            cfg.common.secret_access_key.clone(),
            cfg.common.session_token.clone(),
        );
    }
    if cfg.common.credentials_from_env {
        let ak = std::env::var("R2_ACCESS_KEY_ID")
            .ok()
            .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok());
        let sk = std::env::var("R2_SECRET_ACCESS_KEY")
            .ok()
            .or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok());
        let tok = std::env::var("AWS_SESSION_TOKEN").ok();
        return (ak, sk, tok);
    }
    (None, None, None)
}

fn resolve_connection_s3_credentials(
    common: &ObjectConnectionCommon,
) -> (Option<String>, Option<String>, Option<String>) {
    if common.access_key_id.is_some() || common.secret_access_key.is_some() {
        return (
            common.access_key_id.clone(),
            common.secret_access_key.clone(),
            common.session_token.clone(),
        );
    }
    if common.credentials_from_env {
        return (
            std::env::var("AWS_ACCESS_KEY_ID").ok(),
            std::env::var("AWS_SECRET_ACCESS_KEY").ok(),
            std::env::var("AWS_SESSION_TOKEN").ok(),
        );
    }
    (None, None, None)
}

fn resolve_connection_r2_credentials(
    common: &ObjectConnectionCommon,
) -> (Option<String>, Option<String>, Option<String>) {
    if common.access_key_id.is_some() || common.secret_access_key.is_some() {
        return (
            common.access_key_id.clone(),
            common.secret_access_key.clone(),
            common.session_token.clone(),
        );
    }
    if common.credentials_from_env {
        let ak = std::env::var("R2_ACCESS_KEY_ID")
            .ok()
            .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok());
        let sk = std::env::var("R2_SECRET_ACCESS_KEY")
            .ok()
            .or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok());
        let tok = std::env::var("AWS_SESSION_TOKEN").ok();
        return (ak, sk, tok);
    }
    (None, None, None)
}

/** Remote object metadata returned by `HEAD` or `LIST`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteObjectMeta {
    pub key: String,
    pub size: u64,
    pub e_tag: Option<String>,
    pub last_modified_secs: Option<i64>,
}

/** Bounded streaming `Read` over an async `object_store` body stream. */
pub struct ObjectStreamReader {
    runtime: Arc<RuntimeBridge>,
    rx: tokio::sync::mpsc::Receiver<Result<Bytes>>,
    current: Bytes,
    offset: usize,
    finished: bool,
}

impl Read for ObjectStreamReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.finished {
            return Ok(0);
        }
        while self.offset >= self.current.len() {
            match self.runtime.block_on(self.rx.recv()) {
                Some(Ok(bytes)) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    self.current = bytes;
                    self.offset = 0;
                }
                Some(Err(err)) => {
                    self.finished = true;
                    return Err(io::Error::other(err));
                }
                None => {
                    self.finished = true;
                    return Ok(0);
                }
            }
        }
        let avail = &self.current[self.offset..];
        let to_copy = avail.len().min(buf.len());
        buf[..to_copy].copy_from_slice(&avail[..to_copy]);
        self.offset += to_copy;
        Ok(to_copy)
    }
}

/** Explicit lifecycle state machine for streaming object uploads (`INSERT INTO FUNCTION`). */
enum MultipartWriterState {
    /** Buffering writes in RAM until `multipart_chunk_size` or `finish()`. */
    BufferingInMemory(Vec<u8>),
    /** Actively streaming uniform chunks through an open `MultipartUpload`. */
    StreamingMultipart {
        upload: Box<dyn MultipartUpload>,
        buffer: Vec<u8>,
        parts_uploaded: u64,
        bytes_uploaded: u64,
    },
    /** Upload completed cleanly. */
    Committed,
    /** Upload aborted or failed; any subsequent write returns an error. */
    Aborted,
}

/**
 * Streaming `Write + Send` object writer backed by [`ObjectBackend`].
 *
 * Objects smaller than `multipart_chunk_size` complete in one `PUT`; larger objects transition
 * automatically into uniform-part `MultipartUpload`. Dropping an unfinished writer aborts any
 * in-flight multipart upload so partial objects are never published.
 */
pub struct ObjectMultipartWriter {
    backend: Arc<ObjectBackend>,
    key: String,
    if_not_exists: bool,
    chunk_size: usize,
    state: MultipartWriterState,
}

impl ObjectMultipartWriter {
    fn new(backend: Arc<ObjectBackend>, key: String, if_not_exists: bool) -> Self {
        let chunk_size = (backend.multipart_chunk_size as usize).max(64 * 1024);
        Self {
            backend,
            key,
            if_not_exists,
            chunk_size,
            state: MultipartWriterState::BufferingInMemory(Vec::new()),
        }
    }

    /** Commit the buffered or multipart upload cleanly. */
    pub fn finish(mut self) -> Result<()> {
        let state = std::mem::replace(&mut self.state, MultipartWriterState::Committed);
        match state {
            MultipartWriterState::BufferingInMemory(buf) => {
                self.backend
                    .put_single_mode(&self.key, Bytes::from(buf), self.if_not_exists)
            }
            MultipartWriterState::StreamingMultipart {
                mut upload,
                buffer,
                mut parts_uploaded,
                mut bytes_uploaded,
            } => {
                let key = self.key.clone();
                let metrics = Arc::clone(&self.backend.metrics);
                self.backend.runtime.block_on(async move {
                    if !buffer.is_empty() {
                        let len = buffer.len() as u64;
                        if let Err(err) = upload.put_part(PutPayload::from(buffer)).await {
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(obj_err("UploadPart", &key, err));
                        }
                        parts_uploaded += 1;
                        bytes_uploaded += len;
                    }
                    if let Err(err) = upload.complete().await {
                        let _ = upload.abort().await;
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        return Err(obj_err("CompleteMultipartUpload", &key, err));
                    }
                    metrics
                        .put_requests
                        .fetch_add(parts_uploaded + 2, Ordering::Relaxed);
                    metrics
                        .put_bytes
                        .fetch_add(bytes_uploaded, Ordering::Relaxed);
                    metrics.has_failed.store(false, Ordering::Relaxed);
                    Ok(())
                })
            }
            MultipartWriterState::Committed => Ok(()),
            MultipartWriterState::Aborted => Err(Error::new(
                ErrorCode::ObjectStorageError,
                format!("object upload for {:?} was already aborted", self.key),
            )),
        }
    }

    /** Abort any open multipart upload and release buffered memory. */
    pub fn abort(&mut self) {
        let state = std::mem::replace(&mut self.state, MultipartWriterState::Aborted);
        if let MultipartWriterState::StreamingMultipart { mut upload, .. } = state {
            self.backend.runtime.block_on(async move {
                let _ = upload.abort().await;
            });
        }
    }

    fn flush_chunk(&mut self) -> Result<()> {
        let chunk_size = self.chunk_size;
        let state = std::mem::replace(&mut self.state, MultipartWriterState::Aborted);
        match state {
            MultipartWriterState::BufferingInMemory(mut buf) => {
                if self.if_not_exists && self.backend.head(&self.key)?.is_some() {
                    return Err(Error::new(
                        ErrorCode::ObjectStorageError,
                        format!(
                            "object {:?} already exists and if_not_exists is enabled",
                            self.key
                        ),
                    ));
                }
                let obj_path = parse_key(&self.key)?;
                let store = Arc::clone(&self.backend.store);
                let metrics = Arc::clone(&self.backend.metrics);
                let key = self.key.clone();
                let mut upload = self.backend.runtime.block_on(async move {
                    store.put_multipart(&obj_path).await.map_err(|err| {
                        metrics.has_failed.store(true, Ordering::Relaxed);
                        obj_err("CreateMultipartUpload", &key, err)
                    })
                })?;
                let mut parts_uploaded = 0u64;
                let mut bytes_uploaded = 0u64;
                while buf.len() >= chunk_size {
                    let remainder = buf.split_off(chunk_size);
                    let chunk = std::mem::replace(&mut buf, remainder);
                    let len = chunk.len() as u64;
                    let key = self.key.clone();
                    let metrics = Arc::clone(&self.backend.metrics);
                    let res = self.backend.runtime.block_on(async {
                        if let Err(err) = upload.put_part(PutPayload::from(chunk)).await {
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(obj_err("UploadPart", &key, err));
                        }
                        Ok(())
                    });
                    res?;
                    parts_uploaded += 1;
                    bytes_uploaded += len;
                }
                self.state = MultipartWriterState::StreamingMultipart {
                    upload,
                    buffer: buf,
                    parts_uploaded,
                    bytes_uploaded,
                };
                Ok(())
            }
            MultipartWriterState::StreamingMultipart {
                mut upload,
                mut buffer,
                mut parts_uploaded,
                mut bytes_uploaded,
            } => {
                while buffer.len() >= chunk_size {
                    let remainder = buffer.split_off(chunk_size);
                    let chunk = std::mem::replace(&mut buffer, remainder);
                    let len = chunk.len() as u64;
                    let key = self.key.clone();
                    let metrics = Arc::clone(&self.backend.metrics);
                    let res = self.backend.runtime.block_on(async {
                        if let Err(err) = upload.put_part(PutPayload::from(chunk)).await {
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(obj_err("UploadPart", &key, err));
                        }
                        Ok(())
                    });
                    res?;
                    parts_uploaded += 1;
                    bytes_uploaded += len;
                }
                self.state = MultipartWriterState::StreamingMultipart {
                    upload,
                    buffer,
                    parts_uploaded,
                    bytes_uploaded,
                };
                Ok(())
            }
            other => {
                self.state = other;
                Err(Error::new(
                    ErrorCode::ObjectStorageError,
                    format!("cannot write to finalized/aborted upload {:?}", self.key),
                ))
            }
        }
    }
}

impl Write for ObjectMultipartWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let should_flush = match &mut self.state {
            MultipartWriterState::BufferingInMemory(buf) => {
                buf.extend_from_slice(data);
                buf.len() >= self.chunk_size
            }
            MultipartWriterState::StreamingMultipart { buffer, .. } => {
                buffer.extend_from_slice(data);
                buffer.len() >= self.chunk_size
            }
            MultipartWriterState::Committed | MultipartWriterState::Aborted => {
                return Err(io::Error::other(Error::new(
                    ErrorCode::ObjectStorageError,
                    format!("object upload {:?} is no longer open", self.key),
                )));
            }
        };
        if should_flush {
            self.flush_chunk().map_err(io::Error::other)?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for ObjectMultipartWriter {
    fn drop(&mut self) {
        self.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, PutMultipartOptions, PutResult,
        UploadPart,
    };
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Barrier;

    #[derive(Debug)]
    struct MockMultipartState {
        active: AtomicUsize,
        peak_active: AtomicUsize,
        parts_seen: AtomicUsize,
        total_bytes: AtomicU64,
        completed: AtomicBool,
        aborted: AtomicBool,
        barrier: Option<Arc<Barrier>>,
        fail_part_index: Option<usize>,
    }

    impl MockMultipartState {
        fn new(barrier_parties: Option<usize>, fail_part_index: Option<usize>) -> Arc<Self> {
            Arc::new(Self {
                active: AtomicUsize::new(0),
                peak_active: AtomicUsize::new(0),
                parts_seen: AtomicUsize::new(0),
                total_bytes: AtomicU64::new(0),
                completed: AtomicBool::new(false),
                aborted: AtomicBool::new(false),
                barrier: barrier_parties.map(|n| Arc::new(Barrier::new(n))),
                fail_part_index,
            })
        }
    }

    #[derive(Debug)]
    struct MockMultipartUpload {
        state: Arc<MockMultipartState>,
        next_part: usize,
    }

    impl MultipartUpload for MockMultipartUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            let state = Arc::clone(&self.state);
            let part_idx = self.next_part;
            self.next_part += 1;
            Box::pin(async move {
                let now = state.active.fetch_add(1, Ordering::SeqCst) + 1;
                state.peak_active.fetch_max(now, Ordering::SeqCst);

                struct ActiveGuard(Arc<MockMultipartState>);
                impl Drop for ActiveGuard {
                    fn drop(&mut self) {
                        self.0.active.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                let _guard = ActiveGuard(Arc::clone(&state));

                if let Some(barrier) = &state.barrier {
                    tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                        .await
                        .map_err(|_| object_store::Error::Generic {
                            store: "mock",
                            source: io::Error::new(
                                io::ErrorKind::TimedOut,
                                "multipart parts were not polled concurrently",
                            )
                            .into(),
                        })?;
                }

                if state.fail_part_index == Some(part_idx) {
                    return Err(object_store::Error::Generic {
                        store: "mock",
                        source: io::Error::other("injected part upload failure").into(),
                    });
                }

                if state.fail_part_index.is_some() {
                    // Hold sibling parts open so abort_all cancels them on failure.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }

                state.parts_seen.fetch_add(1, Ordering::SeqCst);
                state
                    .total_bytes
                    .fetch_add(data.content_length() as u64, Ordering::SeqCst);
                Ok(())
            })
        }

        fn complete<'life0, 'async_trait>(
            &'life0 mut self,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<PutResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                state.completed.store(true, Ordering::SeqCst);
                Ok(PutResult {
                    e_tag: None,
                    version: None,
                    extensions: Default::default(),
                })
            })
        }

        fn abort<'life0, 'async_trait>(
            &'life0 mut self,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                state.aborted.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    #[derive(Debug)]
    struct MockMultipartStore {
        state: Arc<MockMultipartState>,
    }

    impl fmt::Display for MockMultipartStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "MockMultipartStore")
        }
    }

    impl ObjectStore for MockMultipartStore {
        fn put_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _location: &'life1 ObjectPath,
            _payload: PutPayload,
            _opts: PutOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<PutResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { unreachable!("put_opts should not be called in multipart test") })
        }

        fn put_multipart_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _location: &'life1 ObjectPath,
            _opts: PutMultipartOptions,
        ) -> Pin<
            Box<
                dyn Future<Output = object_store::Result<Box<dyn MultipartUpload>>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                Ok(Box::new(MockMultipartUpload {
                    state,
                    next_part: 0,
                }) as Box<dyn MultipartUpload>)
            })
        }

        fn get_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _location: &'life1 ObjectPath,
            _options: GetOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<GetResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { unreachable!("get_opts not used") })
        }

        fn delete_stream(
            &self,
            _locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            unreachable!("delete_stream not used")
        }

        fn list(
            &self,
            _prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            unreachable!("list not used")
        }

        fn list_with_delimiter<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _prefix: Option<&'life1 ObjectPath>,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<ListResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { unreachable!("list_with_delimiter not used") })
        }

        fn copy_opts<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _from: &'life1 ObjectPath,
            _to: &'life2 ObjectPath,
            _options: CopyOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { unreachable!("copy_opts not used") })
        }
    }

    fn backend_for_mock(
        state: Arc<MockMultipartState>,
        chunk_size: u64,
        max_concurrency: usize,
    ) -> ObjectBackend {
        let runtime = Arc::new(RuntimeBridge::new_owned(2).expect("tokio runtime"));
        ObjectBackend {
            kind: ObjectStoreKind::S3,
            bucket_identity: "memory://mock".to_string(),
            bucket_root_identity: "memory://mock".to_string(),
            display_uri: "memory://mock".to_string(),
            prefix: String::new(),
            store: Arc::new(MockMultipartStore { state }),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size: chunk_size,
            max_concurrency,
        }
    }

    #[test]
    fn put_file_uploads_multipart_parts_concurrently_up_to_max_concurrency() {
        let max_concurrency = 4;
        let chunk_size = 1024u64;
        let total_len = chunk_size * 8;
        let state = MockMultipartState::new(Some(max_concurrency), None);
        let backend = backend_for_mock(Arc::clone(&state), chunk_size, max_concurrency);

        let mut tmp = tempfile::tempfile().expect("tempfile");
        tmp.write_all(&vec![0xAB; total_len as usize])
            .expect("write staged file");

        backend
            .put_file("parts/data.bin", &tmp, total_len)
            .expect("concurrent multipart upload should succeed");

        assert_eq!(state.peak_active.load(Ordering::SeqCst), max_concurrency);
        assert_eq!(state.parts_seen.load(Ordering::SeqCst), 8);
        assert_eq!(state.total_bytes.load(Ordering::SeqCst), total_len);
        assert!(state.completed.load(Ordering::SeqCst));
        assert!(!state.aborted.load(Ordering::SeqCst));
        let snap = backend.metrics.snapshot();
        assert_eq!(snap.put_bytes, total_len);
        assert_eq!(snap.put_requests, 10);
    }

    #[test]
    fn put_file_aborts_multipart_upload_and_cancels_inflight_parts_on_error() {
        let max_concurrency = 4;
        let chunk_size = 1024u64;
        let total_len = chunk_size * 6;
        let state = MockMultipartState::new(Some(max_concurrency), Some(1));
        let backend = backend_for_mock(Arc::clone(&state), chunk_size, max_concurrency);

        let mut tmp = tempfile::tempfile().expect("tempfile");
        tmp.write_all(&vec![0xCD; total_len as usize])
            .expect("write staged file");

        let err = backend
            .put_file("parts/fail.bin", &tmp, total_len)
            .expect_err("failed part must abort multipart upload");

        assert_eq!(err.error_code(), ErrorCode::ObjectStorageError);
        assert!(state.aborted.load(Ordering::SeqCst));
        assert!(!state.completed.load(Ordering::SeqCst));
        assert_eq!(state.active.load(Ordering::SeqCst), 0);
        assert!(backend.metrics.snapshot().has_failed);
    }
}
