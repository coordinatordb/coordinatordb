/*!
 * Remote object storage transport ([`ObjectBackend`]) over Apache Arrow's `object_store`,
 * supporting AWS S3, S3-compatible providers (MinIO, Ceph, Wasabi, B2), Cloudflare R2,
 * and an in-memory backend for deterministic unit and integration testing.
 */

use std::fmt;
use std::fs::File;
use std::future::Future;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use coordinator_files::{ObjectStoreKind, R2DiskConfig, S3DiskConfig};
use coordinator_types::{Error, ErrorCode, Result};
use futures::stream::{self, StreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStore, PutPayload, RetryConfig};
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

        Ok(Self {
            kind: ObjectStoreKind::S3,
            bucket_identity: cfg.bucket_identity(),
            display_uri: cfg.display_uri(),
            prefix: cfg.common.normalized_prefix().to_string(),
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

        Ok(Self {
            kind: ObjectStoreKind::R2,
            bucket_identity: cfg.bucket_identity(),
            display_uri: cfg.display_uri(),
            prefix: cfg.common.normalized_prefix().to_string(),
            store: Arc::new(store),
            runtime,
            metrics: Arc::new(BackendMetrics::default()),
            multipart_chunk_size: cfg.common.multipart_chunk_size,
            max_concurrency: cfg.common.max_concurrency,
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
        Self {
            kind,
            bucket_identity: bucket_identity.into(),
            display_uri: display_uri.into(),
            prefix: prefix.into().trim_matches('/').to_string(),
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

    /** Display URI (`s3://...` or `r2://...`) for `system.storage_targets.root_path`. */
    pub fn display_uri(&self) -> &str {
        &self.display_uri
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

    /** Build the full remote object key for an immutable blob UUID. */
    pub fn blob_key(&self, blob_id: u128) -> String {
        let hex = format!("{blob_id:032x}");
        let shard = &hex[..2];
        if self.prefix.is_empty() {
            format!("blobs/{shard}/{hex}.blob")
        } else {
            format!("{}/blobs/{shard}/{hex}.blob", self.prefix)
        }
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
        let obj_path = parse_key(key)?;
        let len = data.len() as u64;
        let store = Arc::clone(&self.store);
        let metrics = Arc::clone(&self.metrics);
        self.runtime.block_on(async move {
            match store.put(&obj_path, PutPayload::from(data)).await {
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
            let mut in_flight = Vec::with_capacity(max_inflight);

            while offset < total_len {
                let len = (total_len - offset).min(chunk_size) as usize;
                let mut buf = vec![0u8; len];
                if let Err(err) = file.read_exact_at(&mut buf, offset) {
                    let _ = upload.abort().await;
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "failed to read staged multipart slice at {offset} for {key}: {err}"
                        ),
                    ));
                }
                offset += len as u64;
                in_flight.push(upload.put_part(PutPayload::from(Bytes::from(buf))));
                parts_uploaded += 1;

                if in_flight.len() >= max_inflight {
                    for fut in in_flight.drain(..) {
                        if let Err(err) = fut.await {
                            let _ = upload.abort().await;
                            metrics.has_failed.store(true, Ordering::Relaxed);
                            return Err(obj_err("UploadPart", key, err));
                        }
                    }
                }
            }

            for fut in in_flight {
                if let Err(err) = fut.await {
                    let _ = upload.abort().await;
                    metrics.has_failed.store(true, Ordering::Relaxed);
                    return Err(obj_err("UploadPart", key, err));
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
