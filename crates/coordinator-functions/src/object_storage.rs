/*!
 * Neutral object storage traits consumed by `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()`
 * table functions without coupling `coordinator-functions` to Tokio or vendor SDKs.
 */

use std::fmt;
use std::io::{Read, Write};
use std::ops::Range;
use std::sync::Arc;

use coordinator_fileformat::input::InputSchema;
use coordinator_output::BatchSource;
use coordinator_types::Result;

/** Vendor kind of an external object storage source or sink. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ObjectStorageKind {
    /** AWS S3 or S3-compatible provider (MinIO, Ceph, Wasabi, Backblaze B2). */
    S3,
    /** Cloudflare R2 object storage. */
    R2,
}

impl ObjectStorageKind {
    /** Lowercase canonical scheme/provider label (`"s3"` or `"r2"`). */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::R2 => "r2",
        }
    }
}

/** Remote object metadata returned by `HEAD` or prefix listing. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /** Full bucket-relative key (forward-slash separated, no leading slash). */
    pub key: String,
    /** Object byte length. */
    pub size: u64,
    /** Optional ETag returned by the provider. */
    pub e_tag: Option<String>,
    /** Optional Unix timestamp (seconds) of last modification. */
    pub last_modified_secs: Option<i64>,
}

/** Inline ad-hoc connection specification parsed from a SQL URL and `SETTINGS`. */
#[derive(Clone)]
pub struct InlineObjectSpec {
    pub kind: ObjectStorageKind,
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub force_path_style: bool,
    pub allow_http: bool,
    pub account_id: String,
    pub jurisdiction: String,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub nosign: bool,
    pub request_timeout_ms: u64,
    pub max_retries: usize,
    pub multipart_chunk_size: u64,
    pub max_concurrency: usize,
}

impl fmt::Debug for InlineObjectSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InlineObjectSpec")
            .field("kind", &self.kind)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("force_path_style", &self.force_path_style)
            .field("allow_http", &self.allow_http)
            .field("account_id", &self.account_id)
            .field("jurisdiction", &self.jurisdiction)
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
            .field("nosign", &self.nosign)
            .finish()
    }
}

/**
 * Streaming byte destination for one remote object upload (`INSERT INTO FUNCTION s3/r2`).
 *
 * Dropping an unfinished sink MUST abort any in-flight multipart upload so partial objects
 * are never published.
 */
pub trait ObjectWriteSink: Write + Send {
    /** Complete the upload (single `PUT` or `CompleteMultipartUpload`). */
    fn finish_upload(self: Box<Self>) -> Result<()>;

    /** Abort any open multipart upload and discard buffered bytes. */
    fn abort_upload(&mut self);
}

/** Neutral remote bucket client shared by readers and writers of `s3()` and `r2()`. */
pub trait ObjectStorageClient: fmt::Debug + Send + Sync {
    /** Store provider kind (`S3` or `R2`). */
    fn kind(&self) -> ObjectStorageKind;

    /** Non-secret display root URI (e.g. `s3://bucket/prefix/` or `r2://bucket/`). */
    fn display_uri(&self) -> &str;

    /** Normalized connection prefix inside the bucket (empty if bucket root). */
    fn base_prefix(&self) -> &str;

    /** Whether writes (`INSERT INTO FUNCTION`) are disallowed on this client. */
    fn is_read_only(&self) -> bool;

    /** Fetch metadata for one exact bucket-relative key, or `Ok(None)` if absent. */
    fn head(&self, key: &str) -> Result<Option<ObjectMeta>>;

    /** List keys under `prefix` sorted lexicographically, failing if more than `max_entries`. */
    fn list_prefix(&self, prefix: &str, max_entries: usize) -> Result<Vec<ObjectMeta>>;

    /** Fetch exact byte range `[range.start, range.end)` from `key`. */
    fn get_range(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>>;

    /** Open a bounded-memory streaming `Read` for `key`. */
    fn open_stream(&self, key: &str) -> Result<Box<dyn Read + Send>>;

    /** Open a streaming upload sink for `key`, honoring `if_not_exists`. */
    fn open_writer(&self, key: &str, if_not_exists: bool) -> Result<Box<dyn ObjectWriteSink>>;
}

/** Host service resolving named `<connections>` and constructing inline S3/R2 clients. */
pub trait ObjectStorageProvider: fmt::Debug + Send + Sync {
    /**
     * Resolve a named connection from `config.xml` `<connections>`.
     *
     * # Errors
     *
     * Returns `UNKNOWN_STORAGE_CONNECTION` when `name` is not registered, or
     * `INVALID_ARGUMENT` when its configured store kind does not match `expected_kind`.
     */
    fn resolve_connection(
        &self,
        expected_kind: ObjectStorageKind,
        name: &str,
    ) -> Result<Arc<dyn ObjectStorageClient>>;

    /**
     * Open an ad-hoc client for an inline SQL URL and settings.
     *
     * # Errors
     *
     * Returns `ACCESS_DENIED` on blocked SSRF targets, `INVALID_ARGUMENT`, or
     * `CONFIGURATION_ERROR`.
     */
    fn open_inline(&self, spec: &InlineObjectSpec) -> Result<Arc<dyn ObjectStorageClient>>;
}

/** Bound write target produced by `TableFunction::bind_sink` for `INSERT INTO FUNCTION`. */
pub trait TableFunctionSink: fmt::Debug + Send + Sync {
    /** Non-secret display summary shown in `EXPLAIN`. */
    fn description(&self) -> String;

    /** Output schema expected by this sink (matching the input plan's columns). */
    fn schema(&self) -> &InputSchema;

    /**
     * Stream all batches from `source` into the remote destination and commit atomically on EOF.
     *
     * Any error or cancellation from `source` aborts the upload cleanly so no partial object is
     * published.
     *
     * # Returns
     *
     * Total number of rows written.
     */
    fn write_all(&self, source: &mut dyn BatchSource) -> Result<usize>;
}
