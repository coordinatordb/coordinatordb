/*!
 * Bridge connecting [`ObjectConnectionRegistry`] (`coordinator-object-store`) to the neutral
 * [`ObjectStorageProvider`] trait (`coordinator-functions`) and [`StorageConnectionSource`]
 * (`coordinator-system`).
 */

use std::io::{self, Write};
use std::ops::Range;
use std::sync::Arc;

use coordinator_files::{ObjectStoreKind, R2Jurisdiction};
use coordinator_functions::{
    InlineObjectSpec, ObjectMeta, ObjectStorageClient, ObjectStorageKind, ObjectStorageProvider,
    ObjectWriteSink,
};
use coordinator_object_store::{
    InlineConnectionParams, ObjectBackend, ObjectConnectionRegistry, ObjectMultipartWriter,
};
use coordinator_system::{StorageConnectionSource, SystemStorageConnection};
use coordinator_types::{Error, ErrorCode, Result};

/** Server-owned adapter exposing [`ObjectConnectionRegistry`] to both SQL table functions and `system.storage_connections`. */
#[derive(Debug)]
pub struct EngineObjectStorage {
    registry: Arc<ObjectConnectionRegistry>,
}

impl EngineObjectStorage {
    /** Wrap an initialized [`ObjectConnectionRegistry`]. */
    pub fn new(registry: Arc<ObjectConnectionRegistry>) -> Self {
        Self { registry }
    }

    /** Access the underlying [`ObjectConnectionRegistry`] (e.g. for test registration). */
    pub fn registry(&self) -> &Arc<ObjectConnectionRegistry> {
        &self.registry
    }
}

impl StorageConnectionSource for EngineObjectStorage {
    fn snapshot(&self) -> Vec<SystemStorageConnection> {
        self.registry
            .snapshots()
            .into_iter()
            .map(|snap| SystemStorageConnection {
                connection_name: snap.connection_name,
                store_kind: snap.store_kind.as_str().to_ascii_lowercase(),
                bucket: snap.bucket,
                prefix: snap.prefix,
                endpoint: snap.endpoint,
                region: snap.region,
                account_id: snap.account_id,
                jurisdiction: snap.jurisdiction,
                auth_mode: snap.auth_mode,
                read_only: snap.read_only,
                multipart_chunk_size: snap.multipart_chunk_size,
                max_concurrency: snap.max_concurrency,
                request_timeout_ms: snap.request_timeout_ms,
                max_retries: snap.max_retries,
            })
            .collect()
    }
}

impl ObjectStorageProvider for EngineObjectStorage {
    fn resolve_connection(
        &self,
        expected_kind: ObjectStorageKind,
        name: &str,
    ) -> Result<Arc<dyn ObjectStorageClient>> {
        let entry = self.registry.get(name).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownStorageConnection,
                format!("Unknown storage connection '{name}'"),
            )
        })?;
        let actual = to_fn_kind(entry.snapshot.store_kind)?;
        if actual != expected_kind {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Storage connection '{name}' is configured as '{}', not '{}'",
                    actual.as_str(),
                    expected_kind.as_str()
                ),
            ));
        }
        Ok(Arc::new(BackendClient {
            backend: entry.backend,
            kind: actual,
            read_only: entry.snapshot.read_only,
        }))
    }

    fn open_inline(&self, spec: &InlineObjectSpec) -> Result<Arc<dyn ObjectStorageClient>> {
        let jurisdiction = if spec.jurisdiction.is_empty() {
            R2Jurisdiction::Default
        } else {
            R2Jurisdiction::from_name(&spec.jurisdiction).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "Unsupported Cloudflare R2 jurisdiction '{}'; expected default, eu, or fedramp",
                        spec.jurisdiction
                    ),
                )
            })?
        };
        let params = InlineConnectionParams {
            kind: from_fn_kind(spec.kind),
            bucket: spec.bucket.clone(),
            region: spec.region.clone(),
            endpoint: spec.endpoint.clone(),
            force_path_style: spec.force_path_style,
            allow_http: spec.allow_http,
            account_id: spec.account_id.clone(),
            jurisdiction,
            access_key_id: spec.access_key_id.clone(),
            secret_access_key: spec.secret_access_key.clone(),
            session_token: spec.session_token.clone(),
            nosign: spec.nosign,
            request_timeout_ms: spec.request_timeout_ms,
            max_retries: spec.max_retries,
            multipart_chunk_size: spec.multipart_chunk_size,
            max_concurrency: spec.max_concurrency,
        };
        let backend = self.registry.open_inline(&params)?;
        Ok(Arc::new(BackendClient {
            backend,
            kind: spec.kind,
            read_only: false,
        }))
    }
}

#[derive(Debug)]
struct BackendClient {
    backend: Arc<ObjectBackend>,
    kind: ObjectStorageKind,
    read_only: bool,
}

impl ObjectStorageClient for BackendClient {
    fn kind(&self) -> ObjectStorageKind {
        self.kind
    }

    fn display_uri(&self) -> &str {
        self.backend.display_uri()
    }

    fn base_prefix(&self) -> &str {
        self.backend.prefix()
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        Ok(self.backend.head(key)?.map(|m| ObjectMeta {
            key: m.key,
            size: m.size,
            e_tag: m.e_tag,
            last_modified_secs: m.last_modified_secs,
        }))
    }

    fn list_prefix(&self, prefix: &str, max_entries: usize) -> Result<Vec<ObjectMeta>> {
        Ok(self
            .backend
            .list_prefix(prefix, max_entries)?
            .into_iter()
            .map(|m| ObjectMeta {
                key: m.key,
                size: m.size,
                e_tag: m.e_tag,
                last_modified_secs: m.last_modified_secs,
            })
            .collect())
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>> {
        Ok(self.backend.get_range(key, range)?.to_vec())
    }

    fn open_stream(&self, key: &str) -> Result<Box<dyn io::Read + Send>> {
        Ok(Box::new(self.backend.open_stream(key)?))
    }

    fn open_writer(&self, key: &str, if_not_exists: bool) -> Result<Box<dyn ObjectWriteSink>> {
        let writer = self.backend.open_writer(key, if_not_exists)?;
        Ok(Box::new(BackendWriteSink(writer)))
    }
}

struct BackendWriteSink(ObjectMultipartWriter);

impl Write for BackendWriteSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl ObjectWriteSink for BackendWriteSink {
    fn finish_upload(self: Box<Self>) -> Result<()> {
        self.0.finish()
    }

    fn abort_upload(&mut self) {
        self.0.abort();
    }
}

fn to_fn_kind(kind: ObjectStoreKind) -> Result<ObjectStorageKind> {
    match kind {
        ObjectStoreKind::S3 => Ok(ObjectStorageKind::S3),
        ObjectStoreKind::R2 => Ok(ObjectStorageKind::R2),
        ObjectStoreKind::None => Err(Error::new(
            ErrorCode::ConfigurationError,
            "Invalid object storage connection kind",
        )),
    }
}

fn from_fn_kind(kind: ObjectStorageKind) -> ObjectStoreKind {
    match kind {
        ObjectStorageKind::S3 => ObjectStoreKind::S3,
        ObjectStorageKind::R2 => ObjectStoreKind::R2,
    }
}
