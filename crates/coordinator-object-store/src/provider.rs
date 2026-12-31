/*!
 * Registry of named external S3 / Cloudflare R2 connections (`<connections>` in `config.xml`)
 * and inline ad-hoc object storage client construction with SSRF protection.
 */

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::sync::{Arc, RwLock};
use url::{Host, Url};

use coordinator_files::{
    DEFAULT_MULTIPART_CHUNK_SIZE, DEFAULT_OBJECT_MAX_CONCURRENCY, DEFAULT_OBJECT_MAX_RETRIES,
    DEFAULT_OBJECT_REQUEST_TIMEOUT_MS, ObjectConnectionConfig, ObjectConnectionKind,
    ObjectStoreKind, R2Jurisdiction,
};
use coordinator_types::{Error, ErrorCode, Result};
use object_store::memory::InMemory;
use tokio::runtime::Handle as RuntimeHandle;

use crate::backend::{ObjectBackend, RuntimeBridge};
use crate::shared_object_runtime;

/** Non-secret snapshot of one configured external connection for `system.storage_connections`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionSnapshot {
    pub connection_name: String,
    pub store_kind: ObjectStoreKind,
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub region: String,
    pub account_id: String,
    pub jurisdiction: String,
    pub auth_mode: String,
    pub read_only: bool,
    pub multipart_chunk_size: u64,
    pub max_concurrency: usize,
    pub request_timeout_ms: u64,
    pub max_retries: usize,
}

/** One initialized named external connection held by [`ObjectConnectionRegistry`]. */
#[derive(Debug, Clone)]
pub struct RegisteredConnection {
    pub snapshot: ConnectionSnapshot,
    pub backend: Arc<ObjectBackend>,
}

/** Parameters for an inline ad-hoc S3/R2 client opened from a SQL table function call. */
#[derive(Clone)]
pub struct InlineConnectionParams {
    pub kind: ObjectStoreKind,
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub force_path_style: bool,
    pub allow_http: bool,
    pub account_id: String,
    pub jurisdiction: R2Jurisdiction,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub nosign: bool,
    pub request_timeout_ms: u64,
    pub max_retries: usize,
    pub multipart_chunk_size: u64,
    pub max_concurrency: usize,
}

impl std::fmt::Debug for InlineConnectionParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InlineConnectionParams")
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
 * Process-wide registry of named external S3 / Cloudflare R2 connections and factory for
 * ad-hoc inline SQL object-storage clients.
 */
#[derive(Debug)]
pub struct ObjectConnectionRegistry {
    runtime: std::sync::OnceLock<Arc<RuntimeBridge>>,
    connections: RwLock<BTreeMap<String, RegisteredConnection>>,
    block_private_networks: bool,
}

impl ObjectConnectionRegistry {
    fn runtime(&self) -> Result<Arc<RuntimeBridge>> {
        if let Some(rt) = self.runtime.get() {
            return Ok(Arc::clone(rt));
        }
        let rt = shared_object_runtime()?;
        let _ = self.runtime.set(Arc::clone(&rt));
        Ok(self.runtime.get().map_or(rt, Arc::clone))
    }

    /**
     * Build a registry from configured `<connections>` entries.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` if any connection cannot be initialized.
     */
    pub fn from_configs(
        configs: &[ObjectConnectionConfig],
        runtime_handle: Option<RuntimeHandle>,
        block_private_networks: bool,
    ) -> Result<Self> {
        let runtime_lock = std::sync::OnceLock::new();
        if let Some(handle) = runtime_handle {
            let _ = runtime_lock.set(Arc::new(RuntimeBridge::from_handle(handle)));
        }
        let mut map = BTreeMap::new();
        if !configs.is_empty() {
            let runtime = match runtime_lock.get() {
                Some(rt) => Arc::clone(rt),
                None => {
                    let rt = shared_object_runtime()?;
                    let _ = runtime_lock.set(Arc::clone(&rt));
                    rt
                }
            };
            for cfg in configs {
                let (backend, snapshot) = match &cfg.kind {
                    ObjectConnectionKind::S3(s3) => {
                        let backend =
                            Arc::new(ObjectBackend::from_s3_connection(s3, Arc::clone(&runtime))?);
                        let snap = ConnectionSnapshot {
                            connection_name: cfg.name.clone(),
                            store_kind: ObjectStoreKind::S3,
                            bucket: s3.common.bucket.clone(),
                            prefix: s3.common.normalized_prefix().to_string(),
                            endpoint: s3.endpoint.clone().unwrap_or_default(),
                            region: s3.region.clone(),
                            account_id: String::new(),
                            jurisdiction: String::new(),
                            auth_mode: s3.common.auth_mode().to_string(),
                            read_only: s3.common.read_only,
                            multipart_chunk_size: s3.common.multipart_chunk_size,
                            max_concurrency: s3.common.max_concurrency,
                            request_timeout_ms: s3.common.request_timeout_ms,
                            max_retries: s3.common.max_retries,
                        };
                        (backend, snap)
                    }
                    ObjectConnectionKind::R2(r2) => {
                        let backend =
                            Arc::new(ObjectBackend::from_r2_connection(r2, Arc::clone(&runtime))?);
                        let snap = ConnectionSnapshot {
                            connection_name: cfg.name.clone(),
                            store_kind: ObjectStoreKind::R2,
                            bucket: r2.common.bucket.clone(),
                            prefix: r2.common.normalized_prefix().to_string(),
                            endpoint: r2.resolved_endpoint(),
                            region: "auto".to_string(),
                            account_id: r2.account_id.clone(),
                            jurisdiction: r2.jurisdiction.as_str().to_string(),
                            auth_mode: r2.common.auth_mode().to_string(),
                            read_only: r2.common.read_only,
                            multipart_chunk_size: r2.common.multipart_chunk_size,
                            max_concurrency: r2.common.max_concurrency,
                            request_timeout_ms: r2.common.request_timeout_ms,
                            max_retries: r2.common.max_retries,
                        };
                        (backend, snap)
                    }
                };
                map.insert(cfg.name.clone(), RegisteredConnection { snapshot, backend });
            }
        }
        Ok(Self {
            runtime: runtime_lock,
            connections: RwLock::new(map),
            block_private_networks,
        })
    }

    /** Create an empty registry (for embedded connections without `<connections>`). */
    pub fn empty(
        runtime_handle: Option<RuntimeHandle>,
        block_private_networks: bool,
    ) -> Result<Self> {
        Self::from_configs(&[], runtime_handle, block_private_networks)
    }

    /**
     * Register an in-memory S3 or Cloudflare R2 connection for deterministic offline testing.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn register_in_memory(
        &self,
        name: impl Into<String>,
        kind: ObjectStoreKind,
        bucket: impl Into<String>,
        prefix: impl Into<String>,
        read_only: bool,
        multipart_chunk_size: Option<u64>,
        memory: Arc<InMemory>,
    ) {
        let name = name.into();
        let bucket = bucket.into();
        let prefix = prefix.into().trim_matches('/').to_string();
        let scheme = kind.as_str().to_ascii_lowercase();
        let display_uri = if prefix.is_empty() {
            format!("{scheme}://{bucket}/")
        } else {
            format!("{scheme}://{bucket}/{prefix}/")
        };
        let chunk_size = multipart_chunk_size.unwrap_or(DEFAULT_MULTIPART_CHUNK_SIZE);
        let runtime = self.runtime().expect("shared object runtime");
        let backend = Arc::new(ObjectBackend::from_in_memory(
            kind,
            format!("{scheme}:memory:{bucket}/{prefix}"),
            display_uri,
            prefix.clone(),
            memory,
            runtime,
            chunk_size,
            DEFAULT_OBJECT_MAX_CONCURRENCY,
        ));
        let snapshot = ConnectionSnapshot {
            connection_name: name.clone(),
            store_kind: kind,
            bucket,
            prefix,
            endpoint: "memory://in-memory".to_string(),
            region: if kind == ObjectStoreKind::R2 {
                "auto".to_string()
            } else {
                "us-east-1".to_string()
            },
            account_id: String::new(),
            jurisdiction: if kind == ObjectStoreKind::R2 {
                "default".to_string()
            } else {
                String::new()
            },
            auth_mode: "anonymous".to_string(),
            read_only,
            multipart_chunk_size: chunk_size,
            max_concurrency: DEFAULT_OBJECT_MAX_CONCURRENCY,
            request_timeout_ms: DEFAULT_OBJECT_REQUEST_TIMEOUT_MS,
            max_retries: DEFAULT_OBJECT_MAX_RETRIES,
        };
        self.connections
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name, RegisteredConnection { snapshot, backend });
    }

    /** Look up one named connection by exact name. */
    pub fn get(&self, name: &str) -> Option<RegisteredConnection> {
        self.connections
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    /** Return sorted non-secret metadata snapshots for `system.storage_connections`. */
    pub fn snapshots(&self) -> Vec<ConnectionSnapshot> {
        self.connections
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|entry| entry.snapshot.clone())
            .collect()
    }

    /**
     * Build an ad-hoc [`ObjectBackend`] for an inline SQL URL, enforcing SSRF restrictions on
     * any explicit endpoint when `block_private_networks` is enabled.
     *
     * # Errors
     *
     * Returns `ACCESS_DENIED` if an inline endpoint targets a blocked private/metadata network,
     * `INVALID_ARGUMENT` if HTTP is disallowed or required fields are missing, or
     * `CONFIGURATION_ERROR` if the underlying client fails to initialize.
     */
    pub fn open_inline(&self, params: &InlineConnectionParams) -> Result<Arc<ObjectBackend>> {
        if let Some(ep) = &params.endpoint {
            validate_inline_endpoint(ep, params.allow_http, self.block_private_networks)?;
        }
        let backend = match params.kind {
            ObjectStoreKind::S3 => {
                validate_inline_bucket(&params.bucket)?;
                validate_inline_region(&params.region)?;
                ObjectBackend::from_inline_s3(
                    &params.bucket,
                    &params.region,
                    params.endpoint.as_deref(),
                    params.force_path_style,
                    params.allow_http,
                    self.block_private_networks,
                    params.access_key_id.clone(),
                    params.secret_access_key.clone(),
                    params.session_token.clone(),
                    params.nosign,
                    params.request_timeout_ms,
                    params.max_retries,
                    params.multipart_chunk_size,
                    params.max_concurrency,
                    self.runtime()?,
                )?
            }
            ObjectStoreKind::R2 => {
                validate_inline_bucket(&params.bucket)?;
                if params.endpoint.is_none() {
                    if params.account_id.trim().is_empty() {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            "r2() with an inline r2:// URL requires SETTINGS account_id = '...'",
                        ));
                    }
                    validate_r2_account_id(&params.account_id)?;
                    let resolved = params.jurisdiction.endpoint_url(&params.account_id);
                    validate_inline_endpoint(
                        &resolved,
                        params.allow_http,
                        self.block_private_networks,
                    )?;
                }
                ObjectBackend::from_inline_r2(
                    &params.bucket,
                    &params.account_id,
                    params.jurisdiction,
                    params.endpoint.as_deref(),
                    params.allow_http,
                    self.block_private_networks,
                    params.access_key_id.clone(),
                    params.secret_access_key.clone(),
                    params.session_token.clone(),
                    params.nosign,
                    params.request_timeout_ms,
                    params.max_retries,
                    params.multipart_chunk_size,
                    params.max_concurrency,
                    self.runtime()?,
                )?
            }
            ObjectStoreKind::None => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Inline object storage requires S3 or R2 store kind",
                ));
            }
        };
        Ok(Arc::new(backend))
    }
}

fn validate_inline_bucket(bucket: &str) -> Result<()> {
    if bucket.is_empty()
        || bucket.bytes().any(|b| {
            b.is_ascii_control()
                || b.is_ascii_whitespace()
                || matches!(b, b'/' | b'\\' | b'?' | b'#' | b'@' | b':')
        })
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid object storage bucket name {bucket:?}"),
        ));
    }
    Ok(())
}

fn validate_inline_region(region: &str) -> Result<()> {
    if region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid object storage region {region:?}"),
        ));
    }
    Ok(())
}

fn validate_r2_account_id(account_id: &str) -> Result<()> {
    if account_id.is_empty()
        || account_id.len() > 63
        || account_id.starts_with('-')
        || account_id.ends_with('-')
        || !account_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid Cloudflare R2 account_id {account_id:?}: must be a single DNS label"),
        ));
    }
    Ok(())
}

/**
 * Validate an inline SQL object-storage endpoint against SSRF rules (always blocks link-local
 * and cloud metadata ranges; in server mode also blocks loopback, RFC1918, CGNAT, and ULA).
 *
 * Uses WHATWG `url::Url` parsing (matching the underlying HTTP client) so parser differentials
 * such as `?@`, `#@`, backslash separators, and non-canonical IPv4 encodings cannot bypass
 * host and IP checks.
 */
pub fn validate_inline_endpoint(
    endpoint: &str,
    allow_http: bool,
    block_private_networks: bool,
) -> Result<()> {
    let trimmed = endpoint.trim();
    let parsed = Url::parse(trimmed).map_err(|err| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid object storage endpoint {trimmed:?}: {err}"),
        )
    })?;
    let scheme = parsed.scheme();
    if !matches!(scheme, "http" | "https") {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Object storage endpoint must use http:// or https://, got {scheme}://"),
        ));
    }
    if scheme == "http" && !allow_http {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "http:// object storage endpoint requires SETTINGS allow_http = 1",
        ));
    }
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    match parsed.host() {
        Some(Host::Ipv4(v4)) => check_ip(IpAddr::V4(v4), block_private_networks)?,
        Some(Host::Ipv6(v6)) => check_ip(IpAddr::V6(v6), block_private_networks)?,
        Some(Host::Domain(domain)) => {
            let normalized = domain.trim_end_matches('.');
            if normalized.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Object storage endpoint host must not be empty",
                ));
            }
            if let Ok(ip) = normalized.parse::<IpAddr>() {
                check_ip(ip, block_private_networks)?;
            } else {
                let lower = normalized.to_ascii_lowercase();
                if lower == "metadata.google.internal" || lower == "metadata.goog" {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!("Access to cloud metadata endpoint {normalized:?} is denied"),
                    ));
                }
                if block_private_networks
                    && (lower == "localhost"
                        || lower.ends_with(".localhost")
                        || lower.ends_with(".internal"))
                {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!("Access to private network endpoint {normalized:?} is denied"),
                    ));
                }
                // Resolve DNS fail-closed to reject private/metadata ranges before connecting.
                let addrs = (normalized, port).to_socket_addrs().map_err(|err| {
                    Error::new(
                        ErrorCode::IoError,
                        format!("Cannot resolve object storage endpoint {normalized:?}: {err}"),
                    )
                })?;
                let mut saw_any = false;
                for addr in addrs {
                    saw_any = true;
                    check_ip(addr.ip(), block_private_networks)?;
                }
                if !saw_any {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "Object storage endpoint {normalized:?} resolved to no IP addresses"
                        ),
                    ));
                }
            }
        }
        None => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Object storage endpoint host must not be empty",
            ));
        }
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Object storage endpoint {trimmed:?} must not contain credentials, query, or fragment"
            ),
        ));
    }
    Ok(())
}

pub(crate) fn check_ip(ip: IpAddr, block_private_networks: bool) -> Result<()> {
    let forbidden = match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4, block_private_networks),
        IpAddr::V6(v6) => {
            if let Some(embedded) = extract_embedded_v4(v6) {
                is_forbidden_v4(embedded, block_private_networks)
            } else {
                is_link_local_or_metadata_v6(v6) || (block_private_networks && is_private_v6(v6))
            }
        }
    };
    if forbidden {
        return Err(Error::new(
            ErrorCode::AccessDenied,
            format!("Access to restricted network address {ip} is denied"),
        ));
    }
    Ok(())
}

fn is_forbidden_v4(v4: Ipv4Addr, block_private_networks: bool) -> bool {
    is_link_local_or_metadata_v4(v4) || (block_private_networks && is_private_v4(v4))
}

fn extract_embedded_v4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return Some(mapped);
    }
    let segs = v6.segments();
    // IPv4-translated SIIT (`::ffff:0:0:0/96`, RFC 2765).
    if segs[0..4] == [0, 0, 0, 0] && segs[4] == 0xffff && segs[5] == 0 {
        return Some(Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ));
    }
    // NAT64 well-known prefix `64:ff9b::/96` (RFC 6052) and local-use `64:ff9b:1::/48` (RFC 8215).
    if segs[0] == 0x0064
        && segs[1] == 0xff9b
        && ((segs[2..6] == [0, 0, 0, 0]) || (segs[2] == 0x0001 && segs[3..6] == [0, 0, 0]))
    {
        return Some(Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ));
    }
    // 6to4 (`2002::/16`, RFC 3056).
    if segs[0] == 0x2002 {
        return Some(Ipv4Addr::new(
            (segs[1] >> 8) as u8,
            segs[1] as u8,
            (segs[2] >> 8) as u8,
            segs[2] as u8,
        ));
    }
    // Deprecated IPv4-compatible IPv6 (::a.b.c.d), excluding :: and ::1.
    if !v6.is_unspecified() && !v6.is_loopback() && segs[..6] == [0, 0, 0, 0, 0, 0] {
        return Some(Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ));
    }
    None
}

fn is_link_local_or_metadata_v4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    // Always block link-local / AWS+GCP+Azure IMDS (169.254.0.0/16), Alibaba metadata
    // (100.100.100.200), unspecified (0.0.0.0/8), broadcast, and multicast.
    ip.is_link_local()
        || octets == [100, 100, 100, 200]
        || ip.is_unspecified()
        || octets[0] == 0
        || ip.is_broadcast()
        || ip.is_multicast()
}

fn is_private_v4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_loopback() || ip.is_private() || (octets[0] == 100 && (octets[1] & 0b1100_0000) == 64) // CGNAT 100.64.0.0/10
}

fn is_link_local_or_metadata_v6(ip: Ipv6Addr) -> bool {
    // Always block link-local (`fe80::/10`), AWS EC2 IPv6 IMDS (`fd00:ec2::254`),
    // unspecified, and multicast.
    let is_aws_imds = ip == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
    (ip.segments()[0] & 0xffc0) == 0xfe80 || is_aws_imds || ip.is_unspecified() || ip.is_multicast()
}

fn is_private_v6(ip: Ipv6Addr) -> bool {
    let seg0 = ip.segments()[0];
    // Loopback, ULA (`fc00::/7`), and deprecated site-local (`fec0::/10`).
    ip.is_loopback() || (seg0 & 0xfe00) == 0xfc00 || (seg0 & 0xffc0) == 0xfec0
}
