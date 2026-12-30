/*!
 * Object storage table functions: `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()`.
 *
 * Supports both named `<connections>` from `config.xml` and ad-hoc inline URLs (`s3://`,
 * `r2://`, `https://`, `http://`) with trailing `SETTINGS`, all streaming and columnar
 * formats (including Parquet/Arrow via HTTP Range pushdown), glob expansion, hidden virtual
 * columns (`_file`, `_path`, `_size`), parallel multi-object reading via `TableFunctionMorsels`,
 * and streaming exports via `INSERT INTO FUNCTION s3/r2(...)`.
 */

use std::collections::{BTreeMap, VecDeque};
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;

use coordinator_fileformat::archive::{ArchiveSpec, parse_archive_spec};
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, FormatFamily, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_memory::MemoryTracker;
use coordinator_output::{BatchSource, Format as OutputFormat, Style};
use coordinator_sql::{Literal, NumberValue};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};

use super::archive::ArchiveCursorConfig;
use super::file::{constant_name, constant_paths, constant_string};
use super::glob::{
    MAX_EXPANDED_PATHS, expand_braces_bounded, glob_match, has_glob_meta, literal_prefix,
};
use super::range_reader::BufferedRangeReader;
use super::{
    BoundTableFunction, StatementCheck, TableFunction, TableFunctionArgument,
    TableFunctionArgumentKind, TableFunctionBindContext, TableFunctionBindResources,
    TableFunctionColumn, TableFunctionContext, TableFunctionCursor, TableFunctionMorsels,
    TableFunctionSource,
};
use crate::object_storage::{
    InlineObjectSpec, ObjectMeta, ObjectStorageClient, ObjectStorageKind, TableFunctionSink,
};
use crate::registry::{Arity, FunctionRegistry};

const DEFAULT_MULTIPART_CHUNK_SIZE: u64 = 8 * 1024 * 1024;
const MIN_MULTIPART_CHUNK_SIZE: u64 = 5 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENCY: usize = 8;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_MAX_RETRIES: usize = 3;

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(
        reg,
        "s3",
        Arity::Range(1, 6),
        ObjectStorageTableFn {
            kind: ObjectStorageKind::S3,
            clustered: false,
        },
    );
    super::add(
        reg,
        "r2",
        Arity::Range(1, 6),
        ObjectStorageTableFn {
            kind: ObjectStorageKind::R2,
            clustered: false,
        },
    );
    super::add(
        reg,
        "s3Cluster",
        Arity::Range(2, 7),
        ObjectStorageTableFn {
            kind: ObjectStorageKind::S3,
            clustered: true,
        },
    );
    super::add(
        reg,
        "r2Cluster",
        Arity::Range(2, 7),
        ObjectStorageTableFn {
            kind: ObjectStorageKind::R2,
            clustered: true,
        },
    );
}

#[derive(Debug, Clone, Copy)]
struct ObjectStorageTableFn {
    kind: ObjectStorageKind,
    clustered: bool,
}

impl TableFunction for ObjectStorageTableFn {
    fn bind(
        &self,
        _name: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let effective_args = if self.clustered {
            let cluster = constant_string(&args[0])?;
            if cluster != "default" {
                return Err(Error::new(
                    ErrorCode::ClusterDoesntExist,
                    format!("Requested cluster '{cluster}' not found"),
                ));
            }
            &args[1..]
        } else {
            args
        };
        bind_object_read(self.kind, effective_args, host)
    }

    fn bind_sink(
        &self,
        _name: &str,
        args: &[TableFunctionArgument],
        input_schema: &InputSchema,
        host: &dyn TableFunctionBindContext,
    ) -> Result<Arc<dyn TableFunctionSink>> {
        let effective_args = if self.clustered {
            let cluster = constant_string(&args[0])?;
            if cluster != "default" {
                return Err(Error::new(
                    ErrorCode::ClusterDoesntExist,
                    format!("Requested cluster '{cluster}' not found"),
                ));
            }
            &args[1..]
        } else {
            args
        };
        bind_object_sink(self.kind, effective_args, input_schema, host)
    }
}

/** Parsed inline / connection settings extracted from a trailing `SETTINGS (...)` argument. */
#[derive(Default)]
struct ObjectFnSettings {
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    session_token: Option<String>,
    nosign: bool,
    region: Option<String>,
    endpoint: Option<String>,
    force_path_style: Option<bool>,
    allow_http: bool,
    account_id: Option<String>,
    jurisdiction: Option<String>,
    compression: Option<Compression>,
    max_concurrency: Option<usize>,
    multipart_chunk_size: Option<u64>,
    request_timeout_ms: Option<u64>,
    max_retries: Option<usize>,
    if_not_exists: bool,
}

fn parse_settings(settings_arg: Option<&[coordinator_sql::Setting]>) -> Result<ObjectFnSettings> {
    let mut out = ObjectFnSettings::default();
    let Some(settings) = settings_arg else {
        return Ok(out);
    };
    for setting in settings {
        let key = setting.name.to_ascii_lowercase();
        match key.as_str() {
            "access_key_id" => {
                out.access_key_id = Some(setting_string(&setting.name, &setting.value)?)
            }
            "secret_access_key" => {
                out.secret_access_key = Some(setting_string(&setting.name, &setting.value)?)
            }
            "session_token" => {
                out.session_token = Some(setting_string(&setting.name, &setting.value)?)
            }
            "nosign" => out.nosign = setting_bool(&setting.name, &setting.value)?,
            "credentials_from_env" => {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    "credentials_from_env is only allowed in config.xml <connections>, not inline SQL",
                ));
            }
            "region" => out.region = Some(setting_string(&setting.name, &setting.value)?),
            "endpoint" => out.endpoint = Some(setting_string(&setting.name, &setting.value)?),
            "force_path_style" => {
                out.force_path_style = Some(setting_bool(&setting.name, &setting.value)?)
            }
            "allow_http" => out.allow_http = setting_bool(&setting.name, &setting.value)?,
            "account_id" => out.account_id = Some(setting_string(&setting.name, &setting.value)?),
            "jurisdiction" => {
                out.jurisdiction = Some(setting_string(&setting.name, &setting.value)?)
            }
            "compression" => {
                let raw = setting_string(&setting.name, &setting.value)?;
                out.compression = Some(Compression::resolve(&raw)?);
            }
            "max_concurrency" => {
                let v = setting_u64(&setting.name, &setting.value)?;
                if v == 0 {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "max_concurrency must be at least 1",
                    ));
                }
                out.max_concurrency = Some(v as usize);
            }
            "multipart_chunk_size" => {
                let v = setting_u64(&setting.name, &setting.value)?;
                if v < MIN_MULTIPART_CHUNK_SIZE {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "multipart_chunk_size must be at least {MIN_MULTIPART_CHUNK_SIZE} bytes"
                        ),
                    ));
                }
                out.multipart_chunk_size = Some(v);
            }
            "request_timeout_ms" => {
                let v = setting_u64(&setting.name, &setting.value)?;
                if v == 0 {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "request_timeout_ms must be greater than 0",
                    ));
                }
                out.request_timeout_ms = Some(v);
            }
            "max_retries" => {
                let v = setting_u64(&setting.name, &setting.value)?;
                out.max_retries = Some(v as usize);
            }
            "if_not_exists" => out.if_not_exists = setting_bool(&setting.name, &setting.value)?,
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Unknown object storage setting '{}'", setting.name),
                ));
            }
        }
    }
    Ok(out)
}

fn setting_string(name: &str, value: &Literal) -> Result<String> {
    match value {
        Literal::Text(s) => Ok(s.clone()),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Setting '{name}' expects a string value"),
        )),
    }
}

fn setting_bool(name: &str, value: &Literal) -> Result<bool> {
    match value {
        Literal::True => Ok(true),
        Literal::False => Ok(false),
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(0) => Ok(false),
            NumberValue::UInt64(1) => Ok(true),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Setting '{name}' expects a boolean (0/1/true/false)"),
            )),
        },
        Literal::Text(s) => {
            if s.eq_ignore_ascii_case("true") || s == "1" {
                Ok(true)
            } else if s.eq_ignore_ascii_case("false") || s == "0" {
                Ok(false)
            } else {
                Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Setting '{name}' expects a boolean (0/1/true/false)"),
                ))
            }
        }
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Setting '{name}' expects a boolean (0/1/true/false)"),
        )),
    }
}

fn setting_u64(name: &str, value: &Literal) -> Result<u64> {
    match value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) => Ok(v),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Setting '{name}' expects an unsigned integer"),
            )),
        },
        Literal::Text(s) => s.parse::<u64>().map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Setting '{name}' expects an unsigned integer"),
            )
        }),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Setting '{name}' expects an unsigned integer"),
        )),
    }
}

struct ParsedTarget {
    client: Arc<dyn ObjectStorageClient>,
    /** Bucket-relative key patterns (already prefixed with connection `base_prefix` when named). */
    raw_keys: Vec<String>,
    /** Optional archive selector (`archive :: member_glob` or single-file auto-open). */
    archive_template: Option<ArchiveSpec>,
    /** Optional positional format, structure, compression arguments. */
    format_arg: Option<String>,
    structure_arg: Option<String>,
    compression_arg: Option<Compression>,
    if_not_exists: bool,
}

fn parse_target(
    kind: ObjectStorageKind,
    args: &[TableFunctionArgument],
    host: &dyn TableFunctionBindContext,
) -> Result<ParsedTarget> {
    host.check_external_source(kind.as_str())?;
    if args.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{}() requires a connection name or URL argument",
                kind.as_str()
            ),
        ));
    }

    let (positional, trailing_settings) = match args.last() {
        Some(TableFunctionArgument {
            kind: TableFunctionArgumentKind::Settings(settings),
            ..
        }) => (&args[..args.len() - 1], Some(settings.as_slice())),
        _ => (args, None),
    };
    if positional.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{}() requires a connection name or URL argument",
                kind.as_str()
            ),
        ));
    }

    let settings = parse_settings(trailing_settings)?;
    let resources = host.resources();
    let provider = resources.object_storage.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            "Object storage provider is not available in this execution context",
        )
    })?;

    let first = constant_string(&positional[0])?;
    let (client, raw_keys, archive_template, opt_offset) = if first.contains("://") {
        // Inline URL mode: s3('s3://bucket/key', [format, [structure, [compression]]], [SETTINGS ...])
        let archive = parse_archive_spec(&first)?;
        let outer_url = archive
            .as_ref()
            .map_or(first.as_str(), |spec| spec.outer.as_str());
        let (spec, key_pattern) = parse_inline_url(kind, outer_url, &settings)?;
        let client = provider.open_inline(&spec)?;
        (client, vec![key_pattern], archive, 1usize)
    } else {
        // Named connection mode: s3('conn_name', 'path' | ['p1', 'p2'], [format, [structure, [compression]]], [SETTINGS ...])
        if positional.len() < 2 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "{}('{}', ...) requires a key or glob path as the second argument",
                    kind.as_str(),
                    first
                ),
            ));
        }
        if settings.access_key_id.is_some()
            || settings.secret_access_key.is_some()
            || settings.session_token.is_some()
            || settings.endpoint.is_some()
            || settings.account_id.is_some()
        {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Named connections cannot be combined with inline credential or endpoint SETTINGS",
            ));
        }
        let client = provider.resolve_connection(kind, &first)?;
        let paths = constant_paths(&positional[1])?;
        let base = client.base_prefix();
        let (keys, archive_template) = split_object_archive_keys(base, paths)?;
        (client, keys, archive_template, 2usize)
    };

    if positional.len() > opt_offset + 3 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Too many positional arguments for {}()", kind.as_str()),
        ));
    }

    let format_arg = match positional.get(opt_offset) {
        Some(arg) => {
            let raw = constant_name(arg)?;
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        None => None,
    };
    let structure_arg = match positional.get(opt_offset + 1) {
        Some(arg) => {
            let raw = constant_string(arg)?;
            if raw.trim().is_empty() {
                None
            } else {
                Some(raw)
            }
        }
        None => None,
    };
    let compression_arg = match positional.get(opt_offset + 2) {
        Some(arg) => {
            let raw = constant_name(arg)?;
            if raw.trim().is_empty() {
                Some(Compression::Auto)
            } else {
                Some(Compression::resolve(raw.trim())?)
            }
        }
        None => settings.compression,
    };

    Ok(ParsedTarget {
        client,
        raw_keys,
        archive_template,
        format_arg,
        structure_arg,
        compression_arg,
        if_not_exists: settings.if_not_exists,
    })
}

fn validate_object_key_path(path: &str) -> Result<()> {
    if path.contains('\\') || path.split('/').any(|seg| seg == "..") {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Object key path must not contain '..' or '\\'",
        ));
    }
    Ok(())
}

fn join_under_prefix(base_prefix: &str, relative: &str) -> Result<String> {
    let trimmed = relative.trim_start_matches('/');
    if trimmed.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Object key path must not be empty",
        ));
    }
    validate_object_key_path(trimmed)?;
    let base = base_prefix.trim_matches('/');
    if base.is_empty() {
        Ok(trimmed.to_string())
    } else {
        Ok(format!("{base}/{trimmed}"))
    }
}

fn parse_inline_url(
    kind: ObjectStorageKind,
    raw_url: &str,
    settings: &ObjectFnSettings,
) -> Result<(InlineObjectSpec, String)> {
    let (scheme, rest) = raw_url.split_once("://").ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid object URL {raw_url:?}"),
        )
    })?;
    let scheme_lower = scheme.to_ascii_lowercase();

    let bucket: String;
    let key: String;
    let mut region = settings
        .region
        .clone()
        .unwrap_or_else(|| "us-east-1".to_string());
    let mut endpoint = settings.endpoint.clone();
    let mut force_path_style = settings.force_path_style.unwrap_or(false);
    let mut account_id = settings.account_id.clone().unwrap_or_default();
    let mut jurisdiction = settings
        .jurisdiction
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let mut allow_http = settings.allow_http;

    match (kind, scheme_lower.as_str()) {
        (ObjectStorageKind::S3, "s3") | (ObjectStorageKind::R2, "r2") => {
            let (b, k) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Object URL {raw_url:?} must include both bucket and key path"),
                )
            })?;
            bucket = b.to_string();
            key = k.trim_start_matches('/').to_string();
            if kind == ObjectStorageKind::R2 {
                region = "auto".to_string();
                force_path_style = true;
            }
        }
        (ObjectStorageKind::S3, "http" | "https") => {
            if scheme_lower == "http" && !allow_http {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "http:// S3 URL requires SETTINGS allow_http = 1",
                ));
            }
            let (authority, path) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Object URL {raw_url:?} is missing an object path"),
                )
            })?;
            if authority.contains('@')
                || authority.contains('?')
                || authority.contains('#')
                || authority.contains('\\')
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Invalid authority in object URL {raw_url:?}"),
                ));
            }
            let host = if authority.starts_with('[') {
                authority
                    .split_once(']')
                    .map(|(h, _)| &h[1..])
                    .unwrap_or(authority)
            } else {
                authority.split(':').next().unwrap_or(authority)
            };
            // Virtual-hosted AWS S3 URL: <bucket>.s3[.<region>].amazonaws.com/<key>
            if let Some(prefix) = host.strip_suffix(".amazonaws.com") {
                if let Some((b, s3_part)) = prefix.split_once(".s3.") {
                    bucket = b.to_string();
                    if settings.region.is_none() && !s3_part.is_empty() {
                        region = s3_part.to_string();
                    }
                    key = path.trim_start_matches('/').to_string();
                } else if let Some(b) = prefix.strip_suffix(".s3") {
                    bucket = b.to_string();
                    key = path.trim_start_matches('/').to_string();
                } else if let Some(reg) = prefix.strip_prefix("s3.") {
                    // Path-style AWS S3 URL: s3.<region>.amazonaws.com/<bucket>/<key>
                    let (b, k) = path
                        .trim_start_matches('/')
                        .split_once('/')
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::InvalidArgument,
                                format!(
                                    "Path-style S3 URL {raw_url:?} must include /<bucket>/<key>"
                                ),
                            )
                        })?;
                    bucket = b.to_string();
                    key = k.trim_start_matches('/').to_string();
                    if settings.region.is_none() && !reg.is_empty() {
                        region = reg.to_string();
                    }
                    force_path_style = true;
                } else {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("Unrecognized AWS S3 host in URL {raw_url:?}"),
                    ));
                }
            } else {
                // Custom S3-compatible endpoint (MinIO / Ceph / B2 / Wasabi): http(s)://host[:port]/<bucket>/<key>
                let (b, k) = path
                    .trim_start_matches('/')
                    .split_once('/')
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            format!("Custom S3 URL {raw_url:?} must include /<bucket>/<key>"),
                        )
                    })?;
                bucket = b.to_string();
                key = k.trim_start_matches('/').to_string();
                if endpoint.is_none() {
                    endpoint = Some(format!("{scheme_lower}://{authority}"));
                }
                if settings.force_path_style.is_none() {
                    force_path_style = true;
                }
            }
        }
        (ObjectStorageKind::R2, "http" | "https") => {
            if scheme_lower == "http" && !allow_http {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "http:// R2 URL requires SETTINGS allow_http = 1",
                ));
            }
            let (authority, path) = rest.split_once('/').ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("R2 URL {raw_url:?} must include /<bucket>/<key>"),
                )
            })?;
            if authority.contains('@')
                || authority.contains('?')
                || authority.contains('#')
                || authority.contains('\\')
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Invalid authority in R2 URL {raw_url:?}"),
                ));
            }
            let (b, k) = path
                .trim_start_matches('/')
                .split_once('/')
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!("R2 URL {raw_url:?} must include /<bucket>/<key>"),
                    )
                })?;
            bucket = b.to_string();
            key = k.trim_start_matches('/').to_string();
            region = "auto".to_string();
            force_path_style = true;
            if let Some(sub) = authority.strip_suffix(".r2.cloudflarestorage.com") {
                if let Some(acct) = sub.strip_suffix(".eu") {
                    if account_id.is_empty() {
                        account_id = acct.to_string();
                    }
                    if settings.jurisdiction.is_none() {
                        jurisdiction = "eu".to_string();
                    }
                } else if let Some(acct) = sub.strip_suffix(".fedramp") {
                    if account_id.is_empty() {
                        account_id = acct.to_string();
                    }
                    if settings.jurisdiction.is_none() {
                        jurisdiction = "fedramp".to_string();
                    }
                } else if account_id.is_empty() {
                    account_id = sub.to_string();
                }
            } else if endpoint.is_none() {
                endpoint = Some(format!("{scheme_lower}://{authority}"));
            }
        }
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Unsupported URL scheme '{scheme}://' for {}()",
                    kind.as_str()
                ),
            ));
        }
    }

    if bucket.trim().is_empty() || key.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Object URL {raw_url:?} must include a non-empty bucket and key"),
        ));
    }
    validate_object_key_path(&key)?;
    if scheme_lower == "http" {
        allow_http = true;
    }

    let spec = InlineObjectSpec {
        kind,
        bucket,
        region,
        endpoint,
        force_path_style,
        allow_http,
        account_id,
        jurisdiction,
        access_key_id: settings.access_key_id.clone(),
        secret_access_key: settings.secret_access_key.clone(),
        session_token: settings.session_token.clone(),
        nosign: settings.nosign,
        request_timeout_ms: settings
            .request_timeout_ms
            .unwrap_or(DEFAULT_REQUEST_TIMEOUT_MS),
        max_retries: settings.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
        multipart_chunk_size: settings
            .multipart_chunk_size
            .unwrap_or(DEFAULT_MULTIPART_CHUNK_SIZE),
        max_concurrency: settings.max_concurrency.unwrap_or(DEFAULT_MAX_CONCURRENCY),
    };
    Ok((spec, key))
}

/** Resolve all direct keys and glob patterns into a sorted, deduplicated list of remote objects. */
fn resolve_matching_objects(
    client: &Arc<dyn ObjectStorageClient>,
    raw_keys: &[String],
    check: Option<&StatementCheck>,
) -> Result<Vec<ObjectMeta>> {
    let mut matched: BTreeMap<String, ObjectMeta> = BTreeMap::new();
    let mut expanded_patterns = Vec::new();
    let mut remaining = MAX_EXPANDED_PATHS;

    for raw in raw_keys {
        if has_glob_meta(raw) {
            expand_braces_bounded(raw, 0, &mut remaining, &mut expanded_patterns)?;
        } else {
            expanded_patterns.push(raw.clone());
        }
    }
    // Re-validate after brace expansion so patterns like `{.,..}/secret.parquet` cannot
    // construct `..` traversal segments that escape a named connection's `base_prefix`.
    for item in &expanded_patterns {
        validate_object_key_path(item)?;
    }

    let mut direct_keys = Vec::new();
    let mut glob_patterns = Vec::new();
    for item in expanded_patterns {
        if has_glob_meta(&item) {
            glob_patterns.push(item);
        } else {
            direct_keys.push(item);
        }
    }

    for key in direct_keys {
        if let Some(check) = check {
            check.check()?;
        }
        let meta = client.head(&key)?.ok_or_else(|| {
            Error::new(
                ErrorCode::ObjectStorageError,
                format!("Object {:?} was not found in {}", key, client.display_uri()),
            )
        })?;
        matched.insert(meta.key.clone(), meta);
    }

    // Group glob patterns by their literal prefix to avoid redundant remote LIST calls.
    let mut by_prefix: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for pat in glob_patterns {
        let prefix = literal_prefix(&pat).to_string();
        by_prefix.entry(prefix).or_default().push(pat);
    }

    for (prefix, patterns) in by_prefix {
        if let Some(check) = check {
            check.check()?;
        }
        let listed = client.list_prefix(&prefix, MAX_EXPANDED_PATHS)?;
        for meta in listed {
            if patterns.iter().any(|pat| glob_match(pat, &meta.key)) {
                if matched.len() >= MAX_EXPANDED_PATHS && !matched.contains_key(&meta.key) {
                    return Err(Error::new(
                        ErrorCode::SqlLimitExceeded,
                        format!(
                            "Object storage glob matched more than {MAX_EXPANDED_PATHS} objects"
                        ),
                    ));
                }
                matched.insert(meta.key.clone(), meta);
            }
        }
    }

    Ok(matched.into_values().collect())
}

/**
 * List matched `(key, size)` objects for a `s3Cluster` / `r2Cluster` call on the coordinator so
 * `coordinator-cluster` can partition keys across live shards before dispatching.
 */
pub fn list_objects_for_cluster(
    kind: ObjectStorageKind,
    args: &[TableFunctionArgument],
    host: &dyn TableFunctionBindContext,
) -> Result<Vec<(String, u64)>> {
    let parsed = parse_target(kind, args, host)?;
    let resources = host.resources();
    let objects =
        resolve_matching_objects(&parsed.client, &parsed.raw_keys, resources.check.as_ref())?;
    let base = parsed.client.base_prefix();
    let base_slash = if base.is_empty() {
        String::new()
    } else {
        format!("{base}/")
    };
    Ok(objects
        .into_iter()
        .map(|meta| {
            let rel = if !base_slash.is_empty() {
                meta.key
                    .strip_prefix(&base_slash)
                    .unwrap_or(&meta.key)
                    .to_string()
            } else {
                meta.key
            };
            (rel, meta.size)
        })
        .collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VirtualColumnKind {
    File,
    Path,
    Size,
}

fn split_object_archive_keys(
    base: &str,
    paths: Vec<String>,
) -> Result<(Vec<String>, Option<ArchiveSpec>)> {
    let mut keys = Vec::with_capacity(paths.len());
    let mut archive_template: Option<ArchiveSpec> = None;
    let mut saw_plain = false;
    for p in paths {
        if let Some(spec) = parse_archive_spec(&p)? {
            if saw_plain {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Cannot mix archive and non-archive keys in one object-storage call",
                ));
            }
            if let Some(existing) = &archive_template
                && existing.member_pattern != spec.member_pattern
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "All archive keys in one object-storage call must use the same '::' member pattern",
                ));
            }
            keys.push(join_under_prefix(base, &spec.outer)?);
            archive_template = Some(spec);
        } else {
            if archive_template.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Cannot mix archive and non-archive keys in one object-storage call",
                ));
            }
            saw_plain = true;
            keys.push(join_under_prefix(base, &p)?);
        }
    }
    Ok((keys, archive_template))
}

fn object_schema_cache_key(
    display_uri: &str,
    meta: &ObjectMeta,
    archive_template: Option<&ArchiveSpec>,
    compression: Compression,
) -> String {
    let member_key = archive_template
        .map(|spec| format!("::{}", spec.member_pattern.as_deref().unwrap_or("*")))
        .unwrap_or_default();
    let mtime = meta
        .last_modified_secs
        .map_or_else(String::new, |ts| ts.to_string());
    format!(
        "{display_uri}{}{member_key}?etag={}&size={}&mtime={mtime}#{compression:?}",
        meta.key,
        meta.e_tag.as_deref().unwrap_or(""),
        meta.size,
    )
}

fn bind_object_read(
    kind: ObjectStorageKind,
    args: &[TableFunctionArgument],
    host: &dyn TableFunctionBindContext,
) -> Result<BoundTableFunction> {
    let parsed = parse_target(kind, args, host)?;
    let resources = host.resources();
    let objects =
        resolve_matching_objects(&parsed.client, &parsed.raw_keys, resources.check.as_ref())?;

    let sample_path = objects
        .first()
        .map(|m| m.key.as_str())
        .or_else(|| parsed.raw_keys.first().map(String::as_str))
        .unwrap_or_default();
    let explicit_format = match parsed.format_arg.as_deref() {
        Some(name) => Some(InputFormat::resolve(name)?),
        None => None,
    };
    let mut format = match (&parsed.archive_template, explicit_format) {
        (_, Some(format)) => Some(format),
        (Some(spec), None) => spec.infer_format_from_pattern(),
        (None, None) => Some(InputFormat::for_path(sample_path)?),
    };
    let compression = parsed.compression_arg.unwrap_or(Compression::Auto);

    let data_columns = match parsed.structure_arg.as_deref() {
        Some(spec) => super::structure::parse(spec)?,
        None => {
            let first = objects.first().ok_or_else(|| {
                Error::new(
                    ErrorCode::CannotExtractTableStructure,
                    "No objects match the requested path; specify the structure manually",
                )
            })?;
            let cache_key = object_schema_cache_key(
                parsed.client.display_uri(),
                first,
                parsed.archive_template.as_ref(),
                compression,
            );
            let cache_format = format.map_or("auto", InputFormat::name);
            let schema = match resources.cache.get_with_format(
                &cache_key,
                cache_format,
                resources.input,
                &resources.format_options,
            ) {
                Some((cached, cached_format)) => {
                    if format.is_none() {
                        format = cached_format;
                    }
                    cached
                }
                None => {
                    let inferred = if let Some(template) = &parsed.archive_template {
                        let spec = object_archive_spec(&first.key, template)?;
                        let access = open_object_access(
                            &parsed.client,
                            first,
                            Compression::None,
                            spec.kind.access(),
                            &resources.memory,
                            resources.check.clone(),
                        )?;
                        let (inferred_format, schema) = super::archive::infer_archive_schema(
                            access,
                            &spec,
                            format,
                            compression,
                            &resources,
                        )?;
                        if format.is_none() {
                            format = Some(inferred_format);
                        }
                        schema
                    } else {
                        let fmt = format.expect("non-archive object always resolves format");
                        infer_object_schema(&parsed.client, first, fmt, compression, &resources)?
                    };
                    resources.cache.insert_with_format(
                        &cache_key,
                        cache_format,
                        resources.input,
                        &resources.format_options,
                        inferred.clone(),
                        format,
                        &resources.memory,
                    )?;
                    inferred
                }
            };
            super::input::to_table_schema(schema)
        }
    };

    let protobuf_schema = if let Some(fmt) = format
        && matches!(
            fmt.kind(),
            InputKind::Rows {
                family: FormatFamily::Protobuf,
                ..
            }
        ) {
        Some(coordinator_fileformat::protobuf::Schema::bind(
            &super::input::to_input_schema(&data_columns),
            resources.input,
            &resources.format_options,
        )?)
    } else {
        None
    };

    // Append hidden virtual columns `_file`, `_path`, `_size` when they do not collide with data columns.
    let mut columns = data_columns.clone();
    let mut virtuals = Vec::new();
    for (vname, vtype, vkind) in [
        ("_file", DataType::String, VirtualColumnKind::File),
        ("_path", DataType::String, VirtualColumnKind::Path),
        ("_size", DataType::UInt64, VirtualColumnKind::Size),
    ] {
        if !data_columns
            .iter()
            .any(|col| col.name.eq_ignore_ascii_case(vname))
        {
            columns.push(TableFunctionColumn::new(vname, vtype).hidden());
            virtuals.push(vkind);
        }
    }

    let missing_nulls = host.insert_source()
        && format.is_some_and(|fmt| {
            matches!(
                fmt.kind(),
                InputKind::Rows {
                    family: FormatFamily::Protobuf,
                    ..
                }
            )
        });
    let source = Arc::new(ObjectStorageSource {
        client: parsed.client,
        objects: Arc::new(objects),
        archive_template: parsed.archive_template,
        format,
        data_columns,
        virtuals,
        compression,
        config: resources.input,
        options: resources.format_options.clone(),
        spool_root: resources.spool_root.clone(),
        protobuf_schema,
        missing_nulls,
        check: resources.check.clone(),
    });

    Ok(BoundTableFunction::stream(columns, source))
}

fn open_object_access(
    client: &Arc<dyn ObjectStorageClient>,
    meta: &ObjectMeta,
    compression: Compression,
    access: AccessKind,
    memory: &MemoryTracker,
    check: Option<StatementCheck>,
) -> Result<InputAccess> {
    match access {
        AccessKind::RandomAccess if compression.for_path(&meta.key) == Compression::None => {
            let reader = BufferedRangeReader::new(
                Arc::clone(client),
                meta.key.clone(),
                meta.size,
                memory,
                check,
            );
            Ok(InputAccess::RandomAccess(Box::new(reader)))
        }
        _ => {
            let stream = client.open_stream(&meta.key)?;
            Ok(InputAccess::Sequential(Box::new(BufReader::new(stream))))
        }
    }
}

fn object_archive_spec(key: &str, template: &ArchiveSpec) -> Result<ArchiveSpec> {
    let raw = match &template.member_pattern {
        Some(pattern) => format!("{key}::{pattern}"),
        None => key.to_owned(),
    };
    parse_archive_spec(&raw)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Unsupported archive format in object key '{key}'"),
        )
    })
}

fn infer_object_schema(
    client: &Arc<dyn ObjectStorageClient>,
    meta: &ObjectMeta,
    format: InputFormat,
    compression: Compression,
    resources: &TableFunctionBindResources,
) -> Result<InputSchema> {
    resources.check_statement()?;
    if matches!(format.kind(), InputKind::Arrow | InputKind::Parquet) {
        let access = open_object_access(
            client,
            meta,
            compression,
            format.access(),
            &resources.memory,
            resources.check.clone(),
        )?;
        return super::arrow::infer_schema(access, &meta.key, compression, format, resources);
    }
    if format.kind() == InputKind::Xlsx {
        let access = open_object_access(
            client,
            meta,
            compression,
            AccessKind::RandomAccess,
            &resources.memory,
            resources.check.clone(),
        )?;
        return super::xlsx::infer_schema(access, &meta.key, compression, resources);
    }
    let stream = client.open_stream(&meta.key)?;
    let mut reader = compression.reader(BufReader::new(stream), &meta.key)?;
    let mut held = coordinator_memory::Reservation::new(&resources.memory);
    held.grow((resources.input.max_record_bytes + 8192 + 128 * 1024) as u64)?;
    super::input::infer_schema(
        format,
        &mut reader,
        resources.input,
        &resources.format_options,
        &resources.memory,
    )
}

#[derive(Debug)]
struct ObjectStorageSource {
    client: Arc<dyn ObjectStorageClient>,
    objects: Arc<Vec<ObjectMeta>>,
    archive_template: Option<ArchiveSpec>,
    format: Option<InputFormat>,
    data_columns: Vec<TableFunctionColumn>,
    virtuals: Vec<VirtualColumnKind>,
    compression: Compression,
    config: InputConfig,
    options: FormatOptions,
    spool_root: Option<PathBuf>,
    protobuf_schema: Option<Arc<coordinator_fileformat::protobuf::Schema>>,
    missing_nulls: bool,
    check: Option<StatementCheck>,
}

impl ObjectStorageSource {
    fn open_slice(
        &self,
        slice: VecDeque<ObjectMeta>,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> ObjectStorageCursor {
        let data_len = self.data_columns.len();
        let data_projection = columns.map(|cols| {
            let mut proj: Vec<usize> = cols.iter().copied().filter(|&i| i < data_len).collect();
            if proj.is_empty() && data_len > 0 {
                // Virtual-only query (e.g. `SELECT _file FROM s3(...)`): decode 1 minimal column to count rows.
                proj.push(0);
            }
            proj
        });
        let virtual_included: Vec<bool> = self
            .virtuals
            .iter()
            .enumerate()
            .map(|(v_idx, _)| columns.is_none_or(|cols| cols.contains(&(data_len + v_idx))))
            .collect();

        ObjectStorageCursor {
            client: Arc::clone(&self.client),
            pending: slice,
            archive_template: self.archive_template.clone(),
            format: self.format,
            schema: super::input::to_input_schema(&self.data_columns),
            virtuals: self.virtuals.clone(),
            virtual_included,
            compression: self.compression,
            config: self.config,
            options: self.options.clone(),
            spool_root: self.spool_root.clone(),
            protobuf_schema: self.protobuf_schema.clone(),
            missing_nulls: self.missing_nulls,
            data_projection,
            block_size,
            check: self.check.clone(),
            current: None,
            current_meta: None,
            done: false,
        }
    }
}

impl TableFunctionSource for ObjectStorageSource {
    fn missing_nulls(&self) -> bool {
        self.missing_nulls
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn supports_parallel(&self) -> bool {
        self.objects.len() > 1
    }

    fn morsels(&self, _min_rows: u64) -> Option<Arc<dyn TableFunctionMorsels>> {
        if self.objects.len() <= 1 {
            return None;
        }
        Some(Arc::new(ObjectStorageMorsels {
            source: ObjectStorageSource {
                client: Arc::clone(&self.client),
                objects: Arc::clone(&self.objects),
                archive_template: self.archive_template.clone(),
                format: self.format,
                data_columns: self.data_columns.clone(),
                virtuals: self.virtuals.clone(),
                compression: self.compression,
                config: self.config,
                options: self.options.clone(),
                spool_root: self.spool_root.clone(),
                protobuf_schema: self.protobuf_schema.clone(),
                missing_nulls: self.missing_nulls,
                check: self.check.clone(),
            },
        }))
    }

    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(self.open_slice(
            self.objects.iter().cloned().collect(),
            columns,
            block_size,
        )))
    }
}

#[derive(Debug)]
struct ObjectStorageMorsels {
    source: ObjectStorageSource,
}

impl TableFunctionMorsels for ObjectStorageMorsels {
    fn len(&self) -> usize {
        self.source.objects.len()
    }

    fn open(
        &self,
        morsel: usize,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor + Send>> {
        let mut queue = VecDeque::with_capacity(1);
        if let Some(meta) = self.source.objects.get(morsel) {
            queue.push_back(meta.clone());
        }
        Ok(Box::new(self.source.open_slice(queue, columns, block_size)))
    }
}

#[allow(clippy::large_enum_variant)]
enum CurrentObjectCursor {
    Formatted(super::input::FormattedCursor),
    Arrow(super::arrow::ArrowCursor),
    Xlsx(super::xlsx::XlsxCursor),
    Archive(Box<super::archive::ArchiveCursor>),
}

impl CurrentObjectCursor {
    fn next(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        match self {
            Self::Formatted(cursor) => cursor.next(ctx),
            Self::Arrow(cursor) => cursor.next_row(ctx),
            Self::Xlsx(cursor) => cursor.next_row(ctx),
            Self::Archive(cursor) => cursor.next_row(ctx),
        }
    }

    fn archive_member(&self) -> Option<(&str, Option<u64>)> {
        match self {
            Self::Archive(cursor) => cursor.current_member(),
            _ => None,
        }
    }
}

struct ObjectStorageCursor {
    client: Arc<dyn ObjectStorageClient>,
    pending: VecDeque<ObjectMeta>,
    archive_template: Option<ArchiveSpec>,
    format: Option<InputFormat>,
    schema: InputSchema,
    virtuals: Vec<VirtualColumnKind>,
    virtual_included: Vec<bool>,
    compression: Compression,
    config: InputConfig,
    options: FormatOptions,
    spool_root: Option<PathBuf>,
    protobuf_schema: Option<Arc<coordinator_fileformat::protobuf::Schema>>,
    missing_nulls: bool,
    data_projection: Option<Vec<usize>>,
    block_size: Option<usize>,
    check: Option<StatementCheck>,
    current: Option<CurrentObjectCursor>,
    current_meta: Option<(String, String, u64)>,
    done: bool,
}

impl TableFunctionCursor for ObjectStorageCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        loop {
            if let Some(current) = &mut self.current {
                if let Some(mut row) = current.next(ctx)? {
                    if !self.virtuals.is_empty()
                        && let Some((obj_file_name, obj_full_path, obj_size)) = &self.current_meta
                    {
                        let archive_member = current.archive_member();
                        row.reserve(self.virtuals.len());
                        for (kind, include) in self.virtuals.iter().zip(&self.virtual_included) {
                            if !*include {
                                // Emit zero-alloc non-null defaults matching the non-nullable virtual column types.
                                row.push(match kind {
                                    VirtualColumnKind::File | VirtualColumnKind::Path => {
                                        Value::String(Box::new([]))
                                    }
                                    VirtualColumnKind::Size => Value::UInt64(0),
                                });
                            } else {
                                row.push(match kind {
                                    VirtualColumnKind::File => {
                                        let name = match archive_member {
                                            Some((member, _)) => {
                                                member.rsplit('/').next().unwrap_or(member)
                                            }
                                            None => obj_file_name.as_str(),
                                        };
                                        Value::String(name.as_bytes().to_vec().into())
                                    }
                                    VirtualColumnKind::Path => {
                                        if let Some((member, _)) = archive_member {
                                            let path = format!("{obj_full_path}::{member}");
                                            Value::String(path.into_bytes().into())
                                        } else {
                                            Value::String(obj_full_path.as_bytes().to_vec().into())
                                        }
                                    }
                                    VirtualColumnKind::Size => {
                                        let sz = archive_member
                                            .and_then(|(_, sz)| sz)
                                            .unwrap_or(*obj_size);
                                        Value::UInt64(sz)
                                    }
                                });
                            }
                        }
                    }
                    return Ok(Some(row));
                }
                self.current = None;
                self.current_meta = None;
            }
            if self.done {
                return Ok(None);
            }
            ctx.check_deadline()?;
            let Some(meta) = self.pending.pop_front() else {
                self.done = true;
                return Ok(None);
            };
            let file_name = meta.key.rsplit('/').next().unwrap_or(&meta.key).to_string();
            let root = self.client.display_uri();
            let base_prefix = self.client.base_prefix();
            let display_root = if !base_prefix.is_empty() {
                let suffix = format!("{base_prefix}/");
                root.strip_suffix(&suffix).unwrap_or(root)
            } else {
                root
            };
            let full_path = format!("{display_root}{}", meta.key);
            if let Some(template) = &self.archive_template {
                let spec = object_archive_spec(&meta.key, template)?;
                let kind_access = spec.kind.access();
                let client = Arc::clone(&self.client);
                let meta_clone = meta.clone();
                let mem = ctx.memory();
                let check = self.check.clone();
                let cursor = super::archive::ArchiveCursor::new(
                    spec,
                    ArchiveCursorConfig {
                        explicit_format: self.format,
                        inner_compression: self.compression,
                        schema: self.schema.clone(),
                        input: self.config,
                        options: self.options.clone(),
                        spool_root: self.spool_root.clone(),
                        protobuf_schema: self.protobuf_schema.clone(),
                        missing_nulls: self.missing_nulls,
                        projection: self.data_projection.clone(),
                        block_size: self.block_size,
                    },
                    move || {
                        open_object_access(
                            &client,
                            &meta_clone,
                            Compression::None,
                            kind_access,
                            &mem,
                            check,
                        )
                    },
                );
                self.current_meta = Some((file_name, full_path, meta.size));
                self.current = Some(CurrentObjectCursor::Archive(Box::new(cursor)));
                continue;
            }
            let format = match self.format {
                Some(fmt) => fmt,
                None => InputFormat::for_path(&meta.key)?,
            };
            let access = open_object_access(
                &self.client,
                &meta,
                self.compression,
                format.access(),
                &ctx.memory(),
                self.check.clone(),
            )?;
            let cursor = match format.kind() {
                InputKind::Arrow | InputKind::Parquet => {
                    CurrentObjectCursor::Arrow(super::arrow::ArrowCursor::new(
                        access,
                        &meta.key,
                        self.compression,
                        format,
                        self.schema.clone(),
                        self.config,
                        &self.options,
                        self.spool_root.clone(),
                        self.data_projection.clone(),
                        self.block_size,
                        ctx.memory(),
                    )?)
                }
                InputKind::Xlsx => CurrentObjectCursor::Xlsx(super::xlsx::XlsxCursor::new(
                    access,
                    &meta.key,
                    self.compression,
                    self.schema.clone(),
                    self.config,
                    &self.options,
                    self.spool_root.clone(),
                    self.data_projection.clone(),
                    self.block_size,
                )),
                _ => {
                    CurrentObjectCursor::Formatted(super::input::FormattedCursor::new_with_config(
                        access,
                        &meta.key,
                        self.compression,
                        format,
                        self.schema.clone(),
                        super::input::CursorConfig {
                            input: self.config,
                            format: &self.options,
                            missing_as_null: self.missing_nulls,
                            protobuf_schema: self.protobuf_schema.clone(),
                        },
                    )?)
                }
            };
            self.current_meta = Some((file_name, full_path, meta.size));
            self.current = Some(cursor);
        }
    }
}

fn bind_object_sink(
    kind: ObjectStorageKind,
    args: &[TableFunctionArgument],
    input_schema: &InputSchema,
    host: &dyn TableFunctionBindContext,
) -> Result<Arc<dyn TableFunctionSink>> {
    let parsed = parse_target(kind, args, host)?;
    if parsed.client.is_read_only() {
        return Err(Error::new(
            ErrorCode::ObjectStorageReadOnly,
            format!(
                "Cannot write to read-only object storage target {}",
                parsed.client.display_uri()
            ),
        ));
    }
    if parsed.archive_template.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "INSERT INTO FUNCTION does not support writing directly into archive containers",
        ));
    }
    if parsed.raw_keys.len() != 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "INSERT INTO FUNCTION requires a single destination object key",
        ));
    }
    let key = parsed.raw_keys.into_iter().next().expect("single key");
    if has_glob_meta(&key) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("INSERT INTO FUNCTION destination key {key:?} must not contain wildcards"),
        ));
    }
    let compression = parsed.compression_arg.unwrap_or(Compression::Auto);
    let format = match parsed.format_arg.as_deref() {
        Some(name) => OutputFormat::resolve(name)?,
        None => {
            let inferred = InputFormat::for_path(&key)?;
            OutputFormat::resolve(inferred.name())?
        }
    };
    let schema = match parsed.structure_arg.as_deref() {
        Some(spec) => {
            let cols = super::structure::parse(spec)?;
            super::input::to_input_schema(&cols)
        }
        None => input_schema.clone(),
    };
    let resources = host.resources();
    Ok(Arc::new(ObjectTableSink {
        client: parsed.client,
        key,
        format,
        compression,
        schema,
        options: resources.format_options.clone(),
        if_not_exists: parsed.if_not_exists,
    }))
}

#[derive(Debug)]
struct ObjectTableSink {
    client: Arc<dyn ObjectStorageClient>,
    key: String,
    format: OutputFormat,
    compression: Compression,
    schema: InputSchema,
    options: FormatOptions,
    if_not_exists: bool,
}

impl TableFunctionSink for ObjectTableSink {
    fn description(&self) -> String {
        let root = self.client.display_uri();
        let base_prefix = self.client.base_prefix();
        let display_root = if !base_prefix.is_empty() {
            let suffix = format!("{base_prefix}/");
            root.strip_suffix(&suffix).unwrap_or(root)
        } else {
            root
        };
        format!(
            "{}('{display_root}{}', '{}')",
            self.client.kind().as_str(),
            self.key,
            self.format.name()
        )
    }

    fn schema(&self) -> &InputSchema {
        &self.schema
    }

    fn write_all(&self, source: &mut dyn BatchSource) -> Result<usize> {
        let raw_sink = self.client.open_writer(&self.key, self.if_not_exists)?;
        let mut compressed = self.compression.writer(raw_sink, &self.key)?;
        let summary = coordinator_output::render(
            source,
            self.format,
            Style::Plain,
            &self.options,
            &mut compressed,
        )?;
        let raw_sink = compressed.finish()?;
        raw_sink.finish_upload()?;
        Ok(summary.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::InferenceCache;

    #[test]
    fn split_object_archive_keys_rejects_mixed_archive_and_plain() {
        let err = split_object_archive_keys("", vec!["a.zip".into(), "b.csv".into()]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

        let err = split_object_archive_keys("", vec!["b.csv".into(), "a.zip".into()]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn cache_key_distinguishes_size_and_mtime_without_etag() {
        let a = ObjectMeta {
            key: "data.csv".into(),
            size: 10,
            e_tag: None,
            last_modified_secs: Some(100),
        };
        let b = ObjectMeta {
            key: "data.csv".into(),
            size: 20,
            e_tag: None,
            last_modified_secs: Some(100),
        };
        let c = ObjectMeta {
            key: "data.csv".into(),
            size: 10,
            e_tag: None,
            last_modified_secs: Some(200),
        };
        let ka = object_schema_cache_key("s3://b/", &a, None, Compression::Auto);
        let kb = object_schema_cache_key("s3://b/", &b, None, Compression::Auto);
        let kc = object_schema_cache_key("s3://b/", &c, None, Compression::Auto);
        assert_ne!(ka, kb);
        assert_ne!(ka, kc);
    }

    #[test]
    fn inference_cache_preserves_auto_inferred_archive_format() {
        let cache = InferenceCache::default();
        let tracker = MemoryTracker::new(0);
        let config = InputConfig::default();
        let options = FormatOptions::default();
        let fmt = InputFormat::resolve("CSV").unwrap();
        cache
            .insert_with_format(
                "s3://b/a.zip::*",
                "auto",
                config,
                &options,
                Vec::new(),
                Some(fmt),
                &tracker,
            )
            .unwrap();
        let (_, restored) = cache
            .get_with_format("s3://b/a.zip::*", "auto", config, &options)
            .expect("cached entry");
        assert_eq!(restored.map(InputFormat::name), Some(fmt.name()));
    }
}
