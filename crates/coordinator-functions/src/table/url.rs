/*!
 * Streaming and random-access HTTP(S) sources with bounded preview inference,
 * HTTP Range probing (`Accept-Ranges: bytes` with automatic `InputSpool` fallback),
 * archive member extraction (`::`), and independent execution opens.
 */

use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::ops::Range;
use std::sync::Arc;

use coordinator_fileformat::archive::{ArchiveSpec, parse_archive_spec};
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, FormatFamily, InputFormat, InputKind};
use coordinator_fileformat::source::InputAccess;
use coordinator_memory::Reservation;
use coordinator_types::{Error, ErrorCode, Result};

use super::archive::ArchiveCursorConfig;
use super::range_reader::{BufferedRangeReader, RangeByteSource};
use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionBindResources, TableFunctionColumn, TableFunctionCursor, TableFunctionSource,
    UrlConfig,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "url", Arity::Range(1, 4), Url);
}

#[derive(Debug)]
struct Url;

impl TableFunction for Url {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        host.check_external_source("url")?;
        let raw_url = super::format::constant_string(&args[0])?;
        let archive = parse_archive_spec(&raw_url)?;
        let outer_url = archive
            .as_ref()
            .map_or(raw_url.as_str(), |spec| spec.outer.as_str());
        let uri: ureq::http::Uri = outer_url.parse().map_err(|error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Invalid URL {}: {error}", sanitize_url_for_error(outer_url)),
            )
        })?;
        if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "URL source requires an absolute http:// or https:// URL",
            ));
        }
        let path = uri.path().to_owned();
        let explicit_format = match args.get(1) {
            Some(arg) => Some(InputFormat::resolve(&super::file::constant_name(arg)?)?),
            None => None,
        };
        let format = match (&archive, explicit_format) {
            (_, Some(format)) => Some(format),
            (Some(spec), None) => spec.infer_format_from_pattern(),
            (None, None) => Some(InputFormat::for_path(&path)?),
        };
        let compression = match args.get(3) {
            Some(arg) => Compression::resolve(&super::file::constant_name(arg)?)?,
            None => Compression::Auto,
        };
        let resources = host.resources();
        validate_url_literal(outer_url, resources.url.block_private_networks)?;
        let agent = agent(&resources.url);
        let initial_columns = match args.get(2) {
            Some(arg) => super::structure::parse(&super::format::constant_string(arg)?)?,
            None => Vec::new(),
        };
        let protobuf_schema = if let Some(format) = format
            && !initial_columns.is_empty()
            && matches!(
                format.kind(),
                InputKind::Rows {
                    family: FormatFamily::Protobuf,
                    ..
                }
            ) {
            Some(coordinator_fileformat::protobuf::Schema::bind(
                &super::input::to_input_schema(&initial_columns),
                resources.input,
                &resources.format_options,
            )?)
        } else {
            None
        };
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
        let source = Arc::new(UrlSource {
            url: uri.to_string(),
            path,
            archive,
            format: std::sync::Mutex::new(format),
            compression,
            columns: std::sync::Mutex::new(initial_columns),
            agent,
            config: resources.input,
            resources: Arc::clone(&resources),
            protobuf_schema: std::sync::Mutex::new(protobuf_schema),
            missing_nulls,
        });
        if source.columns().is_empty() {
            let cache_key = source.cache_key();
            let cache_format = format.map_or("auto", InputFormat::name);
            let schema = match resources.cache.get(
                &cache_key,
                cache_format,
                resources.input,
                &resources.format_options,
            ) {
                Some(schema) => schema,
                None => {
                    let schema = if let Some(spec) = &source.archive {
                        let outer_access =
                            source.open_outer_access(spec.kind.access(), Compression::None)?;
                        let (inferred_format, schema) = super::archive::infer_archive_schema(
                            outer_access,
                            spec,
                            source.format(),
                            source.compression,
                            &resources,
                        )?;
                        if source.format().is_none() {
                            source.set_format(inferred_format);
                        }
                        schema
                    } else {
                        let fmt = source
                            .format()
                            .expect("non-archive URL always resolves format");
                        match fmt.kind() {
                            InputKind::Arrow | InputKind::Parquet => {
                                let access =
                                    source.open_outer_access(fmt.access(), source.compression)?;
                                super::arrow::infer_schema(
                                    access,
                                    &source.path,
                                    source.compression,
                                    fmt,
                                    &resources,
                                )?
                            }
                            InputKind::Xlsx => {
                                let access = source.open_outer_access(
                                    AccessKind::RandomAccess,
                                    source.compression,
                                )?;
                                super::xlsx::infer_schema(
                                    access,
                                    &source.path,
                                    source.compression,
                                    &resources,
                                )?
                            }
                            _ => {
                                let reader = source.open_response()?;
                                let mut reader = source.compression.reader(reader, &source.path)?;
                                let mut held = Reservation::new(&resources.memory);
                                held.grow(preview_reserve(resources.input.max_record_bytes))?;
                                super::input::infer_schema(
                                    fmt,
                                    &mut reader,
                                    resources.input,
                                    &resources.format_options,
                                    &resources.memory,
                                )?
                            }
                        }
                    };
                    resources.cache.insert(
                        &cache_key,
                        cache_format,
                        resources.input,
                        &resources.format_options,
                        schema,
                        &resources.memory,
                    )?;
                    resources
                        .cache
                        .get(
                            &cache_key,
                            cache_format,
                            resources.input,
                            &resources.format_options,
                        )
                        .expect("schema was inserted")
                }
            };
            let table_columns = super::input::to_table_schema(schema);
            if let Some(fmt) = source.format()
                && matches!(
                    fmt.kind(),
                    InputKind::Rows {
                        family: FormatFamily::Protobuf,
                        ..
                    }
                )
            {
                let pb = coordinator_fileformat::protobuf::Schema::bind(
                    &super::input::to_input_schema(&table_columns),
                    resources.input,
                    &resources.format_options,
                )?;
                *source.protobuf_schema.lock().expect("URL protobuf lock") = Some(pb);
            }
            source.set_columns(table_columns);
        }
        Ok(BoundTableFunction::stream(
            source.columns(),
            source as Arc<dyn TableFunctionSource>,
        ))
    }
}

#[derive(Debug)]
struct UrlSource {
    url: String,
    path: String,
    archive: Option<ArchiveSpec>,
    format: std::sync::Mutex<Option<InputFormat>>,
    compression: Compression,
    columns: std::sync::Mutex<Vec<TableFunctionColumn>>,
    agent: ureq::Agent,
    config: coordinator_fileformat::input::InputConfig,
    resources: Arc<TableFunctionBindResources>,
    protobuf_schema: std::sync::Mutex<Option<Arc<coordinator_fileformat::protobuf::Schema>>>,
    missing_nulls: bool,
}

#[derive(Clone, Copy)]
enum HttpMethod {
    Get,
    Head,
}

impl UrlSource {
    fn columns(&self) -> Vec<TableFunctionColumn> {
        self.columns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn set_columns(&self, columns: Vec<TableFunctionColumn>) {
        *self
            .columns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = columns;
    }

    fn format(&self) -> Option<InputFormat> {
        *self
            .format
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_format(&self, format: InputFormat) {
        *self
            .format
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format);
    }

    fn cache_key(&self) -> String {
        match &self.archive {
            Some(spec) => format!(
                "{}::{}#{:?}",
                self.url,
                spec.member_pattern.as_deref().unwrap_or("*"),
                self.compression
            ),
            None => format!("{}#{:?}", self.url, self.compression),
        }
    }

    fn open_outer_access(
        &self,
        access: AccessKind,
        outer_compression: Compression,
    ) -> Result<InputAccess> {
        let effective_compression = outer_compression.for_path(&self.path);
        if access == AccessKind::RandomAccess
            && effective_compression == Compression::None
            && let Some((final_url, len)) = self.probe_range()?
        {
            let range_source = Arc::new(HttpRangeSource {
                agent: self.agent.clone(),
                url: final_url,
                config: self.resources.url.clone(),
            });
            let reader = BufferedRangeReader::from_source(
                range_source,
                len,
                &self.resources.memory,
                self.resources.check.clone(),
            );
            return Ok(InputAccess::RandomAccess(Box::new(reader)));
        }
        Ok(InputAccess::Sequential(self.open_response()?))
    }

    /**
     * Probe whether the remote server supports `Range: bytes=...` and report the resolved URL
     * and exact byte length. Returns `Ok(None)` when the server does not support Range requests
     * so callers fall back transparently to sequential streaming and bounded `InputSpool`.
     */
    fn probe_range(&self) -> Result<Option<(String, u64)>> {
        let (final_url, response) = send_with_redirects(
            &self.agent,
            &self.url,
            &self.resources.url,
            HttpMethod::Head,
            None,
        )?;
        let status = response.status();
        if status.is_success() {
            if !has_identity_content_encoding(&response)? {
                return Ok(None);
            }
            let accepts_bytes = response
                .headers()
                .get(ureq::http::header::ACCEPT_RANGES)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|value| {
                    value
                        .split(',')
                        .any(|token| token.trim().eq_ignore_ascii_case("bytes"))
                });
            let content_length = response
                .headers()
                .get(ureq::http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|value| value.trim().parse::<u64>().ok());
            if accepts_bytes && let Some(len) = content_length {
                return Ok(Some((final_url, len)));
            }
            return Ok(None);
        }

        // Pre-signed S3/R2 URLs and some gateways forbid HEAD (403/405/501/400) while supporting
        // GET with Range. Fall back to a 1-byte Range GET probe before giving up on Range access.
        if matches!(status.as_u16(), 400 | 403 | 405 | 501) {
            let (probe_url, probe_resp) = send_with_redirects(
                &self.agent,
                &self.url,
                &self.resources.url,
                HttpMethod::Get,
                Some("bytes=0-0"),
            )?;
            let probe_status = probe_resp.status();
            if probe_status.as_u16() == 206 {
                if !has_identity_content_encoding(&probe_resp)? {
                    return Ok(None);
                }
                if let Some(total) = probe_resp
                    .headers()
                    .get(ureq::http::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_total)
                {
                    return Ok(Some((probe_url, total)));
                }
                return Ok(None);
            }
            if probe_status.is_success() || probe_status.as_u16() == 416 {
                return Ok(None);
            }
            return Err(http_status_error(
                probe_url,
                probe_resp,
                self.resources.url.diagnostic_bytes,
            )?);
        }

        Err(http_status_error(
            final_url,
            response,
            self.resources.url.diagnostic_bytes,
        )?)
    }

    fn open_response(&self) -> Result<Box<dyn Read + Send>> {
        let (url, response) = send_with_redirects(
            &self.agent,
            &self.url,
            &self.resources.url,
            HttpMethod::Get,
            None,
        )?;
        let status = response.status();
        if !status.is_success() {
            return Err(http_status_error(
                url,
                response,
                self.resources.url.diagnostic_bytes,
            )?);
        }
        if let Some(encoding) = response
            .headers()
            .get(ureq::http::header::CONTENT_ENCODING)
            .map(|value| value.to_str())
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "URL {} returned a non-text Content-Encoding header",
                        sanitize_url_for_error(&url)
                    ),
                )
            })?
            && !encoding.eq_ignore_ascii_case("identity")
            && !(encoding.eq_ignore_ascii_case("gzip")
                && self.compression.for_path(&self.path) == Compression::Gzip)
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "URL {} returned unsupported Content-Encoding {encoding}",
                    sanitize_url_for_error(&url)
                ),
            ));
        }
        Ok(Box::new(UrlReader {
            inner: response.into_body().into_reader(),
            url,
        }))
    }
}

struct HttpRangeSource {
    agent: ureq::Agent,
    url: String,
    config: UrlConfig,
}

impl RangeByteSource for HttpRangeSource {
    fn read_range(&self, range: Range<u64>) -> Result<Vec<u8>> {
        if range.start >= range.end {
            return Ok(Vec::new());
        }
        let expected = usize::try_from(range.end - range.start).map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                "Requested HTTP range exceeds platform buffer size",
            )
        })?;
        let header_value = format!("bytes={}-{}", range.start, range.end - 1);
        let (final_url, response) = send_with_redirects(
            &self.agent,
            &self.url,
            &self.config,
            HttpMethod::Get,
            Some(&header_value),
        )?;
        let status = response.status();
        if status.as_u16() != 206 {
            if status.is_success() {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "URL {} ignored Range header and returned HTTP {status} instead of 206",
                        sanitize_url_for_error(&final_url)
                    ),
                ));
            }
            return Err(http_status_error(
                final_url,
                response,
                self.config.diagnostic_bytes,
            )?);
        }
        if !has_identity_content_encoding(&response)? {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "URL {} returned compressed Content-Encoding on a Range response",
                    sanitize_url_for_error(&final_url)
                ),
            ));
        }
        let mut reader = UrlReader {
            inner: response.into_body().into_reader(),
            url: final_url.clone(),
        };
        let mut bytes = Vec::with_capacity(expected);
        (&mut reader)
            .take(expected as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(Error::from)?;
        if bytes.len() > expected {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "URL {} returned more bytes than requested for Range {header_value}",
                    sanitize_url_for_error(&final_url)
                ),
            ));
        }
        Ok(bytes)
    }
}

fn send_with_redirects(
    agent: &ureq::Agent,
    initial_url: &str,
    config: &UrlConfig,
    method: HttpMethod,
    range_header: Option<&str>,
) -> Result<(String, ureq::http::Response<ureq::Body>)> {
    let mut url = initial_url.to_owned();
    let mut redirects = 0;
    loop {
        validate_url_target(&url, config.block_private_networks)?;
        let response = match method {
            HttpMethod::Head => agent
                .head(url.as_str())
                .header("Accept-Encoding", "identity")
                .call()
                .map_err(|error| transport_error(&url, error))?,
            HttpMethod::Get => {
                let mut req = agent
                    .get(url.as_str())
                    .header("Accept-Encoding", "identity");
                if let Some(range) = range_header {
                    req = req.header("Range", range);
                }
                req.call().map_err(|error| transport_error(&url, error))?
            }
        };
        let status = response.status();
        if status.is_redirection() {
            if redirects == config.max_redirects {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!(
                        "URL {} exceeded the redirect limit",
                        sanitize_url_for_error(initial_url)
                    ),
                ));
            }
            let location = response
                .headers()
                .get(ureq::http::header::LOCATION)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "URL {} redirected without a Location header",
                            sanitize_url_for_error(&url)
                        ),
                    )
                })?
                .to_str()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "URL {} returned a non-text Location header",
                            sanitize_url_for_error(&url)
                        ),
                    )
                })?;
            url = redirect_target(&url, location)?;
            redirects += 1;
            continue;
        }
        return Ok((url, response));
    }
}

fn has_identity_content_encoding(response: &ureq::http::Response<ureq::Body>) -> Result<bool> {
    let Some(header) = response.headers().get(ureq::http::header::CONTENT_ENCODING) else {
        return Ok(true);
    };
    let encoding = header.to_str().map_err(|_| {
        Error::new(
            ErrorCode::ProtocolError,
            "URL returned a non-text Content-Encoding header",
        )
    })?;
    Ok(encoding.trim().is_empty() || encoding.trim().eq_ignore_ascii_case("identity"))
}

fn parse_content_range_total(header: &str) -> Option<u64> {
    let (_, total) = header.rsplit_once('/')?;
    total.trim().parse::<u64>().ok()
}

fn http_status_error(
    url: String,
    response: ureq::http::Response<ureq::Body>,
    diagnostic_bytes: usize,
) -> Result<Error> {
    let status = response.status();
    let mut diagnostic = Vec::new();
    UrlReader {
        inner: response.into_body().into_reader(),
        url: url.clone(),
    }
    .take(diagnostic_bytes as u64)
    .read_to_end(&mut diagnostic)
    .map_err(Error::from)?;
    Ok(Error::new(
        ErrorCode::IoError,
        format!(
            "URL {} returned HTTP {status}{}",
            sanitize_url_for_error(&url),
            diagnostic_suffix(&diagnostic)
        ),
    ))
}

impl TableFunctionSource for UrlSource {
    fn missing_nulls(&self) -> bool {
        self.missing_nulls
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        let schema = super::input::to_input_schema(&self.columns());
        let protobuf_schema = self
            .protobuf_schema
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(spec) = self.archive.clone() {
            let kind_access = spec.kind.access();
            let config = ArchiveCursorConfig {
                explicit_format: self.format(),
                inner_compression: self.compression,
                schema,
                input: self.config,
                options: self.resources.format_options.clone(),
                spool_root: self.resources.spool_root.clone(),
                protobuf_schema,
                missing_nulls: self.missing_nulls,
                projection: columns.map(<[usize]>::to_vec),
                block_size,
            };
            let url = self.url.clone();
            let path = self.path.clone();
            let agent = self.agent.clone();
            let resources = Arc::clone(&self.resources);
            let input = self.config;
            let opener_source = UrlSource {
                url,
                path,
                archive: None,
                format: std::sync::Mutex::new(None),
                compression: Compression::None,
                columns: std::sync::Mutex::new(Vec::new()),
                agent,
                config: input,
                resources,
                protobuf_schema: std::sync::Mutex::new(None),
                missing_nulls: false,
            };
            return Ok(Box::new(super::archive::ArchiveCursor::new(
                spec,
                config,
                move || opener_source.open_outer_access(kind_access, Compression::None),
            )));
        }

        let format = self
            .format()
            .expect("non-archive URL always has a resolved format");
        match format.kind() {
            InputKind::Arrow | InputKind::Parquet => {
                let access = self.open_outer_access(format.access(), self.compression)?;
                Ok(Box::new(super::arrow::ArrowCursor::new(
                    access,
                    &self.path,
                    self.compression,
                    format,
                    schema,
                    self.config,
                    &self.resources.format_options,
                    self.resources.spool_root.clone(),
                    columns.map(<[usize]>::to_vec),
                    block_size,
                    self.resources.memory.clone(),
                )?))
            }
            InputKind::Xlsx => {
                let access = self.open_outer_access(AccessKind::RandomAccess, self.compression)?;
                Ok(Box::new(super::xlsx::XlsxCursor::new(
                    access,
                    &self.path,
                    self.compression,
                    schema,
                    self.config,
                    &self.resources.format_options,
                    self.resources.spool_root.clone(),
                    columns.map(<[usize]>::to_vec),
                    block_size,
                )))
            }
            _ => Ok(Box::new(super::input::FormattedCursor::new_with_config(
                InputAccess::Sequential(self.open_response()?),
                &self.path,
                self.compression,
                format,
                schema,
                super::input::CursorConfig {
                    input: self.config,
                    format: &self.resources.format_options,
                    missing_as_null: self.missing_nulls,
                    protobuf_schema,
                },
            )?)),
        }
    }
}

struct UrlReader {
    inner: ureq::BodyReader<'static>,
    url: String,
}

impl Read for UrlReader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buffer).map_err(|error| {
            let code = error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<ureq::Error>())
                .map(transport_code)
                .unwrap_or_else(|| match error.kind() {
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
                        ErrorCode::TimeoutExceeded
                    }
                    std::io::ErrorKind::InvalidData => ErrorCode::ProtocolError,
                    _ => ErrorCode::IoError,
                });
            std::io::Error::other(Error::new(code, error.to_string()).with_context(format!(
                "Cannot read URL {}",
                sanitize_url_for_error(&self.url)
            )))
        })
    }
}

fn redirect_target(base: &str, location: &str) -> Result<String> {
    let base = ::url::Url::parse(base).map_err(|_| {
        Error::new(
            ErrorCode::InternalError,
            "A validated URL became invalid during redirect handling",
        )
    })?;
    let mut target = base.join(location).map_err(|error| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("Invalid redirect Location {location}: {error}"),
        )
    })?;
    if !matches!(target.scheme(), "http" | "https") || target.host_str().is_none() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!(
                "Redirect target {} is not an HTTP(S) URL",
                sanitize_url_for_error(target.as_str())
            ),
        ));
    }
    target.set_fragment(None);
    Ok(target.into())
}

/**
 * Redact embedded basic-auth passwords and sensitive pre-signed query tokens before
 * formatting a URL into error messages or query logs.
 */
fn sanitize_url_for_error(raw: &str) -> String {
    let Ok(mut parsed) = ::url::Url::parse(raw) else {
        return raw.to_owned();
    };
    if parsed.password().is_some() {
        let _ = parsed.set_password(Some("***"));
    }
    if parsed.query().is_some() {
        let mut redacted_any = false;
        let pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| {
                let lower = k.to_ascii_lowercase();
                let sensitive = lower.contains("signature")
                    || lower.contains("token")
                    || lower.contains("secret")
                    || lower.contains("password")
                    || lower.contains("credential")
                    || lower.contains("auth")
                    || matches!(
                        lower.as_str(),
                        "sig" | "sas" | "key" | "api_key" | "apikey" | "x-api-key"
                    );
                if sensitive {
                    redacted_any = true;
                    (k.into_owned(), "***".to_owned())
                } else {
                    (k.into_owned(), v.into_owned())
                }
            })
            .collect();
        if redacted_any {
            let mut serializer = parsed.query_pairs_mut();
            serializer.clear();
            for (k, v) in pairs {
                serializer.append_pair(&k, &v);
            }
        }
    }
    parsed.into()
}

/** Reject blocked literal IP hosts and known local/metadata hostnames at bind time before any network I/O. */
fn validate_url_literal(raw_url: &str, block_private: bool) -> Result<()> {
    let parsed = ::url::Url::parse(raw_url).map_err(|error| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid URL {}: {error}", sanitize_url_for_error(raw_url)),
        )
    })?;
    check_parsed_host_static(&parsed, block_private)
}

/**
 * Resolve `url`'s host and verify every returned IP address against SSRF protections
 * before issuing an HTTP(S) request or following a redirect.
 *
 * # Errors
 *
 * * `ACCESS_DENIED` - the host resolves to a blocked link-local, metadata, or private network address.
 * * `INVALID_ARGUMENT` - `url` lacks a valid host.
 */
fn validate_url_target(url: &str, block_private: bool) -> Result<()> {
    let parsed = ::url::Url::parse(url).map_err(|error| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid URL {}: {error}", sanitize_url_for_error(url)),
        )
    })?;
    check_parsed_host_static(&parsed, block_private)?;
    let Some(::url::Host::Domain(domain)) = parsed.host() else {
        return Ok(());
    };
    let port = parsed.port_or_known_default().unwrap_or(80);
    let addrs = (domain, port).to_socket_addrs().map_err(|error| {
        Error::new(
            ErrorCode::IoError,
            format!(
                "Cannot resolve URL host {}: {error}",
                sanitize_url_for_error(url)
            ),
        )
    })?;
    let mut saw_any = false;
    for addr in addrs {
        saw_any = true;
        check_ip_allowed(domain, addr.ip(), block_private)?;
    }
    if !saw_any {
        return Err(Error::new(
            ErrorCode::IoError,
            format!(
                "URL host {} resolved to no IP addresses",
                sanitize_url_for_error(url)
            ),
        ));
    }
    Ok(())
}

/** Validate literal IP (after WHATWG normalization) and well-known metadata/local hostnames. */
fn check_parsed_host_static(parsed: &::url::Url, block_private: bool) -> Result<()> {
    match parsed.host() {
        Some(::url::Host::Ipv4(v4)) => {
            check_ip_allowed(&v4.to_string(), IpAddr::V4(v4), block_private)
        }
        Some(::url::Host::Ipv6(v6)) => {
            check_ip_allowed(&v6.to_string(), IpAddr::V6(v6), block_private)
        }
        Some(::url::Host::Domain(domain)) => {
            let normalized = domain.trim_end_matches('.').to_ascii_lowercase();
            if normalized.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "URL source requires a host",
                ));
            }
            if let Ok(ip) = normalized.parse::<IpAddr>() {
                return check_ip_allowed(domain, ip, block_private);
            }
            // Always block well-known cloud metadata hostnames even when private networks are allowed.
            if normalized == "metadata.google.internal" || normalized == "metadata.goog" {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!("URL target {domain} is a blocked metadata address"),
                ));
            }
            if block_private
                && (normalized == "localhost"
                    || normalized.ends_with(".localhost")
                    || normalized.ends_with(".internal"))
            {
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    format!("URL target {domain} is a blocked local address"),
                ));
            }
            Ok(())
        }
        None => Err(Error::new(
            ErrorCode::InvalidArgument,
            "URL source requires a host",
        )),
    }
}

fn check_ip_allowed(host: &str, ip: IpAddr, block_private: bool) -> Result<()> {
    let blocked = match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4, block_private),
        IpAddr::V6(v6) => {
            if let Some(embedded) = extract_embedded_v4(v6) {
                is_blocked_v4(embedded, block_private)
            } else {
                is_blocked_v6(v6, block_private)
            }
        }
    };
    if blocked {
        return Err(Error::new(
            ErrorCode::AccessDenied,
            format!("URL target {host} resolves to a blocked network address"),
        ));
    }
    Ok(())
}

/** Extract an embedded IPv4 address from IPv4-mapped, SIIT, IPv4-compatible, NAT64, or 6to4 IPv6 addresses. */
fn extract_embedded_v4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return Some(mapped);
    }
    let s = v6.segments();
    // IPv4-translated SIIT (`::ffff:0:0:0/96`, RFC 2765).
    if s[0..4] == [0, 0, 0, 0] && s[4] == 0xffff && s[5] == 0 {
        return Some(Ipv4Addr::new(
            (s[6] >> 8) as u8,
            s[6] as u8,
            (s[7] >> 8) as u8,
            s[7] as u8,
        ));
    }
    // Deprecated IPv4-compatible IPv6 (`::a.b.c.d`, excluding `::` and `::1`).
    if s[0..6] == [0, 0, 0, 0, 0, 0] && !(s[6] == 0 && s[7] <= 1) {
        return Some(Ipv4Addr::new(
            (s[6] >> 8) as u8,
            s[6] as u8,
            (s[7] >> 8) as u8,
            s[7] as u8,
        ));
    }
    // NAT64 well-known prefix `64:ff9b::/96` (RFC 6052) and local-use `64:ff9b:1::/48` (RFC 8215).
    if s[0] == 0x0064
        && s[1] == 0xff9b
        && (s[2..6] == [0, 0, 0, 0] || (s[2] == 0x0001 && s[3..6] == [0, 0, 0]))
    {
        return Some(Ipv4Addr::new(
            (s[6] >> 8) as u8,
            s[6] as u8,
            (s[7] >> 8) as u8,
            s[7] as u8,
        ));
    }
    // 6to4 `2002::/16` (RFC 3056).
    if s[0] == 0x2002 {
        return Some(Ipv4Addr::new(
            (s[1] >> 8) as u8,
            s[1] as u8,
            (s[2] >> 8) as u8,
            s[2] as u8,
        ));
    }
    None
}

fn is_blocked_v4(ip: Ipv4Addr, block_private: bool) -> bool {
    let octets = ip.octets();
    // Always block link-local / AWS+GCP+Azure IMDS (169.254.0.0/16), Alibaba Cloud IMDS
    // (100.100.100.200), unspecified (0.0.0.0/8), broadcast, and multicast.
    let always_blocked = ip.is_link_local()
        || octets == [100, 100, 100, 200]
        || ip.is_unspecified()
        || octets[0] == 0
        || ip.is_broadcast()
        || ip.is_multicast();
    if always_blocked {
        return true;
    }
    if block_private {
        let is_cgnat = octets[0] == 100 && (octets[1] & 0xC0) == 64;
        return ip.is_loopback() || ip.is_private() || is_cgnat;
    }
    false
}

fn is_blocked_v6(ip: Ipv6Addr, block_private: bool) -> bool {
    let segments = ip.segments();
    let is_link_local = (segments[0] & 0xFFC0) == 0xFE80;
    // Always block AWS IPv6 IMDS (`fd00:ec2::254`) alongside link-local/unspecified/multicast.
    let is_aws_imds = ip == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
    if ip.is_unspecified() || ip.is_multicast() || is_link_local || is_aws_imds {
        return true;
    }
    if block_private {
        let is_unique_local = (segments[0] & 0xFE00) == 0xFC00;
        let is_site_local = (segments[0] & 0xFFC0) == 0xFEC0;
        return ip.is_loopback() || is_unique_local || is_site_local;
    }
    false
}

#[derive(Debug)]
struct ValidatingResolver {
    inner: ureq::unversioned::resolver::DefaultResolver,
    block_private: bool,
}

impl ureq::unversioned::resolver::Resolver for ValidatingResolver {
    fn resolve(
        &self,
        uri: &ureq::http::Uri,
        config: &ureq::config::Config,
        timeout: ureq::unversioned::transport::NextTimeout,
    ) -> std::result::Result<ureq::unversioned::resolver::ResolvedSocketAddrs, ureq::Error> {
        let host = uri.host().unwrap_or_default();
        let bare_host = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        let addrs = self.inner.resolve(uri, config, timeout)?;
        if addrs.is_empty() {
            return Err(ureq::Error::HostNotFound);
        }
        for addr in &addrs {
            if let Err(err) = check_ip_allowed(bare_host, addr.ip(), self.block_private) {
                return Err(ureq::Error::Other(Box::new(err)));
            }
        }
        Ok(addrs)
    }
}

fn agent(config: &UrlConfig) -> ureq::Agent {
    let block_private = config.block_private_networks;
    let ureq_config = ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .max_redirects(0)
        .max_redirects_will_error(false)
        .timeout_connect(Some(config.connect_timeout))
        .timeout_recv_response(Some(config.read_timeout))
        .timeout_per_read(Some(config.read_timeout))
        .tls_config(config.tls.clone())
        .build();
    ureq::Agent::with_parts(
        ureq_config,
        ureq::unversioned::transport::DefaultConnector::default(),
        ValidatingResolver {
            inner: ureq::unversioned::resolver::DefaultResolver::default(),
            block_private,
        },
    )
}

fn transport_code(error: &ureq::Error) -> ErrorCode {
    match error {
        ureq::Error::Timeout(_) => ErrorCode::TimeoutExceeded,
        ureq::Error::Protocol(_) => ErrorCode::ProtocolError,
        _ => ErrorCode::IoError,
    }
}

fn transport_error(url: &str, error: ureq::Error) -> Error {
    if let ureq::Error::Other(ref inner) = error
        && let Some(db_err) = inner.downcast_ref::<Error>()
    {
        return db_err.clone();
    }
    let code = transport_code(&error);
    Error::new(code, error.to_string())
        .with_context(format!("Cannot fetch URL {}", sanitize_url_for_error(url)))
}

fn diagnostic_suffix(diagnostic: &[u8]) -> String {
    if diagnostic.is_empty() {
        String::new()
    } else {
        format!(": {}", String::from_utf8_lossy(diagnostic))
    }
}

fn preview_reserve(max_record_bytes: usize) -> u64 {
    (max_record_bytes + 8192 + 128 * 1024) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_fileformat::input::InputConfig;
    use coordinator_types::DataType;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::Mutex;
    use std::time::Duration;

    fn source(url: String, config: UrlConfig) -> UrlSource {
        let resources = Arc::new(TableFunctionBindResources {
            url: config.clone(),
            ..Default::default()
        });
        UrlSource {
            path: "/events.csv".to_owned(),
            url,
            archive: None,
            format: Mutex::new(Some(InputFormat::resolve("csv_with_column_names").unwrap())),
            compression: Compression::Auto,
            columns: Mutex::new(vec![TableFunctionColumn::new("id", DataType::Int64)]),
            agent: agent(&config),
            config: InputConfig::default(),
            resources,
            protobuf_schema: Mutex::new(None),
            missing_nulls: false,
        }
    }

    struct Host(Arc<TableFunctionBindResources>);
    impl TableFunctionBindContext for Host {
        fn resources(&self) -> Arc<TableFunctionBindResources> {
            Arc::clone(&self.0)
        }
    }

    struct Ctx;
    impl coordinator_expr::FnContext for Ctx {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            buf.fill(0);
        }
    }
    impl crate::TableFunctionContext for Ctx {}

    fn argument(text: &str) -> TableFunctionArgument {
        TableFunctionArgument {
            data_type: DataType::String,
            constant: true,
            value: Some(coordinator_types::Value::string(text)),
            kind: super::super::TableFunctionArgumentKind::Expression,
        }
    }

    #[test]
    fn https_verifies_certificates_and_supports_test_trust_roots() {
        let certified = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
        let certificate = certified.cert.der().clone();
        let tls_config = rustls::ServerConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into()),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("https://{}/events.csv.gz", listener.local_addr().unwrap());
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"id\n1\n").unwrap();
        let body = encoder.finish().unwrap();
        let tls_config = Arc::new(tls_config);
        let server = std::thread::spawn(move || {
            for _ in 0..3 {
                let (stream, _) = listener.accept().unwrap();
                let connection = rustls::ServerConnection::new(Arc::clone(&tls_config)).unwrap();
                let mut stream = rustls::StreamOwned::new(connection, stream);
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let Ok(read) = stream.read(&mut buffer) else {
                        break;
                    };
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                if !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    continue;
                }
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .unwrap();
                stream.write_all(&body).unwrap();
            }
        });

        let default_source = source(url.clone(), UrlConfig::default());
        let error = default_source
            .open_response()
            .err()
            .expect("self-signed TLS fails");
        assert_eq!(error.error_code(), ErrorCode::IoError);

        let certificate = ureq::tls::Certificate::from_der(certificate.as_ref()).to_owned();
        let config = UrlConfig {
            tls: ureq::tls::TlsConfig::builder()
                .root_certs(ureq::tls::RootCerts::new_with_certs(&[certificate]))
                .build(),
            ..Default::default()
        };
        let host = Host(Arc::new(TableFunctionBindResources {
            url: config,
            ..Default::default()
        }));
        let bound = Url
            .bind(
                "url",
                &[argument(&url), argument("csv_with_column_names")],
                &host,
            )
            .unwrap();
        assert_eq!(bound.columns[0].name, "id");
        assert_eq!(bound.columns[0].data_type, DataType::Int64.make_nullable());
        let mut cursor = bound.native_source().unwrap().open().unwrap();
        assert_eq!(
            cursor.next_row(&mut Ctx).unwrap().unwrap(),
            [coordinator_types::Value::Int64(1)]
        );
        assert!(cursor.next_row(&mut Ctx).unwrap().is_none());
        server.join().unwrap();
    }

    #[test]
    fn slow_gzip_reads_honor_the_configured_timeout_through_decompression() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"id\n1\n").unwrap();
        let body = encoder.finish().unwrap();
        let split = body.len() - 2;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/events.csv.gz", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request);
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .unwrap();
            stream.write_all(&body[..split]).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            let _ = stream.write_all(&body[split..]);
        });
        let config = UrlConfig {
            read_timeout: Duration::from_millis(20),
            ..Default::default()
        };
        let mut source = source(url, config);
        source.path = "/events.csv.gz".to_owned();
        let reader = source.open_response().unwrap();
        let mut reader = Compression::Gzip.reader(reader, "events.csv.gz").unwrap();
        let error = reader.read_to_end(&mut Vec::new()).unwrap_err();
        let inner = error.into_inner().unwrap().downcast::<Error>().unwrap();
        assert_eq!(inner.error_code(), ErrorCode::TimeoutExceeded);
        server.join().unwrap();
    }

    #[test]
    fn diagnostic_and_header_timeouts_have_the_timeout_code() {
        for status in [200, 500] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/events.csv", listener.local_addr().unwrap());
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0; 1024];
                let _ = stream.read(&mut request);
                if status == 200 {
                    std::thread::sleep(Duration::from_millis(100));
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                } else {
                    stream
                        .write_all(
                            b"HTTP/1.1 500 Error\r\nContent-Length: 2\r\nConnection: close\r\n\r\nx",
                        )
                        .unwrap();
                    std::thread::sleep(Duration::from_millis(100));
                    let _ = stream.write_all(b"y");
                }
            });
            let config = UrlConfig {
                read_timeout: Duration::from_millis(20),
                ..Default::default()
            };
            let error = source(url, config).open_response().err().unwrap();
            assert_eq!(error.error_code(), ErrorCode::TimeoutExceeded);
            server.join().unwrap();
        }
    }

    #[test]
    fn malformed_http_and_truncated_compressed_transport_keep_their_causes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/events.csv", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request);
            stream.write_all(b"GARBAGE\r\n\r\n").unwrap();
        });
        let error = source(url, UrlConfig::default())
            .open_response()
            .err()
            .unwrap();
        assert_eq!(error.error_code(), ErrorCode::ProtocolError);
        server.join().unwrap();

        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"id\n1\n").unwrap();
        for (extension, body) in [
            ("csv.gz", encoder.finish().unwrap()),
            (
                "csv.zst",
                zstd::stream::encode_all(b"id\n1\n".as_slice(), 1).unwrap(),
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!(
                "http://{}/events.{extension}",
                listener.local_addr().unwrap()
            );
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0; 1024];
                let _ = stream.read(&mut request);
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len() + 10
                        )
                        .as_bytes(),
                    )
                    .unwrap();
                stream.write_all(&body).unwrap();
            });
            let mut source = source(url, UrlConfig::default());
            source.path = format!("/events.{extension}");
            let reader = source.open_response().unwrap();
            let mut reader = Compression::Auto.reader(reader, &source.path).unwrap();
            let error = reader.read_to_end(&mut Vec::new()).unwrap_err();
            let inner = error.into_inner().unwrap().downcast::<Error>().unwrap();
            assert_eq!(inner.error_code(), ErrorCode::IoError);
            server.join().unwrap();
        }
    }
}

#[cfg(test)]
mod redirect_tests {
    use super::*;

    #[test]
    fn locations_resolve_as_rfc3986_references() {
        let base = "http://host/dir/events.csv?old=1";
        assert_eq!(
            redirect_target(base, "?download=1").unwrap(),
            "http://host/dir/events.csv?download=1"
        );
        assert_eq!(
            redirect_target(base, "../next.csv#fragment").unwrap(),
            "http://host/next.csv"
        );
        assert_eq!(
            redirect_target(base, "other.csv").unwrap(),
            "http://host/dir/other.csv"
        );
        assert_eq!(
            redirect_target(base, "/root.csv").unwrap(),
            "http://host/root.csv"
        );
        assert_eq!(
            redirect_target(base, "mailto:user@example.com")
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
    }

    #[test]
    fn ssrf_blocks_metadata_siit_local_nat64_and_site_local_ranges() {
        // Always blocked even when `block_private = false`:
        for url in [
            "http://100.100.100.200/latest/meta-data/",
            "http://[::ffff:0:169.254.169.254]/latest/meta-data/",
            "http://[64:ff9b:1::169.254.169.254]/latest/meta-data/",
            "http://[fd00:ec2::254]/latest/meta-data/",
        ] {
            let err = validate_url_literal(url, false).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::AccessDenied, "url: {url}");
        }

        // Blocked when `block_private = true`:
        for url in [
            "http://[::ffff:0:127.0.0.1]/secret.csv",
            "http://[64:ff9b:1::10.0.0.1]/secret.csv",
            "http://[fec0::1]/secret.csv",
        ] {
            let err = validate_url_literal(url, true).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::AccessDenied, "url: {url}");
        }

        // Public IPv4/IPv6 remains allowed:
        validate_url_literal("https://93.184.216.34/data.csv", true).unwrap();
    }
}
