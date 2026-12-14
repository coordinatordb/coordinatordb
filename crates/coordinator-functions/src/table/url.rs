/*! Streaming HTTP(S) sources with bounded preview inference and independent execution opens. */

use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::sync::Arc;

use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::InputFormat;
use coordinator_fileformat::source::InputAccess;
use coordinator_memory::Reservation;
use coordinator_types::{Error, ErrorCode, Result};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionBindResources, TableFunctionColumn, TableFunctionCursor, TableFunctionSource,
    UrlConfig,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "url", Arity::Range(1, 3), Url);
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
        let url = super::format::constant_string(&args[0])?;
        let uri: ureq::http::Uri = url.parse().map_err(|error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Invalid URL {url}: {error}"),
            )
        })?;
        if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "URL source requires an absolute http:// or https:// URL",
            ));
        }
        let path = uri.path().to_owned();
        let format = match args.get(1) {
            Some(arg) => InputFormat::resolve(&super::file::constant_name(arg)?)?,
            None => InputFormat::for_path(&path)?,
        };
        if matches!(
            format.kind(),
            coordinator_fileformat::format::InputKind::Arrow
                | coordinator_fileformat::format::InputKind::Parquet
        ) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Arrow and Parquet input require a local seekable source rather than url()",
            ));
        }
        let resources = host.resources();
        validate_url_literal(&uri, resources.url.block_private_networks)?;
        let agent = agent(&resources.url);
        let source = Arc::new(UrlSource {
            url: uri.to_string(),
            path,
            format,
            columns: std::sync::Mutex::new(match args.get(2) {
                Some(arg) => super::structure::parse(&super::format::constant_string(arg)?)?,
                None => Vec::new(),
            }),
            agent,
            config: resources.input,
            resources: Arc::clone(&resources),
        });
        if source.columns().is_empty() {
            let schema = match resources.cache.get(
                &source.url,
                format.name(),
                resources.input,
                &resources.format_options,
            ) {
                Some(schema) => schema,
                None => {
                    let reader = source.open_response()?;
                    let mut reader = Compression::Auto.reader(reader, &source.path)?;
                    let mut held = Reservation::new(&resources.memory);
                    held.grow(preview_reserve(resources.input.max_record_bytes))?;
                    let schema = format.infer_schema(
                        &mut reader,
                        resources.input,
                        &resources.format_options,
                    )?;
                    resources.cache.insert(
                        &source.url,
                        format.name(),
                        resources.input,
                        &resources.format_options,
                        schema,
                        &resources.memory,
                    )?;
                    resources
                        .cache
                        .get(
                            &source.url,
                            format.name(),
                            resources.input,
                            &resources.format_options,
                        )
                        .expect("schema was inserted")
                }
            };
            source.set_columns(super::input::to_table_schema(schema));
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
    format: InputFormat,
    columns: std::sync::Mutex<Vec<TableFunctionColumn>>,
    agent: ureq::Agent,
    config: coordinator_fileformat::input::InputConfig,
    resources: Arc<TableFunctionBindResources>,
}

impl UrlSource {
    fn columns(&self) -> Vec<TableFunctionColumn> {
        self.columns.lock().expect("URL schema lock").clone()
    }

    fn set_columns(&self, columns: Vec<TableFunctionColumn>) {
        *self.columns.lock().expect("URL schema lock") = columns;
    }

    fn open_response(&self) -> Result<Box<dyn Read + Send>> {
        let mut url = self.url.clone();
        let mut redirects = 0;
        let response = loop {
            validate_url_target(&url, self.resources.url.block_private_networks)?;
            let response = self
                .agent
                .get(url.as_str())
                .header("Accept-Encoding", "identity")
                .call()
                .map_err(|error| transport_error(&url, error))?;
            let status = response.status();
            if status.is_redirection() {
                if redirects == self.resources.url.max_redirects {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!("URL {} exceeded the redirect limit", self.url),
                    ));
                }
                let location = response
                    .headers()
                    .get(ureq::http::header::LOCATION)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::ProtocolError,
                            format!("URL {url} redirected without a Location header"),
                        )
                    })?
                    .to_str()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::ProtocolError,
                            format!("URL {url} returned a non-text Location header"),
                        )
                    })?;
                url = redirect_target(&url, location)?;
                redirects += 1;
                continue;
            }
            break response;
        };
        let status = response.status();
        if !status.is_success() {
            let mut diagnostic = Vec::new();
            UrlReader {
                inner: response.into_body().into_reader(),
                url: url.clone(),
            }
            .take(self.resources.url.diagnostic_bytes as u64)
            .read_to_end(&mut diagnostic)
            .map_err(Error::from)?;
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "URL {} returned HTTP {}{}",
                    url,
                    status,
                    diagnostic_suffix(&diagnostic)
                ),
            ));
        }
        if let Some(encoding) = response
            .headers()
            .get(ureq::http::header::CONTENT_ENCODING)
            .map(|value| value.to_str())
            .transpose()
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProtocolError,
                    format!("URL {url} returned a non-text Content-Encoding header"),
                )
            })?
            && !encoding.eq_ignore_ascii_case("identity")
            && !(encoding.eq_ignore_ascii_case("gzip")
                && Compression::Auto.for_path(&self.path) == Compression::Gzip)
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("URL {url} returned unsupported Content-Encoding {encoding}"),
            ));
        }
        Ok(Box::new(UrlReader {
            inner: response.into_body().into_reader(),
            url,
        }))
    }
}

impl TableFunctionSource for UrlSource {
    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(super::input::FormattedCursor::new(
            InputAccess::Sequential(self.open_response()?),
            &self.path,
            Compression::Auto,
            self.format,
            super::input::to_input_schema(&self.columns()),
            self.config,
            &self.resources.format_options,
        )?))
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
            std::io::Error::other(
                Error::new(code, error.to_string())
                    .with_context(format!("Cannot read URL {}", self.url)),
            )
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
            format!("Redirect target {target} is not an HTTP(S) URL"),
        ));
    }
    target.set_fragment(None);
    Ok(target.into())
}

/** Reject blocked literal IP hosts at bind time before any network I/O occurs. */
fn validate_url_literal(uri: &ureq::http::Uri, block_private: bool) -> Result<()> {
    let Some(host) = uri.host() else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "URL source requires a host",
        ));
    };
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>() {
        check_ip_allowed(host, ip, block_private)?;
    }
    Ok(())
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
            format!("Invalid URL {url}: {error}"),
        )
    })?;
    let host = parsed
        .host_str()
        .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, "URL source requires a host"))?;
    let port = parsed.port_or_known_default().unwrap_or(80);
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return check_ip_allowed(host, ip, block_private);
    }
    if block_private && (bare.eq_ignore_ascii_case("localhost") || bare.ends_with(".localhost")) {
        return Err(Error::new(
            ErrorCode::AccessDenied,
            format!("URL target {host} is a blocked local address"),
        ));
    }
    if let Ok(addrs) = (bare, port).to_socket_addrs() {
        for addr in addrs {
            check_ip_allowed(host, addr.ip(), block_private)?;
        }
    }
    Ok(())
}

fn check_ip_allowed(host: &str, ip: IpAddr, block_private: bool) -> Result<()> {
    let blocked = match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4, block_private),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                is_blocked_v4(mapped, block_private)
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

fn is_blocked_v4(ip: Ipv4Addr, block_private: bool) -> bool {
    let octets = ip.octets();
    // Always block link-local / cloud metadata (169.254.0.0/16), unspecified (0.0.0.0/8),
    // broadcast, and multicast.
    let always_blocked = ip.is_link_local()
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
    if ip.is_unspecified() || ip.is_multicast() || is_link_local {
        return true;
    }
    if block_private {
        let is_unique_local = (segments[0] & 0xFE00) == 0xFC00;
        return ip.is_loopback() || is_unique_local;
    }
    false
}

fn agent(config: &UrlConfig) -> ureq::Agent {
    let config = ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .max_redirects(0)
        .max_redirects_will_error(false)
        .timeout_connect(Some(config.connect_timeout))
        .timeout_recv_response(Some(config.read_timeout))
        .timeout_per_read(Some(config.read_timeout))
        .tls_config(config.tls.clone())
        .build();
    ureq::Agent::new_with_config(config)
}

fn transport_code(error: &ureq::Error) -> ErrorCode {
    match error {
        ureq::Error::Timeout(_) => ErrorCode::TimeoutExceeded,
        ureq::Error::Protocol(_) => ErrorCode::ProtocolError,
        _ => ErrorCode::IoError,
    }
}

fn transport_error(url: &str, error: ureq::Error) -> Error {
    let code = transport_code(&error);
    Error::new(code, error.to_string()).with_context(format!("Cannot fetch URL {url}"))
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
            format: InputFormat::resolve("csv_with_column_names").unwrap(),
            columns: Mutex::new(vec![TableFunctionColumn::new("id", DataType::Int64)]),
            agent: agent(&config),
            config: InputConfig::default(),
            resources,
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
}
