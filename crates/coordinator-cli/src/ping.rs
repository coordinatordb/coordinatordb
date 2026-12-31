/*!
 * Lightweight blocking health check (`coordinatordb ping`).
 *
 * Probes either a plain HTTP endpoint (default `http://127.0.0.1:24702/ping`), a raw
 * TCP address (`--tcp` / `--addr`), or the active listener discovered from a server
 * `config.xml` (`--config`). Uses blocking `std::net` sockets directly without starting
 * a Tokio runtime so container `HEALTHCHECK` and Kubernetes probes execute with minimal
 * startup latency and memory overhead.
 */

use crate::args::{PingProbe, PingTarget};
use crate::{CliResult, PRODUCT, VERSION};
use coordinator::{Error, ErrorCode};
use std::borrow::Cow;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};
use url::Url;

/** Default wall-clock deadline in seconds for `coordinatordb ping`. */
pub const DEFAULT_PING_TIMEOUT_SECS: u64 = 5;

/** Maximum response prefix inspected while reading the HTTP status line. */
const MAX_HTTP_PING_RESPONSE_BYTES: usize = 4096;

/**
 * Validate a plain `http://` URL accepted by `coordinatordb ping --url`.
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` when the URL cannot be parsed, uses a scheme other
 * than `http`, includes userinfo or a fragment, omits a host, or specifies port `0`.
 *
 * # Returns
 *
 * The validated normalized URL string.
 *
 * # Examples
 *
 * ```text
 * validate_ping_url("http://127.0.0.1:24702/ping") // Ok("http://127.0.0.1:24702/ping")
 * validate_ping_url("https://127.0.0.1:24702/ping") // Err(ConfigurationError)
 * ```
 */
pub(crate) fn validate_ping_url(raw: &str) -> CliResult<String> {
    let parsed = Url::parse(raw).map_err(|err| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: {err}"),
        )
    })?;
    if parsed.scheme() != "http" {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: only http:// URLs are supported"),
        ));
    }
    let authority = raw
        .split_once("://")
        .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or(""))
        .unwrap_or("");
    if !parsed.username().is_empty() || parsed.password().is_some() || authority.contains('@') {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: userinfo is not allowed"),
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: host must not be empty"),
        ));
    }
    if parsed.port() == Some(0) || parsed.port_or_known_default().is_none_or(|port| port == 0) {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: port must be between 1 and 65535"),
        ));
    }
    if parsed.fragment().is_some() {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid --url {raw}: URL fragments are not allowed"),
        ));
    }
    Ok(parsed.into())
}

/**
 * Probe a CoordinatorDB HTTP or native TCP endpoint within `timeout_secs`.
 *
 * Prints `Ok.` to stdout when the target responds as healthy.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` - invalid timeout, URL, or `config.xml` listener settings.
 * * `TIMEOUT_EXCEEDED` - the overall wall-clock deadline elapsed during connect or I/O.
 * * `IO_ERROR` - DNS resolution failed, the connection was refused, a socket I/O error
 *   occurred, or the peer closed the connection before sending an HTTP status line.
 * * `PROTOCOL_ERROR` - the HTTP peer returned a malformed response or a non-2xx status.
 *
 * # Returns
 *
 * `Ok(true)` when the probe succeeded.
 *
 * # Examples
 *
 * ```text
 * ping(PingTarget::HttpUrl("http://127.0.0.1:24702/ping".into()), 5)
 * ```
 */
pub fn ping(target: PingTarget, timeout_secs: u64) -> CliResult<bool> {
    if timeout_secs == 0 {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            "--timeout must be at least 1 second for ping",
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    match target {
        PingTarget::HttpUrl(url) => ping_http(&url, deadline),
        PingTarget::TcpAddr(addr) => ping_tcp(&addr, deadline),
        PingTarget::Config {
            path,
            force_tcp,
            probe,
        } => {
            let cfg = crate::config::load(&path)?;
            if !force_tcp && cfg.http.enabled {
                if cfg.http.port == 0 {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!(
                            "cannot ping HTTP endpoint from {}: <http><port> is 0",
                            path.display()
                        ),
                    ));
                }
                let host = connect_host(&cfg.http.host);
                let url = format!("http://{host}:{}{}", cfg.http.port, probe.path());
                ping_http(&url, deadline)
            } else if probe != PingProbe::Ping {
                Err(Error::new(
                    ErrorCode::ConfigurationError,
                    format!(
                        "cannot probe {} from {}: <http> is disabled",
                        probe.path(),
                        path.display()
                    ),
                ))
            } else {
                if cfg.native.port == 0 {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        format!(
                            "cannot ping native endpoint from {}: <native><port> is 0",
                            path.display()
                        ),
                    ));
                }
                let host = connect_host(&cfg.native.host);
                let addr = format!("{host}:{}", cfg.native.port);
                ping_tcp(&addr, deadline)
            }
        }
    }
}

/**
 * Normalize a configured listen host into a connectable host literal.
 *
 * Maps wildcard bind addresses (`0.0.0.0` to `127.0.0.1`, `::` / `[::]` to `[::1]`) and
 * wraps bare IPv6 literals in brackets so `host:port` formatting stays unambiguous.
 */
fn connect_host(host: &str) -> Cow<'_, str> {
    let trimmed = host.trim();
    match trimmed {
        "0.0.0.0" => Cow::Borrowed("127.0.0.1"),
        "::" | "[::]" => Cow::Borrowed("[::1]"),
        _ if trimmed.starts_with('[') && trimmed.ends_with(']') => Cow::Borrowed(trimmed),
        _ if trimmed.contains(':') => Cow::Owned(format!("[{trimmed}]")),
        _ => Cow::Borrowed(trimmed),
    }
}

/** Compute the remaining time before `deadline`, failing with `TIMEOUT_EXCEEDED` once elapsed. */
fn remaining(deadline: Instant, stage: &str) -> CliResult<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::TimeoutExceeded,
                format!("ping timed out while {stage}"),
            )
        })
}

/** Map a socket I/O error to `TIMEOUT_EXCEEDED` on timeout or `IO_ERROR` otherwise. */
fn map_io_error(error: io::Error, context: String) -> Error {
    if matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ) {
        Error::new(ErrorCode::TimeoutExceeded, format!("{context}: {error}"))
    } else {
        Error::from(error).with_context(context)
    }
}

/** Resolve `host_port` and establish a TCP connection before `deadline`. */
fn connect_with_deadline(host_port: &str, deadline: Instant) -> CliResult<TcpStream> {
    let addresses: Vec<SocketAddr> = host_port
        .to_socket_addrs()
        .map_err(|err| Error::from(err).with_context(format!("cannot resolve {host_port}")))?
        .collect();
    if addresses.is_empty() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("cannot resolve {host_port}: no addresses returned"),
        ));
    }
    let mut last_error: Option<io::Error> = None;
    for addr in addresses {
        let timeout = remaining(deadline, &format!("connecting to {host_port}"))?;
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_error = Some(err),
        }
    }
    let err = last_error.expect("addresses was checked non-empty");
    Err(map_io_error(err, format!("cannot connect to {host_port}")))
}

/** Probe a raw TCP endpoint by completing a TCP connect handshake. */
fn ping_tcp(addr: &str, deadline: Instant) -> CliResult<bool> {
    let stream = connect_with_deadline(addr, deadline)?;
    let _ = stream.shutdown(Shutdown::Both);
    drop(stream);
    println!("Ok.");
    Ok(true)
}

/** Probe an HTTP/1.x endpoint with `GET` and require a 2xx response status line. */
fn ping_http(raw_url: &str, deadline: Instant) -> CliResult<bool> {
    let normalized = validate_ping_url(raw_url)?;
    let parsed = Url::parse(&normalized).map_err(|err| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid ping URL {raw_url}: {err}"),
        )
    })?;
    let host = parsed.host_str().ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid ping URL {raw_url}: host must not be empty"),
        )
    })?;
    let port = parsed.port_or_known_default().unwrap_or(80);
    let connect_addr = format!("{host}:{port}");
    let host_header = if port == 80 {
        host.to_owned()
    } else {
        format!("{host}:{port}")
    };
    let path_and_query = match parsed.query() {
        Some(query) => format!("{}?{query}", parsed.path()),
        None => parsed.path().to_owned(),
    };

    let mut stream = connect_with_deadline(&connect_addr, deadline)?;
    let write_timeout = remaining(deadline, &format!("writing HTTP request to {raw_url}"))?;
    stream
        .set_write_timeout(Some(write_timeout))
        .map_err(|err| {
            map_io_error(err, format!("cannot configure write timeout for {raw_url}"))
        })?;

    let request = format!(
        "GET {path_and_query} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: {PRODUCT}/{VERSION}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|err| map_io_error(err, format!("cannot send HTTP ping request to {raw_url}")))?;

    let mut buffer = Vec::with_capacity(256);
    let mut chunk = [0u8; 512];
    let mut reached_eof = false;
    let status_line_end = loop {
        if let Some(pos) = find_crlf(&buffer) {
            break Some(pos);
        }
        if buffer.len() >= MAX_HTTP_PING_RESPONSE_BYTES {
            break None;
        }
        let read_timeout = remaining(deadline, &format!("reading HTTP response from {raw_url}"))?;
        stream.set_read_timeout(Some(read_timeout)).map_err(|err| {
            map_io_error(err, format!("cannot configure read timeout for {raw_url}"))
        })?;
        let space = (MAX_HTTP_PING_RESPONSE_BYTES - buffer.len()).min(chunk.len());
        match stream.read(&mut chunk[..space]) {
            Ok(0) => {
                reached_eof = true;
                break None;
            }
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(map_io_error(
                    err,
                    format!("cannot read HTTP ping response from {raw_url}"),
                ));
            }
        }
    };

    let _ = stream.shutdown(Shutdown::Both);

    let Some(end) = status_line_end else {
        if reached_eof {
            return Err(Error::new(
                ErrorCode::IoError,
                format!("HTTP ping to {raw_url} reached EOF before status line"),
            ));
        }
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("HTTP ping to {raw_url} returned a malformed HTTP response"),
        ));
    };

    let status = parse_http_status_line(&buffer[..end], raw_url)?;
    if (200..=299).contains(&status) {
        println!("Ok.");
        Ok(true)
    } else {
        Err(Error::new(
            ErrorCode::ProtocolError,
            format!("HTTP ping to {raw_url} returned status {status}"),
        ))
    }
}

/** Find the byte index of the first `\r\n` sequence in `bytes`. */
fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|window| window == b"\r\n")
}

/**
 * Parse an HTTP/1.0 or HTTP/1.1 status line and return its 3-digit status code.
 *
 * # Errors
 *
 * Returns `PROTOCOL_ERROR` when the line is not UTF-8, does not begin with
 * `HTTP/1.1 ` or `HTTP/1.0 `, or does not contain a valid 3-digit numeric status code.
 */
fn parse_http_status_line(line: &[u8], raw_url: &str) -> CliResult<u16> {
    let text = std::str::from_utf8(line).map_err(|_| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("HTTP ping to {raw_url} returned a non-UTF-8 status line"),
        )
    })?;
    let rest = text
        .strip_prefix("HTTP/1.1 ")
        .or_else(|| text.strip_prefix("HTTP/1.0 "))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("HTTP ping to {raw_url} returned a malformed HTTP status line"),
            )
        })?;
    let bytes = rest.as_bytes();
    if bytes.len() < 3
        || !bytes[0].is_ascii_digit()
        || !bytes[1].is_ascii_digit()
        || !bytes[2].is_ascii_digit()
        || (bytes.len() > 3 && bytes[3] != b' ')
    {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("HTTP ping to {raw_url} returned an invalid HTTP status code"),
        ));
    }
    rest[..3].parse::<u16>().map_err(|_| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("HTTP ping to {raw_url} returned an invalid HTTP status code"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn connect_host_maps_wildcards_and_ipv6_literals() {
        assert_eq!(connect_host("0.0.0.0"), "127.0.0.1");
        assert_eq!(connect_host("::"), "[::1]");
        assert_eq!(connect_host("[::]"), "[::1]");
        assert_eq!(connect_host("::1"), "[::1]");
        assert_eq!(connect_host("[::1]"), "[::1]");
        assert_eq!(connect_host("127.0.0.1"), "127.0.0.1");
        assert_eq!(connect_host("localhost"), "localhost");
    }

    #[test]
    fn validate_ping_url_accepts_plain_http_and_rejects_invalid_inputs() {
        assert_eq!(
            validate_ping_url("http://127.0.0.1:24702/ping").unwrap(),
            "http://127.0.0.1:24702/ping"
        );
        assert_eq!(
            validate_ping_url("http://[::1]:24702/ping?check=1").unwrap(),
            "http://[::1]:24702/ping?check=1"
        );
        assert_eq!(
            validate_ping_url("http://localhost/ping").unwrap(),
            "http://localhost/ping"
        );

        for invalid in [
            "https://127.0.0.1:24702/ping",
            "ftp://127.0.0.1/ping",
            "http://user:pass@127.0.0.1:24702/ping",
            "http://user@127.0.0.1:24702/ping",
            "http://@127.0.0.1:24702/ping",
            "http://127.0.0.1:0/ping",
            "http://127.0.0.1:24702/ping#frag",
            "not-a-url",
        ] {
            let err = validate_ping_url(invalid).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{invalid}");
        }
    }

    #[test]
    fn parse_http_status_line_validates_version_and_code() {
        assert_eq!(
            parse_http_status_line(b"HTTP/1.1 200 OK", "http://x").unwrap(),
            200
        );
        assert_eq!(
            parse_http_status_line(b"HTTP/1.0 204", "http://x").unwrap(),
            204
        );
        assert_eq!(
            parse_http_status_line(b"HTTP/1.1 503 Service Unavailable", "http://x").unwrap(),
            503
        );
        for bad in [
            b"HTTP/2 200 OK".as_slice(),
            b"NOTHTTP 200 OK",
            b"HTTP/1.1 20 OK",
            b"HTTP/1.1 2000 OK",
            b"HTTP/1.1 abc OK",
            b"",
        ] {
            let err = parse_http_status_line(bad, "http://x").unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ProtocolError);
        }
    }

    #[test]
    fn ping_http_handles_200_503_and_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for response in [
                Some(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nOk.\n".as_slice()),
                Some(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n".as_slice()),
                None,
            ] {
                let (mut sock, _) = listener.accept().unwrap();
                let mut req = [0u8; 256];
                let _ = sock.read(&mut req);
                if let Some(bytes) = response {
                    let _ = sock.write_all(bytes);
                }
            }
        });

        let url = format!("http://{addr}/ping");
        assert!(ping(PingTarget::HttpUrl(url.clone()), 2).unwrap());

        let err = ping(PingTarget::HttpUrl(url.clone()), 2).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ProtocolError);

        let err = ping(PingTarget::HttpUrl(url), 2).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IoError);

        server.join().unwrap();
    }

    #[test]
    fn ping_tcp_succeeds_against_listening_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let _ = listener.accept();
        });
        assert!(ping(PingTarget::TcpAddr(addr.to_string()), 2).unwrap());
        server.join().unwrap();
    }

    #[test]
    fn ping_config_routes_live_and_ready_and_rejects_disabled_http() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let mut paths = Vec::new();
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut req = [0u8; 512];
                let n = sock.read(&mut req).unwrap();
                let first_line = std::str::from_utf8(&req[..n])
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap_or("")
                    .to_owned();
                paths.push(first_line);
                let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nOk.\n");
            }
            paths
        });

        let dir = tempfile::tempdir().unwrap();
        let cfg_enabled = dir.path().join("enabled.xml");
        std::fs::write(
            &cfg_enabled,
            format!(
                "<coordinator><http><enabled>true</enabled><host>127.0.0.1</host><port>{}</port></http></coordinator>",
                addr.port()
            ),
        )
        .unwrap();
        assert!(
            ping(
                PingTarget::Config {
                    path: cfg_enabled.clone(),
                    force_tcp: false,
                    probe: PingProbe::Live,
                },
                2
            )
            .unwrap()
        );
        assert!(
            ping(
                PingTarget::Config {
                    path: cfg_enabled,
                    force_tcp: false,
                    probe: PingProbe::Ready,
                },
                2
            )
            .unwrap()
        );
        let paths = server.join().unwrap();
        assert!(paths[0].starts_with("GET /livez HTTP/1.1"), "{paths:?}");
        assert!(paths[1].starts_with("GET /readyz HTTP/1.1"), "{paths:?}");

        let cfg_disabled = dir.path().join("disabled.xml");
        std::fs::write(
            &cfg_disabled,
            "<coordinator><http><enabled>false</enabled></http></coordinator>",
        )
        .unwrap();
        let err = ping(
            PingTarget::Config {
                path: cfg_disabled,
                force_tcp: false,
                probe: PingProbe::Ready,
            },
            2,
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("/readyz"), "{err}");
    }
}
