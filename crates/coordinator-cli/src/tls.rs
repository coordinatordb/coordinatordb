/*! Blocking and asynchronous TLS streams for the native protocol, shared by the client and server. */

use crate::CliResult;
use crate::config::TlsConfig;
use crate::connection_string::ConnectionString;
use coordinator::{Error, ErrorCode};
use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned};
use std::collections::HashMap;
use std::io::{self, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/** A native client connection, plaintext or authenticated TLS. */
pub(crate) enum ClientStream {
    Plain(TcpStream),
    Tls(Box<std::cell::RefCell<StreamOwned<ClientConnection, TcpStream>>>),
}

impl Read for ClientStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buffer)
    }
}
impl Write for ClientStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        (&*self).write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&*self).flush()
    }
}
impl Read for &ClientStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            ClientStream::Plain(stream) => (&*stream).read(buffer),
            ClientStream::Tls(stream) => stream.borrow_mut().read(buffer),
        }
    }
}
impl Write for &ClientStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            ClientStream::Plain(stream) => (&*stream).write(buffer),
            ClientStream::Tls(stream) => stream.borrow_mut().write(buffer),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            ClientStream::Plain(stream) => (&*stream).flush(),
            ClientStream::Tls(stream) => stream.borrow_mut().flush(),
        }
    }
}
impl Drop for ClientStream {
    fn drop(&mut self) {
        if let Self::Tls(stream) = self {
            let stream = stream.get_mut();
            stream.conn.send_close_notify();
            while stream.conn.wants_write() {
                if stream.conn.write_tls(&mut stream.sock).is_err() {
                    break;
                }
            }
            let _ = stream.sock.flush();
        }
    }
}

/** An asynchronous native server connection, plaintext or authenticated TLS. */
pub(crate) enum AsyncServerStream {
    Plain(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>),
}

impl AsyncServerStream {
    /**
     * Wait asynchronously via the OS reactor (epoll/kqueue) until the client cleanly
     * closes or resets the underlying TCP socket, without consuming buffered request bytes
     * and without spawning any polling thread.
     */
    pub(crate) async fn wait_disconnect(&self) {
        let tcp = match self {
            Self::Plain(stream) => stream,
            Self::Tls(stream) => stream.get_ref().0,
        };
        let mut byte = [0u8; 1];
        match tcp.peek(&mut byte).await {
            Ok(0) | Err(_) => (),
            Ok(_) => {
                // Unread bytes are buffered (e.g., TLS `close_notify` before TCP FIN, or a
                // pipelined next request). Detect peer FIN via reactor `is_read_closed()`
                // without consuming buffered bytes or busy-spinning.
                loop {
                    match tcp.ready(tokio::io::Interest::READABLE).await {
                        Ok(ready) if ready.is_read_closed() => return,
                        Err(_) => return,
                        Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
                    }
                }
            }
        }
    }
}

impl AsyncRead for AsyncServerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for AsyncServerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/** Complete an async server TLS handshake before HELLO without tying up a SQL worker thread. */
pub(crate) async fn accept_async(
    stream: tokio::net::TcpStream,
    config: Option<Arc<ServerConfig>>,
) -> CliResult<AsyncServerStream> {
    let Some(config) = config else {
        return Ok(AsyncServerStream::Plain(stream));
    };
    let acceptor = tokio_rustls::TlsAcceptor::from(config);
    let tls = acceptor
        .accept(stream)
        .await
        .map_err(|error| Error::from(error).with_context("native TLS handshake failed"))?;
    Ok(AsyncServerStream::Tls(Box::new(tls)))
}

/** An asynchronous inter-node client connection, plaintext or authenticated TLS. */
pub(crate) enum AsyncClientStream {
    Plain(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>),
}

impl AsyncRead for AsyncClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for AsyncClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/**
 * Process-wide cache of validated [`rustls::ClientConfig`] instances keyed by custom CA path
 * (`None` = built-in WebPKI roots), avoiding repeated PEM/root-store parsing on every new
 * inter-shard TLS connection.
 */
#[derive(Default)]
pub(crate) struct TlsClientCache {
    configs: Mutex<HashMap<Option<PathBuf>, Arc<ClientConfig>>>,
}

impl TlsClientCache {
    pub(crate) fn get_or_build(&self, tls_ca: Option<&Path>) -> CliResult<Arc<ClientConfig>> {
        let key = tls_ca.map(Path::to_path_buf);
        if let Some(existing) = self
            .configs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
        {
            return Ok(existing);
        }
        let config = Arc::new(build_client_config(tls_ca)?);
        let mut map = self.configs.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(Arc::clone(map.entry(key).or_insert(config)))
    }
}

/** Asynchronously wrap `stream` in TLS targeting `address`, reusing cached [`ClientConfig`]s. */
pub(crate) async fn connect_address_async(
    stream: tokio::net::TcpStream,
    address: &str,
    tls_enabled: bool,
    tls_ca: Option<&Path>,
    cache: &TlsClientCache,
) -> CliResult<AsyncClientStream> {
    if !tls_enabled {
        return Ok(AsyncClientStream::Plain(stream));
    }
    let config = cache.get_or_build(tls_ca)?;
    let name = server_name_for_host(extract_host(address))?;
    let connector = tokio_rustls::TlsConnector::from(config);
    let tls = connector.connect(name, stream).await.map_err(|error| {
        Error::from(error).with_context(format!("native TLS handshake with {address} failed"))
    })?;
    Ok(AsyncClientStream::Tls(Box::new(tls)))
}

fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn build_client_config(tls_ca: Option<&Path>) -> CliResult<ClientConfig> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = tls_ca {
        for certificate in certificates(path)? {
            roots.add(certificate).map_err(|error| {
                Error::new(
                    ErrorCode::ConfigurationError,
                    format!("invalid TLS root certificate {}: {error}", path.display()),
                )
            })?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    let builder = ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(|error| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("cannot configure native TLS protocol versions: {error}"),
            )
        })?;
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

fn server_name_for_host(host: &str) -> CliResult<ServerName<'static>> {
    match host.parse::<std::net::IpAddr>() {
        Ok(address) => Ok(ServerName::IpAddress(address.into())),
        Err(_) => ServerName::try_from(host.to_owned()).map_err(|_| {
            Error::new(
                ErrorCode::ConfigurationError,
                "native TLS server name is invalid",
            )
        }),
    }
}

/** Load the server's certificate and key once, before accepting native clients. */
pub(crate) fn server_config(config: &TlsConfig) -> CliResult<Option<Arc<ServerConfig>>> {
    if !config.enabled {
        return Ok(None);
    }
    let certificate_path = config.certificate.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            "native TLS requires <certificate>",
        )
    })?;
    let key_path = config.private_key.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            "native TLS requires <private_key>",
        )
    })?;
    let certificates = certificates(certificate_path)?;
    let key = private_key(key_path)?;
    let server = ServerConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(|error| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("cannot configure native TLS protocol versions: {error}"),
            )
        })?
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .map_err(|error| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("invalid native TLS certificate or private key: {error}"),
            )
        })?;
    Ok(Some(Arc::new(server)))
}

/** Connect with public WebPKI roots or an explicitly trusted PEM certificate chain. */
pub(crate) fn connect(stream: TcpStream, connection: &ConnectionString) -> CliResult<ClientStream> {
    connect_with_host(
        stream,
        &connection.address,
        connection.host(),
        connection.tls,
        connection.tls_ca.as_deref(),
    )
}

/**
 * Optionally wrap `stream` in a client TLS session targeting `address` (`host:port` or
 * `[ipv6]:port`).
 *
 * When `tls_enabled` is `false`, returns [`ClientStream::Plain`] without modifying the
 * socket. When `tls_enabled` is `true`, trusts `tls_ca` if provided or WebPKI roots
 * otherwise.
 */
pub(crate) fn connect_address(
    stream: TcpStream,
    address: &str,
    tls_enabled: bool,
    tls_ca: Option<&Path>,
) -> CliResult<ClientStream> {
    connect_with_host(stream, address, extract_host(address), tls_enabled, tls_ca)
}

fn connect_with_host(
    stream: TcpStream,
    address: &str,
    host: &str,
    tls_enabled: bool,
    tls_ca: Option<&Path>,
) -> CliResult<ClientStream> {
    if !tls_enabled {
        return Ok(ClientStream::Plain(stream));
    }
    let config = build_client_config(tls_ca)?;
    let name = server_name_for_host(host)?;
    let tls = ClientConnection::new(Arc::new(config), name).map_err(|error| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("cannot initialize native TLS: {error}"),
        )
    })?;
    let mut stream = StreamOwned::new(tls, stream);
    while stream.conn.is_handshaking() {
        stream.conn.complete_io(&mut stream.sock).map_err(|error| {
            Error::from(error).with_context(format!("native TLS handshake with {address} failed"))
        })?;
    }
    Ok(ClientStream::Tls(Box::new(std::cell::RefCell::new(stream))))
}

/** Extract the bare host or IP literal from `host:port` or `[ipv6]:port`. */
fn extract_host(address: &str) -> &str {
    if let Some(rest) = address.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return host;
    }
    if let Some((host, _)) = address.rsplit_once(':') {
        return host;
    }
    address
}

/** Read every PEM certificate in `path`, rejecting an empty chain. */
fn certificates(path: &Path) -> CliResult<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path).map_err(|error| {
        Error::from(error).with_context(format!("cannot read TLS certificates {}", path.display()))
    })?;
    let certificates = CertificateDer::pem_reader_iter(&mut BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| match error {
            pem::Error::Io(io_error) => Error::from(io_error)
                .with_context(format!("cannot parse TLS certificates {}", path.display())),
            other => Error::new(
                ErrorCode::ConfigurationError,
                format!("cannot parse TLS certificates {}: {other}", path.display()),
            ),
        })?;
    if certificates.is_empty() {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!(
                "TLS certificate file {} contains no certificates",
                path.display()
            ),
        ));
    }
    Ok(certificates)
}

/** Read the sole PKCS#8, PKCS#1, or SEC1 private key in `path`. */
fn private_key(path: &Path) -> CliResult<PrivateKeyDer<'static>> {
    let file = std::fs::File::open(path).map_err(|error| {
        Error::from(error).with_context(format!("cannot read TLS private key {}", path.display()))
    })?;
    PrivateKeyDer::from_pem_reader(&mut BufReader::new(file)).map_err(|error| match error {
        pem::Error::NoItemsFound => Error::new(
            ErrorCode::ConfigurationError,
            format!(
                "TLS private key file {} contains no private key",
                path.display()
            ),
        ),
        pem::Error::Io(io_error) => Error::from(io_error)
            .with_context(format!("cannot parse TLS private key {}", path.display())),
        other => Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot parse TLS private key {}: {other}", path.display()),
        ),
    })
}
