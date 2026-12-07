/*! Blocking TLS streams for the native protocol, shared by the client and server. */

use crate::CliResult;
use crate::config::TlsConfig;
use crate::connection_string::ConnectionString;
use coordinator::{Error, ErrorCode};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
};
use std::io::{self, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;

/** A native client connection, plaintext or authenticated TLS. */
pub(crate) enum ClientStream {
    Plain(TcpStream),
    Tls(std::cell::RefCell<StreamOwned<ClientConnection, TcpStream>>),
}

/** A native server connection, plaintext or TLS. */
pub(crate) enum ServerStream {
    Plain(TcpStream),
    Tls(StreamOwned<ServerConnection, TcpStream>),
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

impl Read for ServerStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buffer),
            Self::Tls(stream) => stream.read(buffer),
        }
    }
}
impl Write for ServerStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buffer),
            Self::Tls(stream) => stream.write(buffer),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}
impl ServerStream {
    /** Clone the underlying socket for connection-local shutdown supervision. */
    pub(crate) fn socket(&self) -> io::Result<TcpStream> {
        match self {
            Self::Plain(stream) | Self::Tls(StreamOwned { sock: stream, .. }) => stream.try_clone(),
        }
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
    let server = ServerConfig::builder()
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

/** Complete the server handshake before HELLO, so credentials never cross plaintext TCP. */
pub(crate) fn accept(
    stream: TcpStream,
    config: Option<Arc<ServerConfig>>,
) -> CliResult<ServerStream> {
    let Some(config) = config else {
        return Ok(ServerStream::Plain(stream));
    };
    let connection = ServerConnection::new(config).map_err(|error| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("cannot initialize native TLS: {error}"),
        )
    })?;
    let mut stream = StreamOwned::new(connection, stream);
    while stream.conn.is_handshaking() {
        stream
            .conn
            .complete_io(&mut stream.sock)
            .map_err(|error| Error::from(error).with_context("native TLS handshake failed"))?;
    }
    Ok(ServerStream::Tls(stream))
}

/** Connect with public WebPKI roots or an explicitly trusted PEM certificate chain. */
pub(crate) fn connect(stream: TcpStream, connection: &ConnectionString) -> CliResult<ClientStream> {
    if !connection.tls {
        return Ok(ClientStream::Plain(stream));
    }
    let mut roots = RootCertStore::empty();
    if let Some(path) = &connection.tls_ca {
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
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let host = connection.host();
    let name = match host.parse::<std::net::IpAddr>() {
        Ok(address) => ServerName::IpAddress(address.into()),
        Err(_) => ServerName::try_from(host.to_owned()).map_err(|_| {
            Error::new(
                ErrorCode::ConfigurationError,
                "native TLS server name is invalid",
            )
        })?,
    };
    let tls = ClientConnection::new(Arc::new(config), name).map_err(|error| {
        Error::new(
            ErrorCode::ProtocolError,
            format!("cannot initialize native TLS: {error}"),
        )
    })?;
    let mut stream = StreamOwned::new(tls, stream);
    while stream.conn.is_handshaking() {
        stream.conn.complete_io(&mut stream.sock).map_err(|error| {
            Error::from(error).with_context(format!(
                "native TLS handshake with {} failed",
                connection.address
            ))
        })?;
    }
    Ok(ClientStream::Tls(std::cell::RefCell::new(stream)))
}

/** Read every PEM certificate in `path`, rejecting an empty chain. */
fn certificates(path: &Path) -> CliResult<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path).map_err(|error| {
        Error::from(error).with_context(format!("cannot read TLS certificates {}", path.display()))
    })?;
    let certificates = rustls_pemfile::certs(&mut BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            Error::from(error)
                .with_context(format!("cannot parse TLS certificates {}", path.display()))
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
    rustls_pemfile::private_key(&mut BufReader::new(file))
        .map_err(|error| {
            Error::from(error)
                .with_context(format!("cannot parse TLS private key {}", path.display()))
        })?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!(
                    "TLS private key file {} contains no private key",
                    path.display()
                ),
            )
        })
}
