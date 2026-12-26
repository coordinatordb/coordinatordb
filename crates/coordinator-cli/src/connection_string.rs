/*! Strict parsing of the shared CoordinatorDB connection string. */

use coordinator::{Error, ErrorCode};
use percent_encoding::percent_decode_str;
use std::fmt;
use url::Url;

/** The native TCP port used when the connection string omits it. */
pub const DEFAULT_PORT: u16 = 24700;

/**
 * A validated connection string with decoded credentials and a socket-ready address.
 * Its `Debug` representation deliberately excludes the password.
 */
#[derive(Clone, PartialEq, Eq)]
pub struct ConnectionString {
    pub address: String,
    pub user: String,
    password: Option<String>,
    pub database: String,
    pub tls: bool,
    /** An additional PEM root certificate chain for native TLS. */
    pub tls_ca: Option<std::path::PathBuf>,
}

impl fmt::Debug for ConnectionString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionString")
            .field("address", &self.address)
            .field("user", &self.user)
            .field("password_given", &self.password.is_some())
            .field("database", &self.database)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ConnectionString {
    /**
     * Parse `input` using `default_port` when no explicit port is present.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` for an unsupported scheme, malformed URI,
     * ambiguous credentials, invalid authority or port, extra path segments,
     * fragments, repeated or unknown parameters, and invalid UTF-8 percent encoding.
     * Diagnostics never include the input string or its password.
     */
    pub(crate) fn parse(input: &str, default_port: u16) -> Result<Self, Error> {
        let password_given = check_userinfo(input)?;
        check_path(input)?;
        let url = Url::parse(input).map_err(|_| invalid("invalid connection string"))?;
        if url.scheme() != "coordinatordb" || url.cannot_be_a_base() {
            return Err(invalid("connection string must use coordinatordb://"));
        }
        let host = url
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| invalid("connection string requires a nonempty host"))?;
        let port = url.port().unwrap_or(default_port);
        if port == 0 {
            return Err(invalid("connection string port must be from 1 to 65535"));
        }
        if url.fragment().is_some() {
            return Err(invalid("connection string must not contain a fragment"));
        }

        let mut tls = false;
        let mut tls_ca = None;
        for (name, value) in url.query_pairs() {
            match name.as_ref() {
                "tls" => {
                    if tls {
                        return Err(invalid("connection string parameter tls is repeated"));
                    }
                    if value != "true" {
                        return Err(invalid("connection string parameter tls only accepts true"));
                    }
                    tls = true;
                }
                "tls_ca" => {
                    if tls_ca.is_some() {
                        return Err(invalid("connection string parameter tls_ca is repeated"));
                    }
                    if value.is_empty() {
                        return Err(invalid(
                            "connection string parameter tls_ca must not be empty",
                        ));
                    }
                    tls_ca = Some(std::path::PathBuf::from(value.as_ref()));
                }
                _ => return Err(invalid("unknown connection string parameter")),
            }
        }
        if tls_ca.is_some() && !tls {
            return Err(invalid(
                "connection string parameter tls_ca requires tls=true",
            ));
        }

        let user = if url.username().is_empty() {
            "default".to_owned()
        } else {
            decode(url.username(), "user")?
        };
        let password = match url.password() {
            Some(value) => Some(decode(value, "password")?),
            None if password_given => Some(String::new()),
            None => None,
        };
        let database = match url.path() {
            "" | "/" => "default".to_owned(),
            path => {
                let name = path
                    .strip_prefix('/')
                    .expect("a hierarchical URL path starts with a slash");
                if name.is_empty() || name.contains('/') {
                    return Err(invalid(
                        "connection string path must contain one database name",
                    ));
                }
                let database = decode(name, "database")?;
                if matches!(database.as_str(), "." | "..") {
                    return Err(invalid(
                        "connection string contains an invalid database path",
                    ));
                }
                database
            }
        };
        Ok(Self {
            address: format!("{host}:{port}"),
            user,
            password,
            database,
            tls,
            tls_ca,
        })
    }

    /** Host without the port or IPv6 brackets, used for TLS certificate verification. */
    pub fn host(&self) -> &str {
        let host = self
            .address
            .rsplit_once(':')
            .map_or(self.address.as_str(), |(host, _)| host);
        host.strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host)
    }

    /** The decoded password, or an empty password when none was supplied. */
    pub fn password(&self) -> &str {
        self.password.as_deref().unwrap_or("")
    }

    /** Whether the URI explicitly contained a password, including an empty one. */
    pub fn has_password(&self) -> bool {
        self.password.is_some()
    }
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorCode::ConfigurationError, message)
}

/** Reject userinfo forms that a WHATWG parser would otherwise normalize ambiguously. */
fn check_userinfo(input: &str) -> Result<bool, Error> {
    let Some((_, rest)) = input.split_once("://") else {
        return Err(invalid("connection string must use coordinatordb://"));
    };
    let authority = rest
        .split(['/', '?', '#'])
        .next()
        .expect("split always returns its first segment");
    if authority.ends_with(':') {
        return Err(invalid("connection string port must be from 1 to 65535"));
    }
    let mut parts = authority.split('@');
    let first = parts
        .next()
        .expect("split always returns its first segment");
    let Some(second) = parts.next() else {
        return Ok(false);
    };
    if parts.next().is_some() || first.is_empty() || first.starts_with(':') {
        return Err(invalid("connection string credentials are ambiguous"));
    }
    if second.is_empty() {
        return Err(invalid("connection string requires a nonempty host"));
    }
    Ok(first.contains(':'))
}

/** Reject extra or normalizable path segments before the URL parser can rewrite them. */
fn check_path(input: &str) -> Result<(), Error> {
    let Some((_, rest)) = input.split_once("://") else {
        return Err(invalid("connection string must use coordinatordb://"));
    };
    let before_query = rest
        .split(['?', '#'])
        .next()
        .expect("split always returns its first segment");
    let path = before_query
        .find('/')
        .map(|start| &before_query[start..])
        .unwrap_or("");
    if path.is_empty() || path == "/" {
        return Ok(());
    }
    let name = path
        .strip_prefix('/')
        .expect("the path starts with a slash");
    let lowercase = name.to_ascii_lowercase();
    if name.is_empty()
        || name.contains('/')
        || matches!(name, "." | "..")
        || matches!(lowercase.as_str(), "%2e" | ".%2e" | "%2e." | "%2e%2e")
    {
        return Err(invalid(
            "connection string path must contain one database name",
        ));
    }
    Ok(())
}

/** Validate and decode one URI component exactly once without form-style `+` conversion. */
fn decode(input: &str, component: &'static str) -> Result<String, Error> {
    let bytes = input.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(invalid(
                    "connection string contains invalid percent encoding",
                ));
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    percent_decode_str(input)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("connection string {component} must be valid UTF-8"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_and_short_connection_strings_follow_the_contract() {
        let parsed = ConnectionString::parse(
            "coordinatordb://us%40er:p%40ss@[::1]:7410/data%20base?tls=true",
            DEFAULT_PORT,
        )
        .unwrap();
        assert_eq!(parsed.address, "[::1]:7410");
        assert_eq!(parsed.user, "us@er");
        assert_eq!(parsed.password(), "p@ss");
        assert!(parsed.has_password());
        assert_eq!(parsed.database, "data base");
        assert!(parsed.tls);
        assert!(!format!("{parsed:?}").contains("p@ss"));
        let unicode = ConnectionString::parse(
            "coordinatordb://пользователь:пароль@localhost/база",
            DEFAULT_PORT,
        )
        .unwrap();
        assert_eq!(unicode.user, "пользователь");
        assert_eq!(unicode.password(), "пароль");
        assert_eq!(unicode.database, "база");

        let empty =
            ConnectionString::parse("coordinatordb://user:@localhost", DEFAULT_PORT).unwrap();
        assert!(empty.has_password());
        assert_eq!(empty.password(), "");

        for input in [
            "coordinatordb://localhost",
            "coordinatordb://localhost/",
            "coordinatordb://localhost/default",
        ] {
            let parsed = ConnectionString::parse(input, DEFAULT_PORT).unwrap();
            assert_eq!(parsed.address, "localhost:24700");
            assert_eq!(parsed.user, "default");
            assert_eq!(parsed.password(), "");
            assert!(!parsed.has_password());
            assert_eq!(parsed.database, "default");
            assert!(!parsed.tls);
        }
    }

    #[test]
    fn malformed_connection_strings_are_rejected_without_echoing_secrets() {
        for input in [
            "https://localhost",
            "coordinatordb:localhost",
            "coordinatordb://",
            "coordinatordb://localhost:0",
            "coordinatordb://localhost:",
            "coordinatordb://localhost:65536",
            "coordinatordb://localhost/a/b",
            "coordinatordb://localhost/default/../secret",
            "coordinatordb://localhost/default/..",
            "coordinatordb://localhost/%2E%2E",
            "coordinatordb://localhost/default/",
            "coordinatordb://localhost/default#fragment",
            "coordinatordb://localhost/default?tls=false",
            "coordinatordb://localhost/default?tls=true&tls=true",
            "coordinatordb://localhost/default?unknown=value",
            "coordinatordb://user:one@two@localhost",
            "coordinatordb://:secret@localhost",
            "coordinatordb://@localhost",
            "coordinatordb://user%ZZ@localhost",
            "coordinatordb://user:%FF@localhost",
        ] {
            let error = ConnectionString::parse(input, DEFAULT_PORT).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError, "{input}");
            assert!(!error.message().contains("secret"), "{input}");
        }
    }
}
