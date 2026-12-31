/*! `<native>`, `<tls>`, `<http>`, `<security>`, and `<client_history>` XML configuration types and parsers. */

use super::{
    DEFAULT_AUDIT_LOG_COUNT, DEFAULT_AUDIT_LOG_SIZE, DEFAULT_HOST, DEFAULT_HTTP_PORT,
    DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_PORT, File, MIN_MESSAGE_SIZE, name, parse_bool, parse_count,
    parse_port, parse_size,
};
use crate::CliResult;
use roxmltree::Node;
use std::collections::BTreeSet;
use std::path::PathBuf;

/** Native TCP listener settings, wire-frame limit, and optional TLS. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeConfig {
    /** Host or IP address on which the native protocol listens. */
    pub host: String,
    /** TCP port on which the native protocol listens; 0 selects a free port. */
    pub port: u16,
    /** Largest payload of a native-protocol message. */
    pub max_message_size: u32,
    /** Native TLS certificate and private key. */
    pub tls: TlsConfig,
}

impl Default for NativeConfig {
    fn default() -> Self {
        Self {
            host: DEFAULT_HOST.to_owned(),
            port: DEFAULT_PORT,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            tls: TlsConfig::default(),
        }
    }
}

/** Native-protocol TLS. When enabled, every native connection requires a TLS handshake. */
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsConfig {
    pub enabled: bool,
    /** PEM certificate chain sent to clients. */
    pub certificate: Option<PathBuf>,
    /** PEM private key matching the leaf certificate. */
    pub private_key: Option<PathBuf>,
    /**
     * Optional automatic certificate file polling interval in seconds (`0` disables
     * periodic polling; certificates can still be reloaded via `SIGHUP`, `coordinatordb reload`,
     * `SYSTEM RELOAD TLS`, or `SYSTEM RELOAD CONFIG`).
     */
    pub reload_interval_sec: u64,
}

/** Embedded browser Playground settings nested inside `<http>`. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaygroundConfig {
    /** Whether Playground routes are enabled while ordinary HTTP SQL remains available. */
    pub enabled: bool,
    /** Largest single Playground upload; streaming rejects any excess bytes. */
    pub max_upload_size: u64,
}

impl Default for PlaygroundConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_upload_size: 1 << 30,
        }
    }
}

/** Stateful HTTP session defaults and limits nested inside `<http>`. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpSessionsConfig {
    /** Default idle timeout in seconds when `session_timeout` is omitted. */
    pub default_timeout: u64,
    /** Upper bound in seconds accepted for client-supplied `session_timeout`. */
    pub max_timeout: u64,
    /** Maximum number of simultaneous stateful HTTP sessions retained by the server. */
    pub max_sessions: usize,
}

impl Default for HttpSessionsConfig {
    fn default() -> Self {
        Self {
            default_timeout: 60,
            max_timeout: 3600,
            max_sessions: 1024,
        }
    }
}

/** Independent HTTP listener settings and nested Playground and session options. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpConfig {
    /** Whether HTTP is enabled; native TCP is independent of this value. */
    pub enabled: bool,
    /** HTTP host or IP; only loopback addresses are accepted. */
    pub host: String,
    /** HTTP port; 0 asks the operating system for a free port. */
    pub port: u16,
    /** Browser Playground settings under `/play`. */
    pub playground: PlaygroundConfig,
    /** Stateful HTTP session pool defaults and limits. */
    pub sessions: HttpSessionsConfig,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: DEFAULT_HOST.to_owned(),
            port: DEFAULT_HTTP_PORT,
            playground: PlaygroundConfig::default(),
            sessions: HttpSessionsConfig::default(),
        }
    }
}

/** Shared security and audit settings (`<security>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityConfig {
    /** Optional structured security audit in JSON Lines format. */
    pub audit_log: Option<PathBuf>,
    /** `<audit_log_size>`: maximum audit log size in bytes before rotation, at least 1. */
    pub audit_log_size: u64,
    /** `<audit_log_count>`: maximum rotated archives kept (`.1` is newest); 0 truncates in place. */
    pub audit_log_count: usize,
}

impl Default for SecurityConfig {
    /** No audit file, [`DEFAULT_AUDIT_LOG_SIZE`] (100 MiB), [`DEFAULT_AUDIT_LOG_COUNT`] (10). */
    fn default() -> Self {
        Self {
            audit_log: None,
            audit_log_size: DEFAULT_AUDIT_LOG_SIZE,
            audit_log_count: DEFAULT_AUDIT_LOG_COUNT,
        }
    }
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate `<native>` and build its [`NativeConfig`]. */
    pub(super) fn native(&self, section: Node<'a, 'input>) -> CliResult<NativeConfig> {
        self.no_attributes(section)?;
        let mut config = NativeConfig::default();
        let mut tls_node = None;
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            match key {
                "host" => config.host = self.value(option)?.to_owned(),
                "port" => {
                    let value = self.value(option)?;
                    config.port = parse_port(self, option, value)?;
                }
                "max_message_size" => {
                    let value = self.value(option)?;
                    config.max_message_size = parse_size(value)
                        .and_then(|bytes| u32::try_from(bytes).ok())
                        .filter(|bytes| *bytes >= MIN_MESSAGE_SIZE)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_message_size> must be a byte count from 1K to 4294967295B, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "tls" => tls_node = Some(option),
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <native>"))
                    );
                }
            }
        }
        if let Some(tls) = tls_node {
            config.tls = self.tls(tls)?;
        }
        Ok(config)
    }

    /** Validate `<tls>` and resolve its PEM paths relative to the configuration file. */
    pub(super) fn tls(&self, tls: Node<'a, 'input>) -> CliResult<TlsConfig> {
        self.no_attributes(tls)?;
        let mut config = TlsConfig::default();
        let mut seen = [false; 4];
        for option in self.elements(tls)? {
            let slot = match option.tag_name().name() {
                "enabled" => 0,
                "certificate" => 1,
                "private_key" => 2,
                "reload_interval_sec" => 3,
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{}> in <tls>", name(option)),
                    ));
                }
            };
            if std::mem::replace(&mut seen[slot], true) {
                return Err(self.invalid(option, format_args!("<{}> is repeated", name(option))));
            }
            let value = self.value(option)?;
            match slot {
                0 => config.enabled = parse_bool(self, option, value)?,
                1 => config.certificate = Some(self.file_path(option, value)?),
                2 => config.private_key = Some(self.file_path(option, value)?),
                _ => {
                    config.reload_interval_sec = value
                        .parse::<u64>()
                        .ok()
                        .filter(|secs| *secs <= 31_536_000)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<reload_interval_sec> must be an integer from 0 to 31536000, not \"{value}\""
                                ),
                            )
                        })?;
                }
            }
        }
        if config.enabled && (config.certificate.is_none() || config.private_key.is_none()) {
            return Err(self.invalid(
                tls,
                format_args!("enabled <tls> requires <certificate> and <private_key>"),
            ));
        }
        Ok(config)
    }

    /** Validate `<http>` and build the independent HTTP listener settings. */
    pub(super) fn http(&self, http: Node<'a, 'input>) -> CliResult<HttpConfig> {
        self.no_attributes(http)?;
        let mut config = HttpConfig::default();
        let mut playground_node = None;
        let mut sessions_node = None;
        let mut seen = BTreeSet::new();
        for option in self.elements(http)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            match key {
                "enabled" => {
                    let value = self.value(option)?;
                    config.enabled = parse_bool(self, option, value)?;
                }
                "host" => config.host = self.value(option)?.to_owned(),
                "port" => {
                    let value = self.value(option)?;
                    config.port = parse_port(self, option, value)?;
                }
                "playground" => playground_node = Some(option),
                "sessions" => sessions_node = Some(option),
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <http>"))
                    );
                }
            }
        }
        if let Some(playground) = playground_node {
            config.playground = self.playground(playground)?;
        }
        if let Some(sessions) = sessions_node {
            config.sessions = self.http_sessions(sessions)?;
        }
        Ok(config)
    }

    /** Validate `<sessions>` inside `<http>`. */
    fn http_sessions(&self, section: Node<'a, 'input>) -> CliResult<HttpSessionsConfig> {
        self.no_attributes(section)?;
        let mut config = HttpSessionsConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "default_timeout" => {
                    config.default_timeout = value
                        .parse::<u64>()
                        .ok()
                        .filter(|seconds| *seconds > 0)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<default_timeout> must be a positive number of seconds, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_timeout" => {
                    config.max_timeout = value
                        .parse::<u64>()
                        .ok()
                        .filter(|seconds| *seconds > 0)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_timeout> must be a positive number of seconds, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_sessions" => {
                    config.max_sessions = parse_count(value)
                        .filter(|count| *count > 0)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_sessions> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <sessions>"),
                    ));
                }
            }
        }
        if config.default_timeout > config.max_timeout {
            return Err(self.invalid(
                section,
                format_args!(
                    "<default_timeout> ({}) cannot exceed <max_timeout> ({})",
                    config.default_timeout, config.max_timeout
                ),
            ));
        }
        Ok(config)
    }

    /** Validate `<playground>` inside `<http>`. */
    fn playground(&self, section: Node<'a, 'input>) -> CliResult<PlaygroundConfig> {
        self.no_attributes(section)?;
        let mut config = PlaygroundConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "enabled" => config.enabled = parse_bool(self, option, value)?,
                "max_upload_size" => {
                    config.max_upload_size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_upload_size> must be a positive byte count with an optional unit, not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <playground>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Validate `<security>` and resolve `<audit_log>` relative to the config file. */
    pub(super) fn security(&self, section: Node<'a, 'input>) -> CliResult<SecurityConfig> {
        self.no_attributes(section)?;
        let mut config = SecurityConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "audit_log" => {
                    config.audit_log = Some(self.file_path(option, value)?);
                }
                "audit_log_size" => {
                    config.audit_log_size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<audit_log_size> must be a positive byte count below 2^64 with an optional unit \
                                 (B, K, KB, KiB, M, MB, MiB, G, GB, GiB), not \"{value}\""
                            ),
                        )
                    })?;
                }
                "audit_log_count" => {
                    config.audit_log_count = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<audit_log_count> must be an integer from 0 to {}, not \"{value}\"",
                                usize::MAX
                            ),
                        )
                    })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <security>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Parse `<client_history>` settings for the persistent `system.client_history` log table. */
    pub(super) fn client_history(
        &self,
        section: Node<'a, 'input>,
    ) -> CliResult<coordinator::ClientHistoryConfig> {
        self.no_attributes(section)?;
        let mut config = coordinator::ClientHistoryConfig::default();
        let mut seen = BTreeSet::new();
        for child in self.elements(section)? {
            let key = child.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(child, format_args!("<{key}> is repeated")));
            }
            let value = self.value(child)?;
            match key {
                "enabled" => config.enabled = parse_bool(self, child, value)?,
                "flush_interval_ms" => {
                    config.flush_interval_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|ms| *ms >= coordinator::MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS)
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<flush_interval_ms> must be at least {}, not \"{value}\"",
                                    coordinator::MIN_CLIENT_HISTORY_FLUSH_INTERVAL_MS
                                ),
                            )
                        })?;
                }
                "flush_batch_size" => {
                    config.flush_batch_size =
                        parse_count(value).filter(|n| *n > 0).ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<flush_batch_size> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "ttl_days" => {
                    config.ttl_days = parse_count(value)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<ttl_days> must be a non-negative 32-bit integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_entries_per_user" => {
                    config.max_entries_per_user = parse_count(value)
                        .filter(|n| *n > 0)
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<max_entries_per_user> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                _ => {
                    return Err(self.invalid(
                        child,
                        format_args!("unknown setting <{key}> in <client_history>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Parse `<query_log>` settings for the persistent `system.query_log` log table. */
    pub(super) fn query_log(
        &self,
        section: Node<'a, 'input>,
    ) -> CliResult<coordinator::QueryLogConfig> {
        self.no_attributes(section)?;
        let mut config = coordinator::QueryLogConfig::default();
        let mut seen = BTreeSet::new();
        for child in self.elements(section)? {
            let key = child.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(child, format_args!("<{key}> is repeated")));
            }
            let value = self.value(child)?;
            match key {
                "enabled" => config.enabled = parse_bool(self, child, value)?,
                "flush_interval_ms" => {
                    config.flush_interval_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|ms| *ms >= coordinator::MIN_QUERY_LOG_FLUSH_INTERVAL_MS)
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<flush_interval_ms> must be at least {}, not \"{value}\"",
                                    coordinator::MIN_QUERY_LOG_FLUSH_INTERVAL_MS
                                ),
                            )
                        })?;
                }
                "flush_batch_size" => {
                    config.flush_batch_size =
                        parse_count(value).filter(|n| *n > 0).ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<flush_batch_size> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_buffer_rows" => {
                    config.max_buffer_rows =
                        parse_count(value).filter(|n| *n > 0).ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<max_buffer_rows> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "ttl_days" => {
                    config.ttl_days = parse_count(value)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<ttl_days> must be a non-negative 32-bit integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "min_duration_ms" => {
                    config.min_duration_ms = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            child,
                            format_args!(
                                "<min_duration_ms> must be a non-negative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "log_internal_queries" => {
                    config.log_internal_queries = parse_bool(self, child, value)?
                }
                "max_query_text_bytes" => {
                    config.max_query_text_bytes = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!(
                                "<max_query_text_bytes> must be a non-negative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    return Err(self.invalid(
                        child,
                        format_args!("unknown setting <{key}> in <query_log>"),
                    ));
                }
            }
        }
        Ok(config)
    }
}
