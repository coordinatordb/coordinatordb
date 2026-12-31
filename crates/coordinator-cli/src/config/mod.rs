/*!
 * The server configuration: the XML file `coordinatordb serve` reads once at startup,
 * `--config PATH`, or else `config.xml` in the current directory or next to the
 * executable, whichever exists first.
 *
 * ```xml
 * <coordinator>
 *   <storage>
 *     <data_dir>data</data_dir>
 *     <max_segment_size>1G</max_segment_size>
 *   </storage>
 *   <native>
 *     <host>127.0.0.1</host>
 *     <port>24700</port>
 *     <max_message_size>16M</max_message_size>
 *     <tls><enabled>false</enabled></tls>
 *   </native>
 *   <http>
 *     <enabled>true</enabled>
 *     <host>127.0.0.1</host>
 *     <port>24702</port>
 *     <playground>
 *       <enabled>true</enabled>
 *       <max_upload_size>1G</max_upload_size>
 *     </playground>
 *   </http>
 *   <security>
 *     <audit_log>logs/coordinator-audit.jsonl</audit_log>
 *     <audit_log_size>100M</audit_log_size>
 *     <audit_log_count>10</audit_log_count>
 *   </security>
 *   <limits>
 *     <max_server_memory>0</max_server_memory>
 *     <max_clients>4096</max_clients>
 *     <max_running_queries>0</max_running_queries>
 *     <max_query_time_sec>0</max_query_time_sec>
 *     <max_sort_memory>0</max_sort_memory>
 *     <max_group_by_memory>0</max_group_by_memory>
 *     <io_threads>0</io_threads>
 *     <query_workers>0</query_workers>
 *   </limits>
 *   <cache>
 *     <part_cache_size>64M</part_cache_size>
 *     <uncompressed_cache_size>0</uncompressed_cache_size>
 *   </cache>
 *   <background>
 *     <threads>16</threads>
 *     <tasks_per_thread>2</tasks_per_thread>
 *   </background>
 *   <metrics>
 *     <collect_connections>true</collect_connections>
 *   </metrics>
 *   <client_history>
 *     <enabled>true</enabled>
 *   </client_history>
 *   <logger>
 *     <level>debug</level>
 *     <format>text</format>
 *     <log>logs/coordinator-server.log</log>
 *     <errorlog>logs/coordinator-server.err.log</errorlog>
 *     <size>1000M</size>
 *     <count>10</count>
 *   </logger>
 * </coordinator>
 * ```
 *
 * The root element is `<coordinator>` and contains only logical sections: `<storage>`,
 * `<connections>`, `<backups>`, `<native>`, `<http>`, `<security>`, `<limits>`, `<cache>`,
 * `<background>`, `<metrics>`, `<client_history>`, `<async_insert>`, `<cluster>`, and `<logger>`.
 * Every section and option may be left out, which keeps its default.
 *
 * The file is read strictly: an unknown or repeated element, an attribute, text
 * outside a value, an element inside a value, or an invalid value is a
 * `CONFIGURATION_ERROR` that names the file and the line and column, so a typo never
 * falls back to a default unnoticed. Comments are allowed anywhere; values are
 * trimmed. DTDs are refused by the parser, so a configuration cannot expand
 * entities.
 */

mod connections;
mod http;
mod logger;
mod nodes;
mod storage;

pub use http::{HttpConfig, HttpSessionsConfig, NativeConfig, SecurityConfig, TlsConfig};
pub use logger::LoggerConfig;
pub use storage::StorageSection;

use crate::CliResult;
use coordinator::{EngineConfig, Error, ErrorCode};
use coordinator_cluster::ClusterConfig;
use roxmltree::{Document, Node};
use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

/**
 * The rotation threshold when `<size>` is left out: 100 MiB, the default of
 * the engine's `logger.size`.
 */
pub const DEFAULT_SIZE: u64 = 100 << 20;

/**
 * The number of archives kept when `<count>` is left out: 1, the default of
 * the engine's `logger.count`.
 */
pub const DEFAULT_COUNT: usize = 1;

/**
 * The rotation threshold when `<security><audit_log_size>` is left out: 100 MiB.
 */
pub const DEFAULT_AUDIT_LOG_SIZE: u64 = DEFAULT_SIZE;

/**
 * The number of rotated security audit log archives kept when
 * `<security><audit_log_count>` is left out: 10.
 */
pub const DEFAULT_AUDIT_LOG_COUNT: usize = 10;

/** The default native-protocol host. */
pub const DEFAULT_HOST: &str = "127.0.0.1";
/** The default native-protocol port. */
pub const DEFAULT_PORT: u16 = 24700;
/** The default HTTP port. */
pub const DEFAULT_HTTP_PORT: u16 = 24702;
/** The default Prometheus `/metrics` exporter port. */
pub const DEFAULT_PROMETHEUS_PORT: u16 = 24703;
/** The default Prometheus `/metrics` HTTP path. */
pub const DEFAULT_PROMETHEUS_PATH: &str = "/metrics";
/** The smallest accepted native-protocol message payload. */
pub const MIN_MESSAGE_SIZE: u32 = crate::protocol::MIN_FRAME as u32;
/** The default largest native-protocol message payload. */
pub const DEFAULT_MAX_MESSAGE_SIZE: u32 = crate::protocol::MAX_FRAME as u32;

/** Process-wide memory, concurrency, and per-statement spill limits (`<limits>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitsConfig {
    /** Process-wide tracked-memory budget; 0 is unlimited. */
    pub max_server_memory: u64,
    /** Maximum accepted native sessions and simultaneous HTTP requests. */
    pub max_clients: usize,
    /** Maximum concurrent native and HTTP query requests; 0 is unlimited. */
    pub max_running_queries: usize,
    /** Tokio async I/O reactor threads shared by Native TCP, HTTP, and cluster transport; 0 is auto. */
    pub io_threads: usize,
    /** Shared SQL query worker pool threads serving Native TCP and HTTP; 0 is auto. */
    pub query_workers: usize,
    /** Default statement deadline in seconds; 0 is unlimited. */
    pub max_query_time_sec: u64,
    /** Default ORDER BY spill threshold; 0 disables it. */
    pub max_sort_memory: u64,
    /** Default GROUP BY spill threshold; 0 disables it. */
    pub max_group_by_memory: u64,
    /** Optional graceful shutdown drain delay in milliseconds after marking `/readyz` draining (0 disables). */
    pub shutdown_drain_ms: u64,
    /**
     * Maximum milliseconds spent proactively transferring Raft leadership and shard
     * primary ownership during graceful shutdown or `SYSTEM DRAIN` (`0` disables handover).
     */
    pub shutdown_handover_timeout_ms: u64,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        let engine = EngineConfig::default();
        Self {
            max_server_memory: engine.max_server_memory,
            max_clients: 4096,
            max_running_queries: 0,
            io_threads: 0,
            query_workers: 0,
            max_query_time_sec: engine.max_query_time,
            max_sort_memory: engine.max_sort_memory,
            max_group_by_memory: engine.max_group_by_memory,
            shutdown_drain_ms: 0,
            shutdown_handover_timeout_ms: 5_000,
        }
    }
}

/** Per-database metadata and block cache capacities (`<cache>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheConfig {
    /** Bytes retained by each database's part-metadata cache; 0 retains none. */
    pub part_cache_size: usize,
    /** Bytes retained by each database's decompressed-block cache; 0 disables it. */
    pub uncompressed_cache_size: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        let engine = EngineConfig::default();
        Self {
            part_cache_size: engine.part_cache_bytes,
            uncompressed_cache_size: engine.uncompressed_cache_bytes,
        }
    }
}

/** Process-wide background maintenance worker pool (`<background>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackgroundConfig {
    /** Threads in the process-wide maintenance pool. */
    pub threads: usize,
    /** Scheduled maintenance tasks per worker. */
    pub tasks_per_thread: usize,
}

impl Default for BackgroundConfig {
    fn default() -> Self {
        let engine = EngineConfig::default();
        Self {
            threads: engine.background_threads,
            tasks_per_thread: engine.background_tasks_per_thread,
        }
    }
}

/** Dedicated Prometheus `/metrics` exporter settings nested inside `<metrics>`. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrometheusConfig {
    /** Whether the dedicated Prometheus `/metrics` listener is enabled. */
    pub enabled: bool,
    /** Host or IP address on which the Prometheus exporter listens. */
    pub host: String,
    /** TCP port on which the Prometheus exporter listens; `0` selects a free port. */
    pub port: u16,
    /** Exact HTTP route path serving Prometheus exposition text (must start with `/`). */
    pub path: String,
    /** Require HTTP Basic authentication with `ADMIN` or `SYSTEM` privilege. */
    pub require_auth: bool,
    /** Emit per-table storage gauges (`coordinatordb_table_*`). */
    pub include_tables: bool,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: DEFAULT_HOST.to_owned(),
            port: DEFAULT_PROMETHEUS_PORT,
            path: DEFAULT_PROMETHEUS_PATH.to_owned(),
            require_auth: false,
            include_tables: false,
        }
    }
}

/** Server runtime metrics collection settings (`<metrics>`). */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricsConfig {
    /** Collect open client connections for `system.client_connections`. */
    pub collect_connections: bool,
    /** Dedicated Prometheus `/metrics` exporter settings. */
    pub prometheus: PrometheusConfig,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            collect_connections: true,
            prometheus: PrometheusConfig::default(),
        }
    }
}

/** The whole configuration file. */
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /** `<storage>`: data directory, segment sizing, PITR journal, disks, volumes, and policies. */
    pub storage: StorageSection,
    /** `<native>`: native TCP listener, wire-frame size, and TLS. */
    pub native: NativeConfig,
    /** `<http>`: independent HTTP listener and nested Playground settings. */
    pub http: HttpConfig,
    /** `<security>`: shared user/RBAC file and structured audit log. */
    pub security: SecurityConfig,
    /** `<limits>`: process memory, admission limits, query timeout, and spill thresholds. */
    pub limits: LimitsConfig,
    /** `<cache>`: per-database part-metadata and uncompressed-block caches. */
    pub cache: CacheConfig,
    /** `<background>`: background maintenance thread pool and task slots. */
    pub background: BackgroundConfig,
    /** `<metrics>`: connection tracking toggles. */
    pub metrics: MetricsConfig,
    /** `<client_history>`: persistent `system.client_history` `ColumnStore` log table. */
    pub client_history: coordinator::ClientHistoryConfig,
    /** `<query_log>`: persistent `system.query_log` `ColumnStore` log table. */
    pub query_log: coordinator::QueryLogConfig,
    /** `<async_insert>`: server-wide asynchronous insert buffering defaults and limits. */
    pub async_insert: coordinator::AsyncInsertConfig,
    /** `<backups>`: server-wide online SQL backup allowlists, throttling, and concurrency bounds. */
    pub backups: coordinator::BackupsConfig,
    /** `<cluster>`: optional multi-node shards, replicas, and per-node secrets. */
    pub cluster: ClusterConfig,
    /** `<logger>`: the log files and their rotation. */
    pub logger: LoggerConfig,
}

impl Default for Config {
    fn default() -> Self {
        let engine = EngineConfig::default();
        Self {
            storage: StorageSection::default(),
            native: NativeConfig::default(),
            http: HttpConfig::default(),
            security: SecurityConfig::default(),
            limits: LimitsConfig::default(),
            cache: CacheConfig::default(),
            background: BackgroundConfig::default(),
            metrics: MetricsConfig::default(),
            client_history: engine.client_history,
            query_log: coordinator::QueryLogConfig::default(),
            async_insert: engine.async_insert,
            backups: engine.backups,
            cluster: ClusterConfig::default(),
            logger: LoggerConfig::default(),
        }
    }
}

#[repr(usize)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum RootSection {
    Storage,
    Connections,
    Native,
    Http,
    Security,
    Limits,
    Cache,
    Background,
    Metrics,
    ClientHistory,
    QueryLog,
    AsyncInsert,
    Backups,
    Cluster,
    Logger,
}

/**
 * Read and validate the configuration file at `path`.
 *
 * Relative paths inside the file (`<storage>`, `<native><tls>`, `<security>`, `<cluster>`,
 * and `<logger>`) resolve against the directory of the file, not against the current
 * directory, so a configuration means the same wherever the server is started from.
 *
 * # Errors
 *
 * * `IO_ERROR` `cannot read <path>: ...` - the file is missing, unreadable, or not
 *   UTF-8, or the path cannot be made absolute.
 * * `CONFIGURATION_ERROR` `cannot parse <path>: ... at L:C` - the file is not
 *   well-formed XML.
 * * `CONFIGURATION_ERROR` `invalid <path>: ... at L:C` - the XML does not follow the
 *   rules in the module documentation; the position is the offending element.
 *
 * # Examples
 *
 * ```text
 * let config = load(Path::new("/etc/coordinator/config.xml"))?;
 * // config.logger.log == Some("/etc/coordinator/logs/coordinator-server.log")
 *
 * load(Path::new("bad.xml"))
 * // Err: CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: invalid /srv/bad.xml: <size> must be a
 * //      positive byte count ..., not "0" at 7:7
 * ```
 */
pub fn load(path: &Path) -> CliResult<Config> {
    let cannot_read = |error: std::io::Error| {
        Error::from(error).with_context(format!("cannot read {}", path.display()))
    };
    let absolute = std::path::absolute(path).map_err(cannot_read)?;
    let text = std::fs::read_to_string(&absolute).map_err(cannot_read)?;
    parse(&text, &absolute)
}

/**
 * Parse the text of a configuration file (see [`load`]).
 *
 * # Parameters
 *
 * * `text` - the whole file.
 * * `path` - the absolute path of the file: the errors name it, and relative paths
 *   in the file start in its directory.
 *
 * # Errors
 *
 * The `CONFIGURATION_ERROR`s of [`load`].
 */
fn parse(text: &str, path: &Path) -> CliResult<Config> {
    parse_with_env(text, path, &|key| std::env::var(key).ok())
}

/**
 * Parse the text of a configuration file using a custom environment lookup for
 * `${ENV_VAR}` expansion in `<cluster><self>`.
 *
 * # Errors
 *
 * The `CONFIGURATION_ERROR`s of [`load`], plus `IO_ERROR` if a referenced
 * `<secret_file>` cannot be read.
 */
pub(super) fn parse_with_env(
    text: &str,
    path: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> CliResult<Config> {
    let document = Document::parse(text).map_err(|error| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot parse {}: {error}", path.display()),
        )
    })?;
    let file = File {
        path,
        document: &document,
        env,
    };
    let root = document.root_element();
    if root.tag_name().name() != "coordinator" {
        return Err(file.invalid(
            root,
            format_args!(
                "the root element must be <coordinator>, not <{}>",
                name(root)
            ),
        ));
    }
    file.no_attributes(root)?;
    let mut config = Config::default();
    let mut parsed_connections = None;
    let mut seen = [false; RootSection::Logger as usize + 1];
    for section in file.elements(root)? {
        let kind = match section.tag_name().name() {
            "storage" => RootSection::Storage,
            "connections" => RootSection::Connections,
            "native" => RootSection::Native,
            "http" => RootSection::Http,
            "security" => RootSection::Security,
            "limits" => RootSection::Limits,
            "cache" => RootSection::Cache,
            "background" => RootSection::Background,
            "metrics" => RootSection::Metrics,
            "client_history" => RootSection::ClientHistory,
            "query_log" => RootSection::QueryLog,
            "async_insert" => RootSection::AsyncInsert,
            "backups" => RootSection::Backups,
            "cluster" => RootSection::Cluster,
            "logger" => RootSection::Logger,
            _ => {
                let message = format_args!("unknown element <{}> in <coordinator>", name(section));
                return Err(file.invalid(section, message));
            }
        };
        if std::mem::replace(&mut seen[kind as usize], true) {
            return Err(file.invalid(section, format_args!("<{}> is repeated", name(section))));
        }
        match kind {
            RootSection::Storage => config.storage = file.storage(section)?,
            RootSection::Connections => parsed_connections = Some(file.connections(section)?),
            RootSection::Native => config.native = file.native(section)?,
            RootSection::Http => config.http = file.http(section)?,
            RootSection::Security => config.security = file.security(section)?,
            RootSection::Limits => config.limits = file.limits(section)?,
            RootSection::Cache => config.cache = file.cache(section)?,
            RootSection::Background => config.background = file.background(section)?,
            RootSection::Metrics => config.metrics = file.metrics(section)?,
            RootSection::ClientHistory => config.client_history = file.client_history(section)?,
            RootSection::QueryLog => config.query_log = file.query_log(section)?,
            RootSection::AsyncInsert => config.async_insert = file.async_insert(section)?,
            RootSection::Backups => config.backups = file.backups(section)?,
            RootSection::Cluster => config.cluster = file.cluster(section)?,
            RootSection::Logger => config.logger = file.logger(section)?,
        }
    }
    if let Some(connections) = parsed_connections {
        config.storage.layout.connections = connections;
    }
    config
        .storage
        .layout
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    config
        .client_history
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    config
        .query_log
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    config
        .async_insert
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    config
        .backups
        .validate(&config.storage.layout)
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    Ok(config)
}

/** A parsed configuration file: its path for errors and relative paths, its tree, and env lookup. */
struct File<'a, 'input> {
    path: &'a Path,
    document: &'a Document<'input>,
    env: &'a dyn Fn(&str) -> Option<String>,
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate `<limits>` and build its [`LimitsConfig`]. */
    fn limits(&self, section: Node<'a, 'input>) -> CliResult<LimitsConfig> {
        self.no_attributes(section)?;
        let mut config = LimitsConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "max_server_memory" | "max_sort_memory" | "max_group_by_memory" => {
                    let bytes = parse_size_or_zero(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!("<{key}> must be a byte count, not \"{value}\""),
                        )
                    })?;
                    match key {
                        "max_server_memory" => config.max_server_memory = bytes,
                        "max_sort_memory" => config.max_sort_memory = bytes,
                        _ => config.max_group_by_memory = bytes,
                    }
                }
                "max_clients" => {
                    config.max_clients =
                        parse_count(value)
                            .filter(|count| *count > 0)
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<max_clients> must be a positive integer, not \"{value}\""
                                    ),
                                )
                            })?;
                }
                "max_running_queries" => {
                    config.max_running_queries = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_running_queries> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "io_threads" => {
                    config.io_threads = parse_count(value)
                        .filter(|&n| n <= 4096)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<io_threads> must be an integer between 0 and 4096, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "query_workers" => {
                    config.query_workers = parse_count(value)
                        .filter(|&n| n <= 4096)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<query_workers> must be an integer between 0 and 4096, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_query_time_sec" => {
                    config.max_query_time_sec = parse_count(value)
                        .and_then(|seconds| u64::try_from(seconds).ok())
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_query_time_sec> must be a nonnegative integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "shutdown_drain_ms" => {
                    config.shutdown_drain_ms = parse_count(value)
                        .and_then(|ms| u64::try_from(ms).ok())
                        .filter(|&ms| ms <= 3_600_000)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<shutdown_drain_ms> must be an integer between 0 and 3600000, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "shutdown_handover_timeout_ms" => {
                    config.shutdown_handover_timeout_ms = parse_count(value)
                        .and_then(|ms| u64::try_from(ms).ok())
                        .filter(|&ms| ms <= 3_600_000)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<shutdown_handover_timeout_ms> must be an integer between 0 and 3600000, not \"{value}\""
                                ),
                            )
                        })?;
                }
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <limits>"))
                    );
                }
            }
        }
        Ok(config)
    }

    /** Validate `<cache>` and build its [`CacheConfig`]. */
    fn cache(&self, section: Node<'a, 'input>) -> CliResult<CacheConfig> {
        self.no_attributes(section)?;
        let mut config = CacheConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "part_cache_size" | "uncompressed_cache_size" => {
                    let parsed = parse_size_or_zero(value)
                        .and_then(|bytes| usize::try_from(bytes).ok())
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<{key}> must be a byte count fitting this platform, not \"{value}\""
                                ),
                            )
                        })?;
                    if key == "part_cache_size" {
                        config.part_cache_size = parsed;
                    } else {
                        config.uncompressed_cache_size = parsed;
                    }
                }
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <cache>"))
                    );
                }
            }
        }
        Ok(config)
    }

    /** Validate `<background>` and build its [`BackgroundConfig`]. */
    fn background(&self, section: Node<'a, 'input>) -> CliResult<BackgroundConfig> {
        self.no_attributes(section)?;
        let mut config = BackgroundConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "threads" | "tasks_per_thread" => {
                    let parsed =
                        parse_count(value)
                            .filter(|count| *count > 0)
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<{key}> must be a positive integer, not \"{value}\""
                                    ),
                                )
                            })?;
                    if key == "threads" {
                        config.threads = parsed;
                    } else {
                        config.tasks_per_thread = parsed;
                    }
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <background>"),
                    ));
                }
            }
        }
        if config
            .threads
            .checked_mul(config.tasks_per_thread)
            .is_none()
        {
            return Err(self.invalid(
                section,
                format_args!("<threads> multiplied by <tasks_per_thread> must fit this platform"),
            ));
        }
        Ok(config)
    }

    /** Validate `<metrics>` and build its [`MetricsConfig`]. */
    fn metrics(&self, section: Node<'a, 'input>) -> CliResult<MetricsConfig> {
        self.no_attributes(section)?;
        let mut config = MetricsConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            match key {
                "collect_connections" => {
                    let value = self.value(option)?;
                    config.collect_connections = parse_bool(self, option, value)?;
                }
                "prometheus" => {
                    config.prometheus = self.prometheus(option)?;
                }
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <metrics>"))
                    );
                }
            }
        }
        Ok(config)
    }

    /** Validate `<prometheus>` nested inside `<metrics>` and build its [`PrometheusConfig`]. */
    fn prometheus(&self, section: Node<'a, 'input>) -> CliResult<PrometheusConfig> {
        self.no_attributes(section)?;
        let mut config = PrometheusConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "enabled" => config.enabled = parse_bool(self, option, value)?,
                "host" => config.host = value.to_owned(),
                "port" => config.port = parse_port(self, option, value)?,
                "path" => {
                    if !value.starts_with('/')
                        || value
                            .chars()
                            .any(|c| c.is_whitespace() || c == '?' || c == '#')
                    {
                        return Err(self.invalid(
                            option,
                            format_args!(
                                "<path> must start with '/' and must not contain whitespace, '?', or '#', not \"{value}\""
                            ),
                        ));
                    }
                    config.path = value.to_owned();
                }
                "require_auth" => config.require_auth = parse_bool(self, option, value)?,
                "include_tables" => config.include_tables = parse_bool(self, option, value)?,
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <prometheus>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Validate `<async_insert>` and build its [`coordinator::AsyncInsertConfig`]. */
    fn async_insert(&self, section: Node<'a, 'input>) -> CliResult<coordinator::AsyncInsertConfig> {
        self.no_attributes(section)?;
        let mut config = coordinator::AsyncInsertConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "enabled" => config.enabled = parse_bool(self, option, value)?,
                "wait_for_async_insert" => {
                    config.wait_for_async_insert = parse_bool(self, option, value)?;
                }
                "wait_for_async_insert_timeout_sec" => {
                    config.wait_for_async_insert_timeout_sec =
                        parse_u64(value).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<wait_for_async_insert_timeout_sec> must be a nonnegative integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_data_size" => {
                    config.max_data_size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_data_size> must be a positive byte count, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "busy_timeout_ms" => {
                    config.busy_timeout_ms = parse_u64(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<busy_timeout_ms> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "stale_timeout_ms" => {
                    config.stale_timeout_ms = parse_u64(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<stale_timeout_ms> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "max_queue_memory" => {
                    config.max_queue_memory = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_queue_memory> must be a positive byte count, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "max_concurrent_flushes" => {
                    config.max_concurrent_flushes = parse_count(value)
                        .filter(|&n| {
                            (1..=coordinator::MAX_ASYNC_INSERT_CONCURRENT_FLUSHES).contains(&n)
                        })
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_concurrent_flushes> must be an integer between 1 and {}, not \"{value}\"",
                                    coordinator::MAX_ASYNC_INSERT_CONCURRENT_FLUSHES
                                ),
                            )
                        })?;
                }
                "history_size" => {
                    config.history_size = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<history_size> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <async_insert>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Validate `<backups>` and build its [`coordinator::BackupsConfig`]. */
    fn backups(&self, section: Node<'a, 'input>) -> CliResult<coordinator::BackupsConfig> {
        self.no_attributes(section)?;
        let mut config = coordinator::BackupsConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(section)? {
            let key = option.tag_name().name();
            match key {
                "allowed_path" => {
                    let value = self.value(option)?;
                    if value.contains('\0') {
                        return Err(self.invalid(
                            option,
                            format_args!("<allowed_path> must not contain NUL bytes"),
                        ));
                    }
                    let path = PathBuf::from(value);
                    let resolved = if path.is_absolute() {
                        path
                    } else {
                        self.path.parent().unwrap_or(Path::new(".")).join(path)
                    };
                    if !config.allowed_paths.contains(&resolved) {
                        config.allowed_paths.push(resolved);
                    }
                }
                "allowed_disk" => {
                    let value = self.value(option)?;
                    if !config.allowed_disks.insert(value.to_owned()) {
                        return Err(self.invalid(
                            option,
                            format_args!("<allowed_disk> \"{value}\" is repeated"),
                        ));
                    }
                }
                "max_concurrent_jobs" => {
                    if !seen.insert(key) {
                        return Err(self.invalid(option, format_args!("<{key}> is repeated")));
                    }
                    let value = self.value(option)?;
                    config.max_concurrent_jobs = parse_count(value)
                        .filter(|&n| n >= 1)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_concurrent_jobs> must be a positive integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_concurrency" => {
                    if !seen.insert(key) {
                        return Err(self.invalid(option, format_args!("<{key}> is repeated")));
                    }
                    let value = self.value(option)?;
                    config.default_max_concurrency = parse_count(value)
                        .filter(|&n| (1..=coordinator_files::MAX_BACKUP_CONCURRENCY).contains(&n))
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_concurrency> must be an integer between 1 and {}, not \"{value}\"",
                                    coordinator_files::MAX_BACKUP_CONCURRENCY
                                ),
                            )
                        })?;
                }
                "max_bandwidth" => {
                    if !seen.insert(key) {
                        return Err(self.invalid(option, format_args!("<{key}> is repeated")));
                    }
                    let value = self.value(option)?;
                    config.default_max_bandwidth = parse_size_or_zero(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_bandwidth> must be a nonnegative byte rate, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "history_size" => {
                    if !seen.insert(key) {
                        return Err(self.invalid(option, format_args!("<{key}> is repeated")));
                    }
                    let value = self.value(option)?;
                    config.history_limit = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<history_size> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <backups>"))
                    );
                }
            }
        }
        Ok(config)
    }

    /**
     * The child elements of `parent`, after checking that nothing else but comments
     * and whitespace sits between them.
     *
     * # Errors
     *
     * `CONFIGURATION_ERROR` at the first piece of text that is not whitespace.
     */
    pub(super) fn elements(&self, parent: Node<'a, 'input>) -> CliResult<Vec<Node<'a, 'input>>> {
        let mut elements = Vec::new();
        for child in parent.children() {
            if child.is_element() {
                elements.push(child);
            } else if child.is_text() && child.text().is_some_and(|text| !text.trim().is_empty()) {
                return Err(
                    self.invalid(child, format_args!("unexpected text in <{}>", name(parent)))
                );
            }
        }
        Ok(elements)
    }

    /**
     * The trimmed text of the value element `option`. Comments inside it are skipped;
     * the parser has already decoded character references such as `&amp;`.
     *
     * # Errors
     *
     * `CONFIGURATION_ERROR` when `option` has attributes or child elements, or its
     * text is empty.
     */
    pub(super) fn value(&self, option: Node<'a, 'input>) -> CliResult<&'a str> {
        self.no_attributes(option)?;
        if let Some(child) = option.children().find(Node::is_element) {
            return Err(self.invalid(
                child,
                format_args!("<{}> must hold text, not <{}>", name(option), name(child)),
            ));
        }
        // A value is one text node unless a comment splits it; the split form is
        // refused rather than copied, since no option needs it.
        // `Node::text` also returns the text of a comment, so text nodes are picked
        // first.
        let mut texts = option
            .children()
            .filter(Node::is_text)
            .filter_map(|child| child.text())
            .filter(|text| !text.trim().is_empty());
        let (Some(value), None) = (texts.next(), texts.next()) else {
            return Err(self.invalid(
                option,
                format_args!("<{}> must hold one value", name(option)),
            ));
        };
        Ok(value.trim())
    }

    /**
     * Resolve the file path `value` of `option` against the directory of the
     * configuration file.
     *
     * # Errors
     *
     * `CONFIGURATION_ERROR` when `value` does not end in a file name (`logs/`,
     * `logs/.`, `..`, `/`).
     */
    pub(super) fn file_path(&self, option: Node<'a, 'input>, value: &str) -> CliResult<PathBuf> {
        let relative = Path::new(value);
        // The last segment is checked as written: `Path` drops a trailing `.`, so it
        // would read `logs/.` as the file `logs`.
        if matches!(value.rsplit('/').next(), Some("" | "." | "..")) {
            return Err(self.invalid(
                option,
                format_args!("<{}> must name a file, not \"{value}\"", name(option)),
            ));
        }
        // `path` is absolute (see `parse`), so it has a parent; `join` keeps an
        // absolute `value` as it is.
        Ok(self.path.parent().unwrap_or(Path::new("/")).join(relative))
    }

    /**
     * Read a trimmed non-empty shared secret from the path named by `<secret_file>`.
     *
     * Relative paths resolve against the directory of the configuration file.
     *
     * # Errors
     *
     * * `CONFIGURATION_ERROR` when the element value is not a valid file path or the
     *   file contains only whitespace.
     * * `IO_ERROR` when the file cannot be read or is not valid UTF-8.
     */
    pub(super) fn secret_file(&self, option: Node<'a, 'input>) -> CliResult<String> {
        let raw = self.value(option)?;
        let path = self.file_path(option, raw)?;
        let contents = std::fs::read_to_string(&path).map_err(|err| {
            Error::from(err).with_context(format!("cannot read secret file {}", path.display()))
        })?;
        let secret = contents.trim();
        if secret.is_empty() {
            return Err(self.invalid(
                option,
                format_args!("<secret_file> {} is empty", path.display()),
            ));
        }
        Ok(secret.to_owned())
    }

    /** `CONFIGURATION_ERROR` when `node` has an attribute. */
    pub(super) fn no_attributes(&self, node: Node<'a, 'input>) -> CliResult<()> {
        match node.attributes().next() {
            Some(attribute) => Err(self.invalid(
                node,
                format_args!(
                    "<{}> takes no attributes, not {}",
                    name(node),
                    attribute.name()
                ),
            )),
            None => Ok(()),
        }
    }

    /** `CONFIGURATION_ERROR` `invalid <path>: <message> at L:C`, at the start of `node`. */
    pub(super) fn invalid(&self, node: Node<'a, 'input>, message: fmt::Arguments<'_>) -> Error {
        let position = self.document.text_pos_at(node.range().start);
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid {}: {message} at {position}", self.path.display()),
        )
    }
}

/** The local name of an element, as written without its namespace prefix. */
pub(super) fn name<'a>(node: Node<'a, '_>) -> &'a str {
    node.tag_name().name()
}

/** Parse a strict lowercase boolean (`true` or `false`). */
fn parse_bool(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(file.invalid(
            option,
            format_args!("<{}> must be true or false, not \"{value}\"", name(option)),
        )),
    }
}

/** Parse a TCP listener port (`0..=65535`). */
fn parse_port(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<u16> {
    parse_count(value)
        .and_then(|port| u16::try_from(port).ok())
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!("<port> must be an integer from 0 to 65535, not \"{value}\""),
            )
        })
}

/**
 * Parse a `<size>` value: decimal digits and an optional unit, with no space
 * between. `B` or no unit means bytes; `K`/`KB`/`KiB`, `M`/`MB`/`MiB`, and
 * `G`/`GB`/`GiB` all mean powers of 1024. Units ignore case.
 *
 * # Returns
 *
 * The byte count, or `None` when the value is malformed, zero, or not below 2^64.
 *
 * # Examples
 *
 * ```text
 * parse_size("1000M")  // Some(1_048_576_000)
 * parse_size("4kib")   // Some(4096)
 * parse_size("0")      // None
 * parse_size("10 M")   // None
 * ```
 */
pub(super) fn parse_size(value: &str) -> Option<u64> {
    parse_size_or_zero(value).filter(|bytes| *bytes > 0)
}

/** [`parse_size`], also accepting zero with any supported unit. */
fn parse_size_or_zero(value: &str) -> Option<u64> {
    /** Each unit, lowercase, with the power of two it multiplies by. */
    const UNITS: [(&str, u32); 11] = [
        ("", 0),
        ("b", 0),
        ("k", 10),
        ("kb", 10),
        ("kib", 10),
        ("m", 20),
        ("mb", 20),
        ("mib", 20),
        ("g", 30),
        ("gb", 30),
        ("gib", 30),
    ];
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = value.split_at(digits);
    let (_, shift) = UNITS
        .iter()
        .find(|(name, _)| unit.eq_ignore_ascii_case(name))?;
    // `parse` refuses the empty string, so a unit without digits is refused here.
    number.parse::<u64>().ok()?.checked_mul(1 << shift)
}

/**
 * Parse a `<count>` value: decimal digits only (`str::parse` would also take a
 * leading `+`), fitting in `usize`.
 */
pub(super) fn parse_count(value: &str) -> Option<usize> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

/** Parse a nonnegative 64-bit decimal integer (digits only). */
fn parse_u64(value: &str) -> Option<u64> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

#[cfg(test)]
pub(super) mod tests {
    use super::http::PlaygroundConfig;
    use super::*;
    use crate::log::Level;

    const PATH: &str = "/etc/coordinator/config.xml";

    /**
     * The opener of an XML comment. It is built with `concat!` because the workspace
     * seams forbid the literal opener in `.rs` files (see `no_injected_markers_or_backup_files`
     * in `crates/coordinator/tests/seams.rs`).
     */
    const COMMENT: &str = concat!("<!", "--");

    /** Parse `text` as if it were the file at [`PATH`]. */
    pub(super) fn parse_text(text: &str) -> CliResult<Config> {
        parse(text, Path::new(PATH))
    }

    /** Parse `text` as if it were at [`PATH`] with a deterministic environment lookup. */
    pub(super) fn parse_text_with_env(
        text: &str,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> CliResult<Config> {
        parse_with_env(text, Path::new(PATH), env)
    }

    /** Parse `text` as if it were at `path` with a deterministic environment lookup. */
    pub(super) fn parse_file_with_env(
        text: &str,
        path: &Path,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> CliResult<Config> {
        parse_with_env(text, path, env)
    }

    /** Parse `<coordinator><logger>{options}</logger></coordinator>`. */
    fn logger(options: &str) -> CliResult<LoggerConfig> {
        parse_text(&format!(
            "<coordinator><logger>{options}</logger></coordinator>"
        ))
        .map(|config| config.logger)
    }

    /** The message of the error `logger(options)` fails with. */
    fn logger_error(options: &str) -> String {
        let error = logger(options).expect_err(options);
        assert_eq!(
            error.error_code(),
            ErrorCode::ConfigurationError,
            "{options}: {error}"
        );
        error.message().to_owned()
    }

    #[test]
    fn the_sample_configuration_parses() {
        let config = parse_text(crate::init::SAMPLE_CONFIG).unwrap();
        assert_eq!(
            config,
            Config {
                storage: StorageSection::default(),
                native: NativeConfig {
                    host: "127.0.0.1".into(),
                    port: 24700,
                    max_message_size: 16 << 20,
                    tls: TlsConfig::default(),
                },
                http: HttpConfig {
                    enabled: true,
                    host: "127.0.0.1".into(),
                    port: 24702,
                    playground: PlaygroundConfig {
                        enabled: true,
                        max_upload_size: 1 << 30,
                    },
                    sessions: HttpSessionsConfig::default(),
                },
                security: SecurityConfig::default(),
                limits: LimitsConfig {
                    max_server_memory: 0,
                    max_clients: 4096,
                    max_running_queries: 0,
                    max_query_time_sec: 0,
                    max_sort_memory: 0,
                    max_group_by_memory: 0,
                    io_threads: 0,
                    query_workers: 0,
                    shutdown_drain_ms: 0,
                    shutdown_handover_timeout_ms: 5_000,
                },
                cache: CacheConfig {
                    part_cache_size: 64 << 20,
                    uncompressed_cache_size: 0,
                },
                background: BackgroundConfig {
                    threads: 16,
                    tasks_per_thread: 2,
                },
                metrics: MetricsConfig {
                    collect_connections: true,
                    prometheus: PrometheusConfig::default(),
                },
                client_history: coordinator::ClientHistoryConfig::default(),
                query_log: coordinator::QueryLogConfig::default(),
                async_insert: coordinator::AsyncInsertConfig::default(),
                backups: coordinator::BackupsConfig::default(),
                cluster: ClusterConfig::default(),
                logger: LoggerConfig {
                    level: Some(Level::Debug),
                    console_level: None,
                    format: crate::log::LogFormat::Text,
                    log: Some("/etc/coordinator/logs/coordinator-server.log".into()),
                    errorlog: Some("/etc/coordinator/logs/coordinator-server.err.log".into()),
                    size: 1000 << 20,
                    count: 10,
                },
            }
        );
    }

    #[test]
    fn missing_elements_keep_their_defaults() {
        assert_eq!(parse_text("<coordinator/>").unwrap(), Config::default());
        assert!(Config::default().metrics.collect_connections);
        assert_eq!(logger("").unwrap(), LoggerConfig::default());
        let defaults = LoggerConfig::default();
        assert_eq!(defaults.level, Some(Level::Debug));
        assert_eq!(defaults.console_level, None);
        assert_eq!(defaults.effective_console_level(), Some(Level::Debug));
        assert_eq!(defaults.format, crate::log::LogFormat::Text);
        assert_eq!((defaults.log, defaults.errorlog), (None, None));
        assert_eq!((defaults.size, defaults.count), (100 * 1024 * 1024, 1));
    }

    #[test]
    fn sectioned_server_options_take_validated_values() {
        let config = parse_text(
            "<coordinator>\
               <native><host>::1</host><port>0</port><max_message_size>1K</max_message_size></native>\
               <background><threads>3</threads><tasks_per_thread>4</tasks_per_thread></background>\
               <cache><part_cache_size>0</part_cache_size><uncompressed_cache_size>2M</uncompressed_cache_size></cache>\
               <limits>\
                 <max_server_memory>1K</max_server_memory>\
                 <max_running_queries>2</max_running_queries>\
                 <max_clients>3</max_clients>\
                 <max_query_time_sec>4</max_query_time_sec>\
                 <max_sort_memory>5</max_sort_memory>\
                 <max_group_by_memory>6</max_group_by_memory>\
                 <shutdown_drain_ms>2500</shutdown_drain_ms>\
                 <shutdown_handover_timeout_ms>7500</shutdown_handover_timeout_ms>\
               </limits>\
               <cluster>\
                 <consensus>\
                   <auto_finalize_upgrade>true</auto_finalize_upgrade>\
                 </consensus>\
               </cluster>\
               <metrics><collect_connections>false</collect_connections></metrics>\
               <security>\
                 <audit_log>logs/audit.jsonl</audit_log>\
                 <audit_log_size>64M</audit_log_size>\
                 <audit_log_count>5</audit_log_count>\
               </security>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(config.native.host, "::1");
        assert_eq!(config.native.port, 0);
        assert_eq!(config.native.max_message_size, MIN_MESSAGE_SIZE);
        assert_eq!(config.background.threads, 3);
        assert_eq!(config.background.tasks_per_thread, 4);
        assert_eq!(config.cache.part_cache_size, 0);
        assert_eq!(config.cache.uncompressed_cache_size, 2 << 20);
        assert_eq!(config.limits.max_server_memory, 1024);
        assert_eq!(config.limits.max_running_queries, 2);
        assert_eq!(config.limits.max_clients, 3);
        assert_eq!(config.limits.max_query_time_sec, 4);
        assert_eq!(config.limits.max_sort_memory, 5);
        assert_eq!(config.limits.max_group_by_memory, 6);
        assert_eq!(config.limits.shutdown_drain_ms, 2500);
        assert_eq!(config.limits.shutdown_handover_timeout_ms, 7500);
        assert!(config.cluster.consensus.auto_finalize_upgrade);
        assert!(!config.metrics.collect_connections);
        assert_eq!(
            config.security,
            SecurityConfig {
                audit_log: Some("/etc/coordinator/logs/audit.jsonl".into()),
                audit_log_size: 64 << 20,
                audit_log_count: 5,
            }
        );

        for (body, expected) in [
            (
                "<security><audit_log_size>0</audit_log_size></security>",
                "<audit_log_size> must be",
            ),
            (
                "<security><audit_log_size>12X</audit_log_size></security>",
                "<audit_log_size> must be",
            ),
            (
                "<security><audit_log_count>-1</audit_log_count></security>",
                "<audit_log_count> must be",
            ),
            (
                "<security><audit_log_size>10M</audit_log_size><audit_log_size>20M</audit_log_size></security>",
                "<audit_log_size> is repeated",
            ),
            ("<native><port>65536</port></native>", "<port> must be"),
            (
                "<limits><max_clients>0</max_clients></limits>",
                "<max_clients> must be",
            ),
            (
                "<metrics><collect_connections>1</collect_connections></metrics>",
                "<collect_connections> must be true or false",
            ),
            (
                "<limits><max_query_time_sec>-1</max_query_time_sec></limits>",
                "<max_query_time_sec> must be",
            ),
            (
                "<background><threads>0</threads></background>",
                "<threads> must be",
            ),
            (
                "<background><tasks_per_thread>0</tasks_per_thread></background>",
                "<tasks_per_thread> must be",
            ),
            (
                "<cache><part_cache_size>-1</part_cache_size></cache>",
                "<part_cache_size> must be",
            ),
            (
                "<native><max_message_size>1023</max_message_size></native>",
                "<max_message_size> must be",
            ),
            (
                "<native><max_message_size>4294967296</max_message_size></native>",
                "<max_message_size> must be",
            ),
            (
                "<native><tls><enabled>true</enabled></tls></native>",
                "enabled <tls> requires <certificate> and <private_key>",
            ),
        ] {
            let error = parse_text(&format!("<coordinator>{body}</coordinator>")).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(expected), "{error}");
        }

        let upper = parse_text(
            "<coordinator>\
               <native><port>65535</port><max_message_size>4294967295</max_message_size></native>\
               <cache><part_cache_size>0K</part_cache_size></cache>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(upper.native.port, u16::MAX);
        assert_eq!(upper.cache.part_cache_size, 0);
        assert_eq!(upper.native.max_message_size, u32::MAX);

        let error = parse_text(
            "<coordinator><native><host>first</host><host>second</host></native></coordinator>",
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(error.message().contains("<host> is repeated"), "{error}");

        let error = parse_text(
            "<coordinator><metrics><collect_connections>true</collect_connections>\
             <collect_connections>false</collect_connections></metrics></coordinator>",
        )
        .unwrap_err();
        assert!(
            error
                .message()
                .contains("<collect_connections> is repeated"),
            "{error}"
        );

        let overflow = format!(
            "<coordinator><background><threads>{}</threads>\
             <tasks_per_thread>2</tasks_per_thread></background></coordinator>",
            usize::MAX
        );
        let error = parse_text(&overflow).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(
            error.message().contains("must fit this platform"),
            "{error}"
        );
    }

    #[test]
    fn http_options_take_validated_values() {
        let config = parse_text(
            "<coordinator><http><enabled>false</enabled><host>::1</host><port>0</port>\
             <playground><enabled>false</enabled><max_upload_size>2G</max_upload_size></playground>\
             </http></coordinator>",
        )
        .unwrap();
        assert_eq!(
            config.http,
            HttpConfig {
                enabled: false,
                host: "::1".into(),
                port: 0,
                playground: PlaygroundConfig {
                    enabled: false,
                    max_upload_size: 2 << 30,
                },
                sessions: HttpSessionsConfig::default(),
            }
        );
        let sessions_config = parse(
            "<coordinator><http><sessions>\
             <default_timeout>30</default_timeout>\
             <max_timeout>600</max_timeout>\
             <max_sessions>256</max_sessions>\
             </sessions></http></coordinator>",
            Path::new("config.xml"),
        )
        .unwrap();
        assert_eq!(
            sessions_config.http.sessions,
            HttpSessionsConfig {
                default_timeout: 30,
                max_timeout: 600,
                max_sessions: 256,
            }
        );
        for (options, expected) in [
            ("<enabled>1</enabled>", "<enabled> must be true or false"),
            (
                "<sessions><default_timeout>0</default_timeout></sessions>",
                "<default_timeout> must be a positive number of seconds",
            ),
            (
                "<sessions><default_timeout>120</default_timeout><max_timeout>60</max_timeout></sessions>",
                "cannot exceed <max_timeout>",
            ),
            (
                "<sessions><max_sessions>0</max_sessions></sessions>",
                "<max_sessions> must be a positive integer",
            ),
            (
                "<playground><enabled>1</enabled></playground>",
                "<enabled> must be true or false",
            ),
            (
                "<playground><max_upload_size>0</max_upload_size></playground>",
                "<max_upload_size> must be a positive byte count",
            ),
            ("<port>65536</port>", "<port> must be an integer"),
            (
                "<host>first</host><host>second</host>",
                "<host> is repeated",
            ),
            (
                "<unknown>1</unknown>",
                "unknown setting <unknown> in <http>",
            ),
            (
                "<audit_log>audit.jsonl</audit_log>",
                "unknown setting <audit_log> in <http>",
            ),
        ] {
            let error = parse_text(&format!(
                "<coordinator><http>{options}</http></coordinator>"
            ))
            .unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(expected), "{error}");
        }
        let error = parse_text("<coordinator><http/><http/></coordinator>").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(error.message().contains("<http> is repeated"), "{error}");
    }

    #[test]
    fn levels_are_the_documented_names() {
        for (name, level) in [
            ("none", None),
            ("fatal", Some(Level::Fatal)),
            ("error", Some(Level::Error)),
            ("warning", Some(Level::Warning)),
            ("information", Some(Level::Information)),
            ("debug", Some(Level::Debug)),
        ] {
            assert_eq!(
                logger(&format!("<level> {name}\n</level>")).unwrap().level,
                level,
                "{name}"
            );
        }
        for bad in ["Debug", "trace", "info", "fatal error"] {
            let message = logger_error(&format!("<level>{bad}</level>"));
            assert!(
                message.contains("<level> must be none, fatal, "),
                "{message}"
            );
            assert!(
                message.ends_with(&format!("not \"{bad}\" at 1:22")),
                "{message}"
            );
        }
    }

    #[test]
    fn console_levels_override_level_when_specified() {
        for (name, level) in [
            ("none", None),
            ("fatal", Some(Level::Fatal)),
            ("error", Some(Level::Error)),
            ("warning", Some(Level::Warning)),
            ("information", Some(Level::Information)),
            ("debug", Some(Level::Debug)),
        ] {
            let parsed = logger(&format!(
                "<level>information</level><console_level> {name}\n</console_level>"
            ))
            .unwrap();
            assert_eq!(parsed.level, Some(Level::Information));
            assert_eq!(parsed.console_level, Some(level), "{name}");
            assert_eq!(parsed.effective_console_level(), level, "{name}");
        }
        // Omitting `<console_level>` inherits `<level>`, including `none`.
        assert_eq!(
            logger("<level>warning</level>")
                .unwrap()
                .effective_console_level(),
            Some(Level::Warning)
        );
        assert_eq!(
            logger("<level>none</level>")
                .unwrap()
                .effective_console_level(),
            None
        );
        for bad in ["Debug", "trace", "info"] {
            let message = logger_error(&format!("<console_level>{bad}</console_level>"));
            assert!(
                message.contains("<console_level> must be none, fatal, "),
                "{message}"
            );
            assert!(
                message.ends_with(&format!("not \"{bad}\" at 1:22")),
                "{message}"
            );
        }
    }

    #[test]
    fn log_formats_are_text_or_json() {
        assert_eq!(
            logger("<format> text </format>").unwrap().format,
            crate::log::LogFormat::Text
        );
        assert_eq!(
            logger("<format>\njson\n</format>").unwrap().format,
            crate::log::LogFormat::Json
        );
        for bad in ["JSON", "Text", "jsonl", "logfmt", ""] {
            let message = logger_error(&format!("<format>{bad}</format>"));
            if bad.is_empty() {
                assert!(
                    message.contains("<format> must hold one value"),
                    "{message}"
                );
            } else {
                assert!(
                    message.contains("<format> must be text or json"),
                    "{message}"
                );
                assert!(
                    message.ends_with(&format!("not \"{bad}\" at 1:22")),
                    "{message}"
                );
            }
        }
    }

    #[test]
    fn sizes_use_binary_units_in_any_case() {
        for (text, bytes) in [
            ("1", 1),
            ("512B", 512),
            ("512b", 512),
            ("1K", 1024),
            ("1kb", 1024),
            ("1KiB", 1024),
            ("1000M", 1_048_576_000),
            ("2mb", 2 << 20),
            ("3MIB", 3 << 20),
            ("1G", 1 << 30),
            ("1Gb", 1 << 30),
            ("1gIb", 1 << 30),
            ("0010K", 10 << 10),
            ("18446744073709551615", u64::MAX),
            ("17179869183G", 17_179_869_183 << 30),
        ] {
            assert_eq!(parse_size(text), Some(bytes), "{text}");
        }
        for text in [
            "",
            "0",
            "0K",
            "K",
            "1T",
            "1KK",
            "10 M",
            "-1",
            "+1",
            "1.5M",
            "18446744073709551616",
            "17179869184G",
        ] {
            assert_eq!(parse_size(text), None, "{text}");
        }
        let message = logger_error("<size>0</size>");
        assert!(
            message.starts_with("invalid /etc/coordinator/config.xml: <size> must be a positive"),
            "{message}"
        );
        assert!(message.ends_with("not \"0\" at 1:22"), "{message}");
    }

    #[test]
    fn counts_are_nonnegative_integers() {
        assert_eq!(logger("<count>0</count>").unwrap().count, 0);
        assert_eq!(logger("<count>10</count>").unwrap().count, 10);
        assert_eq!(
            logger(&format!("<count>{}</count>", usize::MAX))
                .unwrap()
                .count,
            usize::MAX
        );
        for bad in ["-1", "+1", "1.0", "ten", "18446744073709551616"] {
            let message = logger_error(&format!("<count>{bad}</count>"));
            assert!(
                message.contains("<count> must be an integer from 0 to "),
                "{message}"
            );
        }
    }

    #[test]
    fn paths_start_in_the_directory_of_the_file() {
        let config =
            logger("<log>logs/server.log</log><errorlog>/var/log/errors.log</errorlog>").unwrap();
        assert_eq!(config.log, Some("/etc/coordinator/logs/server.log".into()));
        assert_eq!(config.errorlog, Some("/var/log/errors.log".into()));
        for bad in ["logs/", "logs/.", ".", "..", "/", "a/.."] {
            let message = logger_error(&format!("<log>{bad}</log>"));
            assert!(
                message.contains(&format!("<log> must name a file, not \"{bad}\"")),
                "{message}"
            );
        }
    }

    #[test]
    fn values_are_trimmed_and_may_carry_comments() {
        let options = format!(
            "<size>\n  {COMMENT} one kibibyte -->\n  1K\n</size><count>{COMMENT} none -->0</count>"
        );
        let config = logger(&options).unwrap();
        assert_eq!((config.size, config.count), (1024, 0));
        // Character references are decoded.
        assert_eq!(
            logger("<log>a&amp;b.log</log>").unwrap().log,
            Some("/etc/coordinator/a&b.log".into())
        );
    }

    #[test]
    fn the_structure_is_checked() {
        let split = format!("<size>1{COMMENT} split -->K</size>");
        for (options, expected) in [
            (
                "<level>debug</level><level>error</level>",
                "<level> is repeated at 1:42",
            ),
            (
                "<console_level>error</console_level><console_level>debug</console_level>",
                "<console_level> is repeated at 1:58",
            ),
            (
                "<format>text</format><format>json</format>",
                "<format> is repeated at 1:43",
            ),
            (
                "<sise>1K</sise>",
                "unknown option <sise> in <logger> at 1:22",
            ),
            (
                "<size unit=\"K\">1</size>",
                "<size> takes no attributes, not unit at 1:22",
            ),
            (
                "<size><n>1</n></size>",
                "<size> must hold text, not <n> at 1:28",
            ),
            ("<size></size>", "<size> must hold one value at 1:22"),
            (split.as_str(), "<size> must hold one value at 1:22"),
            ("stray<size>1</size>", "unexpected text in <logger> at 1:22"),
        ] {
            let message = logger_error(options);
            assert_eq!(message, format!("invalid {PATH}: {expected}"), "{options}");
        }
        for (text, expected) in [
            (
                "<server/>",
                "the root element must be <coordinator>, not <server> at 1:1",
            ),
            (
                "<coordinator><logger/><logger/></coordinator>",
                "<logger> is repeated at 1:23",
            ),
            (
                "<coordinator><https/></coordinator>",
                "unknown element <https> in <coordinator> at 1:14",
            ),
            (
                "<coordinator id=\"1\"/>",
                "<coordinator> takes no attributes, not id at 1:1",
            ),
        ] {
            let error = parse_text(text).unwrap_err();
            assert_eq!(
                error.message(),
                format!("invalid {PATH}: {expected}"),
                "{text}"
            );
        }
    }

    #[test]
    fn old_flat_and_legacy_option_names_are_rejected() {
        for old in [
            "path",
            "data_dir",
            "host",
            "port",
            "tls",
            "audit_log",
            "storage_configuration",
            "nodes",
            "background_threads",
            "background_tasks_per_thread",
            "part_cache_bytes",
            "uncompressed_cache_bytes",
            "max_message_size",
            "max_server_memory",
            "max_running_queries",
            "max_clients",
            "collect_connection_metrics",
            "max_query_time",
            "max_sort_memory",
            "max_group_by_memory",
        ] {
            let text = format!("<coordinator><{old}>1</{old}></coordinator>");
            let error = parse_text(&text).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(&format!("<{old}>")), "{error}");
        }
    }

    #[test]
    fn malformed_xml_names_the_position() {
        let text = "<coordinator>\n  <logger>\n    <log>a.log</lo\n  </logger>\n</coordinator>";
        let error = parse_text(text).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(
            error
                .message()
                .starts_with(&format!("cannot parse {PATH}: ")),
            "{error}"
        );
        // `</lo` is followed by a line break and then `<`, where `>` must be.
        assert!(
            error.message().ends_with("expected '>' not '<' at 4:3"),
            "{error}"
        );
        // No DTD, so no entity can expand.
        let error = parse_text("<!DOCTYPE c [<!ENTITY x \"y\">]><coordinator/>").unwrap_err();
        assert!(
            error
                .message()
                .starts_with(&format!("cannot parse {PATH}: ")),
            "{error}"
        );
    }

    #[test]
    fn a_missing_file_is_an_io_error() {
        let error = load(Path::new("/nonexistent/coordinator/config.xml")).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
        assert!(
            error
                .message()
                .starts_with("cannot read /nonexistent/coordinator/config.xml: "),
            "{error}"
        );
    }

    #[test]
    fn client_history_section_parses_and_validates() {
        let config = parse_text(
            "<coordinator>\
               <client_history>\
                 <enabled>false</enabled>\
                 <flush_interval_ms>250</flush_interval_ms>\
                 <flush_batch_size>64</flush_batch_size>\
                 <ttl_days>7</ttl_days>\
                 <max_entries_per_user>500</max_entries_per_user>\
               </client_history>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(
            config.client_history,
            coordinator::ClientHistoryConfig {
                enabled: false,
                flush_interval_ms: 250,
                flush_batch_size: 64,
                ttl_days: 7,
                max_entries_per_user: 500,
            }
        );

        let err = parse_text(
            "<coordinator><client_history><flush_interval_ms>10</flush_interval_ms></client_history></coordinator>",
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);

        let err = parse_text(
            "<coordinator><client_history><flush_batch_size>0</flush_batch_size></client_history></coordinator>",
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
    }

    #[test]
    fn query_log_section_parses_and_validates() {
        let defaults = parse_text("<coordinator><query_log/></coordinator>").unwrap();
        assert_eq!(defaults.query_log, coordinator::QueryLogConfig::default());

        let config = parse_text(
            "<coordinator>\
               <query_log>\
                 <enabled>false</enabled>\
                 <flush_interval_ms>250</flush_interval_ms>\
                 <flush_batch_size>512</flush_batch_size>\
                 <max_buffer_rows>4096</max_buffer_rows>\
                 <ttl_days>7</ttl_days>\
                 <min_duration_ms>50</min_duration_ms>\
                 <log_internal_queries>true</log_internal_queries>\
                 <max_query_text_bytes>8192</max_query_text_bytes>\
               </query_log>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(
            config.query_log,
            coordinator::QueryLogConfig {
                enabled: false,
                flush_interval_ms: 250,
                flush_batch_size: 512,
                max_buffer_rows: 4096,
                ttl_days: 7,
                min_duration_ms: 50,
                log_internal_queries: true,
                max_query_text_bytes: 8192,
            }
        );

        let unlimited = parse_text(
            "<coordinator><query_log><ttl_days>0</ttl_days><max_query_text_bytes>0</max_query_text_bytes></query_log></coordinator>",
        )
        .unwrap();
        assert_eq!(unlimited.query_log.ttl_days, 0);
        assert_eq!(unlimited.query_log.max_query_text_bytes, 0);

        for bad in [
            "<coordinator><query_log><flush_interval_ms>10</flush_interval_ms></query_log></coordinator>",
            "<coordinator><query_log><flush_batch_size>0</flush_batch_size></query_log></coordinator>",
            "<coordinator><query_log><max_buffer_rows>0</max_buffer_rows></query_log></coordinator>",
            "<coordinator><query_log><unknown_option>1</unknown_option></query_log></coordinator>",
            "<coordinator><query_log><enabled>true</enabled><enabled>false</enabled></query_log></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }

    #[test]
    fn async_insert_section_parses_and_validates() {
        // Empty <async_insert/> keeps all defaults.
        let defaults = parse_text("<coordinator><async_insert/></coordinator>").unwrap();
        assert_eq!(
            defaults.async_insert,
            coordinator::AsyncInsertConfig::default()
        );

        // Typical size suffixes (10M, 256M) and history_size = 0 are accepted.
        let suffixes = parse_text(
            "<coordinator>\
               <async_insert>\
                 <max_data_size>10M</max_data_size>\
                 <max_queue_memory>256M</max_queue_memory>\
                 <history_size>0</history_size>\
               </async_insert>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(suffixes.async_insert.max_data_size, 10 << 20);
        assert_eq!(suffixes.async_insert.max_queue_memory, 256 << 20);
        assert_eq!(suffixes.async_insert.history_size, 0);

        let config = parse_text(
            "<coordinator>\
               <async_insert>\
                 <enabled>true</enabled>\
                 <wait_for_async_insert>false</wait_for_async_insert>\
                 <wait_for_async_insert_timeout_sec>30</wait_for_async_insert_timeout_sec>\
                 <max_data_size>4M</max_data_size>\
                 <busy_timeout_ms>150</busy_timeout_ms>\
                 <stale_timeout_ms>50</stale_timeout_ms>\
                 <max_queue_memory>64M</max_queue_memory>\
                 <max_concurrent_flushes>8</max_concurrent_flushes>\
                 <history_size>256</history_size>\
               </async_insert>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(
            config.async_insert,
            coordinator::AsyncInsertConfig {
                enabled: true,
                wait_for_async_insert: false,
                wait_for_async_insert_timeout_sec: 30,
                max_data_size: 4 << 20,
                busy_timeout_ms: 150,
                stale_timeout_ms: 50,
                max_queue_memory: 64 << 20,
                max_concurrent_flushes: 8,
                history_size: 256,
            }
        );

        for (body, expected) in [
            (
                "<async_insert><max_data_size>32M</max_data_size><max_queue_memory>16M</max_queue_memory></async_insert>",
                "max_queue_memory",
            ),
            (
                "<async_insert><max_data_size>0</max_data_size></async_insert>",
                "<max_data_size> must be a positive byte count",
            ),
            (
                "<async_insert><max_queue_memory>0</max_queue_memory></async_insert>",
                "<max_queue_memory> must be a positive byte count",
            ),
            (
                "<async_insert><max_concurrent_flushes>0</max_concurrent_flushes></async_insert>",
                "<max_concurrent_flushes> must be an integer between 1 and 64",
            ),
            (
                "<async_insert><max_concurrent_flushes>65</max_concurrent_flushes></async_insert>",
                "<max_concurrent_flushes> must be an integer between 1 and 64",
            ),
            (
                "<async_insert><wait_for_async_insert_timeout_sec>-1</wait_for_async_insert_timeout_sec></async_insert>",
                "<wait_for_async_insert_timeout_sec> must be a nonnegative integer",
            ),
            (
                "<async_insert><busy_timeout_ms>-10</busy_timeout_ms></async_insert>",
                "<busy_timeout_ms> must be a nonnegative integer",
            ),
            (
                "<async_insert><stale_timeout_ms>-5</stale_timeout_ms></async_insert>",
                "<stale_timeout_ms> must be a nonnegative integer",
            ),
            (
                "<async_insert><history_size>-1</history_size></async_insert>",
                "<history_size> must be a nonnegative integer",
            ),
            (
                "<async_insert><enabled>1</enabled></async_insert>",
                "<enabled> must be true or false",
            ),
            (
                "<async_insert><unknown>1</unknown></async_insert>",
                "unknown setting <unknown> in <async_insert>",
            ),
            (
                "<async_insert><enabled>true</enabled><enabled>false</enabled></async_insert>",
                "<enabled> is repeated",
            ),
            (
                "<async_insert/><async_insert/>",
                "<async_insert> is repeated",
            ),
        ] {
            let err = parse_text(&format!("<coordinator>{body}</coordinator>")).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{body}");
            assert!(err.message().contains(expected), "{body}: {err}");
        }
    }

    #[test]
    fn prometheus_section_parses_defaults_custom_values_and_rejects_invalid() {
        let defaults =
            parse_text("<coordinator><metrics><prometheus/></metrics></coordinator>").unwrap();
        assert_eq!(
            defaults.metrics.prometheus,
            PrometheusConfig {
                enabled: false,
                host: "127.0.0.1".into(),
                port: 24703,
                path: "/metrics".into(),
                require_auth: false,
                include_tables: false,
            }
        );

        let custom = parse_text(
            "<coordinator>\
               <metrics>\
                 <collect_connections>false</collect_connections>\
                 <prometheus>\
                   <enabled>true</enabled>\
                   <host>0.0.0.0</host>\
                   <port>0</port>\
                   <path>/custom/prom</path>\
                   <require_auth>true</require_auth>\
                   <include_tables>true</include_tables>\
                 </prometheus>\
               </metrics>\
             </coordinator>",
        )
        .unwrap();
        assert!(!custom.metrics.collect_connections);
        assert_eq!(
            custom.metrics.prometheus,
            PrometheusConfig {
                enabled: true,
                host: "0.0.0.0".into(),
                port: 0,
                path: "/custom/prom".into(),
                require_auth: true,
                include_tables: true,
            }
        );

        for (body, expected) in [
            (
                "<metrics><prometheus><path>metrics</path></prometheus></metrics>",
                "<path> must start with '/'",
            ),
            (
                "<metrics><prometheus><path>/metrics?foo=1</path></prometheus></metrics>",
                "<path> must start with '/'",
            ),
            (
                "<metrics><prometheus><path>/metrics#frag</path></prometheus></metrics>",
                "<path> must start with '/'",
            ),
            (
                "<metrics><prometheus><path>/my metrics</path></prometheus></metrics>",
                "<path> must start with '/'",
            ),
            (
                "<metrics><prometheus><port>65536</port></prometheus></metrics>",
                "<port> must be an integer",
            ),
            (
                "<metrics><prometheus><host></host></prometheus></metrics>",
                "<host> must hold one value",
            ),
            (
                "<metrics><prometheus><enabled>yes</enabled></prometheus></metrics>",
                "<enabled> must be true or false",
            ),
            (
                "<metrics><prometheus><require_auth>1</require_auth></prometheus></metrics>",
                "<require_auth> must be true or false",
            ),
            (
                "<metrics><prometheus><include_tables>0</include_tables></prometheus></metrics>",
                "<include_tables> must be true or false",
            ),
            (
                "<metrics><prometheus><unknown>1</unknown></prometheus></metrics>",
                "unknown setting <unknown> in <prometheus>",
            ),
            (
                "<metrics><prometheus><port>9100</port><port>9101</port></prometheus></metrics>",
                "<port> is repeated",
            ),
            (
                "<metrics><prometheus/><prometheus/></metrics>",
                "<prometheus> is repeated",
            ),
            (
                "<metrics><prometheus id=\"1\"/></metrics>",
                "<prometheus> takes no attributes",
            ),
            (
                "<metrics><prometheus><path attr=\"x\">/metrics</path></prometheus></metrics>",
                "<path> takes no attributes",
            ),
        ] {
            let err = parse_text(&format!("<coordinator>{body}</coordinator>")).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{body}");
            assert!(err.message().contains(expected), "{body}: {err}");
        }
    }

    #[test]
    fn backups_section_parses_and_validates() {
        let cfg = parse_text(
            "<coordinator>\
               <storage>\
                 <disks><disk><name>archive</name><path>archive-data</path></disk></disks>\
               </storage>\
               <backups>\
                 <allowed_path>backups</allowed_path>\
                 <allowed_path>/var/backups/cdb</allowed_path>\
                 <allowed_disk>default</allowed_disk>\
                 <allowed_disk>archive</allowed_disk>\
                 <max_concurrent_jobs>2</max_concurrent_jobs>\
                 <max_concurrency>8</max_concurrency>\
                 <max_bandwidth>100M</max_bandwidth>\
                 <history_size>256</history_size>\
               </backups>\
             </coordinator>",
        )
        .unwrap();
        assert_eq!(
            cfg.backups.allowed_paths,
            vec![
                PathBuf::from("/etc/coordinator/backups"),
                PathBuf::from("/var/backups/cdb"),
            ]
        );
        assert!(cfg.backups.allowed_disks.contains("default"));
        assert!(cfg.backups.allowed_disks.contains("archive"));
        assert_eq!(cfg.backups.max_concurrent_jobs, 2);
        assert_eq!(cfg.backups.default_max_concurrency, 8);
        assert_eq!(cfg.backups.default_max_bandwidth, 100 << 20);
        assert_eq!(cfg.backups.history_limit, 256);

        for (body, expected) in [
            (
                "<backups><allowed_disk>missing_disk</allowed_disk></backups>",
                "unknown disk 'missing_disk'",
            ),
            (
                "<backups><max_concurrent_jobs>0</max_concurrent_jobs></backups>",
                "<max_concurrent_jobs> must be a positive integer",
            ),
            (
                "<backups><max_concurrency>0</max_concurrency></backups>",
                "<max_concurrency> must be an integer between 1 and 64",
            ),
            (
                "<backups><max_bandwidth>-1</max_bandwidth></backups>",
                "<max_bandwidth> must be a nonnegative byte rate",
            ),
            (
                "<backups><unknown>1</unknown></backups>",
                "unknown setting <unknown> in <backups>",
            ),
        ] {
            let err = parse_text(&format!("<coordinator>{body}</coordinator>")).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{body}");
            assert!(err.message().contains(expected), "{body}: {err}");
        }
    }
}
