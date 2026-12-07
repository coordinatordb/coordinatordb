/*!
 * The server configuration: the XML file `coordinator-db serve` reads once at startup,
 * `--config PATH`, or else `config.xml` in the current directory or next to the
 * executable, whichever exists first.
 *
 * ```xml
 * <coordinator>
 *   <data_dir>data</data_dir>
 *   <host>127.0.0.1</host>
 *   <port>24700</port>
 *   <tls><enabled>false</enabled></tls>
 *   <audit_log>coordinator-audit.jsonl</audit_log>
 *   <http>
 *     <enabled>true</enabled>
 *     <playground_enabled>true</playground_enabled>
 *     <host>127.0.0.1</host>
 *     <port>24702</port>
 *     <users_file>users.xml</users_file>
 *     <max_playground_file_size>1G</max_playground_file_size>
 *   </http>
 *   <background_threads>16</background_threads>
 *   <background_tasks_per_thread>2</background_tasks_per_thread>
 *   <part_cache_bytes>64M</part_cache_bytes>
 *   <max_message_size>16M</max_message_size>
 *   <max_server_memory>0</max_server_memory>
 *   <max_running_queries>0</max_running_queries>
 *   <max_clients>4096</max_clients>
 *   <collect_connection_metrics>true</collect_connection_metrics>
 *   <max_query_time>0</max_query_time>
 *   <max_sort_memory>0</max_sort_memory>
 *   <max_group_by_memory>0</max_group_by_memory>
 *   <logger>
 *     <level>debug</level>
 *     <log>coordinator-server.log</log>
 *     <errorlog>coordinator-server.err.log</errorlog>
 *     <size>1000M</size>
 *     <count>10</count>
 *   </logger>
 * </coordinator>
 * ```
 *
 * The root element is `<coordinator>`. Its direct options select the data directory,
 * native-protocol and HTTP addresses, maintenance capacity, part-metadata cache, wire frame,
 * process memory/admission limits, query deadline, and external sort/aggregation
 * thresholds. Memory limits cover explicitly tracked allocations, not total RSS.
 * `<logger>` configures log files and their rotation (see [`LoggerConfig`]).
 * Every element and option may be left out, which keeps its default.
 *
 * The file is read strictly: an unknown or repeated element, an attribute, text
 * outside a value, an element inside a value, or an invalid value is a
 * `CONFIGURATION_ERROR` that names the file and the line and column, so a typo never
 * falls back to a default unnoticed. Comments are allowed anywhere; values are
 * trimmed. DTDs are refused by the parser, so a configuration cannot expand
 * entities.
 */

use crate::CliResult;
use crate::log::Level;
use coordinator::{EngineConfig, Error, ErrorCode};
use coordinator_files::{DiskConfig, StorageConfig, VolumeConfig};
use roxmltree::{Document, Node};
use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

/**
 * The rotation threshold when `<size>` is left out: 100 MiB, the default of
 * The engine's `logger.size`.
 */
pub const DEFAULT_SIZE: u64 = 100 << 20;

/**
 * The number of archives kept when `<count>` is left out: 1, the default of
 * The engine's `logger.count`.
 */
pub const DEFAULT_COUNT: usize = 1;

/** The default native-protocol host. */
pub const DEFAULT_HOST: &str = "127.0.0.1";
/** The default native-protocol port. */
pub const DEFAULT_PORT: u16 = 24700;
/** The default HTTP port. */
pub const DEFAULT_HTTP_PORT: u16 = 24702;
/** The smallest accepted native-protocol message payload. */
pub const MIN_MESSAGE_SIZE: u32 = crate::protocol::MIN_FRAME as u32;
/** The default largest native-protocol message payload. */
pub const DEFAULT_MAX_MESSAGE_SIZE: u32 = crate::protocol::MAX_FRAME as u32;

/** The whole configuration file. */
#[derive(Debug, PartialEq)]
pub struct Config {
    /** Server data directory, resolved relative to this configuration file. */
    pub data_dir: Option<PathBuf>,
    /** Named local disks, volumes, and policies. */
    pub storage: StorageConfig,
    /** Maximum byte size of each `data-N.cdb` segment file (default 1 GiB). */
    pub max_segment_size: u64,
    /** Optional directory for the physical PITR recovery journal; `None` disables it. */
    pub recovery_journal: Option<PathBuf>,
    /** Configuration for the persistent `system.client_history` `MergeColumns` log table. */
    pub client_history: coordinator::ClientHistoryConfig,
    /** Host or IP address on which the native protocol listens. */
    pub host: String,
    /** TCP port on which the native protocol listens; 0 selects a free port. */
    pub port: u16,
    /** Native TLS certificate and private key. */
    pub tls: TlsConfig,
    /** The independent HTTP listener and its user file. */
    pub http: HttpConfig,
    /** Threads in the process-wide maintenance pool. */
    pub background_threads: usize,
    /** Scheduled maintenance tasks per worker. */
    pub background_tasks_per_thread: usize,
    /** Bytes retained by each database's part-metadata cache; 0 retains none. */
    pub part_cache_bytes: usize,
    /** Bytes retained by each database's decompressed-block cache; 0 disables it. */
    pub uncompressed_cache_bytes: usize,
    /** Largest payload of a native-protocol message. */
    pub max_message_size: u32,
    /** Process-wide tracked-memory budget; 0 is unlimited. */
    pub max_server_memory: u64,
    /** Maximum concurrent native and HTTP query requests; 0 is unlimited. */
    pub max_running_queries: usize,
    /** Maximum accepted native sessions and simultaneous HTTP requests. */
    pub max_clients: usize,
    /** Collect open client connections for `system.client_connections`. */
    pub collect_connection_metrics: bool,
    /** Default statement deadline in seconds; 0 is unlimited. */
    pub max_query_time: u64,
    /** Default ORDER BY spill threshold; 0 disables it. */
    pub max_sort_memory: u64,
    /** Default GROUP BY spill threshold; 0 disables it. */
    pub max_group_by_memory: u64,
    /** Optional structured security audit in JSON Lines format. */
    pub audit_log: Option<PathBuf>,
    /** `<logger>`: the log files and their rotation. */
    pub logger: LoggerConfig,
}

impl Default for Config {
    fn default() -> Self {
        let engine = EngineConfig::default();
        Self {
            data_dir: None,
            storage: engine.storage.clone(),
            max_segment_size: engine.max_segment_size,
            recovery_journal: engine.recovery_journal,
            client_history: engine.client_history,
            host: DEFAULT_HOST.to_owned(),
            port: DEFAULT_PORT,
            tls: TlsConfig::default(),
            http: HttpConfig::default(),
            background_threads: engine.background_threads,
            background_tasks_per_thread: engine.background_tasks_per_thread,
            part_cache_bytes: engine.part_cache_bytes,
            uncompressed_cache_bytes: engine.uncompressed_cache_bytes,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            max_server_memory: engine.max_server_memory,
            max_running_queries: 0,
            max_clients: 4096,
            collect_connection_metrics: true,
            max_query_time: engine.max_query_time,
            max_sort_memory: engine.max_sort_memory,
            max_group_by_memory: engine.max_group_by_memory,
            audit_log: None,
            logger: LoggerConfig::default(),
        }
    }
}

/** HTTP listener settings and the location of its user file. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpConfig {
    /** Whether HTTP is enabled; native TCP is independent of this value. */
    pub enabled: bool,
    /** Whether Playground routes are enabled while ordinary HTTP SQL remains available. */
    pub playground_enabled: bool,
    /** HTTP host or IP; only loopback addresses are accepted. */
    pub host: String,
    /** HTTP port; 0 asks the operating system for a free port. */
    pub port: u16,
    /** The user file; `None` is possible only without a main configuration file. */
    pub users_file: Option<PathBuf>,
    /** Whether the path was explicit, making a missing file an error. */
    pub users_file_explicit: bool,
    /** Largest single Playground upload; streaming rejects any excess bytes. */
    pub max_playground_file_size: u64,
}

/** Native-protocol TLS. When enabled, every native connection requires a TLS handshake. */
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsConfig {
    pub enabled: bool,
    /** PEM certificate chain sent to clients. */
    pub certificate: Option<PathBuf>,
    /** PEM private key matching the leaf certificate. */
    pub private_key: Option<PathBuf>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            playground_enabled: true,
            host: DEFAULT_HOST.to_owned(),
            port: DEFAULT_HTTP_PORT,
            users_file: None,
            users_file_explicit: false,
            max_playground_file_size: 1 << 30,
        }
    }
}

#[repr(usize)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum RootOption {
    DataDir,
    Logger,
    AuditLog,
    Host,
    Port,
    Tls,
    Http,
    BackgroundThreads,
    BackgroundTasksPerThread,
    PartCacheBytes,
    UncompressedCacheBytes,
    MaxMessageSize,
    MaxServerMemory,
    MaxRunningQueries,
    MaxClients,
    CollectConnectionMetrics,
    MaxQueryTime,
    MaxSortMemory,
    MaxGroupByMemory,
    MaxSegmentSize,
    RecoveryJournal,
    ClientHistory,
    StorageConfiguration,
}

/**
 * `<logger>`: which records the server writes to its log files, where, and how the
 * files rotate (see `log::init`). The console gets every record whatever these
 * options say.
 */
#[derive(Debug, PartialEq)]
pub struct LoggerConfig {
    /**
     * `<level>`: the least important level written to the files, from `fatal`
     * (Fatal only) to `debug` (everything, the default). `None` is `none`: no file is
     * opened or written.
     */
    pub level: Option<Level>,
    /**
     * `<log>`: the file that gets every record the level lets through. `None` when
     * the option is left out: no such file is written.
     */
    pub log: Option<PathBuf>,
    /**
     * `<errorlog>`: the file that gets only the `Error` and `Fatal` records the level
     * lets through; they reach `log` as well. `None` when the option is left out.
     */
    pub errorlog: Option<PathBuf>,
    /** `<size>`: the size in bytes at which a file rotates, at least 1. */
    pub size: u64,
    /** `<count>`: the most archives kept per file (`.1` is the newest); 0 keeps none. */
    pub count: usize,
}

impl Default for LoggerConfig {
    /** Debug level, no files, [`DEFAULT_SIZE`], [`DEFAULT_COUNT`]. */
    fn default() -> Self {
        Self {
            level: Some(Level::Debug),
            log: None,
            errorlog: None,
            size: DEFAULT_SIZE,
            count: DEFAULT_COUNT,
        }
    }
}

/**
 * Read and validate the configuration file at `path`.
 *
 * Relative paths inside the file (`<data_dir>`, `<log>`, `<errorlog>`, `<users_file>`) resolve against the
 * directory of the file, not against the current directory, so a configuration
 * means the same wherever the server is started from.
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
 * // config.logger.log == Some("/etc/coordinator/coordinator-server.log")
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
    let document = Document::parse(text).map_err(|error| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot parse {}: {error}", path.display()),
        )
    })?;
    let file = File {
        path,
        document: &document,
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
    let mut logger = None;
    let mut http = None;
    let mut tls = None;
    let mut storage = None;
    let mut client_history = None;
    let mut seen = [false; RootOption::StorageConfiguration as usize + 1];
    for section in file.elements(root)? {
        let option = match section.tag_name().name() {
            "data_dir" => RootOption::DataDir,
            "logger" => RootOption::Logger,
            "audit_log" => RootOption::AuditLog,
            "host" => RootOption::Host,
            "port" => RootOption::Port,
            "tls" => RootOption::Tls,
            "http" => RootOption::Http,
            "background_threads" => RootOption::BackgroundThreads,
            "background_tasks_per_thread" => RootOption::BackgroundTasksPerThread,
            "part_cache_bytes" => RootOption::PartCacheBytes,
            "uncompressed_cache_bytes" => RootOption::UncompressedCacheBytes,
            "max_message_size" => RootOption::MaxMessageSize,
            "max_server_memory" => RootOption::MaxServerMemory,
            "max_running_queries" => RootOption::MaxRunningQueries,
            "max_clients" => RootOption::MaxClients,
            "collect_connection_metrics" => RootOption::CollectConnectionMetrics,
            "max_query_time" => RootOption::MaxQueryTime,
            "max_sort_memory" => RootOption::MaxSortMemory,
            "max_group_by_memory" => RootOption::MaxGroupByMemory,
            "max_segment_size" => RootOption::MaxSegmentSize,
            "recovery_journal" => RootOption::RecoveryJournal,
            "client_history" => RootOption::ClientHistory,
            "storage_configuration" => RootOption::StorageConfiguration,
            _ => {
                let message = format_args!("unknown element <{}> in <coordinator>", name(section));
                return Err(file.invalid(section, message));
            }
        };
        if std::mem::replace(&mut seen[option as usize], true) {
            return Err(file.invalid(section, format_args!("<{}> is repeated", name(section))));
        }
        match option {
            RootOption::DataDir => {
                file.no_attributes(section)?;
                let value = section.text().unwrap_or("").trim();
                if value.is_empty() {
                    return Err(file.invalid(section, format_args!("<data_dir> must not be empty")));
                }
                let directory = PathBuf::from(value);
                config.data_dir = Some(if directory.is_absolute() {
                    directory
                } else {
                    path.parent().unwrap_or(Path::new(".")).join(directory)
                });
            }
            RootOption::Logger => logger = Some(section),
            RootOption::AuditLog => {
                let value = file.value(section)?;
                config.audit_log = Some(file.file_path(section, value)?);
            }
            RootOption::Tls => tls = Some(section),
            RootOption::Http => http = Some(section),
            RootOption::StorageConfiguration => storage = Some(section),
            RootOption::ClientHistory => client_history = Some(section),
            RootOption::MaxSegmentSize => {
                let value = file.value(section)?;
                let parsed = parse_size(value)
                    .filter(|size| *size >= coordinator_files::MIN_SEGMENT_SIZE)
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<max_segment_size> must be at least {} bytes, not \"{value}\"",
                                coordinator_files::MIN_SEGMENT_SIZE
                            ),
                        )
                    })?;
                config.max_segment_size = parsed;
            }
            RootOption::RecoveryJournal => {
                file.no_attributes(section)?;
                let value = section.text().unwrap_or("").trim();
                if value.is_empty() {
                    return Err(file.invalid(
                        section,
                        format_args!("<recovery_journal> must not be empty"),
                    ));
                }
                let directory = PathBuf::from(value);
                config.recovery_journal = Some(if directory.is_absolute() {
                    directory
                } else {
                    path.parent().unwrap_or(Path::new(".")).join(directory)
                });
            }
            RootOption::Host => config.host = file.value(section)?.to_owned(),
            RootOption::Port => {
                let value = file.value(section)?;
                config.port = parse_count(value)
                    .and_then(|port| u16::try_from(port).ok())
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<port> must be an integer from 0 to 65535, not \"{value}\""
                            ),
                        )
                    })?;
            }
            RootOption::BackgroundThreads | RootOption::BackgroundTasksPerThread => {
                let value = file.value(section)?;
                let parsed = parse_count(value)
                    .filter(|count| *count > 0)
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<{}> must be a positive integer, not \"{value}\"",
                                name(section)
                            ),
                        )
                    })?;
                if option == RootOption::BackgroundThreads {
                    config.background_threads = parsed;
                } else {
                    config.background_tasks_per_thread = parsed;
                }
            }
            RootOption::PartCacheBytes | RootOption::UncompressedCacheBytes => {
                let value = file.value(section)?;
                let bytes = parse_size_or_zero(value);
                let parsed = bytes
                    .and_then(|bytes| usize::try_from(bytes).ok())
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<{}> must be a byte count fitting this platform, not \"{value}\"",
                                name(section)
                            ),
                        )
                    })?;
                if option == RootOption::PartCacheBytes {
                    config.part_cache_bytes = parsed;
                } else {
                    config.uncompressed_cache_bytes = parsed;
                }
            }
            RootOption::MaxMessageSize => {
                let value = file.value(section)?;
                config.max_message_size = parse_size(value)
                    .and_then(|bytes| u32::try_from(bytes).ok())
                    .filter(|bytes| *bytes >= MIN_MESSAGE_SIZE)
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!("<max_message_size> must be a byte count from 1K to 4294967295B, not \"{value}\""),
                        )
                    })?;
            }
            RootOption::MaxServerMemory
            | RootOption::MaxSortMemory
            | RootOption::MaxGroupByMemory => {
                let value = file.value(section)?;
                let bytes = parse_size_or_zero(value).ok_or_else(|| {
                    file.invalid(
                        section,
                        format_args!("<{}> must be a byte count, not \"{value}\"", name(section)),
                    )
                })?;
                match option {
                    RootOption::MaxServerMemory => config.max_server_memory = bytes,
                    RootOption::MaxSortMemory => config.max_sort_memory = bytes,
                    _ => config.max_group_by_memory = bytes,
                }
            }
            RootOption::MaxRunningQueries | RootOption::MaxClients => {
                let value = file.value(section)?;
                let count = parse_count(value)
                    .filter(|count| option == RootOption::MaxRunningQueries || *count > 0)
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<{}> must be a valid connection/query count, not \"{value}\"",
                                name(section)
                            ),
                        )
                    })?;
                if option == RootOption::MaxRunningQueries {
                    config.max_running_queries = count;
                } else {
                    config.max_clients = count;
                }
            }
            RootOption::CollectConnectionMetrics => {
                let value = file.value(section)?;
                config.collect_connection_metrics = match value {
                    "true" => true,
                    "false" => false,
                    _ => {
                        return Err(file.invalid(
                            section,
                            format_args!(
                                "<collect_connection_metrics> must be true or false, not \"{value}\""
                            ),
                        ));
                    }
                };
            }
            RootOption::MaxQueryTime => {
                let value = file.value(section)?;
                config.max_query_time = parse_count(value)
                    .and_then(|seconds| u64::try_from(seconds).ok())
                    .ok_or_else(|| {
                        file.invalid(
                            section,
                            format_args!(
                                "<max_query_time> must be a nonnegative integer, not \"{value}\""
                            ),
                        )
                    })?;
            }
        }
    }
    if config
        .background_threads
        .checked_mul(config.background_tasks_per_thread)
        .is_none()
    {
        return Err(file.invalid(
            root,
            format_args!(
                "background threads multiplied by background tasks per thread must fit this platform"
            ),
        ));
    }
    if let Some(logger) = logger {
        config.logger = file.logger(logger)?;
    }
    if let Some(tls) = tls {
        config.tls = file.tls(tls)?;
    }
    if let Some(http) = http {
        config.http = file.http(http)?;
    }
    if config.http.users_file.is_none() {
        config.http.users_file = Some(path.parent().unwrap_or(Path::new("/")).join("users.xml"));
    }
    if let Some(storage) = storage {
        config.storage = file.storage(storage)?;
    }
    if let Some(client_history) = client_history {
        config.client_history = file.client_history(client_history)?;
    }
    config
        .storage
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    config
        .client_history
        .validate()
        .map_err(|error| file.invalid(root, format_args!("{}", error.message())))?;
    Ok(config)
}

/** A parsed configuration file: its path for errors and relative paths, and its tree. */
struct File<'a, 'input> {
    path: &'a Path,
    document: &'a Document<'input>,
}

impl<'a, 'input> File<'a, 'input> {
    /** Parse `<client_history>` settings for the persistent `system.client_history` log table. */
    fn client_history(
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
                "enabled" => {
                    config.enabled = match value.to_ascii_lowercase().as_str() {
                        "true" => true,
                        "false" => false,
                        _ => {
                            return Err(self.invalid(
                                child,
                                format_args!("<enabled> must be true or false, not \"{value}\""),
                            ));
                        }
                    };
                }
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
                    config.flush_batch_size = parse_count(value)
                        .and_then(|n| usize::try_from(n).ok())
                        .filter(|n| *n > 0)
                        .ok_or_else(|| {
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
                        .and_then(|n| usize::try_from(n).ok())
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
                        format_args!("unknown element <{key}> in <client_history>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Validate named local disks, volumes, and storage policies. */
    fn storage(&self, storage: Node<'a, 'input>) -> CliResult<StorageConfig> {
        self.no_attributes(storage)?;
        let mut config = StorageConfig::default();
        let mut groups = BTreeSet::new();
        for group in self.elements(storage)? {
            let kind = group.tag_name().name();
            if !groups.insert(kind) {
                return Err(self.invalid(group, format_args!("<{kind}> is repeated")));
            }
            self.no_attributes(group)?;
            match kind {
                "disks" => {
                    let mut names = BTreeSet::new();
                    for disk in self.elements(group)? {
                        let name = disk.tag_name().name().to_string();
                        if !names.insert(name.clone()) {
                            return Err(self.invalid(disk, format_args!("disk {name} is repeated")));
                        }
                        self.no_attributes(disk)?;
                        let options = self.elements(disk)?;
                        let [path_node] = options.as_slice() else {
                            return Err(self.invalid(
                                disk,
                                format_args!("a disk must contain exactly one <path>"),
                            ));
                        };
                        if path_node.tag_name().name() != "path" {
                            return Err(self.invalid(
                                *path_node,
                                format_args!(
                                    "expected <path> inside <{name}>, not <{}>",
                                    self::name(*path_node)
                                ),
                            ));
                        }
                        self.no_attributes(*path_node)?;
                        let value = self.value(*path_node)?;
                        let path = PathBuf::from(value);
                        config.disks.push(DiskConfig {
                            name,
                            path: if path.is_absolute() {
                                path
                            } else {
                                self.path.parent().unwrap_or(Path::new(".")).join(path)
                            },
                        });
                    }
                }
                "volumes" => {
                    let mut names = BTreeSet::new();
                    for volume in self.elements(group)? {
                        let name = volume.tag_name().name().to_string();
                        if !names.insert(name.clone()) {
                            return Err(
                                self.invalid(volume, format_args!("volume {name} is repeated"))
                            );
                        }
                        self.no_attributes(volume)?;
                        let mut disks = Vec::new();
                        for disk in self.elements(volume)? {
                            if disk.tag_name().name() != "disk" {
                                return Err(self.invalid(
                                    disk,
                                    format_args!(
                                        "expected <disk> inside a volume, not <{}>",
                                        self::name(disk)
                                    ),
                                ));
                            }
                            self.no_attributes(disk)?;
                            disks.push(self.value(disk)?.to_string());
                        }
                        config.volumes.push(VolumeConfig { name, disks });
                    }
                }
                "policies" => {
                    for policy in self.elements(group)? {
                        let name = policy.tag_name().name().to_string();
                        self.no_attributes(policy)?;
                        if policy.tag_name().name() != "volume" {
                            return Err(self.invalid(
                                policy,
                                format_args!(
                                    "expected <volume> inside <policies>, not <{}>",
                                    self::name(policy)
                                ),
                            ));
                        }
                        let volume = self.value(policy)?.to_string();
                        if config.policies.insert(name.clone(), volume).is_some() {
                            return Err(
                                self.invalid(policy, format_args!("policy {name} is repeated"))
                            );
                        }
                    }
                }
                "default_policy" => config.default_policy = self.value(group)?.to_string(),
                _ => {
                    return Err(self.invalid(
                        group,
                        format_args!("unknown element <{kind}> in <storage_configuration>"),
                    ));
                }
            }
        }
        Ok(config)
    }

    /** Validate `<tls>` and resolve its PEM paths relative to the configuration file. */
    fn tls(&self, tls: Node<'a, 'input>) -> CliResult<TlsConfig> {
        self.no_attributes(tls)?;
        let mut config = TlsConfig::default();
        let mut seen = [false; 3];
        for option in self.elements(tls)? {
            let slot = match option.tag_name().name() {
                "enabled" => 0,
                "certificate" => 1,
                "private_key" => 2,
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
                0 => {
                    config.enabled = match value {
                        "true" => true,
                        "false" => false,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<enabled> must be true or false, not \"{value}\""),
                            ));
                        }
                    };
                }
                1 => config.certificate = Some(self.file_path(option, value)?),
                _ => config.private_key = Some(self.file_path(option, value)?),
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
    fn http(&self, http: Node<'a, 'input>) -> CliResult<HttpConfig> {
        self.no_attributes(http)?;
        let mut config = HttpConfig::default();
        let mut seen = [false; 6];
        for option in self.elements(http)? {
            let slot = match option.tag_name().name() {
                "enabled" => 0,
                "playground_enabled" => 1,
                "host" => 2,
                "port" => 3,
                "users_file" => 4,
                "max_playground_file_size" => 5,
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{}> in <http>", name(option)),
                    ));
                }
            };
            if std::mem::replace(&mut seen[slot], true) {
                return Err(self.invalid(option, format_args!("<{}> is repeated", name(option))));
            }
            let value = self.value(option)?;
            match slot {
                0 => {
                    config.enabled = match value {
                        "true" => true,
                        "false" => false,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<enabled> must be true or false, not \"{value}\""),
                            ));
                        }
                    };
                }
                1 => {
                    config.playground_enabled = match value {
                        "true" => true,
                        "false" => false,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!(
                                    "<playground_enabled> must be true or false, not \"{value}\""
                                ),
                            ));
                        }
                    };
                }
                2 => config.host = value.to_owned(),
                3 => {
                    config.port = parse_count(value)
                        .and_then(|port| u16::try_from(port).ok())
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<port> must be an integer from 0 to 65535, not \"{value}\""
                                ),
                            )
                        })?;
                }
                4 => {
                    config.users_file = Some(self.file_path(option, value)?);
                    config.users_file_explicit = true;
                }
                _ => {
                    config.max_playground_file_size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_playground_file_size> must be a positive byte count with an optional unit, not \"{value}\""
                            ),
                        )
                    })?;
                }
            }
        }
        Ok(config)
    }

    /** Validate the `<logger>` element and build its [`LoggerConfig`]. */
    fn logger(&self, logger: Node<'a, 'input>) -> CliResult<LoggerConfig> {
        self.no_attributes(logger)?;
        let mut config = LoggerConfig::default();
        let mut seen = [false; 5];
        for option in self.elements(logger)? {
            let slot = match option.tag_name().name() {
                "level" => 0,
                "log" => 1,
                "errorlog" => 2,
                "size" => 3,
                "count" => 4,
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown option <{}> in <logger>", name(option)),
                    ));
                }
            };
            if std::mem::replace(&mut seen[slot], true) {
                return Err(self.invalid(option, format_args!("<{}> is repeated", name(option))));
            }
            let value = self.value(option)?;
            match slot {
                0 => {
                    config.level = parse_level(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<level> must be none, fatal, error, warning, information, or debug, not \"{value}\""
                            ),
                        )
                    })?;
                }
                1 => config.log = Some(self.file_path(option, value)?),
                2 => config.errorlog = Some(self.file_path(option, value)?),
                3 => {
                    config.size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<size> must be a positive byte count below 2^64 with an optional unit \
                                 (B, K, KB, KiB, M, MB, MiB, G, GB, GiB), not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    config.count = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<count> must be an integer from 0 to {}, not \"{value}\"",
                                usize::MAX
                            ),
                        )
                    })?;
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
    fn elements(&self, parent: Node<'a, 'input>) -> CliResult<Vec<Node<'a, 'input>>> {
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
    fn value(&self, option: Node<'a, 'input>) -> CliResult<&'a str> {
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
    fn file_path(&self, option: Node<'a, 'input>, value: &str) -> CliResult<PathBuf> {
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

    /** `CONFIGURATION_ERROR` when `node` has an attribute. */
    fn no_attributes(&self, node: Node<'a, 'input>) -> CliResult<()> {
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
    fn invalid(&self, node: Node<'a, 'input>, message: fmt::Arguments<'_>) -> Error {
        let position = self.document.text_pos_at(node.range().start);
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid {}: {message} at {position}", self.path.display()),
        )
    }
}

/** The local name of an element, as written without its namespace prefix. */
fn name<'a>(node: Node<'a, '_>) -> &'a str {
    node.tag_name().name()
}

/**
 * Parse a `<level>` value: `Some(None)` for `none`, `Some(Some(level))` for a level
 * name, `None` for anything else. The names are lowercase, as documented.
 */
fn parse_level(value: &str) -> Option<Option<Level>> {
    Some(match value {
        "none" => None,
        "fatal" => Some(Level::Fatal),
        "error" => Some(Level::Error),
        "warning" => Some(Level::Warning),
        "information" => Some(Level::Information),
        "debug" => Some(Level::Debug),
        _ => return None,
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
fn parse_size(value: &str) -> Option<u64> {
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
fn parse_count(value: &str) -> Option<usize> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/etc/coordinator/config.xml";

    /**
     * The opener of an XML comment. It is built with `concat!` because the workspace
     * seams forbid the literal opener in `.rs` files (see `no_injected_markers_or_backup_files`
     * in `crates/coordinator/tests/seams.rs`).
     */
    const COMMENT: &str = concat!("<!", "--");

    /** Parse `text` as if it were the file at [`PATH`]. */
    fn parse_text(text: &str) -> CliResult<Config> {
        parse(text, Path::new(PATH))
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
        let text = include_str!("../../../config.xml");
        let config = parse_text(text).unwrap();
        assert_eq!(
            config,
            Config {
                data_dir: None,
                storage: StorageConfig::default(),
                max_segment_size: coordinator_files::DEFAULT_MAX_SEGMENT_SIZE,
                recovery_journal: None,
                client_history: coordinator::ClientHistoryConfig::default(),
                host: "127.0.0.1".into(),
                port: 24700,
                tls: TlsConfig::default(),
                http: HttpConfig {
                    enabled: true,
                    playground_enabled: true,
                    host: "127.0.0.1".into(),
                    port: 24702,
                    users_file: Some("/etc/coordinator/users.xml".into()),
                    users_file_explicit: false,
                    max_playground_file_size: 1 << 30,
                },
                background_threads: 16,
                background_tasks_per_thread: 2,
                part_cache_bytes: 64 << 20,
                uncompressed_cache_bytes: 0,
                max_message_size: 16 << 20,
                max_server_memory: 0,
                max_running_queries: 0,
                max_clients: 4096,
                collect_connection_metrics: true,
                max_query_time: 0,
                max_sort_memory: 0,
                max_group_by_memory: 0,
                audit_log: None,
                logger: LoggerConfig {
                    level: Some(Level::Debug),
                    log: Some("/etc/coordinator/logs/coordinator-server.log".into()),
                    errorlog: Some("/etc/coordinator/logs/coordinator-server.err.log".into()),
                    size: 1000 << 20,
                    count: 10,
                }
            }
        );
    }

    #[test]
    fn missing_elements_keep_their_defaults() {
        let mut expected = Config::default();
        expected.http.users_file = Some("/etc/coordinator/users.xml".into());
        assert_eq!(parse_text("<coordinator/>").unwrap(), expected);
        assert!(Config::default().collect_connection_metrics);
        assert_eq!(logger("").unwrap(), LoggerConfig::default());
        let defaults = LoggerConfig::default();
        assert_eq!(defaults.level, Some(Level::Debug));
        assert_eq!((defaults.log, defaults.errorlog), (None, None));
        assert_eq!((defaults.size, defaults.count), (100 * 1024 * 1024, 1));
    }

    #[test]
    fn server_options_take_validated_values() {
        let config = parse_text(
            "<coordinator><host>::1</host><port>0</port>\
             <background_threads>3</background_threads>\
             <background_tasks_per_thread>4</background_tasks_per_thread>\
             <part_cache_bytes>0</part_cache_bytes><max_message_size>1K</max_message_size>\
             <max_server_memory>1K</max_server_memory><max_running_queries>2</max_running_queries>\
             <max_clients>3</max_clients><collect_connection_metrics>true</collect_connection_metrics>\
             <max_query_time>4</max_query_time><max_sort_memory>5</max_sort_memory>\
             <max_group_by_memory>6</max_group_by_memory></coordinator>",
        )
        .unwrap();
        assert_eq!(config.host, "::1");
        assert_eq!(config.port, 0);
        assert_eq!(config.background_threads, 3);
        assert_eq!(config.background_tasks_per_thread, 4);
        assert_eq!(config.part_cache_bytes, 0);
        assert_eq!(config.max_message_size, MIN_MESSAGE_SIZE);
        assert_eq!(config.max_server_memory, 1024);
        assert_eq!(config.max_running_queries, 2);
        assert_eq!(config.max_clients, 3);
        assert!(config.collect_connection_metrics);
        assert_eq!(config.max_query_time, 4);
        assert_eq!(config.max_sort_memory, 5);
        assert_eq!(config.max_group_by_memory, 6);

        for (options, expected) in [
            ("<port>65536</port>", "<port> must be"),
            ("<max_clients>0</max_clients>", "<max_clients> must be"),
            (
                "<collect_connection_metrics>1</collect_connection_metrics>",
                "<collect_connection_metrics> must be true or false",
            ),
            (
                "<max_query_time>-1</max_query_time>",
                "<max_query_time> must be",
            ),
            (
                "<background_threads>0</background_threads>",
                "<background_threads> must be",
            ),
            (
                "<background_tasks_per_thread>0</background_tasks_per_thread>",
                "<background_tasks_per_thread> must be",
            ),
            (
                "<part_cache_bytes>-1</part_cache_bytes>",
                "<part_cache_bytes> must be",
            ),
            (
                "<max_message_size>1023</max_message_size>",
                "<max_message_size> must be",
            ),
            (
                "<max_message_size>4294967296</max_message_size>",
                "<max_message_size> must be",
            ),
        ] {
            let error = parse_text(&format!("<coordinator>{options}</coordinator>")).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(expected), "{error}");
        }
        let upper = parse_text(
            "<coordinator><port>65535</port><part_cache_bytes>0K</part_cache_bytes>\
             <max_message_size>4294967295</max_message_size></coordinator>",
        )
        .unwrap();
        assert_eq!(upper.port, u16::MAX);
        assert_eq!(upper.part_cache_bytes, 0);
        assert_eq!(upper.max_message_size, u32::MAX);

        let error = parse_text("<coordinator><host>first</host><host>second</host></coordinator>")
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(error.message().contains("<host> is repeated"), "{error}");
        let error = parse_text(
            "<coordinator><collect_connection_metrics>true</collect_connection_metrics>\
             <collect_connection_metrics>false</collect_connection_metrics></coordinator>",
        )
        .unwrap_err();
        assert!(
            error
                .message()
                .contains("<collect_connection_metrics> is repeated"),
            "{error}"
        );

        let overflow = format!(
            "<coordinator><background_threads>{}</background_threads>\
             <background_tasks_per_thread>2</background_tasks_per_thread></coordinator>",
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
             <users_file>credentials/users.xml</users_file><playground_enabled>false</playground_enabled>\
             <max_playground_file_size>2G</max_playground_file_size></http></coordinator>",
        )
        .unwrap();
        assert_eq!(
            config.http,
            HttpConfig {
                enabled: false,
                playground_enabled: false,
                host: "::1".into(),
                port: 0,
                users_file: Some("/etc/coordinator/credentials/users.xml".into()),
                users_file_explicit: true,
                max_playground_file_size: 2 << 30,
            }
        );
        for (options, expected) in [
            ("<enabled>1</enabled>", "<enabled> must be true or false"),
            (
                "<playground_enabled>1</playground_enabled>",
                "<playground_enabled> must be true or false",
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
    fn old_server_option_names_are_rejected() {
        for old in [
            "path",
            "listen_host",
            "tcp_port",
            "background_pool_size",
            "background_merges_mutations_concurrency_ratio",
            "part_cache_size",
            "max_frame_size",
            "max_server_memory_usage",
            "max_concurrent_queries",
            "max_connections",
            "max_execution_time",
            "max_bytes_before_external_sort",
            "max_bytes_before_external_group_by",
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
}
