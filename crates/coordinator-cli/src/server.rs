/*!
 * `coordinatordb serve`: one database directory, many TCP and HTTP clients.
 *
 * The native and HTTP listeners bind independently and become ready together. Both
 * authenticate against the live SQL RBAC store even when HTTP is disabled. Native HELLO
 * keeps a stateful SQL session; HTTP requests use fresh lightweight sessions over shared
 * server state and a persistent pool of bounded streaming workers. `/play` connects each
 * browser tab to a real native client on its own pseudo-terminal.
 *
 * Each native client gets its own thread and its own [`Connection`]. A statement commits as
 * soon as it succeeds, and the other clients see its changes from then on.
 *
 * Connections share the server catalog and table storage. Reads use statement
 * snapshots, INSERT appends through the target table, and catalog changes use the
 * catalog's DDL lock. The server adds no request-wide writer gate.
 *
 * A session starts with the client's hello (see `protocol`); the server answers
 * with its release and the database name, which the client shows in its banner
 * and prompt.
 *
 * Besides SQL, a client may ask for the Tab completions of the statement it is
 * typing; they are computed on the same connection (see `complete`).
 *
 * The server logs as records on the console and, as `<logger>` in the
 * configuration file says, in its log files (see `config` and `log`):
 *
 * * `Application` (the main thread): the startup steps, and a startup failure as a
 *   `Fatal` record.
 * * `TCPServer`: a client connecting and leaving (the client's thread), and a
 *   failure to accept a client or to start its thread as an `Error` (the main
 *   thread).
 * * `executeQuery` (the client's thread): every query starts with a `Debug` record
 *   with a fresh query id, `(from <peer>)` and then the SQL on its own lines. Success
 *   adds a `Debug` completion with the returned row count and elapsed time; failure
 *   adds an `Error` record with the elapsed time. Both carry the query start's id.
 * * `TCPHandler` (the client's thread): every other error the client is sent, and a
 *   session that ends on a failure (a broken socket, a torn or oversized frame).
 *
 * An `Error` record is one line: it starts with exactly the line the client prints
 * (see [`reject`]) and ends with `(from <peer>)`; a query adds `(in query: <sql>)`
 * and `(elapsed: <seconds> sec)`, with control characters escaped as in every error
 * line (see `error_line`). Only the SQL of a query-start `Debug` record keeps its line breaks.
 *
 * # Examples
 *
 * ```text
 * 2026.10.22 18:44:28.331955 [ 37071967 ] {} <Information> TCPServer: (from 127.0.0.1:53130) Client connected.
 * 2026.10.22 18:44:28.332410 [ 37071967 ] {3367f7cf-386d-4b39-b909-a335c4ec903c} <Debug> executeQuery: (from 127.0.0.1:53130)
 * SELECT * FROM nope
 * 2026.10.22 18:44:28.333602 [ 37071967 ] {3367f7cf-386d-4b39-b909-a335c4ec903c} <Error> executeQuery: CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope (from 127.0.0.1:53130) (in query: SELECT * FROM nope) (elapsed: 0.001 sec)
 * 2026.10.22 18:44:30.104512 [ 37071967 ] {} <Information> TCPServer: (from 127.0.0.1:53130) Client disconnected.
 * ```
 */

use crate::cluster_transport::{
    ConnectionLocalExecutor, NativeNodeTransport, ServerDiskProbe, cluster_log_hook,
    hash_node_secret, run_connection_shard_backup, run_connection_shard_restore,
    verify_node_secret,
};
use crate::complete::complete;
use crate::connections::{ConnectionGuard, Connections, client_info, unix_seconds};
use crate::dtx_participant::{ParticipantTxHub, reconcile_in_doubt_on_startup};
use crate::error_line::{KeepLines, OneLine};
use crate::http::HttpServer;
use crate::init::CONFIG_FILE;
use crate::log::{Level, Logger, QueryId};
use crate::metastore::MetastoreHost;
use crate::playground::PlaygroundManager;
use crate::prometheus::{PrometheusServer, PrometheusState};
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, HELLO_FLAG_METASTORE, HELLO_FLAG_REPLICATION,
    NodeStatusPayload, PROTOCOL_VERSION, Request, STATUS_ERROR, STATUS_OK, backup_shard_response,
    binary_size, completion_response_with_limit, decode_error, decode_request,
    emit_stream_block_frames, error_response_with_limit, hello_response, history_append_response,
    history_response_with_limit, kill_backup_response, node_status_response, ok_empty_response,
    read_frame_with_limit_async, restore_shard_response, result_response_with_limit,
    search_scatter_branch_header_response, search_scatter_open_response,
    search_term_stats_response, stream_end_response, stream_header_response, table_stats_response,
    tx_prepare_response, write_frame_with_limit_async,
};
use crate::replication::{ReplicationService, ReplicationSessionState};
use crate::runtime::{QueryWorkerPool, ServerRuntime};
use crate::summary::summary;
use crate::tls::AsyncServerStream;
use crate::{CliResult, PRODUCT, VERSION, bootstrap, config, log, system};
use coordinator::{
    ClientInfo, Connection, DistributedTransactionSource, EngineConfig, Error, ErrorCode,
    ErrorQueryContext, NodeSource, QueryCancellation, QueryResult, SearchScatterBranchInput,
    ServerContext,
};
use coordinator_cluster::{
    Bm25TermStatsDto, ClusterConfig, NodeCoordinator, SearchTermStatsResponse,
    StreamingInsertTarget, WireCompression, effective_shuffle_settings, is_transport_error,
};
use coordinator_fileformat::format::{InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputRecord, RecordDecoder};
use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc as async_mpsc, oneshot};

/** Bounded outgoing frame chunks buffered between a streaming SQL worker and an async TCP socket. */
const STREAM_OUT_FRAMES: usize = 4;
/** Bounded incoming INSERT data frames buffered between an async TCP socket and an ingest worker. */
const STREAM_IN_FRAMES: usize = 4;

/**
 * How long to wait after a failed `accept`. Errors such as "too many open files"
 * repeat until a client leaves; the pause keeps the loop from spinning on them.
 */
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/** The product name in the first startup record (`Starting CoordinatorDB 0.1.0`). */
const SERVER_NAME: &str = "CoordinatorDB";

/** The source of the server-wide log records: the startup steps and a startup failure. */
const APPLICATION: Logger = Logger::new("Application");

/**
 * The source of the records about clients as connections: a client connecting and
 * leaving, and the failures to accept one or to start its thread.
 */
const TCP_SERVER: Logger = Logger::new("TCPServer");

/** The source of the records about query starts, successful completions, and failures. */
pub(crate) const EXECUTE_QUERY: Logger = Logger::new("executeQuery");

/** The source of the records about the other failures of a session. */
const TCP_HANDLER: Logger = Logger::new("TCPHandler");

/** Percentage of free filesystem capacity below which startup emits a low-disk warning. */
const LOW_DISK_FREE_PERCENT: f64 = 10.0;

/** Absolute free filesystem space below which startup emits a low-disk warning (1 GiB). */
const LOW_DISK_FREE_BYTES: u64 = 1024 * 1024 * 1024;

/** Process open-file soft limit below which startup emits a warning. */
const MIN_RECOMMENDED_OPEN_FILES: usize = 4096;

/** Recommended production open-file limit cited in startup warnings. */
const TARGET_OPEN_FILES: usize = 65_536;

/** Format the server memory limit and cache budgets for the startup log. */
fn format_memory_budget(
    max_server_memory: u64,
    part_cache_bytes: usize,
    uncompressed_cache_bytes: usize,
) -> String {
    let limit = if max_server_memory == 0 {
        "unlimited".to_owned()
    } else {
        binary_size(max_server_memory)
    };
    let part_cache = if part_cache_bytes == 0 {
        "off".to_owned()
    } else {
        binary_size(part_cache_bytes as u64)
    };
    let uncompressed_cache = if uncompressed_cache_bytes == 0 {
        "off".to_owned()
    } else {
        binary_size(uncompressed_cache_bytes as u64)
    };
    format!(
        "Memory limit: {limit} (part cache: {part_cache}, uncompressed cache: {uncompressed_cache})"
    )
}

/** Return a startup warning when the database filesystem has critically low free space. */
fn low_disk_space_warning(free: u64, total: u64) -> Option<String> {
    if total == 0 {
        return None;
    }
    let free_percent = (free as f64) * 100.0 / (total as f64);
    if free < LOW_DISK_FREE_BYTES || free_percent < LOW_DISK_FREE_PERCENT {
        Some(format!(
            "Low disk space: only {} ({free_percent:.1}%) free",
            binary_size(free)
        ))
    } else {
        None
    }
}

/** Return a startup warning when the process open-file soft limit is too low. */
fn low_open_file_limit_warning(soft_limit: Option<usize>) -> Option<String> {
    let limit = soft_limit?;
    (limit < MIN_RECOMMENDED_OPEN_FILES).then(|| {
        format!("Low open-file limit (ulimit -n = {limit}); recommended >= {TARGET_OPEN_FILES}")
    })
}

/** Return a startup warning when the native listener binds a non-loopback address without TLS. */
fn exposed_without_tls_warning(address: SocketAddr, tls_enabled: bool) -> Option<String> {
    (!tls_enabled && !address.ip().is_loopback()).then(|| {
        format!("Native listener {address} is exposed on a non-loopback address without TLS.")
    })
}

/** Summarize configured storage disks when additional local or object disks exist beyond `default`. */
fn format_storage_disks(storage: &coordinator_files::StorageConfig) -> Option<String> {
    if storage.disks.is_empty() {
        return None;
    }
    let mut entries = Vec::with_capacity(1 + storage.disks.len());
    entries.push("default [Local]".to_owned());
    for disk in &storage.disks {
        let kind = match &disk.kind {
            coordinator_files::DiskKind::Local { .. } => "Local",
            coordinator_files::DiskKind::S3(_) => "S3",
            coordinator_files::DiskKind::R2(_) => "R2",
        };
        entries.push(format!("{} [{kind}]", disk.name));
    }
    Some(format!(
        "Storage disks: {} configured ({})",
        entries.len(),
        entries.join(", ")
    ))
}

#[derive(Clone)]
pub(crate) struct Counter {
    limit: usize,
    active: Arc<AtomicUsize>,
    rejected: Arc<AtomicU64>,
    count_rejections_on_acquire: bool,
}

impl Counter {
    pub(crate) fn new_connections(limit: usize) -> Self {
        Self {
            limit,
            active: Arc::new(AtomicUsize::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            count_rejections_on_acquire: false,
        }
    }

    pub(crate) fn new_queries(limit: usize) -> Self {
        Self {
            limit,
            active: Arc::new(AtomicUsize::new(0)),
            rejected: Arc::new(AtomicU64::new(0)),
            count_rejections_on_acquire: true,
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(crate) fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn record_rejection(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn acquire(&self) -> Option<Permit> {
        if self.limit == 0 {
            self.active.fetch_add(1, Ordering::AcqRel);
            return Some(Permit {
                active: Arc::clone(&self.active),
                counted: true,
            });
        }
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= self.limit {
                if self.count_rejections_on_acquire {
                    self.record_rejection();
                }
                return None;
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(Permit {
                        active: Arc::clone(&self.active),
                        counted: true,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    /** Account for Playground HTTP plumbing separately from its native console slot. */
    pub(crate) fn uncounted(&self) -> Permit {
        Permit {
            active: Arc::clone(&self.active),
            counted: false,
        }
    }
}

/** Point-in-time snapshot of authentication and authorization failures across interfaces. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AuthFailureCounts {
    pub(crate) native: u64,
    pub(crate) http: u64,
    pub(crate) node: u64,
    pub(crate) prometheus: u64,
}

/** Lock-free cumulative authentication and authorization failure counters by interface. */
#[derive(Debug, Default)]
pub(crate) struct ServerAuthCounters {
    native: AtomicU64,
    http: AtomicU64,
    node: AtomicU64,
    prometheus: AtomicU64,
}

impl ServerAuthCounters {
    pub(crate) fn record_native_failure(&self) {
        self.native.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_http_failure(&self) {
        self.http.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_node_failure(&self) {
        self.node.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_prometheus_failure(&self) {
        self.prometheus.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> AuthFailureCounts {
        AuthFailureCounts {
            native: self.native.load(Ordering::Relaxed),
            http: self.http.load(Ordering::Relaxed),
            node: self.node.load(Ordering::Relaxed),
            prometheus: self.prometheus.load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct Permit {
    active: Arc<AtomicUsize>,
    counted: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.counted {
            self.active.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[derive(Clone)]
pub(crate) struct Admission {
    pub(crate) connections: Counter,
    pub(crate) queries: Counter,
}

/**
 * Run the server until the process is stopped.
 *
 * First the configuration is read: `config`, or else the first `config.xml` found
 * in the current directory and next to the executable (see [`default_config`]);
 * without one, the server logs to the console only and emits a startup hint
 * pointing to `coordinatordb init`. The log files it names are
 * opened (see `log::init`) before the first record, so the files hold the whole
 * startup. Then the server starts (see [`listen`]).
 *
 * # Parameters
 *
 * * `listen_override` - native TCP `--addr`, `--host`, and/or `--port` override
 *   layered over `<native>` from `config.xml`.
 * * `database` - the database directory; `None` means `data` next to the executable.
 *   A missing directory is created (its parent must exist).
 * * `config` - the configuration file (see `config`); `None` means `config.xml`
 *   in the current directory, or else next to the executable, if either exists.
 *
 * # Returns
 *
 * `Ok(false)` when the server could not start after its log was set up: the failure
 * is already logged as a `Fatal` record (see [`listen`] for the failures), and the
 * process exits with code 1 without printing it again.
 *
 * # Errors
 *
 * The failures before there is a log, which the caller prints as their line:
 *
 * * the errors of `config::load` - the configuration cannot be read or is invalid;
 * * the errors of `log::init` - a log file cannot be opened, or `<log>` and
 *   `<errorlog>` clash;
 * * the errors of [`default_config`] - no `config` was given and the default file
 *   cannot be looked for.
 *
 * # Examples
 *
 * ```text
 * $ coordinatordb serve --addr 127.0.0.1:24700
 * 2026.10.22 18:44:22.729326 [ 37071306 ] {} <Information> Application: Starting CoordinatorDB 0.1.0
 * ...
 * $ coordinatordb serve --addr 127.0.0.1:24700   # while the first one runs
 * 2026.10.22 18:45:01.104221 [ 37071422 ] {} <Information> Application: Starting CoordinatorDB 0.1.0
 * ...
 * 2026.10.22 18:45:01.104810 [ 37071422 ] {} <Fatal> Application: CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot listen on 127.0.0.1:24700: Address already in use (os error 48)
 * ```
 */
pub fn serve(
    listen_override: &crate::args::ListenOverride,
    database: Option<PathBuf>,
    config: Option<PathBuf>,
) -> CliResult<bool> {
    if std::env::var_os(crate::daemon::SUPERVISOR_READY_FD_ENV).is_some()
        && let Some(result) =
            crate::supervisor::maybe_run_from_env(listen_override, database.clone(), config.clone())
    {
        return result;
    }
    let mut ready = crate::daemon::ReadyNotifier::from_env();
    let setup = (|| -> CliResult<_> {
        let target = crate::daemon::ResolvedTarget::resolve(database, config)?;
        let defaults = config::Config::default();
        let values = target.config.as_ref().unwrap_or(&defaults);
        crate::audit::init(values.security.audit_log.as_deref())?;
        if let Some(config) = &target.config {
            log::init(&config.logger)?;
        }
        Ok(target)
    })();
    let target = match setup {
        Ok(target) => target,
        Err(error) => {
            if let Some(notifier) = ready.take() {
                notifier.notify_error(&error);
            }
            return Err(error);
        }
    };
    let defaults = config::Config::default();
    let values = target.config.as_ref().unwrap_or(&defaults);
    let addr = listen_override.resolve(&values.native.host, values.native.port);
    let engine = EngineConfig {
        background_threads: values.background.threads,
        background_tasks_per_thread: values.background.tasks_per_thread,
        part_cache_bytes: values.cache.part_cache_size,
        uncompressed_cache_bytes: values.cache.uncompressed_cache_size,
        max_server_memory: values.limits.max_server_memory,
        max_query_time: values.limits.max_query_time_sec,
        max_sort_memory: values.limits.max_sort_memory,
        max_group_by_memory: values.limits.max_group_by_memory,
        storage: values.storage.layout.clone(),
        max_segment_size: values.storage.max_segment_size,
        recovery_journal: values.storage.recovery_journal.clone(),
        client_history: values.client_history.clone(),
        query_log: values.query_log.clone(),
        async_insert: values.async_insert.clone(),
        backups: values.backups.clone(),
        block_private_url_networks: true,
    };
    let max_message_size = values.native.max_message_size as usize;
    let admission = Admission {
        connections: Counter::new_connections(values.limits.max_clients),
        queries: Counter::new_queries(values.limits.max_running_queries),
    };
    let connections = Connections::new(values.metrics.collect_connections);
    if let Err(error) = listen(
        &addr,
        Some(target.data_dir),
        engine,
        max_message_size,
        admission,
        connections,
        &values.http,
        &values.metrics.prometheus,
        &values.security,
        &values.native.tls,
        &values.logger,
        &values.cluster,
        values.limits.io_threads,
        values.limits.query_workers,
        target.config_path.as_deref(),
        &mut ready,
    ) {
        APPLICATION.fatal(format_args!("{}", OneLine(&error)));
        if let Some(notifier) = ready.take() {
            notifier.notify_error(&error);
        }
        return Ok(false);
    }
    Ok(true)
}

fn listen_address(host: &str, port: u16) -> String {
    crate::args::format_host_port(host, port)
}

/**
 * Bind HTTP only after every resolved address proves to be loopback.
 * The validated socket addresses are used directly, so binding cannot resolve a different host.
 */
fn bind_http(config: &config::HttpConfig) -> CliResult<Option<TcpListener>> {
    if !config.enabled {
        return Ok(None);
    }
    let address = listen_address(&config.host, config.port);
    let addresses: Vec<_> = address
        .to_socket_addrs()
        .map_err(|error| {
            Error::from(error).with_context(format!("cannot resolve HTTP address {address}"))
        })?
        .collect();
    if addresses.is_empty() {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("HTTP address {address} did not resolve to any socket addresses"),
        ));
    }
    if let Some(address) = addresses.iter().find(|address| !address.ip().is_loopback()) {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("HTTP must listen on a loopback address, not {address}"),
        ));
    }
    let listener = TcpListener::bind(addresses.as_slice()).map_err(|error| {
        Error::from(error).with_context(format!("cannot listen on HTTP address {address}"))
    })?;
    Ok(Some(listener))
}

/** Return whether two listener socket addresses conflict on the same port and IP family. */
fn addresses_collide(a: SocketAddr, b: SocketAddr) -> bool {
    if a.port() != b.port() {
        return false;
    }
    match (a.ip(), b.ip()) {
        (IpAddr::V4(ip_a), IpAddr::V4(ip_b)) => {
            ip_a == ip_b || ip_a.is_unspecified() || ip_b.is_unspecified()
        }
        (IpAddr::V6(ip_a), IpAddr::V6(ip_b)) => {
            ip_a == ip_b || ip_a.is_unspecified() || ip_b.is_unspecified()
        }
        _ => false,
    }
}

/**
 * Bind the dedicated Prometheus `/metrics` listener independently of `<http>`.
 *
 * Rejects empty resolution and explicit host/port collisions against `<native>` or `<http>`
 * before binding so misconfigurations fail fast on every OS (including macOS dual-bind cases).
 *
 * # Errors
 *
 * Returns `CONFIGURATION_ERROR` for empty resolution or listener address collisions, and
 * `IO_ERROR` if binding the TCP socket fails.
 */
fn bind_prometheus(
    config: &config::PrometheusConfig,
    http_addr: Option<SocketAddr>,
    native_addr: SocketAddr,
) -> CliResult<Option<(TcpListener, SocketAddr)>> {
    if !config.enabled {
        return Ok(None);
    }
    let address = listen_address(&config.host, config.port);
    let addresses: Vec<_> = address
        .to_socket_addrs()
        .map_err(|error| {
            Error::from(error).with_context(format!(
                "cannot resolve Prometheus metrics address {address}"
            ))
        })?
        .collect();
    if addresses.is_empty() {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("Prometheus metrics address {address} did not resolve to any socket addresses"),
        ));
    }
    if config.port != 0 {
        for &resolved in &addresses {
            if addresses_collide(resolved, native_addr) {
                return Err(Error::new(
                    ErrorCode::ConfigurationError,
                    format!(
                        "Prometheus metrics listener {address} cannot share the same host and port as native listener {native_addr}"
                    ),
                ));
            }
            if let Some(http) = http_addr
                && addresses_collide(resolved, http)
            {
                return Err(Error::new(
                    ErrorCode::ConfigurationError,
                    format!(
                        "Prometheus metrics listener {address} cannot share the same host and port as HTTP listener {http}"
                    ),
                ));
            }
        }
    }
    let listener = TcpListener::bind(addresses.as_slice()).map_err(|error| {
        Error::from(error).with_context(format!(
            "cannot listen on Prometheus metrics address {address}"
        ))
    })?;
    let bound = listener.local_addr()?;
    Ok(Some((listener, bound)))
}

#[allow(clippy::too_many_arguments)]
fn listen(
    addr: &str,
    database: Option<PathBuf>,
    engine: EngineConfig,
    max_message_size: usize,
    admission: Admission,
    connections: Arc<Connections>,
    http: &config::HttpConfig,
    prometheus: &config::PrometheusConfig,
    security: &config::SecurityConfig,
    tls: &config::TlsConfig,
    logger: &config::LoggerConfig,
    nodes_config: &ClusterConfig,
    configured_io_threads: usize,
    configured_query_workers: usize,
    config_path: Option<&Path>,
    ready: &mut Option<crate::daemon::ReadyNotifier>,
) -> CliResult<()> {
    let start_time_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    APPLICATION.information(format_args!("Starting {SERVER_NAME} {VERSION}"));
    APPLICATION.information(format_args!("OS name: {}", system::os_name()));
    APPLICATION.information(format_args!(
        "CPU: {} core(s) ({}), PID: {}",
        system::cpu_cores(),
        std::env::consts::ARCH,
        std::process::id(),
    ));
    if let Some(bytes) = system::physical_memory() {
        APPLICATION.information(format_args!(
            "Available RAM: {} ({bytes} bytes)",
            binary_size(bytes)
        ));
    }
    APPLICATION.information(format_args!(
        "{}",
        format_memory_budget(
            engine.max_server_memory,
            engine.part_cache_bytes,
            engine.uncompressed_cache_bytes,
        )
    ));
    if let Some(warning) = low_open_file_limit_warning(system::open_file_limit()) {
        APPLICATION.warning(format_args!("{warning}"));
    }
    if let Some(path) = config_path {
        APPLICATION.information(format_args!("Config file: {}", path.display()));
    } else {
        APPLICATION.information(format_args!(
            "No {CONFIG_FILE} found; using built-in defaults. Run '{PRODUCT} init' to generate {CONFIG_FILE}."
        ));
    }
    let database = match database {
        Some(path) => path,
        None => default_database()?,
    };
    let native_tls = crate::tls::server_config(tls)?;
    let listener = TcpListener::bind(addr)
        .map_err(|error| Error::from(error).with_context(format!("cannot listen on {addr}")))?;
    let native_address = listener.local_addr()?;
    let http_listener = bind_http(http)?;
    let http_address = http_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?;
    let prometheus_listener = bind_prometheus(prometheus, http_address, native_address)?;
    let prometheus_address = prometheus_listener.as_ref().map(|(_, bound)| *bound);
    let auth_counters = Arc::new(ServerAuthCounters::default());
    let admin_bootstrap = bootstrap::AdminBootstrap::from_env()?;
    let cannot_open =
        |error: Error| error.with_context(format!("cannot open {}", database.display()));
    // The path as given, made absolute but with its symbolic links kept, so the
    // record names the file the way the operator wrote it.
    let absolute = std::path::absolute(&database).map_err(|error| cannot_open(error.into()))?;
    APPLICATION.information(format_args!("Opening database {}", absolute.display()));
    if logger.level.is_some() {
        if let Some(path) = &logger.log {
            APPLICATION.information(format_args!("Log file: {}", path.display()));
        }
        if let Some(path) = &logger.errorlog {
            APPLICATION.information(format_args!("Error log file: {}", path.display()));
        }
    }
    if let Some(path) = &security.audit_log {
        APPLICATION.information(format_args!("Audit log: {}", path.display()));
    }
    if let Some(path) = &engine.recovery_journal {
        APPLICATION.information(format_args!("Recovery journal (PITR): {}", path.display()));
    }
    // Declared before `_owner` so on shutdown `_owner` flushes WALs and releases
    // `system-head.cdb` before `coordinatordb.pid` is unlinked and unlocked.
    let mut _pid_guard: Option<crate::daemon::PidFileGuard> = None;
    let open_started = Instant::now();
    // Kept open until the server stops: it owns recovery, the directory lock, and maintenance.
    let mut _owner = Connection::open_with_config_and_connections(
        &absolute,
        engine.clone(),
        connections.clone(),
    )
    .map_err(cannot_open)?;
    _owner.ensure_system_logs().map_err(cannot_open)?;
    let context = Arc::new(_owner.server_context().map_err(cannot_open)?);
    let access = context.access_store();
    if prometheus_listener.is_some() {
        context.enable_metrics();
    }
    let open_elapsed = open_started.elapsed();
    if let Ok((databases, tables)) = context.catalog_counts() {
        APPLICATION.information(format_args!(
            "Loaded {databases} database(s), {tables} table(s) in {:.3} sec.",
            open_elapsed.as_secs_f64()
        ));
    }
    if let Ok(Some(space)) = context.disk_space() {
        APPLICATION.information(format_args!(
            "Total disk space: {} ({} bytes)",
            binary_size(space.total),
            space.total
        ));
        APPLICATION.information(format_args!(
            "Available disk space: {} ({} bytes)",
            binary_size(space.free),
            space.free
        ));
        if let Some(warning) = low_disk_space_warning(space.free, space.total) {
            APPLICATION.warning(format_args!("{warning}"));
        }
    }
    if let Some(summary) = format_storage_disks(&engine.storage) {
        APPLICATION.information(format_args!("{summary}"));
    }
    let runtime = ServerRuntime::start(&context, configured_io_threads, configured_query_workers)?;
    APPLICATION.information(format_args!(
        "Async I/O runtime ready: {} I/O thread(s), {} SQL worker thread(s).",
        runtime.io_threads(),
        runtime.query_workers(),
    ));
    let self_node_id: Arc<str> = nodes_config.self_node.id.clone().into();
    let self_secret_hash = nodes_config
        .self_node
        .secret
        .as_deref()
        .map(hash_node_secret);
    let replication = if nodes_config.has_replication() {
        let svc = ReplicationService::start(nodes_config, &absolute, Arc::clone(&context))
            .map_err(cannot_open)?;
        APPLICATION.information(format_args!(
            "Replication enabled: self_id={}, role={}, mode={}, replicas={}, read_preference={}",
            nodes_config.self_node.id,
            nodes_config.self_node.role.as_str(),
            nodes_config.replication.mode.as_str(),
            nodes_config.self_node.replicas.len(),
            nodes_config.replication.read_preference.as_str()
        ));
        Some(svc)
    } else {
        None
    };
    let nodes = if nodes_config.has_cluster_nodes() {
        let replica_count: usize = nodes_config.self_node.replicas.len()
            + nodes_config
                .remote_shards
                .iter()
                .map(|shard| shard.replicas.len())
                .sum::<usize>();
        APPLICATION.information(format_args!(
            "Multi-node mode enabled: self_id={}, {} remote shard(s), {} replica(s), placement={:?}, on_node_error={:?}, max_disk_usage_percent={}%",
            nodes_config.self_node.id,
            nodes_config.remote_shards.len(),
            replica_count,
            nodes_config.placement,
            nodes_config.on_node_error,
            nodes_config.max_disk_usage_percent
        ));
        let coordinator = NodeCoordinator::start(
            nodes_config.clone(),
            VERSION,
            Arc::new(NativeNodeTransport::new(runtime.handle())),
            Arc::new(ServerDiskProbe::new(Arc::clone(&context))),
            cluster_log_hook(),
        );
        if let Some(repl) = &replication {
            let r_probe = Arc::clone(repl);
            coordinator.set_local_replication_probe(Some(Arc::new(move || {
                r_probe.local_status_metrics()
            })));
            let r_fence = Arc::clone(repl);
            coordinator.set_epoch_fence_hook(Some(Arc::new(move |peer_epoch| {
                r_fence.fence_if_stale(peer_epoch);
            })));
        }
        context.set_node_source(Some(
            Arc::downgrade(&coordinator) as std::sync::Weak<dyn NodeSource>
        ));
        let dtx_mgr = coordinator.dtx_manager();
        context.set_distributed_transaction_source(Some(
            Arc::downgrade(&dtx_mgr) as std::sync::Weak<dyn DistributedTransactionSource>
        ));
        Some(coordinator)
    } else {
        None
    };
    let dtx_hub = ParticipantTxHub::start(Arc::clone(&context));
    let metastore = if nodes_config.has_metastore() {
        let host = MetastoreHost::start(
            runtime.handle(),
            &absolute,
            listener.local_addr()?,
            native_tls.is_some(),
            nodes_config,
            Arc::clone(&context),
            nodes.clone(),
            replication.clone(),
        )
        .map_err(cannot_open)?;
        APPLICATION.information(format_args!(
            "Embedded Raft metastore enabled: self_id={}, mode={}, max_voters={}, auto_failover={}, failover_timeout_ms={}",
            nodes_config.self_node.id,
            if nodes_config.has_cluster_nodes() { "cluster" } else { "standby" },
            nodes_config.consensus.max_voters,
            nodes_config.consensus.auto_failover,
            nodes_config.consensus.failover_timeout_ms,
        ));
        Some(host)
    } else {
        None
    };
    dtx_hub.set_metastore(metastore.clone());
    if let Some(admin_cfg) = admin_bootstrap {
        if let Some(host) = &metastore {
            host.apply_or_schedule_admin_bootstrap(admin_cfg)?;
        } else {
            match admin_cfg.apply_standalone(&access)? {
                bootstrap::BootstrapOutcome::Bootstrapped(user) => {
                    APPLICATION.information(format_args!(
                        "Authentication: bootstrapped initial SQL admin '{user}' from environment"
                    ));
                }
                bootstrap::BootstrapOutcome::IgnoredUsersExist => {
                    APPLICATION.information(format_args!(
                        "Authentication: ignoring COORDINATORDB_ADMIN_* bootstrap variables because users already exist"
                    ));
                }
            }
        }
    }
    if access.is_anonymous_mode() {
        APPLICATION.warning(format_args!(
            "Authentication: disabled (no users configured); connections run as 'default' without a password."
        ));
    } else {
        let total_users = access.snapshot().users.len();
        APPLICATION.information(format_args!(
            "Authentication: {total_users} SQL user(s) loaded"
        ));
    }
    let deferred_in_doubt =
        reconcile_in_doubt_on_startup(&context, metastore.as_deref()).map_err(cannot_open)?;
    dtx_hub.add_deferred_startup_in_doubt(deferred_in_doubt);
    let database: Arc<Path> = std::fs::canonicalize(&absolute)
        .map_err(|error| cannot_open(error.into()))?
        .into();
    let playground = PlaygroundManager::start(
        listener.local_addr()?,
        &database,
        Arc::clone(&access),
        native_tls.as_ref().and_then(|_| tls.certificate.clone()),
        http.playground.max_upload_size,
    )?;
    let _http_server = match http_listener {
        Some(listener) => Some(HttpServer::start(
            &runtime.handle(),
            listener,
            Arc::clone(&context),
            Arc::clone(&access),
            metastore.clone(),
            Arc::clone(&connections),
            admission.clone(),
            Arc::clone(&auth_counters),
            runtime.workers(),
            nodes.clone(),
            Arc::clone(&playground),
            http.playground.enabled,
            http.sessions.clone(),
        )?),
        None => None,
    };
    let _prometheus_server = match prometheus_listener {
        Some((prom_listener, _)) => Some(PrometheusServer::start(
            &runtime.handle(),
            prom_listener,
            Arc::new(PrometheusState {
                context: Arc::clone(&context),
                access: Arc::clone(&access),
                metastore: metastore.clone(),
                connections: Arc::clone(&connections),
                admission: admission.clone(),
                auth_counters: Arc::clone(&auth_counters),
                workers: runtime.workers(),
                http_sessions: _http_server.as_ref().map(HttpServer::sessions),
                path: prometheus.path.clone(),
                require_auth: prometheus.require_auth,
                include_tables: prometheus.include_tables,
                start_time_seconds,
            }),
        )?),
        None => None,
    };
    listener.set_nonblocking(true)?;
    let async_listener = {
        let _enter = runtime.handle().enter();
        tokio::net::TcpListener::from_std(listener).map_err(|error| {
            Error::from(error).with_context("cannot register native TCP listener")
        })?
    };
    let effective_log_file = if logger.level.is_some() {
        logger
            .log
            .clone()
            .or_else(crate::daemon::background_log_file_from_env)
    } else {
        None
    };
    let runtime_metadata = crate::daemon::ServerMetadata {
        pid: std::process::id(),
        supervisor_pid: None,
        data_dir: absolute.clone(),
        native_addr: native_address.to_string(),
        http_addr: http_address.map(|address| address.to_string()),
        playground: http_address.is_some() && http.playground.enabled,
        config_path: config_path.map(Path::to_path_buf),
        log_file: effective_log_file,
    };
    _pid_guard = Some(crate::daemon::PidFileGuard::acquire(
        &absolute,
        &runtime_metadata,
    )?);

    let native_protocol = if native_tls.is_some() {
        "tcp+tls"
    } else {
        "tcp"
    };
    APPLICATION.information(format_args!(
        "Listening for native protocol ({native_protocol}): {native_address}"
    ));
    if let Some(warning) = exposed_without_tls_warning(native_address, native_tls.is_some()) {
        APPLICATION.warning(format_args!("{warning}"));
    }
    if let Some(address) = http_address {
        APPLICATION.information(format_args!(
            "Listening for HTTP protocol (http): {address}"
        ));
        if http.playground.enabled {
            APPLICATION.information(format_args!("Playground: http://{address}/play"));
        }
    }
    if let Some(address) = prometheus_address {
        APPLICATION.information(format_args!(
            "Listening for Prometheus metrics on http://{address}{}",
            prometheus.path
        ));
        if !address.ip().is_loopback() && !prometheus.require_auth {
            APPLICATION.warning(format_args!(
                "Prometheus metrics listener http://{address}{} is exposed on a non-loopback address without authentication.",
                prometheus.path
            ));
        }
        if prometheus.require_auth && access.is_anonymous_mode() {
            APPLICATION.warning(format_args!(
                "Prometheus <require_auth> is enabled, but no users are configured; loopback scrapes use anonymous default access and non-loopback scrapes will be rejected."
            ));
        }
    }
    APPLICATION.information(format_args!("Ready for connections."));
    let mut heartbeat = ready
        .take()
        .and_then(|notifier| notifier.notify_ready(&runtime_metadata));

    let workers = runtime.workers();
    let dtx_hub_shutdown = Arc::clone(&dtx_hub);
    let mut metastore_shutdown = metastore.clone();
    runtime.block_on(async move {
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        let mut heartbeat_interval = heartbeat.as_ref().map(|writer| {
            let period = writer.period();
            let mut interval =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval
        });
        loop {
            let (stream, peer_address) = tokio::select! {
                signal = &mut shutdown => {
                    APPLICATION.information(format_args!(
                        "Received {signal}; shutting down."
                    ));
                    break;
                }
                _ = async {
                    if let Some(interval) = heartbeat_interval.as_mut() {
                        interval.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if let Some(writer) = heartbeat.as_mut()
                        && !writer.send_heartbeat()
                    {
                        heartbeat = None;
                        heartbeat_interval = None;
                    }
                    continue;
                }
                accepted = async_listener.accept() => match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        let error = Error::from(error).with_context("cannot accept a client");
                        TCP_SERVER.error(format_args!("{}", OneLine(&error)));
                        tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                        continue;
                    }
                },
            };
            let connected_time = unix_seconds();
            let local_address = stream.local_addr().ok();
            let addresses = local_address.map(|local| (peer_address, local));
            let peer = peer_address.to_string();
            let connection_permit = admission.connections.acquire();
            let database = Arc::clone(&database);
            let context = Arc::clone(&context);
            let workers = Arc::clone(&workers);
            let admission = admission.clone();
            let auth_counters = Arc::clone(&auth_counters);
            let connections = Arc::clone(&connections);
            let access = Arc::clone(&access);
            let playground = Arc::clone(&playground);
            let native_tls = native_tls.clone();
            let nodes = nodes.clone();
            let dtx_hub = Arc::clone(&dtx_hub);
            let replication = replication.clone();
            let metastore = metastore.clone();
            let self_node_id = Arc::clone(&self_node_id);
            tokio::spawn(async move {
                TCP_SERVER.information(format_args!("(from {peer}) Client connected."));
                if let Err(error) = run_native_connection(
                    stream,
                    peer.clone(),
                    database,
                    context,
                    workers,
                    nodes,
                    dtx_hub,
                    replication,
                    metastore,
                    self_node_id,
                    self_secret_hash,
                    max_message_size,
                    admission,
                    auth_counters,
                    connection_permit,
                    native_tls,
                    connections,
                    access,
                    playground,
                    addresses,
                    connected_time,
                )
                .await
                {
                    TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(&error)));
                }
                TCP_SERVER.information(format_args!("(from {peer}) Client disconnected."));
            });
        }
    });

    // Explicit shutdown order: stop HTTP, Prometheus, and async I/O/query workers first, drain any
    // pending async insert buckets while the engine is still open, then flush WALs and
    // release `system-head.cdb` via `_owner`, and unlink/unlock `coordinatordb.pid` last.
    drop(_http_server);
    drop(_prometheus_server);
    dtx_hub_shutdown.set_metastore(None);
    if let Some(host) = metastore_shutdown.take() {
        host.shutdown_blocking();
        drop(host);
    }
    drop(runtime);
    match _owner.flush_async_insert_queue_stats(None) {
        Ok(stats) => {
            if stats.buckets > 0 || stats.failed_buckets > 0 {
                APPLICATION.information(format_args!(
                    "Flushed async insert queue on shutdown: {} bucket(s), {} row(s), {} failed bucket(s).",
                    stats.buckets, stats.rows, stats.failed_buckets
                ));
            }
        }
        Err(error) => {
            APPLICATION.warning(format_args!(
                "Failed to flush async insert queue on shutdown: {}",
                OneLine(&error)
            ));
        }
    }
    drop(_owner);
    APPLICATION.information(format_args!("Shutdown complete."));
    drop(_pid_guard);
    Ok(())
}

/** Wait for the first OS termination signal (`SIGTERM` or `SIGINT`) to initiate graceful shutdown. */
async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        match (sigterm.as_mut(), sigint.as_mut()) {
            (Some(term), Some(int)) => {
                tokio::select! {
                    _ = term.recv() => "SIGTERM",
                    _ = int.recv() => "SIGINT",
                }
            }
            (Some(term), None) => {
                let _ = term.recv().await;
                "SIGTERM"
            }
            (None, Some(int)) => {
                let _ = int.recv().await;
                "SIGINT"
            }
            (None, None) => {
                let _ = tokio::signal::ctrl_c().await;
                "SIGINT"
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

/**
 * The configuration file `serve` reads without `--config`: `config.xml` in the
 * current directory, or else `config.xml` next to the executable, whichever exists
 * first.
 *
 * The current directory comes first: a server started
 * in a project directory takes that project's file, and an executable started from
 * anywhere else still finds the file installed beside it.
 *
 * # Returns
 *
 * The path of the file found, relative for the current directory (`config::load`
 * makes it absolute), or `None` when neither file exists.
 *
 * # Errors
 *
 * * `IO_ERROR` `cannot read <path>: ...` - whether a file exists cannot be told,
 *   such as when its directory cannot be searched.
 * * The errors of [`executable_directory`] - there is no `config.xml` in the
 *   current directory, and the executable's directory cannot be found.
 *
 * # Examples
 *
 * ```text
 * $ cd /srv/app && coordinatordb serve   # reads /srv/app/config.xml if it exists
 * ```
 */
pub(crate) fn default_config() -> CliResult<Option<PathBuf>> {
    let exists = |path: &Path| {
        path.try_exists().map_err(|error| {
            Error::from(error).with_context(format!("cannot read {}", path.display()))
        })
    };
    let current = PathBuf::from(CONFIG_FILE);
    if exists(&current)? {
        return Ok(Some(current));
    }
    let beside = executable_directory("--config PATH")?.join(CONFIG_FILE);
    Ok(exists(&beside)?.then_some(beside))
}

/**
 * The default database directory: the directory of the running `coordinatordb`
 * executable, so `<db>-head.cdb` and `<db>-data-N.cdb` live right beside the binary whatever the current
 * directory is.
 *
 * # Errors
 *
 * The errors of [`executable_directory`]; `--path` must name the database directory then.
 */
pub(crate) fn default_database() -> CliResult<PathBuf> {
    executable_directory("--path PATH")
}

/**
 * The directory of the running executable, where the default files live.
 *
 * # Parameters
 *
 * * `option` - the option that names the file instead, for the error message.
 *
 * # Errors
 *
 * * `IO_ERROR` - the operating system cannot report the executable path.
 * * `CONFIGURATION_ERROR` `cannot find the executable directory; pass <option>` -
 *   the path has no parent directory.
 */
fn executable_directory(option: &str) -> CliResult<PathBuf> {
    let executable = std::env::current_exe()?;
    let directory = executable.parent().ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot find the executable directory; pass {option}"),
        )
    })?;
    Ok(directory.to_owned())
}

/**
 * Serve one client until it disconnects: answer its hello on the client's own
 * connection (see [`greet`]), then read a request, run it, send the response.
 *
 * Every request gets a response: the result set or the engine error for SQL, the
 * candidates for a completion, or the error of a malformed request (see
 * `protocol::decode_request`).
 *
 * # Parameters
 *
 * * `peer` - the client's address, for the log.
 * * `database` - the server data directory; opening a connection shares its catalog
 *   and persistent table state with the other sessions.
 *
 * # Errors
 *
 * The errors that end the session, which the caller logs:
 *
 * * `IO_ERROR` - the socket fails, or the client closes it in the middle of a frame;
 * * `PROTOCOL_ERROR` `frame exceeds the configured limit` - the client announces an
 *   oversized frame.
 *
 * A clean disconnect is `Ok(())`, also before the hello, and so is a refused hello
 * (see [`greet`]), which is already logged.
 */
/** Explicit lifecycle states of one asynchronous native TCP/TLS client connection. */
enum NativeConnState {
    /** Performing async TCP/TLS handshake and verifying the connection admission permit. */
    Handshaking(tokio::net::TcpStream),
    /** Waiting for the client's opening `REQUEST_HELLO`, authenticating, and opening the session. */
    AwaitingHello {
        stream: crate::tls::AsyncServerStream,
        permit: Option<Permit>,
    },
    /** Authenticated and idle between requests (holds zero OS threads). */
    Idle {
        stream: crate::tls::AsyncServerStream,
        client: Box<ClientSession>,
        _permit: Permit,
    },
    /** Authenticated Raft metastore peer session served purely async on the Tokio reactor. */
    Metastore {
        stream: crate::tls::AsyncServerStream,
        host: Arc<MetastoreHost>,
    },
    /** Draining session-end cleanup (`repl_session`, `client_history` flush) before closing. */
    Closing {
        client: Option<Box<ClientSession>>,
        result: CliResult<()>,
    },
}

enum GreetOutcome {
    Sql(Box<ClientSession>),
    Metastore(Arc<MetastoreHost>),
}

/**
 * Serve one native TCP/TLS client asynchronously on the shared Tokio I/O runtime,
 * dispatching blocking SQL execution onto the shared [`QueryWorkerPool`].
 */
#[allow(clippy::too_many_arguments)]
async fn run_native_connection(
    stream: tokio::net::TcpStream,
    peer: String,
    database: Arc<Path>,
    context: Arc<ServerContext>,
    workers: Arc<QueryWorkerPool>,
    nodes: Option<Arc<NodeCoordinator>>,
    dtx_hub: Arc<ParticipantTxHub>,
    replication: Option<Arc<ReplicationService>>,
    metastore: Option<Arc<MetastoreHost>>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    admission: Admission,
    auth_counters: Arc<ServerAuthCounters>,
    mut connection_permit: Option<Permit>,
    tls: Option<Arc<rustls::ServerConfig>>,
    connections: Arc<Connections>,
    access: Arc<coordinator::AccessStore>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<()> {
    let mut state = NativeConnState::Handshaking(stream);

    loop {
        state = match state {
            NativeConnState::Handshaking(tcp) => {
                const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
                tcp.set_nodelay(true)?;
                let mut stream = match tokio::time::timeout(
                    HANDSHAKE_TIMEOUT,
                    crate::tls::accept_async(tcp, tls.clone()),
                )
                .await
                {
                    Ok(res) => res?,
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::TimeoutExceeded,
                            "TLS handshake timed out",
                        ));
                    }
                };
                let permit = connection_permit.take();
                if permit.is_none() && metastore.is_none() {
                    admission.connections.record_rejection();
                    // Drain the client's HELLO frame before refusing and closing: closing a TCP
                    // socket while client bytes are still unread triggers RST on Linux, which can
                    // raise BrokenPipe/ConnectionReset before the client reads TOO_MANY_CONNECTIONS.
                    const REFUSAL_HELLO_TIMEOUT: Duration = Duration::from_secs(2);
                    const MAX_HELLO_FRAME: usize = 64 * 1024;
                    let _ = tokio::time::timeout(
                        REFUSAL_HELLO_TIMEOUT,
                        read_frame_with_limit_async(&mut stream, MAX_HELLO_FRAME),
                    )
                    .await;
                    let error = Error::new(
                        ErrorCode::TooManyConnections,
                        format!(
                            "Too many simultaneous connections. Maximum: {}",
                            admission.connections.limit
                        ),
                    );
                    let payload = refuse(&peer, &error, max_message_size);
                    let _ = tokio::time::timeout(
                        HANDSHAKE_TIMEOUT,
                        write_frame_with_limit_async(&mut stream, &payload, max_message_size),
                    )
                    .await;
                    let _ = tokio::time::timeout(
                        HANDSHAKE_TIMEOUT,
                        tokio::io::AsyncWriteExt::shutdown(&mut stream),
                    )
                    .await;
                    return Ok(());
                }
                NativeConnState::AwaitingHello { stream, permit }
            }
            NativeConnState::AwaitingHello { mut stream, permit } => {
                let Some(outcome) = greet_async(
                    &mut stream,
                    &peer,
                    Arc::clone(&database),
                    Arc::clone(&context),
                    nodes.clone(),
                    Arc::clone(&dtx_hub),
                    replication.clone(),
                    metastore.clone(),
                    Arc::clone(&self_node_id),
                    self_secret_hash,
                    max_message_size,
                    permit.is_some(),
                    &admission.connections,
                    &auth_counters,
                    Arc::clone(&connections),
                    Arc::clone(&access),
                    Arc::clone(&playground),
                    addresses,
                    connected_time,
                )
                .await?
                else {
                    return Ok(());
                };
                match outcome {
                    GreetOutcome::Sql(client) => NativeConnState::Idle {
                        stream,
                        client,
                        _permit: permit.unwrap_or_else(|| admission.connections.uncounted()),
                    },
                    GreetOutcome::Metastore(host) => {
                        // Release any client connection slot so Raft peers never consume SQL client capacity.
                        drop(permit);
                        NativeConnState::Metastore { stream, host }
                    }
                }
            }
            NativeConnState::Metastore { mut stream, host } => {
                match read_frame_with_limit_async(&mut stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let response = match decode_request(&frame) {
                            Ok(Request::MetastoreRpc { kind, payload }) => {
                                match host.handle_wire_rpc(kind, payload).await {
                                    Ok(bytes) => bytes,
                                    Err(err) => refuse(&peer, &err, max_message_size),
                                }
                            }
                            Ok(_) => refuse(
                                &peer,
                                &Error::new(
                                    ErrorCode::ProtocolError,
                                    "metastore session accepts only REQUEST_RAFT_* frames",
                                ),
                                max_message_size,
                            ),
                            Err(err) => refuse(&peer, &err, max_message_size),
                        };
                        const METASTORE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
                        match tokio::time::timeout(
                            METASTORE_WRITE_TIMEOUT,
                            write_frame_with_limit_async(&mut stream, &response, max_message_size),
                        )
                        .await
                        {
                            Ok(Ok(())) => NativeConnState::Metastore { stream, host },
                            Ok(Err(err)) => NativeConnState::Closing {
                                client: None,
                                result: Err(err.into()),
                            },
                            Err(_) => NativeConnState::Closing {
                                client: None,
                                result: Err(Error::new(
                                    ErrorCode::TimeoutExceeded,
                                    "metastore RPC response write timed out",
                                )),
                            },
                        }
                    }
                    Ok(None) => NativeConnState::Closing {
                        client: None,
                        result: Ok(()),
                    },
                    Err(err) => NativeConnState::Closing {
                        client: None,
                        result: Err(err.into()),
                    },
                }
            }
            NativeConnState::Idle {
                mut stream,
                client,
                _permit,
            } => match read_frame_with_limit_async(&mut stream, max_message_size).await {
                Ok(Some(request)) => {
                    match dispatch_native_request(
                        &mut stream,
                        &peer,
                        client,
                        request,
                        &workers,
                        max_message_size,
                        &admission,
                    )
                    .await
                    {
                        DispatchOutcome::Continue(client) => NativeConnState::Idle {
                            stream,
                            client,
                            _permit,
                        },
                        DispatchOutcome::Close { client, result } => {
                            NativeConnState::Closing { client, result }
                        }
                    }
                }
                Ok(None) => NativeConnState::Closing {
                    client: Some(client),
                    result: Ok(()),
                },
                Err(err) => NativeConnState::Closing {
                    client: Some(client),
                    result: Err(err.into()),
                },
            },
            NativeConnState::Closing { client, result } => {
                if let Some(mut client) = client {
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Some(gtx_id) = client.db.active_dtx_id() {
                            client.db.abort_prepared_tx();
                            client.db.set_active_dtx_id(None);
                            if let Some(nodes) = client.nodes.as_ref() {
                                nodes.abort_distributed_tx(gtx_id);
                            }
                        }
                        client.repl_session.clear_all(&client.context);
                        if client.wrote_history {
                            let _ = client.db.flush_system_logs();
                        }
                        drop(client);
                    })
                    .await;
                }
                return result;
            }
        };
    }
}

/** One accepted SQL session and its introspection metadata (`Send` across the shared worker pool). */
struct ClientSession {
    db: Connection,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    dtx_hub: Arc<ParticipantTxHub>,
    replication: Option<Arc<ReplicationService>>,
    metastore: Option<Arc<MetastoreHost>>,
    access: Arc<coordinator::AccessStore>,
    self_node_id: Arc<str>,
    local_only: bool,
    authenticated_as_node: bool,
    is_replication: bool,
    repl_session: ReplicationSessionState,
    connection: Option<ConnectionGuard>,
    process_client: ClientInfo,
    user: String,
    playground: Arc<PlaygroundManager>,
    /** Whether this session recorded any interactive history entries to flush on disconnect. */
    wrote_history: bool,
}

impl ClientSession {
    /**
     * Whether this session is currently authorized to run inter-node cluster RPCs and apply
     * forwarded shard [`coordinator::ExecutionIdentity`] contexts.
     *
     * Requires a `HELLO_FLAG_LOCAL_ONLY` (or replication) handshake plus either a verified
     * `<self><secret>`, anonymous mode, or an active `ADMIN` account in the live [`AccessStore`].
     */
    fn is_authorized_inter_node(&self) -> bool {
        is_authorized_inter_node(
            self.local_only,
            self.authenticated_as_node,
            &self.user,
            &self.access,
        )
    }
}

/**
 * Pure inter-node authorization check shared by [`ClientSession::is_authorized_inter_node`]
 * and unit tests.
 */
fn is_authorized_inter_node(
    local_only: bool,
    authenticated_as_node: bool,
    user: &str,
    access: &coordinator::AccessStore,
) -> bool {
    local_only && (authenticated_as_node || access.is_anonymous_mode() || access.is_admin(user))
}

/** Original session access state restored when [`ScopedShardIdentity`] drops. */
enum ShardRestorePolicy {
    /** No identity switch was activated; leave the connection untouched on drop. */
    Unchanged,
    /** Restore unrestricted inter-node access (`NodeAllowAllAccess`) and prior session identity. */
    NodeAllowAll {
        user: String,
        active_roles: coordinator::ActiveRoleSet,
    },
    /** Restore the session's live [`coordinator::AccessStore`] policy and prior session identity. */
    SessionAccess {
        access: Arc<coordinator::AccessStore>,
        user: String,
        active_roles: coordinator::ActiveRoleSet,
    },
}

/**
 * RAII guard temporarily switching an authorized inter-node shard [`Connection`] to the
 * end-user's [`coordinator::ExecutionIdentity`] so `ROW POLICY`, RBAC, and `SETTINGS PROFILE`
 * rules apply identically across shards while avoiding duplicate quota and concurrency accounting.
 */
struct ScopedShardIdentity<'a> {
    db: &'a mut Connection,
    restore: ShardRestorePolicy,
}

impl<'a> ScopedShardIdentity<'a> {
    /**
     * Apply `identity` onto `db` when `allow_identity_switch` is true and `identity` names a
     * real end-user; returns an RAII guard that restores the connection's prior access policy,
     * username, and active role set on drop.
     *
     * Set `restore_node_allow_all` to `true` when `db`'s baseline policy is unrestricted
     * inter-node access (secret-authenticated node sessions and `ParticipantTxHub` connections),
     * or `false` when `db` belongs to an admin/anonymous inter-node session backed by `access`.
     */
    fn enter(
        db: &'a mut Connection,
        identity: Option<&coordinator::ExecutionIdentity>,
        allow_identity_switch: bool,
        restore_node_allow_all: bool,
        access: &Arc<coordinator::AccessStore>,
        metastore: Option<&Arc<MetastoreHost>>,
    ) -> Self {
        if allow_identity_switch
            && let Some(id) = identity
            && !id.user.is_empty()
            && id.user != crate::cluster_transport::NODE_AUTH_USER
        {
            if access.sql_version() < id.access_version
                && let Some(host) = metastore
            {
                let _ = host.sync_access_now();
            }
            let prev_user = db.current_user().to_owned();
            let prev_roles = db.active_roles();
            let restore = if restore_node_allow_all {
                ShardRestorePolicy::NodeAllowAll {
                    user: prev_user,
                    active_roles: prev_roles,
                }
            } else {
                ShardRestorePolicy::SessionAccess {
                    access: Arc::clone(access),
                    user: prev_user,
                    active_roles: prev_roles,
                }
            };
            db.set_select_access(Arc::clone(access) as Arc<dyn coordinator::SelectAccess>);
            db.set_user(&id.user);
            db.set_active_roles(id.active_roles.clone());
            db.set_skip_quota_and_concurrency(true);
            return Self { db, restore };
        }
        Self {
            db,
            restore: ShardRestorePolicy::Unchanged,
        }
    }
}

impl Drop for ScopedShardIdentity<'_> {
    fn drop(&mut self) {
        match &self.restore {
            ShardRestorePolicy::Unchanged => {}
            ShardRestorePolicy::NodeAllowAll { user, active_roles } => {
                self.db.set_skip_quota_and_concurrency(false);
                self.db.set_select_access(Arc::new(NodeAllowAllAccess));
                self.db.set_user(user);
                self.db.set_active_roles(active_roles.clone());
            }
            ShardRestorePolicy::SessionAccess {
                access,
                user,
                active_roles,
            } => {
                self.db.set_skip_quota_and_concurrency(false);
                self.db
                    .set_select_access(Arc::clone(access) as Arc<dyn coordinator::SelectAccess>);
                self.db.set_user(user);
                self.db.set_active_roles(active_roles.clone());
            }
        }
    }
}

/** Clone `base` with `user` and `is_internal = false` when a shard identity is active. */
fn process_client_for_identity(
    base: &ClientInfo,
    identity: Option<&coordinator::ExecutionIdentity>,
    allow_identity_switch: bool,
) -> ClientInfo {
    let mut out = base.clone();
    if allow_identity_switch
        && let Some(id) = identity
        && !id.user.is_empty()
        && id.user != crate::cluster_transport::NODE_AUTH_USER
    {
        out.user = id.user.clone();
        out.is_internal = false;
    }
    out
}

impl Drop for ClientSession {
    fn drop(&mut self) {
        if let Some(gtx_id) = self.db.active_dtx_id() {
            self.db.abort_prepared_tx();
            self.db.set_active_dtx_id(None);
            if let Some(nodes) = self.nodes.as_ref() {
                nodes.abort_distributed_tx(gtx_id);
            }
        }
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ClientSession>();
};

/**
 * Answer the opening `REQUEST_HELLO` asynchronously, authenticating before opening the
 * session's [`Connection`] off the I/O reactor (`spawn_blocking` so handshakes cannot
 * block behind a saturated SQL [`QueryWorkerPool`]).
 */
/** Unrestricted access policy for authenticated inter-node cluster/replication sessions. */
struct NodeAllowAllAccess;

impl coordinator::SelectAccess for NodeAllowAllAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn statement_allowed(
        &self,
        _user: &str,
        _privilege: coordinator::Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        true
    }

    fn is_unrestricted(&self) -> bool {
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn greet_async(
    stream: &mut AsyncServerStream,
    peer: &str,
    database: Arc<Path>,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    dtx_hub: Arc<ParticipantTxHub>,
    replication: Option<Arc<ReplicationService>>,
    metastore: Option<Arc<MetastoreHost>>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    has_connection_permit: bool,
    connection_counter: &Counter,
    auth_counters: &ServerAuthCounters,
    connections: Arc<Connections>,
    access: Arc<coordinator::AccessStore>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<Option<GreetOutcome>> {
    const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
    const MAX_HELLO_FRAME: usize = 64 * 1024;
    let frame_opt = match tokio::time::timeout(
        HELLO_TIMEOUT,
        read_frame_with_limit_async(stream, MAX_HELLO_FRAME),
    )
    .await
    {
        Ok(res) => res?,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "HELLO handshake timed out",
            ));
        }
    };
    let Some(request) = frame_opt else {
        return Ok(None);
    };
    let refusal = match decode_request(&request) {
        Ok(Request::Hello {
            protocol: PROTOCOL_VERSION,
            flags,
            client_version,
            client_name,
            os_user,
            client_hostname,
            client_agent,
            client_revision,
            user,
            password,
            database: current,
        }) => {
            let local_only = (flags & HELLO_FLAG_LOCAL_ONLY) != 0;
            let is_replication = (flags & HELLO_FLAG_REPLICATION) != 0;
            let is_metastore = (flags & HELLO_FLAG_METASTORE) != 0;
            let (authentication, authenticated_as_node) = if (local_only
                || is_replication
                || is_metastore)
                && let Some(expected_hash) = self_secret_hash
            {
                let result = if verify_node_secret(&expected_hash, password) {
                    Ok(())
                } else {
                    auth_counters.record_node_failure();
                    Err(Error::new(ErrorCode::AccessDenied, "Invalid node secret"))
                };
                crate::audit::authentication(
                    "node",
                    user,
                    peer,
                    result.is_ok(),
                    result.as_ref().err().map(Error::error_code),
                );
                (result, true)
            } else {
                let access_for_auth = Arc::clone(&access);
                let user_owned = user.to_owned();
                let pass_owned = password.to_owned();
                let mut result = tokio::task::spawn_blocking(move || {
                    access_for_auth.authenticate(&user_owned, &pass_owned)
                })
                .await
                .unwrap_or_else(|_| Err(Error::internal("authentication task failed")));
                if let Err(ref err) = result
                    && matches!(
                        err.error_code(),
                        ErrorCode::AuthenticationFailed | ErrorCode::AccountDisabled
                    )
                    && let Some(ref host) = metastore
                {
                    let host_clone = Arc::clone(host);
                    let access_retry = Arc::clone(&access);
                    let user_retry = user.to_owned();
                    let pass_retry = password.to_owned();
                    result = tokio::task::spawn_blocking(move || {
                        let _ = host_clone.sync_access_now();
                        access_retry.authenticate(&user_retry, &pass_retry)
                    })
                    .await
                    .unwrap_or_else(|_| Err(Error::internal("authentication retry task failed")));
                }
                if result.is_err() {
                    auth_counters.record_native_failure();
                }
                crate::audit::authentication(
                    "native",
                    user,
                    peer,
                    result.is_ok(),
                    result.as_ref().err().map(Error::error_code),
                );
                (result, false)
            };
            match authentication {
                Err(error) => error,
                Ok(()) => {
                    if (local_only || is_metastore || is_replication)
                        && !authenticated_as_node
                        && !access.is_anonymous_mode()
                        && !access.is_admin(user)
                    {
                        auth_counters.record_native_failure();
                        Error::new(
                            ErrorCode::AccessDenied,
                            "Inter-node session requires node secret or admin privilege",
                        )
                    } else if is_metastore {
                        if let Some(host) = metastore {
                            match tokio::time::timeout(
                                HELLO_TIMEOUT,
                                write_frame_with_limit_async(
                                    stream,
                                    &hello_response(VERSION, "default", max_message_size as u32),
                                    max_message_size,
                                ),
                            )
                            .await
                            {
                                Ok(res) => res?,
                                Err(_) => {
                                    return Err(Error::new(
                                        ErrorCode::TimeoutExceeded,
                                        "metastore HELLO reply write timed out",
                                    ));
                                }
                            }
                            return Ok(Some(GreetOutcome::Metastore(host)));
                        }
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "embedded Raft metastore is not enabled on this server",
                        )
                    } else if !has_connection_permit && !authenticated_as_node {
                        connection_counter.record_rejection();
                        Error::new(
                            ErrorCode::TooManyConnections,
                            format!(
                                "Too many simultaneous connections. Maximum: {}",
                                connection_counter.limit()
                            ),
                        )
                    } else {
                        let current = if current.is_empty() {
                            "default".to_owned()
                        } else {
                            current.to_owned()
                        };
                        let open_ctx = Arc::clone(&context);
                        let open_access = Arc::clone(&access);
                        let open_db_path = Arc::clone(&database);
                        let current_for_open = current.clone();
                        let auth_user = user.to_owned();
                        let opened =
                            tokio::task::spawn_blocking(move || -> Result<Connection, Error> {
                                let mut db =
                                    Connection::open_with_context(&open_ctx).map_err(|error| {
                                        error.with_context(format!(
                                            "cannot open {}",
                                            open_db_path.display()
                                        ))
                                    })?;
                                let policy: Arc<dyn coordinator::SelectAccess> =
                                    if authenticated_as_node {
                                        Arc::new(NodeAllowAllAccess)
                                    } else {
                                        open_access
                                    };
                                db.reset_for_request(Some(&current_for_open), policy)?;
                                db.set_user(&auth_user);
                                Ok(db)
                            })
                            .await
                            .unwrap_or_else(|_| Err(Error::internal("session open task failed")));
                        match opened {
                            Ok(db) => {
                                match tokio::time::timeout(
                                    HELLO_TIMEOUT,
                                    write_frame_with_limit_async(
                                        stream,
                                        &hello_response(VERSION, &current, max_message_size as u32),
                                        max_message_size,
                                    ),
                                )
                                .await
                                {
                                    Ok(res) => res?,
                                    Err(_) => {
                                        return Err(Error::new(
                                            ErrorCode::TimeoutExceeded,
                                            "HELLO reply write timed out",
                                        ));
                                    }
                                }
                                let connection =
                                    addresses.and_then(|(peer_address, local_address)| {
                                        connections.register(
                                            peer_address,
                                            local_address,
                                            client_name,
                                            client_version,
                                            user,
                                            connected_time,
                                        )
                                    });
                                let mut process_client = addresses
                                    .map(|(peer_address, local_address)| {
                                        client_info(
                                            peer_address,
                                            local_address,
                                            client_name,
                                            client_version,
                                            user,
                                            ClientMetadata {
                                                os_user,
                                                client_hostname,
                                                client_agent,
                                                client_revision,
                                            },
                                        )
                                    })
                                    .unwrap_or_default();
                                process_client.connection_id =
                                    Some(connection.as_ref().map_or_else(
                                        || QueryId::random().bits(),
                                        ConnectionGuard::id,
                                    ));
                                process_client.is_internal = local_only || is_replication;
                                return Ok(Some(GreetOutcome::Sql(Box::new(ClientSession {
                                    db,
                                    context,
                                    nodes,
                                    dtx_hub,
                                    replication,
                                    metastore,
                                    access,
                                    self_node_id,
                                    local_only: local_only || is_replication,
                                    authenticated_as_node,
                                    is_replication,
                                    repl_session: ReplicationSessionState::default(),
                                    connection,
                                    process_client,
                                    user: user.to_owned(),
                                    playground,
                                    wrote_history: false,
                                }))));
                            }
                            Err(error) => error,
                        }
                    }
                }
            }
        }
        Ok(Request::Hello { protocol, .. }) => Error::new(
            ErrorCode::ProtocolError,
            format!(
                "unsupported protocol version {protocol} (the server speaks {PROTOCOL_VERSION})"
            ),
        ),
        Ok(_) => Error::new(ErrorCode::ProtocolError, "expected a hello request"),
        Err(error) => error,
    };
    match tokio::time::timeout(
        HELLO_TIMEOUT,
        write_frame_with_limit_async(
            stream,
            &refuse(peer, &refusal, max_message_size),
            max_message_size,
        ),
    )
    .await
    {
        Ok(res) => res?,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "HELLO refusal write timed out",
            ));
        }
    }
    Ok(None)
}

/** Transition returned by [`dispatch_native_request`] to the connection state machine. */
enum DispatchOutcome {
    /** Return to `NativeConnState::Idle` and await the next request frame. */
    Continue(Box<ClientSession>),
    /** Transition to `NativeConnState::Closing` to clean up `client` and exit. */
    Close {
        client: Option<Box<ClientSession>>,
        result: CliResult<()>,
    },
}

/**
 * Dispatch one decoded native protocol frame from `Idle`:
 * - lightweight control RPCs (`NodeStatus`, `ShufflePrepare/Push/Eof/Abort`) bypass the
 *   SQL [`QueryWorkerPool`];
 * - streaming reads (`QueryStream`, `DagStageStream`) pump encoded frames through a bounded
 *   async channel with backpressure and reactive disconnect cancellation;
 * - streaming `INSERT` feeds incoming data frames through a bounded async channel;
 * - standard SQL / completion / history / replication requests execute on the shared
 *   [`QueryWorkerPool`] while `tokio::select!` monitors the TCP socket for disconnect.
 */
async fn dispatch_native_request(
    stream: &mut AsyncServerStream,
    peer: &str,
    mut client: Box<ClientSession>,
    request: Vec<u8>,
    workers: &Arc<QueryWorkerPool>,
    max_message_size: usize,
    admission: &Admission,
) -> DispatchOutcome {
    // Peek lightweight control and streaming request kinds before touching the worker pool.
    enum RouteKind {
        FastResponse(Vec<u8>),
        FastShufflePush {
            exchange_id: u128,
            input_idx: u16,
            wire_bytes: Vec<u8>,
        },
        StreamQuery {
            sql: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        StreamTxQuery {
            gtx_id: u128,
            current_db: String,
            sql: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        StreamDagStage(Box<coordinator_cluster::DagStageStreamRequest>),
        StreamSearchScatter(Box<coordinator_cluster::SearchScatterRequest>),
        StreamFetchByLocator(Box<coordinator_cluster::FetchByLocatorRequest>),
        StreamInsert {
            prefix: String,
            format: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
            shard_rpc: bool,
        },
        StreamTxInsert {
            gtx_id: u128,
            current_db: String,
            prefix: String,
            format: String,
            settings: Vec<coordinator_sql::Setting>,
            identity: Option<coordinator::ExecutionIdentity>,
        },
        WorkerRequest,
    }

    let route = match decode_request(&request) {
        Ok(Request::NodeStatus) => {
            let payload = match client.context.disk_space() {
                Ok(space) => {
                    let (free_bytes, total_bytes) =
                        space.map_or((0, 0), |space| (space.free, space.total));
                    let (readonly, extra) = if let Some(repl) = &client.replication {
                        let (ro, epoch, applied_lsn, lag_ms, state) = repl.local_status_metrics();
                        (
                            ro,
                            vec![
                                ("shard_epoch".to_owned(), epoch.to_string()),
                                ("applied_lsn".to_owned(), applied_lsn.to_string()),
                                ("lag_ms".to_owned(), lag_ms.to_string()),
                                ("replication_state".to_owned(), state),
                            ],
                        )
                    } else {
                        (client.context.is_readonly(), Vec::new())
                    };
                    node_status_response(&NodeStatusPayload {
                        free_bytes,
                        total_bytes,
                        readonly,
                        node_id: client.self_node_id.to_string(),
                        server_version: VERSION.to_owned(),
                        extra,
                    })
                }
                Err(error) => refuse(peer, &error, max_message_size),
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShufflePrepare(req)) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                match nodes.exchange_hub().prepare(
                    req.exchange_id,
                    &req.inputs,
                    req.buffer_bytes,
                    Duration::from_millis(req.timeout_ms),
                ) {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                )
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShufflePush {
            exchange_id,
            input_idx,
            wire_bytes,
        }) => {
            if !client.is_authorized_inter_node() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                ))
            } else if client.nodes.is_none() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                ))
            } else {
                RouteKind::FastShufflePush {
                    exchange_id,
                    input_idx,
                    wire_bytes: wire_bytes.to_vec(),
                }
            }
        }
        Ok(Request::ShuffleEof {
            exchange_id,
            input_idx,
            sender_id,
        }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                match nodes
                    .exchange_hub()
                    .mark_eof(exchange_id, input_idx, sender_id)
                {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                )
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::ShuffleAbort {
            exchange_id,
            reason,
        }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.as_ref() {
                nodes.exchange_hub().abort(
                    exchange_id,
                    Error::new(ErrorCode::QueryWasCancelled, reason.to_owned()),
                );
                ok_empty_response()
            } else {
                ok_empty_response()
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::KillBackup { backup_id }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "cluster kill backup RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match client.db.kill_local_backup(backup_id) {
                    Ok(cancelled) => kill_backup_response(cancelled),
                    Err(err) => refuse(peer, &err, max_message_size),
                }
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::SearchReleaseSnapshot { snapshot_token }) => {
            let payload = if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                let _ = client.db.release_search_snapshot(snapshot_token);
                ok_empty_response()
            };
            RouteKind::FastResponse(payload)
        }
        Ok(Request::MetastoreRpc { .. }) => RouteKind::FastResponse(refuse(
            peer,
            &Error::new(
                ErrorCode::ProtocolError,
                "metastore RPC requires a HELLO_FLAG_METASTORE session",
            ),
            max_message_size,
        )),
        Ok(Request::QueryStream(sql)) => RouteKind::StreamQuery {
            sql: sql.to_owned(),
            settings: Vec::new(),
            identity: None,
        },
        Ok(Request::QueryStreamWithSettings { sql, settings }) => RouteKind::StreamQuery {
            sql: sql.to_owned(),
            settings,
            identity: None,
        },
        Ok(Request::ShardQueryStream {
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                RouteKind::FastResponse(refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard query stream RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                ))
            } else {
                RouteKind::StreamQuery {
                    sql: sql.to_owned(),
                    settings,
                    identity,
                }
            }
        }
        Ok(Request::TxQueryStream {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        }) => RouteKind::StreamTxQuery {
            gtx_id,
            current_db: current_db.to_owned(),
            sql: sql.to_owned(),
            settings,
            identity,
        },
        Ok(Request::DagStageStream(req)) => RouteKind::StreamDagStage(Box::new(req)),
        Ok(Request::SearchScatter(req)) => RouteKind::StreamSearchScatter(req),
        Ok(Request::FetchByLocator(req)) => RouteKind::StreamFetchByLocator(req),
        Ok(Request::Insert {
            prefix,
            format,
            settings,
        }) => RouteKind::StreamInsert {
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity: None,
            shard_rpc: false,
        },
        Ok(Request::ShardInsert {
            prefix,
            format,
            settings,
            identity,
        }) => RouteKind::StreamInsert {
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity,
            shard_rpc: true,
        },
        Ok(Request::TxInsert {
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
        }) => RouteKind::StreamTxInsert {
            gtx_id,
            current_db: current_db.to_owned(),
            prefix: prefix.to_owned(),
            format: format.to_owned(),
            settings,
            identity,
        },
        _ => RouteKind::WorkerRequest,
    };

    match route {
        RouteKind::FastResponse(payload) => {
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
        RouteKind::FastShufflePush {
            exchange_id,
            input_idx,
            wire_bytes,
        } => {
            let nodes = client.nodes.clone().expect("checked above");
            let push_res = tokio::task::spawn_blocking(move || {
                nodes
                    .exchange_hub()
                    .push_wire(exchange_id, input_idx, wire_bytes)
            })
            .await
            .unwrap_or_else(|_| Err(Error::internal("shuffle push worker panicked")));
            let payload = match push_res {
                Ok(()) => ok_empty_response(),
                Err(error) => refuse(peer, &error, max_message_size),
            };
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
        RouteKind::StreamQuery {
            sql,
            settings,
            identity,
        } => {
            let Some(permit) = admission.queries.acquire() else {
                let kind = statement_kind_from_sql(&sql);
                let payload = refuse_too_many_queries(
                    peer,
                    &mut client,
                    &sql,
                    kind,
                    admission,
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let res = run_query_stream(
                        &out_tx,
                        &peer_owned,
                        &mut client,
                        &sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            } else {
                workers.spawn_stateful(move || {
                    let res = run_query_stream(
                        &out_tx,
                        &peer_owned,
                        &mut client,
                        &sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("stream query worker stopped")),
                },
            }
        }
        RouteKind::StreamTxQuery {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        } => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_tx_query_stream(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    gtx_id,
                    &current_db,
                    &sql,
                    &settings,
                    identity.as_ref(),
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("tx query stream worker stopped")),
                },
            }
        }
        RouteKind::StreamDagStage(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shuffle RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_shuffle_stage(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("shuffle stage worker stopped")),
                },
            }
        }
        RouteKind::StreamSearchScatter(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_search_scatter(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("search scatter worker stopped")),
                },
            }
        }
        RouteKind::StreamFetchByLocator(req) => {
            if !client.is_authorized_inter_node() {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (out_tx, mut out_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_OUT_FRAMES);
            let (done_tx, done_rx) = oneshot::channel::<(Box<ClientSession>, io::Result<()>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_fetch_by_locator(
                    &out_tx,
                    &peer_owned,
                    &mut client,
                    &req,
                    max_message_size,
                    &permit,
                    cancel_worker,
                );
                client.db.finish_query();
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut write_err: Option<io::Error> = None;
            let mut disconnected = false;
            loop {
                tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => {
                            if let Err(err) =
                                write_frame_with_limit_async(stream, &frame, max_message_size).await
                            {
                                cancellation.cancel();
                                write_err = Some(err);
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = stream.wait_disconnect() => {
                        cancellation.cancel();
                        disconnected = true;
                        break;
                    }
                }
            }
            drop(out_rx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if disconnected {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Ok(()),
                        };
                    }
                    if let Some(err) = write_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    if let Err(err) = worker_res {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("fetch by locator worker stopped")),
                },
            }
        }
        RouteKind::StreamInsert {
            prefix,
            format,
            settings,
            identity,
            shard_rpc,
        } => {
            if (shard_rpc || identity.is_some()) && !client.is_authorized_inter_node() {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard insert RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let sql = format!("{prefix} FORMAT {format}");
                let payload = refuse_too_many_queries(
                    peer,
                    &mut client,
                    &sql,
                    "Insert",
                    admission,
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (in_tx, mut in_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_IN_FRAMES);
            let (done_tx, done_rx) =
                oneshot::channel::<(Box<ClientSession>, io::Result<Vec<u8>>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let res = run_insert(
                        &mut in_rx,
                        &mut client,
                        &peer_owned,
                        &prefix,
                        &format,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            } else {
                workers.spawn_stateful(move || {
                    let res = run_insert(
                        &mut in_rx,
                        &mut client,
                        &peer_owned,
                        &prefix,
                        &format,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        permit,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, res));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut read_err: Option<io::Error> = None;
            loop {
                match read_frame_with_limit_async(stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let is_end = matches!(decode_request(&frame), Ok(Request::InsertEnd));
                        if in_tx.send(frame).await.is_err() {
                            // Worker finished early; still drain until InsertEnd if needed.
                            if !is_end
                                && let Err(err) = drain_insert_async(stream, max_message_size).await
                            {
                                read_err = Some(err);
                            }
                            break;
                        }
                        if is_end {
                            break;
                        }
                    }
                    Ok(None) => {
                        cancellation.cancel();
                        break;
                    }
                    Err(err) => {
                        cancellation.cancel();
                        read_err = Some(err);
                        break;
                    }
                }
            }
            drop(in_tx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if let Some(err) = read_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    let payload = match worker_res {
                        Ok(payload) => payload,
                        Err(err) => {
                            return DispatchOutcome::Close {
                                client: Some(client),
                                result: Err(err.into()),
                            };
                        }
                    };
                    if let Err(err) =
                        write_frame_with_limit_async(stream, &payload, max_message_size).await
                    {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("insert worker stopped")),
                },
            }
        }
        RouteKind::StreamTxInsert {
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
        } => {
            if !client.is_authorized_inter_node() {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            }
            let Some(permit) = admission.queries.acquire() else {
                if let Err(err) = drain_insert_async(stream, max_message_size).await {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                let payload = refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                );
                if let Err(err) =
                    write_frame_with_limit_async(stream, &payload, max_message_size).await
                {
                    return DispatchOutcome::Close {
                        client: Some(client),
                        result: Err(err.into()),
                    };
                }
                return DispatchOutcome::Continue(client);
            };
            let (in_tx, mut in_rx) = async_mpsc::channel::<Vec<u8>>(STREAM_IN_FRAMES);
            let (done_tx, done_rx) =
                oneshot::channel::<(Box<ClientSession>, io::Result<Vec<u8>>)>();
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            if let Err(err) = workers.spawn_internal_stateful(move || {
                let res = run_tx_insert(
                    &mut in_rx,
                    &mut client,
                    &peer_owned,
                    gtx_id,
                    &current_db,
                    &prefix,
                    &format,
                    &settings,
                    identity.as_ref(),
                    max_message_size,
                    permit,
                    cancel_worker,
                );
                let _ = done_tx.send((client, res));
            }) {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let mut read_err: Option<io::Error> = None;
            loop {
                match read_frame_with_limit_async(stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let is_end = matches!(decode_request(&frame), Ok(Request::InsertEnd));
                        if in_tx.send(frame).await.is_err() {
                            if !is_end
                                && let Err(err) = drain_insert_async(stream, max_message_size).await
                            {
                                read_err = Some(err);
                            }
                            break;
                        }
                        if is_end {
                            break;
                        }
                    }
                    Ok(None) => {
                        cancellation.cancel();
                        break;
                    }
                    Err(err) => {
                        cancellation.cancel();
                        read_err = Some(err);
                        break;
                    }
                }
            }
            drop(in_tx);
            match done_rx.await {
                Ok((client, worker_res)) => {
                    if let Some(err) = read_err {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    let payload = match worker_res {
                        Ok(payload) => payload,
                        Err(err) => {
                            return DispatchOutcome::Close {
                                client: Some(client),
                                result: Err(err.into()),
                            };
                        }
                    };
                    if let Err(err) =
                        write_frame_with_limit_async(stream, &payload, max_message_size).await
                    {
                        return DispatchOutcome::Close {
                            client: Some(client),
                            result: Err(err.into()),
                        };
                    }
                    DispatchOutcome::Continue(client)
                }
                Err(_) => DispatchOutcome::Close {
                    client: None,
                    result: Err(Error::internal("tx insert worker stopped")),
                },
            }
        }
        RouteKind::WorkerRequest => {
            let cancellation = QueryCancellation::default();
            let cancel_worker = cancellation.clone();
            let peer_owned = peer.to_owned();
            let admission_owned = admission.clone();
            let (done_tx, mut done_rx) = oneshot::channel::<(Box<ClientSession>, Vec<u8>)>();
            let is_internal = client.local_only || client.is_replication;
            let spawn_res = if is_internal {
                workers.spawn_internal_stateful(move || {
                    let payload = execute_worker_request(
                        &peer_owned,
                        &mut client,
                        &request,
                        max_message_size,
                        &admission_owned,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, payload));
                })
            } else {
                workers.spawn_stateful(move || {
                    let payload = execute_worker_request(
                        &peer_owned,
                        &mut client,
                        &request,
                        max_message_size,
                        &admission_owned,
                        cancel_worker,
                    );
                    client.db.finish_query();
                    let _ = done_tx.send((client, payload));
                })
            };
            if let Err(err) = spawn_res {
                return DispatchOutcome::Close {
                    client: None,
                    result: Err(err),
                };
            }
            let (client, payload, disconnected) = tokio::select! {
                res = &mut done_rx => match res {
                    Ok((client, payload)) => (client, payload, false),
                    Err(_) => {
                        return DispatchOutcome::Close {
                            client: None,
                            result: Err(Error::internal("query worker stopped")),
                        };
                    }
                },
                _ = stream.wait_disconnect() => {
                    cancellation.cancel();
                    match done_rx.await {
                        Ok((client, payload)) => (client, payload, true),
                        Err(_) => {
                            return DispatchOutcome::Close {
                                client: None,
                                result: Err(Error::internal("query worker stopped")),
                            };
                        }
                    }
                }
            };
            if disconnected {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Ok(()),
                };
            }
            if let Err(err) = write_frame_with_limit_async(stream, &payload, max_message_size).await
            {
                return DispatchOutcome::Close {
                    client: Some(client),
                    result: Err(err.into()),
                };
            }
            DispatchOutcome::Continue(client)
        }
    }
}

/** Best-effort statement kind for pre-execution native TCP rejections. */
fn statement_kind_from_sql(sql: &str) -> &'static str {
    coordinator_sql::parse_statement_prefix(sql)
        .ok()
        .flatten()
        .and_then(|prefix| match prefix {
            coordinator_sql::StatementPrefix::Statement { statement, .. } => {
                Some(coordinator_sql::query_kind(&statement))
            }
            _ => None,
        })
        .unwrap_or("Unknown")
}

/** Reject a native TCP query on `TooManyQueries` admission limit and record it in `system.query_log`. */
fn refuse_too_many_queries(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    statement_kind: &'static str,
    admission: &Admission,
    max_message_size: usize,
) -> Vec<u8> {
    let error = Error::new(
        ErrorCode::TooManyQueries,
        format!(
            "Too many simultaneous queries. Maximum: {}",
            admission.queries.limit
        ),
    );
    let id = QueryId::random();
    client.db.begin_query(
        id,
        client.process_client.clone(),
        QueryCancellation::default(),
    );
    client
        .db
        .record_query_log_error(sql, statement_kind, &error);
    client.db.finish_query();
    refuse(peer, &error, max_message_size)
}

/** Execute one request-response frame synchronously on a [`QueryWorkerPool`] thread. */
fn execute_worker_request(
    peer: &str,
    client: &mut ClientSession,
    request: &[u8],
    max_message_size: usize,
    admission: &Admission,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    match decode_request(request) {
        Ok(Request::Query(sql)) => match admission.queries.acquire() {
            Some(permit) => run_query(
                peer,
                client,
                sql,
                &[],
                None,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::QueryWithSettings { sql, settings }) => match admission.queries.acquire() {
            Some(permit) => run_query(
                peer,
                client,
                sql,
                &settings,
                None,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::ShardQuery {
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "shard query RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match admission.queries.acquire() {
                    Some(permit) => run_query(
                        peer,
                        client,
                        sql,
                        &settings,
                        identity.as_ref(),
                        max_message_size,
                        &permit,
                        cancellation,
                    ),
                    None => refuse_too_many_queries(
                        peer,
                        client,
                        sql,
                        statement_kind_from_sql(sql),
                        admission,
                        max_message_size,
                    ),
                }
            }
        }
        Ok(Request::QueryParams {
            sql,
            params,
            settings,
        }) => match admission.queries.acquire() {
            Some(permit) => run_query_params(
                peer,
                client,
                sql,
                &params,
                &settings,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                sql,
                statement_kind_from_sql(sql),
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Prepare {
            name,
            param_types,
            sql,
        }) => match admission.queries.acquire() {
            Some(_permit) => {
                let id = QueryId::random();
                let started = Instant::now();
                client
                    .db
                    .begin_query(id, client.process_client.clone(), cancellation);
                let parsed_types: coordinator::Result<Vec<coordinator::DataType>> = param_types
                    .iter()
                    .map(|ty| coordinator::DataType::from_name(ty))
                    .collect();
                let outcome = match parsed_types {
                    Ok(types) => client.db.prepare_typed(name, &types, sql),
                    Err(error) => {
                        client.db.record_query_log_error(
                            &format!("PREPARE {name} AS {sql}"),
                            "Prepare",
                            &error,
                        );
                        Err(error)
                    }
                };
                client.db.finish_query();
                let elapsed = started.elapsed();
                crate::audit::query(
                    "native",
                    &client.user,
                    peer,
                    id,
                    "Prepare",
                    outcome.is_ok(),
                    outcome.as_ref().err().map(Error::error_code),
                    elapsed,
                );
                match outcome {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("PREPARE {name} AS {sql}"),
                "Prepare",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Execute { name, params }) => match admission.queries.acquire() {
            Some(permit) => run_execute_prepared(
                peer,
                client,
                name,
                &params,
                max_message_size,
                &permit,
                cancellation,
            ),
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("EXECUTE {name}"),
                "Execute",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::Deallocate { name }) => match admission.queries.acquire() {
            Some(_permit) => {
                let id = QueryId::random();
                let started = Instant::now();
                client
                    .db
                    .begin_query(id, client.process_client.clone(), cancellation);
                let outcome = match name {
                    Some(name) => client.db.deallocate(name),
                    None => client.db.deallocate_all(),
                };
                client.db.finish_query();
                let elapsed = started.elapsed();
                crate::audit::query(
                    "native",
                    &client.user,
                    peer,
                    id,
                    "Deallocate",
                    outcome.is_ok(),
                    outcome.as_ref().err().map(Error::error_code),
                    elapsed,
                );
                match outcome {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
            None => {
                let sql = match name {
                    Some(name) => format!("DEALLOCATE {name}"),
                    None => "DEALLOCATE ALL".to_owned(),
                };
                refuse_too_many_queries(
                    peer,
                    client,
                    &sql,
                    "Deallocate",
                    admission,
                    max_message_size,
                )
            }
        },
        Ok(Request::Import(upload)) => match admission.queries.acquire() {
            Some(permit) => {
                run_import(peer, client, upload, max_message_size, permit, cancellation)
            }
            None => refuse_too_many_queries(
                peer,
                client,
                &format!("IMPORT {upload}"),
                "Create",
                admission,
                max_message_size,
            ),
        },
        Ok(Request::InsertData(_) | Request::InsertEnd) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "insert data without INSERT"),
            max_message_size,
        ),
        Ok(Request::Complete { text, cursor }) => {
            let completion = if client.db.is_tx_aborted() {
                crate::complete::Completion {
                    start: cursor,
                    candidates: Vec::new(),
                }
            } else {
                complete(&mut client.db, text, cursor)
            };
            completion_response_with_limit(
                completion.start,
                &completion.candidates,
                max_message_size,
            )
        }
        Ok(Request::HistoryLoad { limit }) => {
            match client.db.load_client_history(&client.user, limit) {
                Ok(entries) => history_response_with_limit(&entries, max_message_size),
                Err(error) => refuse(peer, &error, max_message_size),
            }
        }
        Ok(Request::HistoryAppend(entries)) => {
            if entries.is_empty() {
                let flushed = if client.wrote_history {
                    client.wrote_history = false;
                    client.db.flush_system_logs()
                } else {
                    Ok(())
                };
                match flushed {
                    Ok(()) => history_append_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                match client
                    .db
                    .append_client_history(&client.user, &entries, unix_seconds())
                {
                    Ok(added) => {
                        if added > 0 {
                            client.wrote_history = true;
                        }
                        history_append_response()
                    }
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
        }
        Ok(
            req @ (Request::ReplHandshake { .. }
            | Request::ReplEntry { .. }
            | Request::ReplChunk { .. }
            | Request::ReplBlobRef { .. }
            | Request::ReplCommit { .. }
            | Request::ReplBootstrapBegin { .. }
            | Request::ReplBootstrapFile { .. }
            | Request::ReplBootstrapEnd { .. }),
        ) => {
            if !client.is_replication {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "replication commands require HELLO_FLAG_REPLICATION",
                    ),
                    max_message_size,
                )
            } else if let Some(repl) = &client.replication {
                match repl.handle_request(&mut client.repl_session, req) {
                    Ok(resp) => resp,
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ReadOnly,
                        "replication is not configured on this server",
                    ),
                    max_message_size,
                )
            }
        }
        Ok(Request::TableStats { db, table }) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "table stats RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else {
                match client.db.table_storage_stats(db, table) {
                    Ok(stats) => table_stats_response(stats),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            }
        }
        Ok(Request::DagStageScatter(req)) => {
            if !client.is_authorized_inter_node() {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "DAG stage RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                )
            } else if let Some(nodes) = client.nodes.clone() {
                let id = QueryId::random();
                let _error_query = ErrorQueryContext::enter(id.to_string());
                let _activity = client
                    .connection
                    .as_ref()
                    .map(|connection| connection.start_query(id));
                let allow_identity_switch = client.is_authorized_inter_node();
                let req_client = process_client_for_identity(
                    &client.process_client,
                    req.identity.as_ref(),
                    allow_identity_switch,
                );
                if let Err(error) = nodes.wait_for_catalog_version(req.catalog_version) {
                    return refuse(peer, &error, max_message_size);
                }
                let scatter_res = if let Some(gtx_id) = req.gtx_id {
                    let db_opt = (!req.current_db.is_empty()).then_some(req.current_db.as_str());
                    let access = Arc::clone(&client.access);
                    let metastore = client.metastore.clone();
                    client.dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
                        let scoped = ScopedShardIdentity::enter(
                            conn,
                            req.identity.as_ref(),
                            allow_identity_switch,
                            true,
                            &access,
                            metastore.as_ref(),
                        );
                        scoped.db.begin_query(id, req_client, cancellation);
                        let run = {
                            let mut local_exec = ConnectionLocalExecutor::new(scoped.db);
                            nodes.execute_local_dag_scatter(&mut local_exec, &req)
                        };
                        scoped.db.finish_query();
                        run
                    })
                } else {
                    client.db.begin_query(id, req_client, cancellation);
                    if !req.current_db.is_empty()
                        && !client
                            .db
                            .current_database()
                            .eq_ignore_ascii_case(&req.current_db)
                    {
                        let use_sql =
                            format!("USE {}", coordinator_sql::quote_identifier(&req.current_db));
                        if let Err(error) = client.db.execute(&use_sql) {
                            return refuse(peer, &error, max_message_size);
                        }
                    }
                    let scoped = ScopedShardIdentity::enter(
                        &mut client.db,
                        req.identity.as_ref(),
                        allow_identity_switch,
                        client.authenticated_as_node,
                        &client.access,
                        client.metastore.as_ref(),
                    );
                    let mut local_exec = ConnectionLocalExecutor::new(scoped.db);
                    nodes.execute_local_dag_scatter(&mut local_exec, &req)
                };
                match scatter_res {
                    Ok(()) => ok_empty_response(),
                    Err(error) => refuse(peer, &error, max_message_size),
                }
            } else {
                refuse(
                    peer,
                    &Error::new(
                        ErrorCode::ConfigurationError,
                        "cluster mode is not enabled on this server",
                    ),
                    max_message_size,
                )
            }
        }
        Ok(Request::TxBegin {
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
        }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.ensure_catalog_caught_up()
            {
                return refuse(peer, &err, max_message_size);
            }
            match client
                .dtx_hub
                .begin(gtx_id, read_only, current_db, idle_timeout_ms)
            {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxQuery {
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
        }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            let id = QueryId::random();
            let _error_query = ErrorQueryContext::enter(id.to_string());
            let _activity = client
                .connection
                .as_ref()
                .map(|connection| connection.start_query(id));
            let db_opt = (!current_db.is_empty()).then_some(current_db);
            let allow_identity_switch = client.is_authorized_inter_node();
            let req_client = process_client_for_identity(
                &client.process_client,
                identity.as_ref(),
                allow_identity_switch,
            );
            let access = Arc::clone(&client.access);
            let metastore = client.metastore.clone();
            match client.dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
                let scoped = ScopedShardIdentity::enter(
                    conn,
                    identity.as_ref(),
                    allow_identity_switch,
                    true,
                    &access,
                    metastore.as_ref(),
                );
                scoped.db.begin_query(id, req_client, cancellation);
                let run = scoped.db.query_with_settings(sql, &settings);
                scoped.db.finish_query();
                run
            }) {
                Ok(res) => match result_response_with_limit(&res, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxSavepoint { gtx_id, op, name }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.savepoint(gtx_id, op, name) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxPrepare { gtx_id, timeout_ms }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.prepare(gtx_id, timeout_ms) {
                Ok(dirty) => tx_prepare_response(dirty),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxCommit { gtx_id }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.commit(gtx_id) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::TxAbort { gtx_id }) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed transaction RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            match client.dtx_hub.abort(gtx_id) {
                Ok(()) => ok_empty_response(),
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::BackupShard(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed backup shard RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            match run_connection_shard_backup(&mut client.db, &req) {
                Ok(report) => match backup_shard_response(&report, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::RestoreShard(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed restore shard RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            match run_connection_shard_restore(&mut client.db, &req) {
                Ok(report) => match restore_shard_response(&report, max_message_size) {
                    Ok(payload) => payload,
                    Err(err) => refuse(peer, &err, max_message_size),
                },
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::SearchTermStats(req)) => {
            if !client.is_authorized_inter_node() {
                return refuse(
                    peer,
                    &Error::new(
                        ErrorCode::AccessDenied,
                        "distributed search RPC requires an authenticated inter-node session",
                    ),
                    max_message_size,
                );
            }
            let id = QueryId::random();
            let _error_query = ErrorQueryContext::enter(id.to_string());
            client
                .db
                .begin_query(id, client.process_client.clone(), cancellation);
            if req.catalog_version > 0
                && let Some(nodes) = client.nodes.as_ref()
                && let Err(err) = nodes.wait_for_catalog_version(req.catalog_version)
            {
                return refuse(peer, &err, max_message_size);
            }
            let probes: Vec<(String, String)> = req
                .probes
                .iter()
                .map(|p| (p.column.clone(), p.query.clone()))
                .collect();
            match client
                .db
                .collect_bm25_term_stats(&req.database, &req.table, &probes)
            {
                Ok(stats) => {
                    let resp = SearchTermStatsResponse {
                        stats: stats
                            .into_iter()
                            .map(|opt| opt.map(Bm25TermStatsDto::from))
                            .collect(),
                    };
                    match search_term_stats_response(&resp, max_message_size) {
                        Ok(payload) => payload,
                        Err(err) => refuse(peer, &err, max_message_size),
                    }
                }
                Err(err) => refuse(peer, &err, max_message_size),
            }
        }
        Ok(Request::Hello { .. }) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "the session has already started"),
            max_message_size,
        ),
        Ok(_) => refuse(
            peer,
            &Error::new(ErrorCode::ProtocolError, "unexpected request kind"),
            max_message_size,
        ),
        Err(error) => refuse(peer, &error, max_message_size),
    }
}

async fn drain_insert_async(
    stream: &mut AsyncServerStream,
    max_message_size: usize,
) -> io::Result<()> {
    while let Some(frame) = read_frame_with_limit_async(stream, max_message_size).await? {
        if matches!(decode_request(&frame), Ok(Request::InsertEnd)) {
            break;
        }
    }
    Ok(())
}

fn drain_insert_channel(rx: &mut async_mpsc::Receiver<Vec<u8>>) {
    while let Some(frame) = rx.blocking_recv() {
        if matches!(decode_request(&frame), Ok(Request::InsertEnd)) {
            break;
        }
    }
}

pub(crate) enum InsertDecoder {
    Records(Box<RecordDecoder>),
    Binary,
}

impl InsertDecoder {
    pub(crate) fn new(format: &str) -> coordinator::Result<Self> {
        let format = InputFormat::resolve(format)?;
        if format.uses_binary_input() {
            return Ok(Self::Binary);
        }
        match format.kind() {
            InputKind::Rows { .. } => Ok(Self::Records(Box::new(RecordDecoder::new(
                format,
                InputConfig::default(),
            )))),
            InputKind::Arrow | InputKind::Parquet => Err(coordinator::Error::new(
                coordinator::ErrorCode::UnsupportedFeature,
                "Block input requires its dedicated INSERT adapter",
            )),
            InputKind::BinaryBlocks | InputKind::Npy | InputKind::Xlsx => {
                unreachable!("binary input returned above")
            }
        }
    }

    pub(crate) fn push(&mut self, data: &[u8]) -> coordinator::Result<Vec<InputRecord>> {
        match self {
            Self::Records(decoder) => decoder.push(data),
            Self::Binary => Ok(Vec::new()),
        }
    }

    pub(crate) fn finish(&mut self) -> coordinator::Result<Vec<InputRecord>> {
        match self {
            Self::Records(decoder) => decoder.finish(),
            Self::Binary => Ok(Vec::new()),
        }
    }

    pub(crate) fn is_binary(&self) -> bool {
        matches!(self, Self::Binary)
    }
}

#[allow(clippy::too_many_arguments)]
fn run_insert(
    frames: &mut async_mpsc::Receiver<Vec<u8>>,
    client: &mut ClientSession,
    peer: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: Permit,
    cancellation: QueryCancellation,
) -> io::Result<Vec<u8>> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        nodes,
        local_only,
        authenticated_as_node,
        access,
        metastore,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        identity,
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    let started = Instant::now();

    let insert_sql = format!("{prefix} FORMAT {format}");
    if *local_only
        && let Some(nodes) = nodes.as_ref()
        && let Err(err) = nodes.ensure_catalog_caught_up()
    {
        db.record_query_log_error(&insert_sql, "Insert", &err);
        return Ok(refuse(peer, &err, max_message_size));
    }

    let mut coord_gov: Option<coordinator::CoordinatorGovernance> = None;
    if !*local_only && let Some(nodes) = nodes.as_ref() {
        let gov = match db.begin_coordinator_governance(settings, None) {
            Ok(gov) => gov,
            Err(error) => {
                drain_insert_channel(frames);
                db.record_query_log_error(&insert_sql, "Insert", &error);
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    false,
                    Some(error.error_code()),
                    started.elapsed(),
                );
                return Ok(reject(&error, max_message_size, |_| {}));
            }
        };
        let target = {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            nodes.begin_streaming_insert(&mut local_exec, prefix, format, settings)
        };
        match target {
            Ok(StreamingInsertTarget::Remote {
                member,
                stream: remote,
            }) => {
                let mut remote = Some(remote);
                let mut failure: Option<Error> = None;
                let mut total_bytes = 0u64;
                loop {
                    let Some(frame) = frames.blocking_recv() else {
                        let cancelled = Error::new(
                            ErrorCode::QueryWasCancelled,
                            "client closed the connection during INSERT",
                        );
                        db.finish_coordinator_governance(
                            gov,
                            0,
                            Some(ErrorCode::QueryWasCancelled),
                        );
                        db.record_external_query_log(
                            started.elapsed(),
                            &insert_sql,
                            "Insert",
                            settings,
                            0,
                            0,
                            total_bytes,
                            Err(&cancelled),
                        );
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "client closed the connection during INSERT",
                        ));
                    };
                    match decode_request(&frame) {
                        Ok(Request::InsertData(data)) if failure.is_none() => {
                            total_bytes = total_bytes.saturating_add(data.len() as u64);
                            if let Some(remote_stream) = remote.as_mut()
                                && let Err(error) = remote_stream.send_chunk(data)
                            {
                                if is_transport_error(&error) {
                                    nodes.mark_remote_offline(&member, &error);
                                }
                                failure = Some(error);
                            }
                        }
                        Ok(Request::InsertData(_)) => {}
                        Ok(Request::InsertEnd) => {
                            if failure.is_none()
                                && let Some(remote_stream) = remote.take()
                            {
                                match remote_stream.finish() {
                                    Ok(()) => {
                                        nodes.note_remote_written_bytes(&member, total_bytes);
                                    }
                                    Err(error) => {
                                        if is_transport_error(&error) {
                                            nodes.mark_remote_offline(&member, &error);
                                        }
                                        failure = Some(error);
                                    }
                                }
                            }
                            if failure.is_some()
                                && let Some(gtx) = db.active_dtx_id()
                            {
                                nodes.dtx_manager().mark_aborted(gtx);
                            }
                            let elapsed = started.elapsed();
                            let (success, error_code) = match &failure {
                                Some(error) => (false, Some(error.error_code())),
                                None => (true, None),
                            };
                            db.finish_coordinator_governance(gov, 0, error_code);
                            db.record_external_query_log(
                                elapsed,
                                &insert_sql,
                                "Insert",
                                settings,
                                0,
                                0,
                                total_bytes,
                                failure.as_ref().map_or(Ok(()), Err),
                            );
                            crate::audit::query(
                                "native", user, peer, id, "Insert", success, error_code, elapsed,
                            );
                            return Ok(match failure {
                                Some(error) => reject(&error, max_message_size, |_| {}),
                                None => result_response_with_limit(
                                    &QueryResult {
                                        columns: Vec::new(),
                                        types: Vec::new(),
                                        rows: Vec::new(),
                                    },
                                    max_message_size,
                                )
                                .unwrap_or_else(|error| reject(&error, max_message_size, |_| {})),
                            });
                        }
                        Ok(_) => {
                            failure.get_or_insert_with(|| {
                                Error::new(ErrorCode::ProtocolError, "expected INSERT data or end")
                            });
                        }
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }
            }
            Ok(StreamingInsertTarget::Local) => {
                coord_gov = Some(gov);
            }
            Err(error) => {
                if let Some(gtx) = db.active_dtx_id() {
                    nodes.dtx_manager().mark_aborted(gtx);
                }
                db.finish_coordinator_governance(gov, 0, Some(error.error_code()));
                drain_insert_channel(frames);
                db.record_query_log_error(&insert_sql, "Insert", &error);
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    false,
                    Some(error.error_code()),
                    started.elapsed(),
                );
                return Ok(reject(&error, max_message_size, |_| {}));
            }
        }
    }

    let mut decoder = InsertDecoder::new(format);
    let mut local_total_bytes = 0u64;
    let mut failure = match &decoder {
        Ok(decoder) if decoder.is_binary() => {
            match db.query_batch_bytes_with_settings(prefix, format, &[], settings, false) {
                Err(error) if error.error_code() == ErrorCode::UnsupportedFeature => None,
                Err(error) => Some(error),
                Ok(_) => None,
            }
        }
        Ok(_) => {
            match db.query_batch_raw_records_with_settings(prefix, format, &[], settings, false) {
                Err(error) if error.error_code() == ErrorCode::UnsupportedFeature => None,
                Err(error) => Some(error),
                Ok(_) => None,
            }
        }
        Err(error) => Some(error.clone()),
    };
    let mut rows = Vec::new();
    let mut batch_bytes = 0usize;
    loop {
        let Some(frame) = frames.blocking_recv() else {
            db.abort_batch();
            if let Some(gov) = coord_gov.take() {
                db.finish_coordinator_governance(gov, 0, Some(ErrorCode::QueryWasCancelled));
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "client closed the connection during INSERT",
            ));
        };
        match decode_request(&frame) {
            Ok(Request::InsertData(data)) if failure.is_none() => {
                local_total_bytes = local_total_bytes.saturating_add(data.len() as u64);
                if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                    if let Err(error) =
                        db.query_batch_bytes_with_settings(prefix, format, data, settings, false)
                    {
                        failure = Some(error);
                    }
                    continue;
                }
                let decoded = decoder
                    .as_mut()
                    .expect("decoder exists without a failure")
                    .push(data);
                match decoded {
                    Ok(decoded) => {
                        if let Err(error) = append_insert_rows(
                            db,
                            prefix,
                            format,
                            settings,
                            &mut rows,
                            &mut batch_bytes,
                            decoded,
                        ) {
                            failure = Some(error);
                        }
                    }
                    Err(error) => failure = Some(error),
                }
            }
            Ok(Request::InsertData(_)) => {}
            Ok(Request::InsertEnd) => {
                if failure.is_none() {
                    if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                        if let Err(error) =
                            db.query_batch_bytes_with_settings(prefix, format, &[], settings, true)
                        {
                            failure = Some(error);
                        }
                    } else {
                        match decoder
                            .as_mut()
                            .expect("decoder exists without a failure")
                            .finish()
                        {
                            Ok(decoded) => {
                                if let Err(error) = append_insert_rows(
                                    db,
                                    prefix,
                                    format,
                                    settings,
                                    &mut rows,
                                    &mut batch_bytes,
                                    decoded,
                                ) {
                                    failure = Some(error);
                                }
                            }
                            Err(error) => failure = Some(error),
                        }
                        if failure.is_none()
                            && let Err(error) =
                                flush_insert_rows(db, prefix, format, settings, &mut rows, true)
                        {
                            failure = Some(error);
                        }
                    }
                }
                if let Some(error) = failure.as_ref() {
                    db.abort_batch_with_error(prefix, format, error);
                    if !*local_only
                        && let Some(nodes) = nodes.as_ref()
                        && let Some(gtx) = db.active_dtx_id()
                    {
                        nodes.dtx_manager().mark_aborted(gtx);
                    }
                } else if !*local_only && let Some(nodes) = nodes.as_ref() {
                    nodes.note_local_written_bytes(local_total_bytes);
                }
                let (success, error_code) = match &failure {
                    Some(error) => (false, Some(error.error_code())),
                    None => (true, None),
                };
                if let Some(gov) = coord_gov.take() {
                    db.finish_coordinator_governance(gov, 0, error_code);
                }
                crate::audit::query(
                    "native",
                    user,
                    peer,
                    id,
                    "Insert",
                    success,
                    error_code,
                    started.elapsed(),
                );
                return Ok(match failure {
                    Some(error) => reject(&error, max_message_size, |_| {}),
                    None => result_response_with_limit(
                        &QueryResult {
                            columns: Vec::new(),
                            types: Vec::new(),
                            rows: Vec::new(),
                        },
                        max_message_size,
                    )
                    .unwrap_or_else(|error| reject(&error, max_message_size, |_| {})),
                });
            }
            Ok(_) => {
                failure.get_or_insert_with(|| {
                    Error::new(ErrorCode::ProtocolError, "expected INSERT data or end")
                });
            }
            Err(error) => {
                failure.get_or_insert(error);
            }
        };
    }
}

pub(crate) fn append_insert_rows(
    db: &mut Connection,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    rows: &mut Vec<InputRecord>,
    batch_bytes: &mut usize,
    decoded: Vec<InputRecord>,
) -> coordinator::Result<()> {
    for row in decoded {
        let row_bytes = row.byte_len();
        if rows.len() >= 1000 || (*batch_bytes > 0 && *batch_bytes + row_bytes > 1_000_000) {
            flush_insert_rows(db, prefix, format, settings, rows, false)?;
            *batch_bytes = 0;
        }
        *batch_bytes += row_bytes + 1;
        rows.push(row);
    }
    Ok(())
}

pub(crate) fn flush_insert_rows(
    db: &mut Connection,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    rows: &mut Vec<InputRecord>,
    finish: bool,
) -> coordinator::Result<()> {
    if rows.is_empty() && !finish {
        return Ok(());
    }
    let result = db.query_batch_raw_records_with_settings(prefix, format, rows, settings, finish);
    rows.clear();
    result.map(|_| ())
}

/** Import through the caller's native session and report only the final collision-free name. */
fn run_import(
    peer: &str,
    client: &mut ClientSession,
    upload: &str,
    max_message_size: usize,
    permit: Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let target = match client.playground.import_target(upload, &client.user) {
        Ok(target) => target,
        Err(error) => return refuse(peer, &error, max_message_size),
    };
    for suffix in 0u64.. {
        let table = if suffix == 0 {
            target.table_base.clone()
        } else {
            format!("{}_{suffix}", target.table_base)
        };
        let sql = format!(
            "CREATE TABLE {} AS SELECT * FROM file({}, {})",
            coordinator_sql::quote_identifier(&table),
            coordinator_sql::quote_string(target.relative_path.as_bytes()),
            coordinator_sql::quote_string(target.format.name().as_bytes()),
        );
        let payload = run_query(
            peer,
            client,
            &sql,
            &[],
            None,
            max_message_size,
            &permit,
            cancellation.clone(),
        );
        let collision = payload.first() == Some(&STATUS_ERROR)
            && decode_error(&payload[1..]).and_then(|(code, _)| ErrorCode::from_number(code))
                == Some(ErrorCode::ObjectAlreadyExists);
        if collision {
            client.db.finish_query();
            continue;
        }
        let succeeded = payload.first() == Some(&STATUS_OK);
        client
            .playground
            .finish_import(upload, &client.user, succeeded);
        if succeeded {
            let mut response = Vec::with_capacity(1 + table.len());
            response.push(STATUS_OK);
            response.extend_from_slice(table.as_bytes());
            return response;
        }
        return payload;
    }
    unreachable!("u64 table suffix space is finite")
}

#[allow(clippy::too_many_arguments)]
fn run_query(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        nodes,
        local_only,
        authenticated_as_node,
        access,
        metastore,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        identity,
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    // Only the log drops the trailing whitespace; the engine runs the SQL as sent.
    let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
    let logged = logged.as_ref();
    EXECUTE_QUERY.write(
        Level::Debug,
        Some(&id),
        format_args!("(from {peer})\n{}", KeepLines(logged)),
    );
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");
    let outcome = match parsed {
        Ok(ast) if ast.statements.len() == 1 => {
            if !*local_only && let Some(nodes) = nodes.as_ref() {
                let local_direct = {
                    let local_exec = ConnectionLocalExecutor::new(db);
                    nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
                };
                if local_direct {
                    match nodes.ensure_catalog_caught_up() {
                        Ok(()) => db.query_with_settings(sql, settings),
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                } else {
                    match db.begin_coordinator_governance(settings, Some(&ast.statements[0])) {
                        Ok(gov) => {
                            db.set_suppress_query_log(true);
                            let mut res = {
                                let mut local_exec = ConnectionLocalExecutor::new(db);
                                nodes.execute_query(&mut local_exec, sql, settings)
                            };
                            db.set_suppress_query_log(false);
                            if let Ok(ref qr) = res
                                && let Err(err) = gov.check_result_rows(qr.rows.len() as u64)
                            {
                                res = Err(err);
                            }
                            let result_rows = res.as_ref().map_or(0, |qr| qr.rows.len() as u64);
                            let err_code = res.as_ref().err().map(Error::error_code);
                            db.finish_coordinator_governance(gov, result_rows, err_code);
                            match &res {
                                Ok(qr) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    qr.rows.len() as u64,
                                    0,
                                    0,
                                    Ok(()),
                                ),
                                Err(error) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    0,
                                    0,
                                    0,
                                    Err(error),
                                ),
                            }
                            res
                        }
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                }
            } else if let Some(nodes) = nodes.as_ref() {
                match nodes.ensure_catalog_caught_up() {
                    Ok(()) => db.query_with_settings(sql, settings),
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        Err(error)
                    }
                }
            } else {
                db.query_with_settings(sql, settings)
            }
        }
        Ok(_) => {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
        Err(error) => {
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            EXECUTE_QUERY.write(
                Level::Error,
                Some(&id),
                format_args!(
                    "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                    OneLine(line),
                    OneLine(logged),
                    elapsed.as_secs_f64()
                ),
            );
        }),
    }
}

#[allow(clippy::too_many_arguments)]
fn run_query_params(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    params: &coordinator::QueryParams,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
    let logged = logged.as_ref();
    EXECUTE_QUERY.write(
        Level::Debug,
        Some(&id),
        format_args!("(from {peer})\n{}", KeepLines(logged)),
    );
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");
    let outcome = match parsed {
        Ok(ast) if ast.statements.len() == 1 => {
            if !*local_only && let Some(nodes) = nodes.as_ref() {
                let local_direct = {
                    let local_exec = ConnectionLocalExecutor::new(db);
                    nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
                };
                if local_direct {
                    match nodes.ensure_catalog_caught_up() {
                        Ok(()) => db.query_with_query_params(sql, params, settings),
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                } else {
                    match db.begin_coordinator_governance(settings, Some(&ast.statements[0])) {
                        Ok(gov) => {
                            db.set_suppress_query_log(true);
                            let mut res = {
                                let mut local_exec = ConnectionLocalExecutor::new(db);
                                nodes.execute_query_with_params(
                                    &mut local_exec,
                                    sql,
                                    params,
                                    settings,
                                )
                            };
                            db.set_suppress_query_log(false);
                            if let Ok(ref qr) = res
                                && let Err(err) = gov.check_result_rows(qr.rows.len() as u64)
                            {
                                res = Err(err);
                            }
                            let result_rows = res.as_ref().map_or(0, |qr| qr.rows.len() as u64);
                            let err_code = res.as_ref().err().map(Error::error_code);
                            db.finish_coordinator_governance(gov, result_rows, err_code);
                            match &res {
                                Ok(qr) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    qr.rows.len() as u64,
                                    0,
                                    0,
                                    Ok(()),
                                ),
                                Err(error) => db.record_external_query_log(
                                    started.elapsed(),
                                    sql,
                                    statement,
                                    settings,
                                    0,
                                    0,
                                    0,
                                    Err(error),
                                ),
                            }
                            res
                        }
                        Err(error) => {
                            db.record_query_log_error(sql, statement, &error);
                            Err(error)
                        }
                    }
                }
            } else if let Some(nodes) = nodes.as_ref() {
                match nodes.ensure_catalog_caught_up() {
                    Ok(()) => db.query_with_query_params(sql, params, settings),
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        Err(error)
                    }
                }
            } else {
                db.query_with_query_params(sql, params, settings)
            }
        }
        Ok(_) => {
            let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
        Err(error) => {
            db.record_query_log_error(sql, statement, &error);
            Err(error)
        }
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            EXECUTE_QUERY.write(
                Level::Error,
                Some(&id),
                format_args!(
                    "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                    OneLine(line),
                    OneLine(logged),
                    elapsed.as_secs_f64()
                ),
            );
        }),
    }
}

fn run_execute_prepared(
    peer: &str,
    client: &mut ClientSession,
    name: &str,
    params: &coordinator::QueryParams,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> Vec<u8> {
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        user,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let logged = format!("EXECUTE {name}");
    EXECUTE_QUERY.write(
        Level::Debug,
        Some(&id),
        format_args!("(from {peer})\n{logged}"),
    );
    let started = Instant::now();
    let outcome = if !*local_only && let Some(nodes) = nodes.as_ref() {
        db.set_suppress_query_log(true);
        let res = {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            nodes.execute_prepared_with_params(&mut local_exec, name, params, &[])
        };
        db.set_suppress_query_log(false);
        match &res {
            Ok(qr) => db.record_external_query_log(
                started.elapsed(),
                &logged,
                "Execute",
                &[],
                qr.rows.len() as u64,
                0,
                0,
                Ok(()),
            ),
            Err(error) => db.record_external_query_log(
                started.elapsed(),
                &logged,
                "Execute",
                &[],
                0,
                0,
                0,
                Err(error),
            ),
        }
        res
    } else if let Some(nodes) = nodes.as_ref() {
        match nodes.ensure_catalog_caught_up() {
            Ok(()) => db.execute_prepared_params(name, params),
            Err(error) => {
                db.record_query_log_error(&logged, "Execute", &error);
                Err(error)
            }
        }
    } else {
        db.execute_prepared_params(name, params)
    }
    .and_then(|result| {
        let rows = result.rows.len();
        result_response_with_limit(&result, max_message_size).map(|payload| (payload, rows))
    });
    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, "Execute", success, error_code, elapsed,
    );
    match outcome {
        Ok((payload, rows)) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("Query finished: {} (from {peer})", summary(rows, elapsed)),
            );
            payload
        }
        Err(error) => reject(&error, max_message_size, |line| {
            EXECUTE_QUERY.write(
                Level::Error,
                Some(&id),
                format_args!(
                    "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                    OneLine(line),
                    OneLine(&logged),
                    elapsed.as_secs_f64()
                ),
            );
        }),
    }
}

/**
 * Execute one streaming SQL query (`REQUEST_QUERY_STREAM` / `REQUEST_QUERY_STREAM_SETTINGS`)
 * and emit `STATUS_STREAM_HEADER`, bounded compressed `STATUS_STREAM_BLOCK` frames, and
 * a closing `STATUS_STREAM_END` or `STATUS_ERROR` frame into `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
fn run_query_stream(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        local_only,
        authenticated_as_node,
        access,
        metastore,
        nodes,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        identity,
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
    let logged = logged.as_ref();
    EXECUTE_QUERY.write(
        Level::Debug,
        Some(&id),
        format_args!("(stream from {peer})\n{}", KeepLines(logged)),
    );
    let started = Instant::now();
    let parsed = coordinator_sql::parse(sql);
    let statement = parsed
        .as_ref()
        .ok()
        .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
        .unwrap_or("Unknown");

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "client disconnected mid-stream")
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let parsed_stmt = match parsed {
            Ok(mut ast) if ast.statements.len() == 1 => ast.statements.remove(0),
            Ok(_) => {
                let error = Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed");
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
            Err(error) => {
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
        };

        let default_comp = nodes
            .as_ref()
            .map_or(WireCompression::Lz4, |n| n.config().compression);
        let mut eff_settings = db.session_cluster_settings();
        eff_settings.extend_from_slice(settings);
        let compression = effective_shuffle_settings(&eff_settings, default_comp, 0).compression;

        if !*local_only && let Some(nodes) = nodes.as_ref() {
            let local_direct = {
                let local_exec = ConnectionLocalExecutor::new(db);
                nodes.is_local_only_query(&local_exec, sql) && !nodes.has_metastore()
            };
            if !local_direct {
                let gov = match db.begin_coordinator_governance(settings, Some(&parsed_stmt)) {
                    Ok(gov) => gov,
                    Err(error) => {
                        db.record_query_log_error(sql, statement, &error);
                        return Err(error);
                    }
                };
                db.set_suppress_query_log(true);
                let mut result_bytes = 0u64;
                let stream_res: Result<(), Error> = (|| {
                    let mut local_exec = ConnectionLocalExecutor::new(db);
                    let mut stream = nodes.execute_query_stream(&mut local_exec, sql, settings)?;
                    let header =
                        stream_header_response(stream.columns(), stream.types(), max_message_size)?;
                    send_frame(header)?;
                    while let Some(block) = stream.next_block()? {
                        if block.rows() == 0 {
                            continue;
                        }
                        let next_total = total_rows.saturating_add(block.rows());
                        gov.check_result_rows(next_total as u64)?;
                        total_rows = next_total;
                        result_bytes = result_bytes.saturating_add(block.estimated_bytes());
                        emit_stream_block_frames(&block, compression, max_message_size, |frame| {
                            send_frame(frame.to_vec())
                        })?;
                    }
                    Ok(())
                })();
                db.set_suppress_query_log(false);
                db.finish_coordinator_governance(
                    gov,
                    total_rows as u64,
                    stream_res.as_ref().err().map(Error::error_code),
                );
                db.record_external_query_log(
                    started.elapsed(),
                    sql,
                    statement,
                    settings,
                    total_rows as u64,
                    result_bytes,
                    0,
                    stream_res.as_ref().map(|_| ()),
                );
                return stream_res;
            }
            if let Err(error) = nodes.ensure_catalog_caught_up() {
                db.record_query_log_error(sql, statement, &error);
                return Err(error);
            }
        }

        if *local_only
            && let Some(nodes) = nodes.as_ref()
            && let Err(error) = nodes.ensure_catalog_caught_up()
        {
            db.record_query_log_error(sql, statement, &error);
            return Err(error);
        }

        let mut query = db.query_stream_with_settings(sql, settings)?;
        let meta = query.metadata().clone();
        let header = stream_header_response(&meta.columns, &meta.types, max_message_size)?;
        send_frame(header)?;
        while let Some(batch) = query.next_block_batch()? {
            total_rows = total_rows.saturating_add(batch.block.rows());
            emit_stream_block_frames(&batch.block, compression, max_message_size, |frame| {
                send_frame(frame.to_vec())
            })?;
        }
        Ok(())
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native", user, peer, id, statement, success, error_code, elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Stream query finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in stream query: {}) (elapsed: {:.3} sec)",
                        OneLine(line),
                        OneLine(logged),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute one final distributed DAG stage (`REQUEST_DAG_STAGE_STREAM`) over prepared
 * [`ExchangeHub`](coordinator_cluster::ExchangeHub) inboxes and stream compressed
 * columnar [`STATUS_STREAM_BLOCK`] frames back through `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
fn run_shuffle_stage(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::DagStageStreamRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        nodes,
        dtx_hub,
        authenticated_as_node,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let req_client =
        process_client_for_identity(process_client, req.identity.as_ref(), allow_identity_switch);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "coordinator disconnected mid-stage")
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let Some(nodes) = nodes.as_ref() else {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "cluster mode is not enabled on this server",
            ));
        };
        nodes.wait_for_catalog_version(req.catalog_version)?;
        let compression =
            effective_shuffle_settings(&req.settings, nodes.config().compression, 0).compression;
        let exchange_source = if req.consumed_inputs.is_empty() {
            None
        } else {
            Some(nodes.exchange_hub().exchange_source(req.exchange_id)?)
        };
        let res = {
            let run_on = |conn: &mut Connection,
                          restore_node_allow_all: bool,
                          finish_on_return: bool|
             -> Result<(), Error> {
                if !req.current_db.is_empty()
                    && !conn
                        .current_database()
                        .eq_ignore_ascii_case(&req.current_db)
                {
                    let use_sql =
                        format!("USE {}", coordinator_sql::quote_identifier(&req.current_db));
                    conn.execute(&use_sql)?;
                }
                let scoped = ScopedShardIdentity::enter(
                    conn,
                    req.identity.as_ref(),
                    allow_identity_switch,
                    restore_node_allow_all,
                    access,
                    metastore.as_ref(),
                );
                let conn = &mut *scoped.db;
                conn.begin_query(id, req_client, cancellation);
                let run = (|| -> Result<(), Error> {
                    let mut query = conn.execute_dag_stage_stream(
                        &req.sql,
                        &req.settings,
                        &req.params,
                        &req.cluster_stats,
                        req.dag_config,
                        req.stage_id,
                        req.plan_fingerprint,
                        exchange_source,
                    )?;
                    let meta = query.metadata().clone();
                    let header =
                        stream_header_response(&meta.columns, &meta.types, max_message_size)?;
                    send_frame(header)?;
                    while let Some(batch) = query.next_block_batch()? {
                        total_rows = total_rows.saturating_add(batch.block.rows());
                        emit_stream_block_frames(
                            &batch.block,
                            compression,
                            max_message_size,
                            |frame| send_frame(frame.to_vec()),
                        )?;
                    }
                    Ok(())
                })();
                if finish_on_return {
                    conn.finish_query();
                }
                run
            };
            if let Some(gtx_id) = req.gtx_id {
                let db_opt = (!req.current_db.is_empty()).then_some(req.current_db.as_str());
                dtx_hub.with_active_conn(gtx_id, db_opt, |conn| run_on(conn, true, true))
            } else {
                run_on(db, *authenticated_as_node, false)
            }
        };
        if !req.consumed_inputs.is_empty() {
            nodes.exchange_hub().remove(req.exchange_id);
        }
        res
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "DagStageStream",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Shuffle stage finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in shuffle stage) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/** Maximum rows per streamed chunk emitted by [`run_fetch_by_locator`]. */
const FETCH_BY_LOCATOR_CHUNK_ROWS: usize = 4_096;
/** Maximum wire bytes per streamed block frame emitted by [`run_fetch_by_locator`] (8 MiB). */
const FETCH_BY_LOCATOR_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/**
 * Execute one Phase-1 distributed search scatter request (`REQUEST_SEARCH_SCATTER`) against
 * a single consistent local snapshot and stream the opening frame followed by per-branch
 * compressed columnar blocks back through `out_tx`.
 *
 * If streaming fails mid-flight or the coordinator disconnects after a snapshot lease was
 * pinned, the lease is immediately released so server-side snapshot handles never leak.
 */
#[allow(clippy::too_many_arguments)]
fn run_search_scatter(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::SearchScatterRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        nodes,
        authenticated_as_node,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let cancel_check = cancellation.clone();
    let req_client =
        process_client_for_identity(process_client, req.identity.as_ref(), allow_identity_switch);
    let scoped = ScopedShardIdentity::enter(
        db,
        req.identity.as_ref(),
        allow_identity_switch,
        *authenticated_as_node,
        access,
        metastore.as_ref(),
    );
    let db = &mut *scoped.db;
    db.begin_query(id, req_client, cancellation);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(
                ErrorCode::IoError,
                "coordinator disconnected mid-search-scatter",
            )
        })
    };

    let mut total_rows = 0usize;
    let mut pinned_token: u64 = 0;
    let outcome: Result<(), Error> = (|| {
        if req.catalog_version > 0
            && let Some(nodes) = nodes.as_ref()
        {
            nodes.wait_for_catalog_version(req.catalog_version)?;
        }
        let branch_inputs: Vec<SearchScatterBranchInput> = req
            .branches
            .iter()
            .map(|b| SearchScatterBranchInput {
                branch_id: b.branch_id,
                sql: b.sql.clone(),
                include_row_locator: b.include_row_locator,
            })
            .collect();
        let output = db.execute_search_scatter(
            &req.database,
            &req.table,
            &branch_inputs,
            &req.settings,
            req.bm25_global_stats.clone(),
            req.pin_snapshot,
            req.snapshot_ttl_ms,
        )?;
        pinned_token = output.snapshot_token;
        let branch_count = u16::try_from(output.branches.len())
            .map_err(|_| Error::internal("search scatter branch count overflow"))?;
        send_frame(search_scatter_open_response(
            output.snapshot_token,
            branch_count,
        ))?;

        for branch in &output.branches {
            if cancel_check.is_cancelled() {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            let header = search_scatter_branch_header_response(
                branch.branch_id,
                branch.has_row_locator,
                &branch.columns,
                &branch.types,
                max_message_size,
            )?;
            send_frame(header)?;
            for block in &branch.blocks {
                if cancel_check.is_cancelled() {
                    return Err(Error::new(
                        ErrorCode::QueryWasCancelled,
                        "Query was cancelled",
                    ));
                }
                total_rows = total_rows.saturating_add(block.rows());
                emit_stream_block_frames(block, req.compression, max_message_size, |frame| {
                    send_frame(frame.to_vec())
                })?;
            }
            send_frame(stream_end_response())?;
        }
        Ok(())
    })();

    if outcome.is_err() && pinned_token != 0 {
        let _ = db.release_search_snapshot(pinned_token);
    }

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "SearchScatter",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "Search scatter finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in search scatter) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute one Phase-2 deferred payload materialization request (`REQUEST_FETCH_BY_LOCATOR`)
 * against a server-side pinned search snapshot lease and stream bounded compressed columnar
 * blocks (`<= 4096` rows and `<= 8 MiB` per frame) back through `out_tx`.
 */
#[allow(clippy::too_many_arguments)]
fn run_fetch_by_locator(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    req: &coordinator_cluster::FetchByLocatorRequest,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let cancel_check = cancellation.clone();
    db.begin_query(id, process_client.clone(), cancellation);
    let started = Instant::now();

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(
                ErrorCode::IoError,
                "coordinator disconnected mid-locator-fetch",
            )
        })
    };

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        let columns: Vec<usize> = req
            .columns
            .iter()
            .map(|&idx| {
                usize::try_from(idx).map_err(|_| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!("column index {idx} exceeds platform limit"),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let block = db.fetch_rows_by_locator(
            req.snapshot_token,
            &req.locators,
            &columns,
            req.release_snapshot,
        )?;
        let types = block.schema().types().to_vec();
        let col_names: Vec<String> = (0..types.len()).map(|i| format!("c{i}")).collect();
        let header = stream_header_response(&col_names, &types, max_message_size)?;
        send_frame(header)?;

        let frame_limit = max_message_size.min(FETCH_BY_LOCATOR_CHUNK_BYTES);
        let mut offset = 0usize;
        while offset < block.rows() {
            if cancel_check.is_cancelled() {
                return Err(Error::new(
                    ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            let end = (offset + FETCH_BY_LOCATOR_CHUNK_ROWS).min(block.rows());
            let chunk = block.slice(offset..end)?;
            total_rows = total_rows.saturating_add(chunk.rows());
            emit_stream_block_frames(&chunk, req.compression, frame_limit, |frame| {
                send_frame(frame.to_vec())
            })?;
            offset = end;
        }
        Ok(())
    })();

    let elapsed = started.elapsed();
    let (success, error_code) = match &outcome {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "native",
        user,
        peer,
        id,
        "FetchByLocator",
        success,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(()) => {
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "FetchByLocator finished: {} (from {peer})",
                    summary(total_rows, elapsed)
                ),
            );
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            if client_disconnected {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            let payload = reject(&error, max_message_size, |line| {
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in fetch by locator) (elapsed: {:.3} sec)",
                        OneLine(line),
                        elapsed.as_secs_f64()
                    ),
                );
            });
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Build the error response for a request that is not a query, and log it as an
 * `Error` record of `TCPHandler`: the client's line, then `(from <peer>)`.
 *
 * # Examples
 *
 * ```text
 * let payload = refuse("127.0.0.1:53130", &Error::new(ErrorCode::ProtocolError, "expected a hello request"));
 * // {} <Error> TCPHandler: CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: expected a hello request (from 127.0.0.1:53130)
 * ```
 */
fn refuse(peer: &str, error: &Error, max_message_size: usize) -> Vec<u8> {
    reject(error, max_message_size, |line| {
        TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(line)))
    })
}

/**
 * Build the error response for `error` and hand its line to `log`.
 *
 * The line is read back from the encoded response, so the log holds exactly the
 * line the client prints, also when [`error_response`] replaced an oversized error
 * with `RESPONSE_TOO_LARGE`. `log` gets the line unescaped; it prints it through
 * `error_line::OneLine`, as the client does.
 *
 * # Returns
 *
 * The response payload to send.
 *
 * # Examples
 *
 * ```text
 * let payload = reject(&error, |line| TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(line))));
 * ```
 */
fn reject(error: &Error, max_message_size: usize, log: impl FnOnce(&str)) -> Vec<u8> {
    let payload = error_response_with_limit(error, max_message_size);
    // `error_response` always writes the status byte, the code, and UTF-8 text.
    if let Some((_, text)) = decode_error(&payload[1..]) {
        log(text);
    }
    payload
}

/**
 * Execute a streaming `SELECT` inside participant transaction `gtx_id` (`REQUEST_TX_QUERY_STREAM`),
 * emitting `STATUS_STREAM_HEADER` + compressed `STATUS_STREAM_BLOCK` + `STATUS_STREAM_END`.
 */
#[allow(clippy::too_many_arguments)]
fn run_tx_query_stream(
    out_tx: &async_mpsc::Sender<Vec<u8>>,
    peer: &str,
    client: &mut ClientSession,
    gtx_id: u128,
    current_db: &str,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: &Permit,
    cancellation: QueryCancellation,
) -> io::Result<()> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        nodes,
        dtx_hub,
        process_client,
        connection,
        access,
        metastore,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));

    let mut client_disconnected = false;
    let mut send_frame = |frame: Vec<u8>| -> Result<(), Error> {
        out_tx.blocking_send(frame).map_err(|_| {
            client_disconnected = true;
            Error::new(ErrorCode::IoError, "coordinator disconnected mid-tx-stream")
        })
    };

    let compression = nodes.as_ref().map_or(WireCompression::Lz4, |n| {
        effective_shuffle_settings(settings, n.config().compression, 0).compression
    });
    let db_opt = (!current_db.is_empty()).then_some(current_db);
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let outcome: Result<(), Error> = dtx_hub.with_active_conn(gtx_id, db_opt, |conn| {
        let scoped = ScopedShardIdentity::enter(
            conn,
            identity,
            allow_identity_switch,
            true,
            access,
            metastore.as_ref(),
        );
        let conn = &mut *scoped.db;
        conn.begin_query(id, req_client, cancellation);
        let run = (|| -> Result<(), Error> {
            let mut query = conn.query_stream_with_settings(sql, settings)?;
            let meta = query.metadata().clone();
            let header = stream_header_response(&meta.columns, &meta.types, max_message_size)?;
            send_frame(header)?;
            while let Some(batch) = query.next_block_batch()? {
                emit_stream_block_frames(&batch.block, compression, max_message_size, |frame| {
                    send_frame(frame.to_vec())
                })?;
            }
            Ok(())
        })();
        conn.finish_query();
        run
    });

    if client_disconnected {
        return Ok(());
    }
    match outcome {
        Ok(()) => {
            let _ = out_tx.blocking_send(stream_end_response());
            Ok(())
        }
        Err(error) => {
            let payload = refuse(peer, &error, max_message_size);
            let _ = out_tx.blocking_send(payload);
            Ok(())
        }
    }
}

/**
 * Execute a streaming formatted `INSERT` inside participant transaction `gtx_id`
 * (`REQUEST_TX_INSERT` + `REQUEST_INSERT_DATA*` + `REQUEST_INSERT_END`).
 */
#[allow(clippy::too_many_arguments)]
fn run_tx_insert(
    frames: &mut async_mpsc::Receiver<Vec<u8>>,
    client: &mut ClientSession,
    peer: &str,
    gtx_id: u128,
    current_db: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message_size: usize,
    _permit: Permit,
    cancellation: QueryCancellation,
) -> io::Result<Vec<u8>> {
    let allow_identity_switch = client.is_authorized_inter_node();
    let ClientSession {
        dtx_hub,
        access,
        metastore,
        process_client,
        connection,
        ..
    } = client;
    let id = QueryId::random();
    let _error_query = ErrorQueryContext::enter(id.to_string());
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));

    let db_opt = (!current_db.is_empty()).then_some(current_db);
    let req_client = process_client_for_identity(process_client, identity, allow_identity_switch);
    let mut eof_err: Option<io::Error> = None;
    let mut entered = false;
    let outcome = dtx_hub.with_active_conn(gtx_id, db_opt, |db| {
        entered = true;
        let scoped = ScopedShardIdentity::enter(
            db,
            identity,
            allow_identity_switch,
            true,
            access,
            metastore.as_ref(),
        );
        let db = &mut *scoped.db;
        db.begin_query(id, req_client.clone(), cancellation);
        let mut decoder = InsertDecoder::new(format);
        let mut failure = decoder.as_ref().err().cloned();
        let mut rows = Vec::new();
        let mut batch_bytes = 0usize;
        let run = loop {
            let Some(frame) = frames.blocking_recv() else {
                db.abort_batch();
                eof_err = Some(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "coordinator closed connection during tx INSERT",
                ));
                break Ok(());
            };
            match decode_request(&frame) {
                Ok(Request::InsertData(data)) if failure.is_none() => {
                    if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                        if let Err(error) = db
                            .query_batch_bytes_with_settings(prefix, format, data, settings, false)
                        {
                            failure = Some(error);
                        }
                        continue;
                    }
                    let decoded = decoder
                        .as_mut()
                        .expect("decoder exists without a failure")
                        .push(data);
                    match decoded {
                        Ok(decoded) => {
                            if let Err(error) = append_insert_rows(
                                db,
                                prefix,
                                format,
                                settings,
                                &mut rows,
                                &mut batch_bytes,
                                decoded,
                            ) {
                                failure = Some(error);
                            }
                        }
                        Err(error) => failure = Some(error),
                    }
                }
                Ok(Request::InsertData(_)) => {}
                Ok(Request::InsertEnd) => {
                    if failure.is_none() {
                        if decoder.as_ref().is_ok_and(InsertDecoder::is_binary) {
                            if let Err(error) = db.query_batch_bytes_with_settings(
                                prefix,
                                format,
                                &[],
                                settings,
                                true,
                            ) {
                                failure = Some(error);
                            }
                        } else {
                            match decoder
                                .as_mut()
                                .expect("decoder exists without a failure")
                                .finish()
                            {
                                Ok(decoded) => {
                                    if let Err(error) = append_insert_rows(
                                        db,
                                        prefix,
                                        format,
                                        settings,
                                        &mut rows,
                                        &mut batch_bytes,
                                        decoded,
                                    ) {
                                        failure = Some(error);
                                    }
                                }
                                Err(error) => failure = Some(error),
                            }
                            if failure.is_none()
                                && let Err(error) =
                                    flush_insert_rows(db, prefix, format, settings, &mut rows, true)
                            {
                                failure = Some(error);
                            }
                        }
                    }
                    if let Some(error) = failure {
                        db.abort_batch_with_error(prefix, format, &error);
                        break Err(error);
                    }
                    break Ok(());
                }
                Ok(_) => {
                    failure.get_or_insert_with(|| {
                        Error::new(
                            ErrorCode::ProtocolError,
                            "expected INSERT data frame during tx INSERT",
                        )
                    });
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        };
        db.finish_query();
        run
    });
    if !entered {
        drain_insert_channel(frames);
    }
    if let Some(err) = eof_err {
        return Err(err);
    }
    Ok(match outcome {
        Ok(()) => result_response_with_limit(
            &QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            },
            max_message_size,
        )
        .unwrap_or_else(|e| refuse(peer, &e, max_message_size)),
        Err(error) => refuse(peer, &error, max_message_size),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_size_picks_the_largest_unit_with_two_decimals() {
        assert_eq!(binary_size(0), "0.00 B");
        assert_eq!(binary_size(1023), "1023.00 B");
        assert_eq!(binary_size(1024), "1.00 KiB");
        assert_eq!(binary_size(1536), "1.50 KiB");
        assert_eq!(binary_size(7_449_411_584), "6.94 GiB");
        assert_eq!(binary_size(17_179_869_184), "16.00 GiB");
        // EiB is the last unit: the largest size stays in it.
        assert_eq!(binary_size(u64::MAX), "16.00 EiB");
    }

    #[test]
    fn format_memory_budget_formats_unlimited_and_explicit_limits() {
        assert_eq!(
            format_memory_budget(0, 64 * 1024 * 1024, 0),
            "Memory limit: unlimited (part cache: 64.00 MiB, uncompressed cache: off)"
        );
        assert_eq!(
            format_memory_budget(12 * 1024 * 1024 * 1024, 0, 1024 * 1024 * 1024),
            "Memory limit: 12.00 GiB (part cache: off, uncompressed cache: 1.00 GiB)"
        );
    }

    #[test]
    fn startup_warnings_fire_only_below_thresholds() {
        let gib = 1024 * 1024 * 1024;
        assert_eq!(low_disk_space_warning(0, 0), None);
        assert_eq!(low_disk_space_warning(50 * gib, 100 * gib), None);
        assert_eq!(
            low_disk_space_warning(5 * gib, 100 * gib).as_deref(),
            Some("Low disk space: only 5.00 GiB (5.0%) free")
        );
        assert_eq!(
            low_disk_space_warning(512 * 1024 * 1024, 2 * gib).as_deref(),
            Some("Low disk space: only 512.00 MiB (25.0%) free")
        );

        assert_eq!(low_open_file_limit_warning(None), None);
        assert_eq!(low_open_file_limit_warning(Some(4096)), None);
        assert_eq!(
            low_open_file_limit_warning(Some(256)).as_deref(),
            Some("Low open-file limit (ulimit -n = 256); recommended >= 65536")
        );

        let loopback_v4: SocketAddr = "127.0.0.1:24700".parse().unwrap();
        let loopback_v6: SocketAddr = "[::1]:24700".parse().unwrap();
        let exposed_v4: SocketAddr = "0.0.0.0:24700".parse().unwrap();
        let exposed_v6: SocketAddr = "[::]:24700".parse().unwrap();
        assert_eq!(exposed_without_tls_warning(loopback_v4, false), None);
        assert_eq!(exposed_without_tls_warning(loopback_v6, false), None);
        assert_eq!(exposed_without_tls_warning(exposed_v4, true), None);
        assert_eq!(
            exposed_without_tls_warning(exposed_v4, false).as_deref(),
            Some("Native listener 0.0.0.0:24700 is exposed on a non-loopback address without TLS.")
        );
        assert_eq!(
            exposed_without_tls_warning(exposed_v6, false).as_deref(),
            Some("Native listener [::]:24700 is exposed on a non-loopback address without TLS.")
        );
    }

    #[test]
    fn format_storage_disks_reports_only_multi_disk_setups() {
        let mut storage = coordinator_files::StorageConfig::default();
        assert_eq!(format_storage_disks(&storage), None);

        storage
            .disks
            .push(coordinator_files::DiskConfig::local("nvme_2", "/mnt/nvme2"));
        storage.disks.push(coordinator_files::DiskConfig::s3(
            "archive_s3",
            coordinator_files::S3DiskConfig::default(),
        ));
        storage.disks.push(coordinator_files::DiskConfig::r2(
            "cold_r2",
            coordinator_files::R2DiskConfig::default(),
        ));
        assert_eq!(
            format_storage_disks(&storage).as_deref(),
            Some(
                "Storage disks: 4 configured (default [Local], nvme_2 [Local], archive_s3 [S3], cold_r2 [R2])"
            )
        );
    }

    #[test]
    fn addresses_collide_detects_exact_and_wildcard_overlaps() {
        let lo4: SocketAddr = "127.0.0.1:24702".parse().unwrap();
        let any4: SocketAddr = "0.0.0.0:24702".parse().unwrap();
        let other4: SocketAddr = "127.0.0.2:24702".parse().unwrap();
        let diff_port: SocketAddr = "127.0.0.1:24703".parse().unwrap();
        let lo6: SocketAddr = "[::1]:24702".parse().unwrap();
        let any6: SocketAddr = "[::]:24702".parse().unwrap();

        assert!(addresses_collide(lo4, lo4));
        assert!(addresses_collide(lo4, any4));
        assert!(addresses_collide(any4, lo4));
        assert!(addresses_collide(lo6, any6));
        assert!(!addresses_collide(lo4, other4));
        assert!(!addresses_collide(lo4, diff_port));
        assert!(!addresses_collide(lo4, lo6));
        assert!(!addresses_collide(any4, any6));
    }

    #[test]
    fn bind_prometheus_rejects_collisions_and_skips_when_disabled() {
        let native_addr: SocketAddr = "127.0.0.1:24700".parse().unwrap();
        let http_addr: SocketAddr = "127.0.0.1:24702".parse().unwrap();

        let disabled = config::PrometheusConfig::default();
        assert!(
            bind_prometheus(&disabled, Some(http_addr), native_addr)
                .unwrap()
                .is_none()
        );

        let collide_http = config::PrometheusConfig {
            enabled: true,
            host: "0.0.0.0".into(),
            port: 24702,
            ..config::PrometheusConfig::default()
        };
        let err = bind_prometheus(&collide_http, Some(http_addr), native_addr).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("HTTP listener"), "{err}");

        let collide_native = config::PrometheusConfig {
            enabled: true,
            host: "127.0.0.1".into(),
            port: 24700,
            ..config::PrometheusConfig::default()
        };
        let err = bind_prometheus(&collide_native, Some(http_addr), native_addr).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("native listener"), "{err}");

        let ephemeral = config::PrometheusConfig {
            enabled: true,
            host: "127.0.0.1".into(),
            port: 0,
            ..config::PrometheusConfig::default()
        };
        let (_listener, bound) = bind_prometheus(&ephemeral, Some(http_addr), native_addr)
            .unwrap()
            .expect("ephemeral Prometheus listener should bind");
        assert_ne!(bound.port(), 0);
    }

    #[test]
    fn admission_counters_track_active_and_rejections() {
        let unlimited = Counter::new_queries(0);
        assert_eq!(unlimited.active(), 0);
        let p1 = unlimited.acquire().unwrap();
        let p2 = unlimited.acquire().unwrap();
        assert_eq!(unlimited.active(), 2);
        drop(p1);
        assert_eq!(unlimited.active(), 1);
        drop(p2);
        assert_eq!(unlimited.active(), 0);
        assert_eq!(unlimited.rejected(), 0);

        let bounded_queries = Counter::new_queries(1);
        let q1 = bounded_queries.acquire().unwrap();
        assert!(bounded_queries.acquire().is_none());
        assert_eq!(bounded_queries.rejected(), 1);
        drop(q1);

        let bounded_conns = Counter::new_connections(1);
        let c1 = bounded_conns.acquire().unwrap();
        assert!(bounded_conns.acquire().is_none());
        // Connections do not auto-increment on acquire() so Raft bypasses are not miscounted.
        assert_eq!(bounded_conns.rejected(), 0);
        bounded_conns.record_rejection();
        assert_eq!(bounded_conns.rejected(), 1);
        drop(c1);

        let auth = ServerAuthCounters::default();
        auth.record_native_failure();
        auth.record_http_failure();
        auth.record_http_failure();
        auth.record_node_failure();
        auth.record_prometheus_failure();
        assert_eq!(
            auth.snapshot(),
            AuthFailureCounts {
                native: 1,
                http: 2,
                node: 1,
                prometheus: 1,
            }
        );
    }

    #[test]
    fn inter_node_authorization_accepts_secret_anonymous_and_active_admin_only() {
        let mut db = Connection::open_in_memory().unwrap();
        let access = db
            .access_store()
            .expect("in-memory connection exposes an AccessStore");

        // Anonymous mode: any local_only inter-node session is authorized; non-local_only is not.
        assert!(access.is_anonymous_mode());
        assert!(is_authorized_inter_node(true, false, "default", &access));
        assert!(is_authorized_inter_node(
            true,
            true,
            crate::cluster_transport::NODE_AUTH_USER,
            &access
        ));
        assert!(!is_authorized_inter_node(false, false, "default", &access));

        // Enforced RBAC mode: secret sessions and active ADMIN accounts are authorized;
        // regular users, non-local_only sessions, and demoted/dropped admins are denied.
        db.execute("CREATE USER cluster_admin WITH PASSWORD 'pw' ADMIN")
            .unwrap();
        db.set_user("cluster_admin");
        db.execute("CREATE USER alice WITH PASSWORD 'pw'").unwrap();
        assert!(!access.is_anonymous_mode());
        assert!(is_authorized_inter_node(
            true,
            true,
            crate::cluster_transport::NODE_AUTH_USER,
            &access
        ));
        assert!(is_authorized_inter_node(
            true,
            false,
            "cluster_admin",
            &access
        ));
        assert!(!is_authorized_inter_node(
            false,
            false,
            "cluster_admin",
            &access
        ));
        assert!(!is_authorized_inter_node(true, false, "alice", &access));
        assert!(!is_authorized_inter_node(true, false, "default", &access));

        // Revoking ADMIN immediately revokes inter-node authorization on existing pooled sessions.
        db.execute("CREATE USER root_admin WITH PASSWORD 'pw' ADMIN")
            .unwrap();
        db.execute("ALTER USER cluster_admin NOADMIN").unwrap();
        assert!(!is_authorized_inter_node(
            true,
            false,
            "cluster_admin",
            &access
        ));
        assert!(is_authorized_inter_node(true, false, "root_admin", &access));
    }

    #[test]
    fn scoped_shard_identity_enforces_rls_for_admin_sessions_and_restores_original_policy() {
        let mut db = Connection::open_in_memory().unwrap();
        let access = db
            .access_store()
            .expect("in-memory connection exposes an AccessStore");
        db.execute("CREATE USER cluster_admin WITH PASSWORD 'pw' ADMIN")
            .unwrap();
        db.set_user("cluster_admin");
        db.execute("CREATE USER alice WITH PASSWORD 'pw'").unwrap();
        db.execute("CREATE TABLE items (id UInt64, owner String) ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 'alice'), (2, 'bob')")
            .unwrap();
        db.execute("GRANT SELECT ON default.items TO alice")
            .unwrap();
        db.execute(
            "CREATE ROW POLICY alice_only ON default.items FOR SELECT USING owner = 'alice' TO alice",
        )
        .unwrap();

        let alice_id = coordinator::ExecutionIdentity {
            user: "alice".to_owned(),
            active_roles: coordinator::ActiveRoleSet::All,
            access_version: access.sql_version(),
        };

        // 1. Admin-authenticated inter-node session (NodeAuth::UserPassword, authenticated_as_node = false):
        //    must switch to alice's RLS context and restore AccessStore + cluster_admin on drop
        //    (never escalating the session to NodeAllowAllAccess / __node__).
        db.set_select_access(Arc::clone(&access) as Arc<dyn coordinator::SelectAccess>);
        db.set_user("cluster_admin");
        {
            let scoped =
                ScopedShardIdentity::enter(&mut db, Some(&alice_id), true, false, &access, None);
            assert_eq!(scoped.db.current_user(), "alice");
            let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
            assert_eq!(res.rows.len(), 1);
            assert_eq!(res.rows[0][0], coordinator::Value::UInt64(1));
        }
        assert_eq!(db.current_user(), "cluster_admin");
        // Verify restored policy is the live AccessStore (demoting cluster_admin denies SELECT,
        // whereas restoring NodeAllowAllAccess would have allowed it unconditionally).
        db.execute("CREATE USER backup_admin WITH PASSWORD 'pw' ADMIN")
            .unwrap();
        db.execute("ALTER USER cluster_admin NOADMIN").unwrap();
        let err = db.query("SELECT id FROM items").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AccessDenied);

        // 2. Secret-authenticated node session (restore_node_allow_all = true):
        //    switches to alice during the query and restores NodeAllowAllAccess + __node__ on drop.
        db.set_select_access(Arc::new(NodeAllowAllAccess));
        db.set_user(crate::cluster_transport::NODE_AUTH_USER);
        {
            let scoped =
                ScopedShardIdentity::enter(&mut db, Some(&alice_id), true, true, &access, None);
            let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
            assert_eq!(res.rows.len(), 1);
        }
        assert_eq!(db.current_user(), crate::cluster_transport::NODE_AUTH_USER);
        let all = db.query("SELECT id FROM items ORDER BY id").unwrap();
        assert_eq!(all.rows.len(), 2);

        // 3. Unauthorized session (allow_identity_switch = false): identity is ignored.
        db.set_select_access(Arc::clone(&access) as Arc<dyn coordinator::SelectAccess>);
        db.set_user("alice");
        {
            let admin_id = coordinator::ExecutionIdentity {
                user: "backup_admin".to_owned(),
                active_roles: coordinator::ActiveRoleSet::All,
                access_version: access.sql_version(),
            };
            let scoped =
                ScopedShardIdentity::enter(&mut db, Some(&admin_id), false, false, &access, None);
            assert_eq!(scoped.db.current_user(), "alice");
            let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
            assert_eq!(res.rows.len(), 1);
        }
    }
}
