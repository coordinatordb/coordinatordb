/*!
 * `coordinator-db serve`: one database directory, many TCP and HTTP clients.
 *
 * The native and HTTP listeners bind independently and become ready together. Both
 * authenticate against one users file loaded even when HTTP is disabled. Native HELLO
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
    hash_node_secret, verify_node_secret,
};
use crate::complete::complete;
use crate::connections::{ConnectionGuard, Connections, client_info, unix_seconds};
use crate::error_line::{KeepLines, OneLine};
use crate::http::HttpServer;
use crate::init::{CONFIG_FILE, USERS_EXAMPLE_FILE};
use crate::log::{Level, Logger, QueryId};
use crate::playground::PlaygroundManager;
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, HELLO_FLAG_REPLICATION, NodeStatusPayload,
    PROTOCOL_VERSION, Request, STATUS_ERROR, STATUS_OK, binary_size,
    completion_response_with_limit, decode_error, decode_request, emit_stream_batch_frames,
    error_response_with_limit, hello_response, history_append_response,
    history_response_with_limit, node_status_response, ok_empty_response, read_frame,
    read_frame_with_limit, result_response_with_limit, stream_end_response, stream_header_response,
    write_frame_with_limit,
};
use crate::replication::{ReplicationService, ReplicationSessionState};
use crate::summary::summary;
use crate::{CliResult, PRODUCT, VERSION, config, log, system, users};
use coordinator::{
    ClientInfo, Connection, EngineConfig, Error, ErrorCode, ErrorQueryContext, NodeSource,
    QueryCancellation, QueryResult, ServerContext,
};
use coordinator_cluster::{
    ClusterConfig, NodeCoordinator, StreamingInsertTarget, is_transport_error,
};
use coordinator_fileformat::format::{InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputRecord, RecordDecoder};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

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

#[derive(Clone)]
pub(crate) struct Counter {
    limit: usize,
    active: Arc<AtomicUsize>,
}

impl Counter {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            active: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn acquire(&self) -> Option<Permit> {
        if self.limit == 0 {
            return Some(self.uncounted());
        }
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= self.limit {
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
 * pointing to `coordinator-db init`. The log files it names are
 * opened (see `log::init`) before the first record, so the files hold the whole
 * startup. Then the server starts (see [`listen`]).
 *
 * # Parameters
 *
 * * `addr` - `HOST:PORT` to listen on, overriding the XML listener when present.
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
 * $ coordinator-db serve --addr 127.0.0.1:24700
 * 2026.10.22 18:44:22.729326 [ 37071306 ] {} <Information> Application: Starting CoordinatorDB 0.1.0
 * ...
 * $ coordinator-db serve --addr 127.0.0.1:24700   # while the first one runs
 * 2026.10.22 18:45:01.104221 [ 37071422 ] {} <Information> Application: Starting CoordinatorDB 0.1.0
 * ...
 * 2026.10.22 18:45:01.104810 [ 37071422 ] {} <Fatal> Application: CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot listen on 127.0.0.1:24700: Address already in use (os error 48)
 * ```
 */
pub fn serve(
    addr: Option<&str>,
    database: Option<PathBuf>,
    config: Option<PathBuf>,
) -> CliResult<bool> {
    let config = match config {
        Some(path) => Some(config::load(&path)?),
        None => default_config()?
            .map(|path| config::load(&path))
            .transpose()?,
    };
    let defaults = config::Config::default();
    let values = config.as_ref().unwrap_or(&defaults);
    crate::audit::init(values.security.audit_log.as_deref())?;
    let configured_addr = listen_address(&values.native.host, values.native.port);
    let addr = addr.unwrap_or(&configured_addr);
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
        block_private_url_networks: true,
    };
    if let Some(config) = &config {
        log::init(&config.logger)?;
    }
    let database = database.or_else(|| {
        config
            .as_ref()
            .and_then(|config| config.storage.data_dir.clone())
    });
    let max_message_size = values.native.max_message_size as usize;
    let admission = Admission {
        connections: Counter::new(values.limits.max_clients),
        queries: Counter::new(values.limits.max_running_queries),
    };
    let connections = Connections::new(values.metrics.collect_connections);
    if let Err(error) = listen(
        addr,
        database,
        engine,
        max_message_size,
        admission,
        connections,
        &values.http,
        &values.security,
        &values.native.tls,
        &values.logger,
        &values.cluster,
        config.is_some(),
    ) {
        APPLICATION.fatal(format_args!("{}", OneLine(&error)));
        return Ok(false);
    }
    Ok(true)
}

fn listen_address(host: &str, port: u16) -> String {
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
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

#[allow(clippy::too_many_arguments)]
fn listen(
    addr: &str,
    database: Option<PathBuf>,
    engine: EngineConfig,
    max_message_size: usize,
    admission: Admission,
    connections: Arc<Connections>,
    http: &config::HttpConfig,
    security: &config::SecurityConfig,
    tls: &config::TlsConfig,
    logger: &config::LoggerConfig,
    nodes_config: &ClusterConfig,
    config_loaded: bool,
) -> CliResult<()> {
    APPLICATION.information(format_args!("Starting {SERVER_NAME} {VERSION}"));
    APPLICATION.information(format_args!("OS name: {}", system::os_name()));
    if let Some(bytes) = system::physical_memory() {
        APPLICATION.information(format_args!(
            "Available RAM: {} ({bytes} bytes)",
            binary_size(bytes)
        ));
    }
    if !config_loaded {
        APPLICATION.information(format_args!(
            "No {CONFIG_FILE} found; using built-in defaults. Run '{PRODUCT} init' to generate {CONFIG_FILE} and {USERS_EXAMPLE_FILE}."
        ));
    }
    let database = match database {
        Some(path) => path,
        None => default_database()?,
    };
    let native_tls = crate::tls::server_config(tls)?;
    let listener = TcpListener::bind(addr)
        .map_err(|error| Error::from(error).with_context(format!("cannot listen on {addr}")))?;
    let http_listener = bind_http(http)?;
    let http_address = http_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?;
    let users = Arc::new(users::load(security)?);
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
    // Kept open until the server stops: it owns recovery, the directory lock, and maintenance.
    let mut _owner = Connection::open_with_config_and_connections(
        &absolute,
        engine.clone(),
        connections.clone(),
    )
    .map_err(cannot_open)?;
    _owner.ensure_system_logs().map_err(cannot_open)?;
    let context = Arc::new(_owner.server_context().map_err(cannot_open)?);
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
            Arc::new(NativeNodeTransport::new()),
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
        Some(coordinator)
    } else {
        None
    };
    let database: Arc<Path> = std::fs::canonicalize(&absolute)
        .map_err(|error| cannot_open(error.into()))?
        .into();
    let playground = PlaygroundManager::start(
        listener.local_addr()?,
        &database,
        !users.is_empty(),
        native_tls.as_ref().and_then(|_| tls.certificate.clone()),
        http.playground.max_upload_size,
    )?;
    let _http_server = match http_listener {
        Some(listener) => Some(HttpServer::start(
            listener,
            Arc::clone(&users),
            Arc::clone(&connections),
            admission.clone(),
            Arc::clone(&context),
            nodes.clone(),
            Arc::clone(&playground),
            http.playground.enabled,
        )?),
        None => None,
    };
    APPLICATION.information(format_args!(
        "Listening for native protocol (tcp): {}",
        listener.local_addr()?
    ));
    if let Some(address) = http_address {
        APPLICATION.information(format_args!(
            "Listening for HTTP protocol (http): {address}"
        ));
        if http.playground.enabled {
            APPLICATION.information(format_args!("Playground: http://{address}/play"));
        }
    }
    APPLICATION.information(format_args!("Ready for connections."));

    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(error) => {
                let error = Error::from(error).with_context("cannot accept a client");
                TCP_SERVER.error(format_args!("{}", OneLine(&error)));
                thread::sleep(ACCEPT_RETRY_DELAY);
                continue;
            }
        };
        let connected_time = unix_seconds();
        let peer_address = stream.peer_addr().ok();
        let local_address = stream.local_addr().ok();
        let addresses = peer_address.zip(local_address);
        let peer = peer_address.map_or_else(|| "unknown".to_owned(), |peer| peer.to_string());
        let connection_permit = admission.connections.acquire();
        let database = Arc::clone(&database);
        let context = Arc::clone(&context);
        let thread_peer = peer.clone();
        let admission = admission.clone();
        let connections = Arc::clone(&connections);
        let users = Arc::clone(&users);
        let playground = Arc::clone(&playground);
        let native_tls = native_tls.clone();
        let nodes = nodes.clone();
        let replication = replication.clone();
        let self_node_id = Arc::clone(&self_node_id);
        let spawned = thread::Builder::new()
            .name(format!("client {peer}"))
            .spawn(move || {
                let peer = thread_peer;
                TCP_SERVER.information(format_args!("(from {peer}) Client connected."));
                if let Err(error) = session(
                    stream,
                    &peer,
                    &database,
                    context,
                    nodes,
                    replication,
                    self_node_id,
                    self_secret_hash,
                    max_message_size,
                    admission,
                    connection_permit,
                    native_tls,
                    connections,
                    users,
                    playground,
                    addresses,
                    connected_time,
                ) {
                    TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(&error)));
                }
                TCP_SERVER.information(format_args!("(from {peer}) Client disconnected."));
            });
        if let Err(error) = spawned {
            let error = Error::from(error).with_context("cannot start a client thread");
            TCP_SERVER.error(format_args!("{} (from {peer})", OneLine(&error)));
        }
    }
    Ok(())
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
 * $ cd /srv/app && coordinator-db serve   # reads /srv/app/config.xml if it exists
 * ```
 */
fn default_config() -> CliResult<Option<PathBuf>> {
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
 * The default database directory: the directory of the running `coordinator-db`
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
#[allow(clippy::too_many_arguments)]
fn session(
    stream: TcpStream,
    peer: &str,
    database: &Path,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    replication: Option<Arc<ReplicationService>>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    admission: Admission,
    connection_permit: Option<Permit>,
    tls: Option<Arc<rustls::ServerConfig>>,
    connections: Arc<Connections>,
    users: Arc<users::Users>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<()> {
    stream.set_nodelay(true)?;
    let mut stream = crate::tls::accept(stream, tls)?;
    let Some(_connection_permit) = connection_permit else {
        let error = Error::new(
            ErrorCode::TooManyConnections,
            format!(
                "Too many simultaneous connections. Maximum: {}",
                admission.connections.limit
            ),
        );
        let payload = refuse(peer, &error, max_message_size);
        write_frame_with_limit(&mut stream, &payload, max_message_size)?;
        return Ok(());
    };
    let Some(mut client) = greet(
        &mut stream,
        peer,
        database,
        context,
        nodes,
        replication,
        self_node_id,
        self_secret_hash,
        max_message_size,
        connections,
        users,
        playground,
        addresses,
        connected_time,
    )?
    else {
        return Ok(());
    };
    let served = serve_requests(&mut stream, peer, &mut client, max_message_size, admission);
    client.repl_session.clear_all(&client.context);
    if client.wrote_history {
        let _ = client.db.flush_system_logs();
    }
    drop(client);
    served.map_err(Into::into)
}

/** One accepted SQL session and its introspection metadata. */
struct ClientSession {
    db: Connection,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    replication: Option<Arc<ReplicationService>>,
    self_node_id: Arc<str>,
    local_only: bool,
    is_replication: bool,
    repl_session: ReplicationSessionState,
    connection: Option<ConnectionGuard>,
    process_client: ClientInfo,
    user: String,
    playground: Arc<PlaygroundManager>,
    browser: bool,
    disconnect: TcpStream,
    /** Lives until after the response and process registration finish. */
    error_query: Option<ErrorQueryContext>,
    /** Whether this session recorded any interactive history entries to flush on disconnect. */
    wrote_history: bool,
}

/** Cancel a browser query when its native client disappears, without polling ordinary CLI sessions. */
struct DisconnectWatch {
    socket: TcpStream,
    stopping: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl DisconnectWatch {
    fn new(socket: TcpStream, cancellation: QueryCancellation) -> io::Result<Self> {
        let watched = socket.try_clone()?;
        socket.set_nonblocking(true)?;
        let stopping = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stopping);
        let thread = match thread::Builder::new()
            .name("playground-disconnect".to_owned())
            .spawn(move || {
                let mut byte = [0];
                while !stopped.load(Ordering::Acquire) {
                    match watched.peek(&mut byte) {
                        Ok(0) => {
                            cancellation.cancel();
                            break;
                        }
                        Ok(_) => {}
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) => {}
                        Err(_) => {
                            cancellation.cancel();
                            break;
                        }
                    }
                    thread::sleep(Duration::from_millis(20));
                }
            }) {
            Ok(thread) => thread,
            Err(error) => {
                socket.set_nonblocking(false)?;
                return Err(error);
            }
        };
        Ok(Self {
            socket,
            stopping,
            thread: Some(thread),
        })
    }
}

impl Drop for DisconnectWatch {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        let _ = self.socket.set_nonblocking(false);
    }
}

/**
 * Answer the hello that must open every session, and open the client's connection
 * to `database` for it.
 *
 * The connection is opened after the protocol version and credentials are checked, so
 * an unsupported or unauthenticated client never costs one. The selected database is
 * applied only after authentication and before the successful hello is answered. A first request that cannot
 * start a session is refused with an error response, which is also logged (see
 * [`refuse`]), so the client can report why:
 *
 * * `PROTOCOL_ERROR` `unsupported protocol version N (the server speaks the current version)` - the
 *   client speaks another [`PROTOCOL_VERSION`];
 * * `PROTOCOL_ERROR` `expected a hello request` - the first request is a query or a
 *   completion;
 * * `PROTOCOL_ERROR` - the decode error of a malformed first request (`unknown
 *   request kind`, ...);
 * * `cannot open <path>: ...` with the engine's code - the database cannot be
 *   opened (its directory was removed, the process ran out of file descriptors,
 *   ...).
 *
 * # Parameters
 *
 * * `database` - the database directory to open for this client.
 * * `name` - the database name sent in the hello response.
 *
 * # Returns
 *
 * The client's connection once the hello response is sent. `None` when there is no
 * session: the client disconnected before sending anything, or its hello was
 * refused. The caller then drops the connection.
 *
 * # Errors
 *
 * Socket errors and invalid frames, as they are.
 */
#[allow(clippy::too_many_arguments)]
fn greet(
    stream: &mut crate::tls::ServerStream,
    peer: &str,
    database: &Path,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    replication: Option<Arc<ReplicationService>>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    connections: Arc<Connections>,
    users: Arc<users::Users>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<Option<ClientSession>> {
    // HELLO is read at the protocol default; its response advertises the configured
    // limit, which governs every subsequent frame in both directions.
    let Some(request) = read_frame(stream)? else {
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
            let (authentication, authenticated_as_node) = if (local_only || is_replication)
                && let Some(expected_hash) = self_secret_hash
            {
                let result = if verify_node_secret(&expected_hash, password) {
                    Ok(())
                } else {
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
                let result = users.authenticate(user, password);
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
                Ok(()) => match Connection::open_with_context(&context) {
                    Ok(mut db) => {
                        if !authenticated_as_node {
                            let access: Arc<dyn coordinator::SelectAccess> = users.clone();
                            db.set_select_access(access);
                        }
                        let current = if current.is_empty() {
                            "default"
                        } else {
                            current
                        };
                        if let Err(error) = db.execute(&format!(
                            "USE {}",
                            coordinator_sql::quote_identifier(current)
                        )) {
                            write_frame_with_limit(
                                stream,
                                &refuse(peer, &error, max_message_size),
                                max_message_size,
                            )?;
                            return Ok(None);
                        }
                        write_frame_with_limit(
                            stream,
                            &hello_response(VERSION, current, max_message_size as u32),
                            max_message_size,
                        )?;
                        let connection = addresses.and_then(|(peer_address, local_address)| {
                            connections.register(
                                peer_address,
                                local_address,
                                client_name,
                                client_version,
                                user,
                                connected_time,
                            )
                        });
                        let process_client = addresses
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
                        return Ok(Some(ClientSession {
                            db,
                            context,
                            nodes,
                            replication,
                            self_node_id,
                            local_only: local_only || is_replication,
                            is_replication,
                            repl_session: ReplicationSessionState::default(),
                            connection,
                            process_client,
                            user: user.to_owned(),
                            playground,
                            browser: client_name == "CoordinatorDB Playground",
                            disconnect: stream.socket()?,
                            error_query: None,
                            wrote_history: false,
                        }));
                    }
                    Err(error) => error.with_context(format!("cannot open {}", database.display())),
                },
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
    write_frame_with_limit(
        stream,
        &refuse(peer, &refusal, max_message_size),
        max_message_size,
    )?;
    Ok(None)
}

/**
 * The request loop of `session`, handling SQL and completion on the client's own
 * connection. The engine controls statement snapshots and table/catalog locking;
 * logging, encoding and socket I/O need no shared server lock.
 *
 * A failed request gets an error response, which is also logged, and the session
 * goes on: the engine's error or `RESPONSE_TOO_LARGE` for a query (see
 * [`run_query`]), and `PROTOCOL_ERROR` for a malformed request or a second hello
 * (`the session has already started`; see [`refuse`]).
 *
 * # Errors
 *
 * Socket errors and invalid frames from [`read_frame`] / [`write_frame`].
 */
fn serve_requests(
    stream: &mut crate::tls::ServerStream,
    peer: &str,
    client: &mut ClientSession,
    max_message_size: usize,
    admission: Admission,
) -> io::Result<()> {
    while let Some(request) = read_frame_with_limit(stream, max_message_size)? {
        let payload = match decode_request(&request) {
            Ok(Request::Query(sql)) => match admission.queries.acquire() {
                Some(permit) => run_query(peer, client, sql, &[], max_message_size, &permit),
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
            Ok(Request::QueryWithSettings { sql, settings }) => match admission.queries.acquire() {
                Some(permit) => run_query(peer, client, sql, &settings, max_message_size, &permit),
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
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
                ),
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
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
                    let parsed_types: coordinator::Result<Vec<coordinator::DataType>> = param_types
                        .iter()
                        .map(|ty| coordinator::DataType::from_name(ty))
                        .collect();
                    let outcome =
                        parsed_types.and_then(|types| client.db.prepare_typed(name, &types, sql));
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
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
            Ok(Request::Execute { name, params }) => match admission.queries.acquire() {
                Some(permit) => {
                    run_execute_prepared(peer, client, name, &params, max_message_size, &permit)
                }
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
            Ok(Request::Deallocate { name }) => match admission.queries.acquire() {
                Some(_permit) => {
                    let id = QueryId::random();
                    let started = Instant::now();
                    let outcome = match name {
                        Some(name) => client.db.deallocate(name),
                        None => client.db.deallocate_all(),
                    };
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
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
            Ok(Request::QueryStream(sql)) => match admission.queries.acquire() {
                Some(permit) => {
                    run_query_stream(stream, peer, client, sql, &[], max_message_size, &permit)?
                }
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
                    max_message_size,
                ),
            },
            Ok(Request::QueryStreamWithSettings { sql, settings }) => {
                match admission.queries.acquire() {
                    Some(permit) => run_query_stream(
                        stream,
                        peer,
                        client,
                        sql,
                        &settings,
                        max_message_size,
                        &permit,
                    )?,
                    None => refuse(
                        peer,
                        &Error::new(
                            ErrorCode::TooManyQueries,
                            format!(
                                "Too many simultaneous queries. Maximum: {}",
                                admission.queries.limit
                            ),
                        ),
                        max_message_size,
                    ),
                }
            }
            Ok(Request::Insert {
                prefix,
                format,
                settings,
            }) => match admission.queries.acquire() {
                Some(permit) => run_insert(
                    stream,
                    client,
                    peer,
                    prefix,
                    format,
                    &settings,
                    max_message_size,
                    permit,
                )?,
                None => {
                    drain_insert(stream, max_message_size)?;
                    refuse(
                        peer,
                        &Error::new(
                            ErrorCode::TooManyQueries,
                            format!(
                                "Too many simultaneous queries. Maximum: {}",
                                admission.queries.limit
                            ),
                        ),
                        max_message_size,
                    )
                }
            },
            Ok(Request::Import(upload)) => match admission.queries.acquire() {
                Some(permit) => run_import(peer, client, upload, max_message_size, permit),
                None => refuse(
                    peer,
                    &Error::new(
                        ErrorCode::TooManyQueries,
                        format!(
                            "Too many simultaneous queries. Maximum: {}",
                            admission.queries.limit
                        ),
                    ),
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
            Ok(Request::NodeStatus) => match client.context.disk_space() {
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
            },
            Ok(
                req @ (Request::ReplHandshake { .. }
                | Request::ReplEntry { .. }
                | Request::ReplChunk { .. }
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
            Ok(Request::Hello { .. }) => refuse(
                peer,
                &Error::new(ErrorCode::ProtocolError, "the session has already started"),
                max_message_size,
            ),
            Err(error) => refuse(peer, &error, max_message_size),
        };
        write_frame_with_limit(stream, &payload, max_message_size)?;
        client.db.finish_query();
        client.error_query = None;
    }
    Ok(())
}

/**
 * Run the SQL of one query request and build its response, logging the query
 * under a fresh [`QueryId`]. The connection executes each statement through its
 * normal read, append or DDL path without a request-wide writer gate.
 *
 * Before the SQL runs, a `Debug` record of `executeQuery` names the client and
 * holds the SQL on its own lines, as the client sent it but for the trailing
 * whitespace and with control characters other than line breaks and tabs escaped
 * (see `error_line::KeepLines`). The elapsed time starts after this record and
 * covers query execution and result encoding, including rejection of an oversized
 * result; socket transfers and log writes are excluded.
 *
 * A successful query adds a `Debug` record with the same id: `Query finished: `,
 * followed by the shared [`summary`]'s returned row count and elapsed time, then
 * `(from <peer>)`. A failed query adds an `Error` record instead: the client's error
 * line, then `(from <peer>) (in query: <sql>) (elapsed: <seconds> sec)`, all on one
 * line (see [`reject`]). Both durations have three decimal places.
 *
 * # Returns
 *
 * The response payload: the encoded result set, or the error response.
 *
 * # Examples
 *
 * ```text
 * run_query("127.0.0.1:53304", &mut db, "SELECT 1 AS connected");
 * // {3367f7cf-386d-4b39-b909-a335c4ec903c} <Debug> executeQuery: (from 127.0.0.1:53304)
 * // SELECT 1 AS connected
 * // {3367f7cf-386d-4b39-b909-a335c4ec903c} <Debug> executeQuery: Query finished: 1 row in set. Elapsed: 0.001 sec. (from 127.0.0.1:53304)
 * ```
 */
fn drain_insert(stream: &mut crate::tls::ServerStream, max_message_size: usize) -> io::Result<()> {
    while let Some(frame) = read_frame_with_limit(stream, max_message_size)? {
        if matches!(decode_request(&frame), Ok(Request::InsertEnd)) {
            break;
        }
    }
    Ok(())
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
            InputKind::BinaryBlocks | InputKind::Npy => unreachable!("binary input returned above"),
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
    stream: &mut crate::tls::ServerStream,
    client: &mut ClientSession,
    peer: &str,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: Permit,
) -> io::Result<Vec<u8>> {
    let cancellation = QueryCancellation::default();
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        error_query,
        user,
        ..
    } = client;
    let id = QueryId::random();
    *error_query = Some(ErrorQueryContext::enter(id.to_string()));
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let started = Instant::now();

    if !*local_only && let Some(nodes) = nodes.as_ref() {
        let mut local_exec = ConnectionLocalExecutor::new(db);
        match nodes.begin_streaming_insert(&mut local_exec, prefix, format, settings) {
            Ok(StreamingInsertTarget::Remote {
                member,
                stream: remote,
            }) => {
                let mut remote = Some(remote);
                let mut failure: Option<Error> = None;
                let mut total_bytes = 0u64;
                loop {
                    let Some(frame) = read_frame_with_limit(stream, max_message_size)? else {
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
                            let (success, error_code) = match &failure {
                                Some(error) => (false, Some(error.error_code())),
                                None => (true, None),
                            };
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
                    }
                }
            }
            Ok(StreamingInsertTarget::Local) => {}
            Err(error) => {
                drain_insert(stream, max_message_size)?;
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
        let Some(frame) = read_frame_with_limit(stream, max_message_size)? else {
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
                if failure.is_some() {
                    db.abort_batch();
                } else if !*local_only && let Some(nodes) = nodes.as_ref() {
                    nodes.note_local_written_bytes(local_total_bytes);
                }
                let (success, error_code) = match &failure {
                    Some(error) => (false, Some(error.error_code())),
                    None => (true, None),
                };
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
        let payload = run_query(peer, client, &sql, &[], max_message_size, &permit);
        let collision = payload.first() == Some(&STATUS_ERROR)
            && decode_error(&payload[1..]).and_then(|(code, _)| ErrorCode::from_number(code))
                == Some(ErrorCode::ObjectAlreadyExists);
        if collision {
            client.db.finish_query();
            client.error_query = None;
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

fn run_query(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: &Permit,
) -> Vec<u8> {
    let cancellation = QueryCancellation::default();
    let disconnect = client.browser.then(|| {
        client
            .disconnect
            .try_clone()
            .and_then(|socket| DisconnectWatch::new(socket, cancellation.clone()))
    });
    let _disconnect = match disconnect {
        Some(Ok(watch)) => Some(watch),
        Some(Err(error)) => return refuse(peer, &error.into(), max_message_size),
        None => None,
    };
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        error_query,
        user,
        ..
    } = client;
    let id = QueryId::random();
    *error_query = Some(ErrorQueryContext::enter(id.to_string()));
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    // Only the log drops the trailing whitespace; the engine runs the SQL as sent.
    let logged = sql.trim_end();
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
                let mut local_exec = ConnectionLocalExecutor::new(db);
                nodes.execute_query(&mut local_exec, sql, settings)
            } else {
                db.query_with_settings(sql, settings)
            }
        }
        Ok(_) => Err(Error::new(
            ErrorCode::SyntaxError,
            "Multi-statements are not allowed",
        )),
        Err(error) => Err(error),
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

fn run_query_params(
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    params: &coordinator::QueryParams,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: &Permit,
) -> Vec<u8> {
    let cancellation = QueryCancellation::default();
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        error_query,
        user,
        ..
    } = client;
    let id = QueryId::random();
    *error_query = Some(ErrorQueryContext::enter(id.to_string()));
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let logged = sql.trim_end();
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
                let mut local_exec = ConnectionLocalExecutor::new(db);
                nodes.execute_query_with_params(&mut local_exec, sql, params, settings)
            } else {
                db.query_with_query_params(sql, params, settings)
            }
        }
        Ok(_) => Err(Error::new(
            ErrorCode::SyntaxError,
            "Multi-statements are not allowed",
        )),
        Err(error) => Err(error),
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
) -> Vec<u8> {
    let cancellation = QueryCancellation::default();
    let ClientSession {
        db,
        nodes,
        local_only,
        connection,
        process_client,
        error_query,
        user,
        ..
    } = client;
    let id = QueryId::random();
    *error_query = Some(ErrorQueryContext::enter(id.to_string()));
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
        let mut local_exec = ConnectionLocalExecutor::new(db);
        nodes.execute_prepared_with_params(&mut local_exec, name, params, &[])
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
 * and emit `STATUS_STREAM_HEADER` followed by bounded `STATUS_STREAM_BATCH` frames.
 *
 * Returns the closing frame (`STATUS_STREAM_END` on success or `STATUS_ERROR` on SQL failure)
 * for the caller's main loop to write before finalizing query accounting.
 */
fn run_query_stream(
    stream: &mut crate::tls::ServerStream,
    peer: &str,
    client: &mut ClientSession,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message_size: usize,
    _permit: &Permit,
) -> io::Result<Vec<u8>> {
    let ClientSession {
        db,
        user,
        process_client,
        connection,
        error_query,
        local_only,
        nodes,
        ..
    } = client;
    let id = QueryId::random();
    let cancellation = QueryCancellation::default();
    *error_query = Some(ErrorQueryContext::enter(id.to_string()));
    let _activity = connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    db.begin_query(id, process_client.clone(), cancellation);
    let logged = sql.trim_end();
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

    let mut total_rows = 0usize;
    let outcome: Result<(), Error> = (|| {
        match parsed {
            Ok(ast) if ast.statements.len() == 1 => {}
            Ok(_) => {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "Multi-statements are not allowed",
                ));
            }
            Err(error) => return Err(error),
        }

        if !*local_only && let Some(nodes) = nodes.as_ref() {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            let result = nodes.execute_query(&mut local_exec, sql, settings)?;
            let header = stream_header_response(&result.columns, &result.types, max_message_size)?;
            write_frame_with_limit(stream, &header, max_message_size)
                .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
            total_rows = result.rows.len();
            emit_stream_batch_frames(&result.types, &result.rows, max_message_size, |frame| {
                write_frame_with_limit(stream, frame, max_message_size)
                    .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))
            })?;
            return Ok(());
        }

        let mut query = db.query_stream_with_settings(sql, settings)?;
        let meta = query.metadata().clone();
        let header = stream_header_response(&meta.columns, &meta.types, max_message_size)?;
        write_frame_with_limit(stream, &header, max_message_size)
            .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))?;
        while let Some(batch) = query.next_batch()? {
            total_rows = total_rows.saturating_add(batch.rows.len());
            emit_stream_batch_frames(&meta.types, &batch.rows, max_message_size, |frame| {
                write_frame_with_limit(stream, frame, max_message_size)
                    .map_err(|e| Error::new(ErrorCode::IoError, e.to_string()))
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
            Ok(stream_end_response())
        }
        Err(error) => {
            if error.error_code() == ErrorCode::IoError {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    error.message().to_owned(),
                ));
            }
            Ok(reject(&error, max_message_size, |line| {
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
            }))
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
}
