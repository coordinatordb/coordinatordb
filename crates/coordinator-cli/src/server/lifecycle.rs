/*!
 * Server startup, listener binding, cluster/background service bootstrap, and graceful shutdown.
 */

use super::admission::{Admission, Counter, ServerAuthCounters};
use super::connection::run_native_connection;
use super::{ACCEPT_RETRY_DELAY, APPLICATION, SERVER_NAME, TCP_HANDLER, TCP_SERVER};
use crate::cluster_transport::{
    NativeNodeTransport, ServerDiskProbe, cluster_log_hook, hash_node_secret,
};
use crate::connections::{Connections, unix_seconds};
use crate::dtx_participant::{ParticipantTxHub, reconcile_in_doubt_on_startup};
use crate::error_line::OneLine;
use crate::health::{DrainSubPhase, ServerHealth};
use crate::http::HttpServer;
use crate::init::CONFIG_FILE;
use crate::metastore::MetastoreHost;
use crate::playground::PlaygroundManager;
use crate::prometheus::{PrometheusLiveFlags, PrometheusServer, PrometheusState};
use crate::protocol::{PROTOCOL_VERSION, binary_size};
use crate::reload::{
    ReloadController, ReloadMetrics, ReloadTargets, ReloadTrigger, run_tls_watcher,
};
use crate::replication::ReplicationService;
use crate::runtime::{IoRuntime, ServerRuntime};
use crate::tls::LiveTlsConfig;
use crate::{CliResult, PRODUCT, VERSION, bootstrap, config, log, system};
use coordinator::{
    Connection, DistributedTransactionSource, EngineConfig, Error, ErrorCode, NodeSource,
    ReloadAdmin,
};
use coordinator_cluster::{ClusterConfig, NodeCoordinator};
use std::net::{IpAddr, SocketAddr, TcpListener, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/** Percentage of free filesystem capacity below which startup emits a low-disk warning. */
const LOW_DISK_FREE_PERCENT: f64 = 10.0;

/** Absolute free filesystem space below which startup emits a low-disk warning (1 GiB). */
const LOW_DISK_FREE_BYTES: u64 = 1024 * 1024 * 1024;

/** Process open-file soft limit below which startup emits a warning. */
const MIN_RECOMMENDED_OPEN_FILES: usize = 4096;

/** Recommended production open-file limit cited in startup warnings. */
const TARGET_OPEN_FILES: usize = 65_536;

/** Format the server memory limit and cache budgets for the startup log. */
pub(super) fn format_memory_budget(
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
pub(super) fn low_disk_space_warning(free: u64, total: u64) -> Option<String> {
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
pub(super) fn low_open_file_limit_warning(soft_limit: Option<usize>) -> Option<String> {
    let limit = soft_limit?;
    (limit < MIN_RECOMMENDED_OPEN_FILES).then(|| {
        format!("Low open-file limit (ulimit -n = {limit}); recommended >= {TARGET_OPEN_FILES}")
    })
}

/** Return a startup warning when the native listener binds a non-loopback address without TLS. */
pub(super) fn exposed_without_tls_warning(
    address: SocketAddr,
    tls_enabled: bool,
) -> Option<String> {
    (!tls_enabled && !address.ip().is_loopback()).then(|| {
        format!("Native listener {address} is exposed on a non-loopback address without TLS.")
    })
}

/** Summarize configured storage disks when additional local or object disks exist beyond `default`. */
pub(super) fn format_storage_disks(storage: &coordinator_files::StorageConfig) -> Option<String> {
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
        validate_log_paths(&values.logger, &values.security)?;
        log::init(&values.logger)?;
        crate::audit::init(&values.security)?;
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
        values.limits.shutdown_drain_ms,
        values.limits.shutdown_handover_timeout_ms,
        values.clone(),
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
pub(super) fn addresses_collide(a: SocketAddr, b: SocketAddr) -> bool {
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
pub(super) fn bind_prometheus(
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
    shutdown_drain_ms: u64,
    shutdown_handover_timeout_ms: u64,
    startup_config: config::Config,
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
    let loaded_tls = crate::tls::load_server_config(tls)?;
    let live_tls = Arc::new(LiveTlsConfig::new(loaded_tls));
    let max_message_size = Arc::new(AtomicUsize::new(max_message_size));
    let shutdown_drain_ms = Arc::new(AtomicU64::new(shutdown_drain_ms));
    let shutdown_handover_timeout_ms = Arc::new(AtomicU64::new(shutdown_handover_timeout_ms));
    let tls_reload_interval_sec = Arc::new(AtomicU64::new(tls.reload_interval_sec));
    let tls_watcher_notify = Arc::new(tokio::sync::Notify::new());
    let reload_metrics = Arc::new(ReloadMetrics::new());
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
    let health = Arc::new(ServerHealth::new());
    let io_runtime = IoRuntime::start(configured_io_threads)?;
    let mut http_server = match http_listener {
        Some(listener) => Some(HttpServer::start_listening(
            &io_runtime.handle(),
            listener,
            Arc::clone(&health),
            http.playground.enabled,
        )?),
        None => None,
    };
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
    let runtime = ServerRuntime::from_io(io_runtime, &context, configured_query_workers)?;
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
    let (nodes, node_transport) = if nodes_config.has_cluster_nodes() {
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
        let transport = Arc::new(NativeNodeTransport::new(runtime.handle()));
        let coordinator = NodeCoordinator::start(
            nodes_config.clone(),
            VERSION,
            Arc::clone(&transport) as Arc<dyn coordinator_cluster::NodeTransport>,
            Arc::new(ServerDiskProbe::new(Arc::clone(&context))),
            cluster_log_hook(),
        );
        coordinator.set_local_version_info(
            PROTOCOL_VERSION,
            coordinator::ClusterVersion::BINARY_MIN_CLUSTER_VERSION.to_string(),
            coordinator::ClusterVersion::BINARY_MAX_CLUSTER_VERSION.to_string(),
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
        (Some(coordinator), Some(transport))
    } else {
        (None, None)
    };
    let dtx_hub = ParticipantTxHub::start(Arc::clone(&context));
    let metastore = if nodes_config.has_metastore() {
        let host = MetastoreHost::start(
            runtime.handle(),
            &absolute,
            listener.local_addr()?,
            live_tls.is_enabled(),
            nodes_config,
            Arc::clone(&context),
            Arc::clone(&health),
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
        live_tls
            .is_enabled()
            .then(|| tls.certificate.clone())
            .flatten(),
        http.playground.max_upload_size,
    )?;
    if let Some(server) = http_server.as_mut() {
        server.activate(
            &runtime.handle(),
            Arc::clone(&context),
            Arc::clone(&access),
            metastore.clone(),
            Arc::clone(&connections),
            admission.clone(),
            Arc::clone(&auth_counters),
            runtime.workers(),
            nodes.clone(),
            Arc::clone(&playground),
            http.sessions.clone(),
        );
    }
    let prometheus_flags = prometheus_listener.is_some().then(|| {
        Arc::new(PrometheusLiveFlags::new(
            prometheus.require_auth,
            prometheus.include_tables,
        ))
    });
    let _prometheus_server = match (prometheus_listener, prometheus_flags.clone()) {
        (Some((prom_listener, _)), Some(flags)) => Some(PrometheusServer::start(
            &runtime.handle(),
            prom_listener,
            Arc::new(PrometheusState {
                context: Arc::clone(&context),
                access: Arc::clone(&access),
                health: Arc::clone(&health),
                metastore: metastore.clone(),
                nodes: nodes.clone(),
                connections: Arc::clone(&connections),
                admission: admission.clone(),
                auth_counters: Arc::clone(&auth_counters),
                workers: runtime.workers(),
                http_sessions: http_server.as_ref().and_then(HttpServer::sessions),
                reload_metrics: Arc::clone(&reload_metrics),
                live_tls: Arc::clone(&live_tls),
                path: prometheus.path.clone(),
                flags,
                start_time_seconds,
            }),
        )?),
        _ => None,
    };
    let reload_controller = ReloadController::new(
        startup_config,
        ReloadTargets {
            config_path: config_path.map(Path::to_path_buf),
            context: Arc::clone(&context),
            tls: Arc::clone(&live_tls),
            admission: admission.clone(),
            connections: Arc::clone(&connections),
            playground: Arc::clone(&playground),
            http_sessions: http_server.as_ref().and_then(HttpServer::sessions),
            prometheus_flags,
            max_message_size: Arc::clone(&max_message_size),
            shutdown_drain_ms: Arc::clone(&shutdown_drain_ms),
            shutdown_handover_timeout_ms: Arc::clone(&shutdown_handover_timeout_ms),
            tls_reload_interval_sec: Arc::clone(&tls_reload_interval_sec),
            tls_watcher_notify: Arc::clone(&tls_watcher_notify),
            health: Arc::clone(&health),
            nodes: nodes.clone(),
            node_transport,
            metastore: metastore.clone(),
            apply_process_loggers: true,
        },
        reload_metrics,
    );
    context.set_reload_admin(Some(
        Arc::downgrade(&reload_controller) as std::sync::Weak<dyn ReloadAdmin>
    ));
    let (tls_watcher_shutdown, tls_watcher_stopped) = tokio::sync::oneshot::channel();
    if live_tls.is_enabled() {
        runtime.handle().spawn(run_tls_watcher(
            Arc::clone(&reload_controller),
            Arc::clone(&tls_reload_interval_sec),
            Arc::clone(&tls_watcher_notify),
            tls_watcher_stopped,
        ));
    }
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

    let native_protocol = if live_tls.is_enabled() {
        "tcp+tls"
    } else {
        "tcp"
    };
    APPLICATION.information(format_args!(
        "Listening for native protocol ({native_protocol}): {native_address}"
    ));
    if let Some(warning) = exposed_without_tls_warning(native_address, live_tls.is_enabled()) {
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
    health.mark_ready(metastore.clone(), replication.clone());
    APPLICATION.information(format_args!("Ready for connections."));
    let mut heartbeat = ready
        .take()
        .and_then(|notifier| notifier.notify_ready(&runtime_metadata));

    let workers = runtime.workers();
    let dtx_hub_shutdown = Arc::clone(&dtx_hub);
    let mut metastore_shutdown = metastore.clone();
    let health_for_loop = Arc::clone(&health);
    let reload_for_loop = Arc::clone(&reload_controller);
    let live_tls_for_loop = Arc::clone(&live_tls);
    let max_message_size_for_loop = Arc::clone(&max_message_size);
    let shutdown_drain_for_loop = Arc::clone(&shutdown_drain_ms);
    let shutdown_handover_for_loop = Arc::clone(&shutdown_handover_timeout_ms);
    let metastore_for_loop = metastore.clone();
    let nodes_for_loop = nodes.clone();
    let admission_for_loop = admission.clone();
    let dtx_hub_for_loop = Arc::clone(&dtx_hub);
    let context_for_shutdown = Arc::clone(&context);
    runtime.block_on(async move {
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        #[cfg(unix)]
        let mut sighup =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
        #[cfg(unix)]
        let mut sigusr1 =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()).ok();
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
                    health_for_loop.begin_draining();
                    health_for_loop.set_drain_sub_phase(DrainSubPhase::HandingOverLeadership);
                    if let Some(coord) = &nodes_for_loop {
                        coord.set_local_draining(true);
                    }
                    APPLICATION.information(format_args!(
                        "Received {signal}; shutting down."
                    ));
                    break;
                }
                _ = async {
                    #[cfg(unix)]
                    {
                        if let Some(stream) = sighup.as_mut() {
                            stream.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        std::future::pending::<()>().await;
                    }
                } => {
                    let ctrl = Arc::clone(&reload_for_loop);
                    tokio::task::spawn_blocking(move || {
                        let _ = ctrl.reload_config(ReloadTrigger::Sighup);
                    });
                    continue;
                }
                _ = async {
                    #[cfg(unix)]
                    {
                        if let Some(stream) = sigusr1.as_mut() {
                            stream.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        std::future::pending::<()>().await;
                    }
                } => {
                    let ctrl = Arc::clone(&reload_for_loop);
                    tokio::task::spawn_blocking(move || {
                        ctrl.drain_node();
                    });
                    continue;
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
            let conn_tls = live_tls_for_loop.current();
            let conn_max_message_size = max_message_size_for_loop.load(Ordering::Acquire);
            let nodes = nodes.clone();
            let dtx_hub = Arc::clone(&dtx_hub);
            let replication = replication.clone();
            let metastore = metastore.clone();
            let conn_health = Arc::clone(&health_for_loop);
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
                    conn_health,
                    self_node_id,
                    self_secret_hash,
                    conn_max_message_size,
                    admission,
                    auth_counters,
                    connection_permit,
                    conn_tls,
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
        // Phase 2: Proactively hand over shard primary and Raft metastore leadership BEFORE
        // closing the native listener so peers can still establish Raft/replication sessions.
        let handover_ms = shutdown_handover_for_loop.load(Ordering::Acquire);
        if handover_ms > 0
            && let Some(host) = metastore_for_loop.as_ref()
        {
            let handover = host.graceful_handover_async(std::time::Duration::from_millis(handover_ms));
            let second_signal = shutdown_signal();
            tokio::select! {
                _ = handover => {}
                signal = second_signal => {
                    APPLICATION.information(format_args!(
                        "Received second {signal}; ending leadership handover early."
                    ));
                }
            }
        }
        // Stop accepting new native TCP connections while `/readyz` reports `503 draining`.
        drop(async_listener);
        health_for_loop.set_drain_sub_phase(DrainSubPhase::WaitingInFlightQueries);
        let drain_ms = shutdown_drain_for_loop.load(Ordering::Acquire);
        if drain_ms > 0 {
            let active_queries = admission_for_loop.queries.active();
            let active_dtx = dtx_hub_for_loop.active_tx_count();
            APPLICATION.information(format_args!(
                "Draining readiness probes for {drain_ms} ms before closing listeners (active_queries={active_queries}, active_dtx={active_dtx})."
            ));
            let drain = tokio::time::sleep(std::time::Duration::from_millis(drain_ms));
            let second_signal = shutdown_signal();
            tokio::select! {
                _ = drain => {}
                signal = second_signal => {
                    APPLICATION.information(format_args!(
                        "Received second {signal}; ending drain wait early."
                    ));
                }
            }
        }
        health_for_loop.set_drain_sub_phase(DrainSubPhase::ClosingSubsystems);
    });

    // Explicit shutdown order: stop background TLS watcher, HTTP, Prometheus, and async
    // I/O/query workers first, drain any pending async insert buckets while the engine is
    // still open, then flush WALs and release `system-head.cdb` via `_owner`, and unlink/unlock
    // `coordinatordb.pid` last.
    context_for_shutdown.set_reload_admin(None);
    let _ = tls_watcher_shutdown.send(());
    drop(reload_controller);
    drop(http_server);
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
 * Verify before opening any rotating file that `<security><audit_log>` does not
 * resolve to the same file or numbered archive as `<logger><log>` or
 * `<logger><errorlog>`.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` when any pair of rotating log files overlaps.
 * * `IO_ERROR` when a configured log directory cannot be created or canonicalized.
 */
pub(crate) fn validate_log_paths(
    logger: &config::LoggerConfig,
    security: &config::SecurityConfig,
) -> CliResult<()> {
    let Some(audit_raw) = security.audit_log.as_deref() else {
        return Ok(());
    };
    if logger.level.is_none() || (logger.log.is_none() && logger.errorlog.is_none()) {
        return Ok(());
    }
    let audit = log::resolve_path(audit_raw, "audit log")?;
    if let Some(log_raw) = logger.log.as_deref() {
        let log_path = log::resolve_path(log_raw, "log")?;
        log::check_path_clash("<audit_log>", &audit, "<log>", &log_path)?;
    }
    if let Some(errorlog_raw) = logger.errorlog.as_deref() {
        let errorlog_path = log::resolve_path(errorlog_raw, "log")?;
        log::check_path_clash("<audit_log>", &audit, "<errorlog>", &errorlog_path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_log_paths_rejects_audit_and_logger_clash() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let log_file = dir.path().join("server.log");
        let logger = config::LoggerConfig {
            log: Some(log_file.clone()),
            errorlog: Some(dir.path().join("error.log")),
            ..config::LoggerConfig::default()
        };

        // Direct collision with <log>
        let same = config::SecurityConfig {
            audit_log: Some(log_file),
            ..config::SecurityConfig::default()
        };
        let err = validate_log_paths(&logger, &same).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("<audit_log>"), "{err}");

        // Archive collision with <errorlog>.1
        let archive = config::SecurityConfig {
            audit_log: Some(dir.path().join("error.log.1")),
            ..config::SecurityConfig::default()
        };
        let err = validate_log_paths(&logger, &archive).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("<errorlog>"), "{err}");

        // Separate file is accepted
        let distinct = config::SecurityConfig {
            audit_log: Some(dir.path().join("audit.jsonl")),
            ..config::SecurityConfig::default()
        };
        assert!(validate_log_paths(&logger, &distinct).is_ok());
    }
}
