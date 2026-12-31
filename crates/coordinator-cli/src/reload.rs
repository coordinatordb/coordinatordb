/*!
 * Enterprise zero-downtime configuration and TLS certificate hot-reload coordinator.
 *
 * All reload triggers — Unix `SIGHUP` (direct or forwarded through the watchdog supervisor),
 * `coordinatordb reload`, SQL `SYSTEM RELOAD CONFIG` / `SYSTEM RELOAD TLS`, and the optional
 * automatic TLS certificate file watcher (`<native><tls><reload_interval_sec>`) — funnel
 * through [`ReloadController`].
 *
 * Every reload follows a strict **validate-before-swap** protocol under a serialization lock:
 *
 * 1. Parse and validate the configuration file (when reloading config) and verify rotating
 *    log/audit paths do not overlap.
 * 2. Load and validate the TLS PEM certificate chain and matching private key into memory.
 * 3. Prepare new rotating log and security audit writers off the live path (also reopening
 *    unchanged paths so external `logrotate` workflows work seamlessly).
 * 4. Compute which hot-reloadable fields changed and which startup-only fields require a
 *    restart.
 * 5. Only if every single validation and staging step succeeded, atomically commit all
 *    staged artifacts in memory. On any error, the running server retains its previous
 *    live configuration, TLS identity, log destinations, and limits completely untouched.
 */

use crate::CliResult;
use crate::audit;
use crate::cluster_transport::NativeNodeTransport;
use crate::config::{self, Config, TlsConfig};
use crate::connections::Connections;
use crate::error_line::OneLine;
use crate::health::{DrainSubPhase, ServerHealth};
use crate::http_session::HttpSessionStore;
use crate::log::{self, Logger};
use crate::metastore::MetastoreHost;
use crate::playground::PlaygroundManager;
use crate::prometheus::PrometheusLiveFlags;
use crate::server::{Admission, validate_log_paths};
use crate::tls::{LiveTlsConfig, LoadedTlsServer, load_server_config, pem_pair_fingerprint};
use coordinator::{Error, ErrorCode, ReloadAdmin, ServerContext};
use coordinator_cluster::NodeCoordinator;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

/** Source logger for configuration and TLS reload diagnostics. */
const RELOAD_LOG: Logger = Logger::new("ConfigReload");

/** Retry delay after a transient auto-watcher TLS reload failure (e.g., mid-write cert/key split). */
const AUTO_TLS_RETRY_DELAY: Duration = Duration::from_secs(2);

/** What initiated a hot-reload attempt. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadTrigger {
    /** Unix `SIGHUP` signal (direct or via `coordinatordb reload` / supervisor forwarding). */
    Sighup,
    /** SQL `SYSTEM RELOAD CONFIG` or `SYSTEM RELOAD TLS` statement. */
    Sql,
    /** Periodic TLS certificate watcher driven by `<native><tls><reload_interval_sec>`. */
    AutoTlsWatcher,
}

impl ReloadTrigger {
    /** Canonical lowercase trigger name emitted in logs and audit records. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Sighup => "sighup",
            Self::Sql => "sql",
            Self::AutoTlsWatcher => "auto_tls_watcher",
        }
    }
}

/** Scope of a hot-reload operation. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadTarget {
    /** Full `config.xml` reload (logging, audit, TLS, limits, query defaults, HTTP/Playground/Prometheus toggles). */
    Config,
    /** TLS-only reload (certificate chain, private key, Playground CA path, inter-node TLS client cache). */
    Tls,
}

impl ReloadTarget {
    /** Canonical lowercase target label used in Prometheus metrics, logs, and audit events. */
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::Tls => "tls",
        }
    }
}

/** Point-in-time snapshot of hot-reload telemetry exported via Prometheus `/metrics`. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReloadMetricsSnapshot {
    pub(crate) config_success: u64,
    pub(crate) config_error: u64,
    pub(crate) tls_success: u64,
    pub(crate) tls_error: u64,
    /** `true` if the server's most recent reload succeeded (or no reload has been attempted yet). */
    pub(crate) last_reload_success: bool,
    /** Unix timestamp in seconds of the most recent successful reload (`0` if none yet). */
    pub(crate) last_reload_timestamp_seconds: u64,
}

/** Lock-free cumulative counters and last-status gauges for configuration and TLS reloads. */
#[derive(Debug)]
pub(crate) struct ReloadMetrics {
    config_success: AtomicU64,
    config_error: AtomicU64,
    tls_success: AtomicU64,
    tls_error: AtomicU64,
    last_reload_success: AtomicU64,
    last_reload_timestamp_seconds: AtomicU64,
}

impl Default for ReloadMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ReloadMetrics {
    /** Initialize reload telemetry with `last_reload_success = 1` (healthy startup config). */
    pub(crate) fn new() -> Self {
        Self {
            config_success: AtomicU64::new(0),
            config_error: AtomicU64::new(0),
            tls_success: AtomicU64::new(0),
            tls_error: AtomicU64::new(0),
            last_reload_success: AtomicU64::new(1),
            last_reload_timestamp_seconds: AtomicU64::new(0),
        }
    }

    fn record_success(&self, target: ReloadTarget) {
        match target {
            ReloadTarget::Config => {
                self.config_success.fetch_add(1, Ordering::Relaxed);
            }
            ReloadTarget::Tls => {
                self.tls_success.fetch_add(1, Ordering::Relaxed);
            }
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.last_reload_timestamp_seconds
            .store(now, Ordering::Release);
        self.last_reload_success.store(1, Ordering::Release);
    }

    fn record_error(&self, target: ReloadTarget) {
        match target {
            ReloadTarget::Config => {
                self.config_error.fetch_add(1, Ordering::Relaxed);
            }
            ReloadTarget::Tls => {
                self.tls_error.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.last_reload_success.store(0, Ordering::Release);
    }

    /** Capture a consistent point-in-time snapshot for Prometheus exposition. */
    pub(crate) fn snapshot(&self) -> ReloadMetricsSnapshot {
        ReloadMetricsSnapshot {
            config_success: self.config_success.load(Ordering::Relaxed),
            config_error: self.config_error.load(Ordering::Relaxed),
            tls_success: self.tls_success.load(Ordering::Relaxed),
            tls_error: self.tls_error.load(Ordering::Relaxed),
            last_reload_success: self.last_reload_success.load(Ordering::Acquire) != 0,
            last_reload_timestamp_seconds: self
                .last_reload_timestamp_seconds
                .load(Ordering::Acquire),
        }
    }
}

/** Structured outcome returned by a successful reload operation. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReloadReport {
    pub(crate) target: ReloadTarget,
    pub(crate) changed_fields: Vec<&'static str>,
    pub(crate) restart_required: Vec<&'static str>,
    pub(crate) tls_rotated: bool,
    pub(crate) logs_reopened: bool,
}

/** Live server handles updated atomically when a reload commits. */
pub(crate) struct ReloadTargets {
    pub(crate) config_path: Option<PathBuf>,
    pub(crate) context: Arc<ServerContext>,
    pub(crate) tls: Arc<LiveTlsConfig>,
    pub(crate) admission: Admission,
    pub(crate) connections: Arc<Connections>,
    pub(crate) playground: Arc<PlaygroundManager>,
    pub(crate) http_sessions: Option<Arc<HttpSessionStore>>,
    pub(crate) prometheus_flags: Option<Arc<PrometheusLiveFlags>>,
    pub(crate) max_message_size: Arc<AtomicUsize>,
    pub(crate) shutdown_drain_ms: Arc<AtomicU64>,
    pub(crate) shutdown_handover_timeout_ms: Arc<AtomicU64>,
    pub(crate) tls_reload_interval_sec: Arc<AtomicU64>,
    pub(crate) tls_watcher_notify: Arc<Notify>,
    pub(crate) health: Arc<ServerHealth>,
    pub(crate) nodes: Option<Arc<NodeCoordinator>>,
    pub(crate) node_transport: Option<Arc<NativeNodeTransport>>,
    pub(crate) metastore: Option<Arc<MetastoreHost>>,
    /**
     * When `true` (production), commits staged [`log`] and [`audit`] runtimes to the
     * process-wide statics. Set to `false` only in in-process unit tests to avoid
     * mutating global logger state across parallel test threads.
     */
    pub(crate) apply_process_loggers: bool,
}

struct ActiveReloadState {
    /** Immutable configuration with which the server bound listeners and pools at startup. */
    startup_config: Config,
    /** Latest applied effective configuration for hot-reloadable sections. */
    active_config: Config,
    /** Currently active native TLS paths and watcher interval. */
    active_tls: TlsConfig,
}

/**
 * Serialized, validate-before-swap coordinator for live configuration and TLS reloads.
 *
 * Implements [`ReloadAdmin`] so SQL `SYSTEM RELOAD CONFIG` and `SYSTEM RELOAD TLS` invoke
 * the exact same transactional pipeline as Unix `SIGHUP` and the background TLS watcher.
 */
pub(crate) struct ReloadController {
    targets: ReloadTargets,
    metrics: Arc<ReloadMetrics>,
    state: Mutex<ActiveReloadState>,
}

impl ReloadController {
    /** Create a reload controller anchored to the server's initial `startup_config`. */
    pub(crate) fn new(
        startup_config: Config,
        targets: ReloadTargets,
        metrics: Arc<ReloadMetrics>,
    ) -> Arc<Self> {
        let active_tls = startup_config.native.tls.clone();
        Arc::new(Self {
            targets,
            metrics,
            state: Mutex::new(ActiveReloadState {
                active_config: startup_config.clone(),
                startup_config,
                active_tls,
            }),
        })
    }

    /** Shared reload telemetry counters and gauges exported via Prometheus `/metrics`. */
    #[cfg(test)]
    pub(crate) fn metrics(&self) -> Arc<ReloadMetrics> {
        Arc::clone(&self.metrics)
    }

    /** Current active TLS certificate and key paths (used by the background TLS watcher). */
    pub(crate) fn active_tls_paths(&self) -> Option<(PathBuf, PathBuf)> {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !guard.active_tls.enabled {
            return None;
        }
        Some((
            guard.active_tls.certificate.clone()?,
            guard.active_tls.private_key.clone()?,
        ))
    }

    /**
     * Validate and apply hot-reloadable settings from `config.xml` atomically.
     *
     * # Errors
     *
     * * `CONFIGURATION_ERROR` if the server was started without a `config.xml` file,
     *   if the XML cannot be parsed or fails validation, if log/audit paths collide,
     *   or if the TLS certificate/key pair is invalid or mismatched.
     * * `IO_ERROR` if `config.xml`, PEM files, or configured log/audit files cannot be read or opened.
     */
    pub(crate) fn reload_config(&self, trigger: ReloadTrigger) -> CliResult<ReloadReport> {
        let result = self.reload_config_inner(trigger);
        match &result {
            Ok(report) => {
                self.metrics.record_success(ReloadTarget::Config);
                audit::reload(
                    trigger.as_str(),
                    ReloadTarget::Config.as_str(),
                    true,
                    None,
                    &report.restart_required,
                );
            }
            Err(error) => {
                self.metrics.record_error(ReloadTarget::Config);
                RELOAD_LOG.error(format_args!(
                    "Configuration reload failed (trigger={}): {}; active configuration preserved.",
                    trigger.as_str(),
                    OneLine(error)
                ));
                audit::reload(
                    trigger.as_str(),
                    ReloadTarget::Config.as_str(),
                    false,
                    Some(error.error_code()),
                    &[],
                );
            }
        }
        result
    }

    fn reload_config_inner(&self, trigger: ReloadTrigger) -> CliResult<ReloadReport> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let config_path = self.targets.config_path.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                "cannot reload configuration: server was started without a config.xml file",
            )
        })?;

        // Phase 1: Parse and validate the full configuration file before mutating any live state.
        let next = config::load(config_path)?;
        validate_log_paths(&next.logger, &next.security)?;

        // Phase 2: Stage TLS server config when TLS is enabled both at startup and in the new config.
        let startup_tls_enabled = guard.startup_config.native.tls.enabled;
        let staged_tls: Option<(LoadedTlsServer, TlsConfig)> =
            if startup_tls_enabled && next.native.tls.enabled {
                let loaded = load_server_config(&next.native.tls)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::ConfigurationError,
                        "enabled <tls> failed to produce a server configuration",
                    )
                })?;
                Some((loaded, next.native.tls.clone()))
            } else {
                None
            };

        // Phase 3: Stage rotating log files and security audit log off the live path.
        // Opening here guarantees that any permission/directory/clash error aborts cleanly.
        let staged_log = log::prepare(&next.logger)?;
        let staged_audit = audit::prepare(&next.security)?;

        // Phase 4: Compute diff summaries (hot-reloaded changes + restart-required warnings).
        let restart_required = diff_restart_required(&guard.startup_config, &next);
        let old_fingerprint = self.targets.tls.fingerprint();
        let tls_rotated = staged_tls
            .as_ref()
            .is_some_and(|(loaded, _)| Some(loaded.fingerprint) != old_fingerprint);
        let changed_fields = diff_reloadable(&guard.active_config, &next, tls_rotated);
        let logs_reopened = (next.logger.level.is_some()
            && (next.logger.log.is_some() || next.logger.errorlog.is_some()))
            || next.security.audit_log.is_some();

        // Phase 5: Infallible atomic commit of all staged artifacts.
        if let Some((loaded_tls, next_tls_cfg)) = staged_tls {
            self.targets.tls.swap(loaded_tls);
            self.targets
                .playground
                .update_tls_ca(next_tls_cfg.certificate.clone());
            self.flush_client_tls_caches();
            let prev_interval = self
                .targets
                .tls_reload_interval_sec
                .swap(next_tls_cfg.reload_interval_sec, Ordering::AcqRel);
            if prev_interval != next_tls_cfg.reload_interval_sec {
                self.targets.tls_watcher_notify.notify_one();
            }
            guard.active_tls = next_tls_cfg;
        } else {
            // Even when native server TLS is disabled, clear outgoing client TLS caches
            // so rotated cluster CA bundles take effect on subsequent inter-node handshakes.
            self.flush_client_tls_caches();
        }

        if self.targets.apply_process_loggers {
            log::apply(staged_log);
            audit::apply(staged_audit);
        }

        self.targets
            .context
            .update_max_server_memory(next.limits.max_server_memory);
        self.targets.context.update_query_defaults(
            next.limits.max_query_time_sec,
            next.limits.max_sort_memory,
            next.limits.max_group_by_memory,
        );
        self.targets
            .admission
            .connections
            .set_limit(next.limits.max_clients);
        self.targets
            .admission
            .queries
            .set_limit(next.limits.max_running_queries);
        self.targets
            .max_message_size
            .store(next.native.max_message_size as usize, Ordering::Release);
        self.targets
            .shutdown_drain_ms
            .store(next.limits.shutdown_drain_ms, Ordering::Release);
        self.targets
            .shutdown_handover_timeout_ms
            .store(next.limits.shutdown_handover_timeout_ms, Ordering::Release);
        self.targets
            .playground
            .update_max_file_size(next.http.playground.max_upload_size);
        if let Some(sessions) = &self.targets.http_sessions {
            sessions.update_config(next.http.sessions.clone());
        }
        if let Some(prom) = &self.targets.prometheus_flags {
            prom.update(
                next.metrics.prometheus.require_auth,
                next.metrics.prometheus.include_tables,
            );
        }
        self.targets
            .connections
            .set_enabled(next.metrics.collect_connections);

        // Update active snapshot of hot-reloadable sections while preserving startup baseline.
        guard.active_config.logger = next.logger;
        guard.active_config.security = next.security;
        guard.active_config.limits.max_server_memory = next.limits.max_server_memory;
        guard.active_config.limits.max_clients = next.limits.max_clients;
        guard.active_config.limits.max_running_queries = next.limits.max_running_queries;
        guard.active_config.limits.max_query_time_sec = next.limits.max_query_time_sec;
        guard.active_config.limits.max_sort_memory = next.limits.max_sort_memory;
        guard.active_config.limits.max_group_by_memory = next.limits.max_group_by_memory;
        guard.active_config.limits.shutdown_drain_ms = next.limits.shutdown_drain_ms;
        guard.active_config.limits.shutdown_handover_timeout_ms =
            next.limits.shutdown_handover_timeout_ms;
        guard.active_config.native.max_message_size = next.native.max_message_size;
        if startup_tls_enabled && next.native.tls.enabled {
            guard.active_config.native.tls = next.native.tls;
        }
        guard.active_config.http.playground.max_upload_size = next.http.playground.max_upload_size;
        guard.active_config.http.sessions = next.http.sessions;
        guard.active_config.metrics.collect_connections = next.metrics.collect_connections;
        guard.active_config.metrics.prometheus.require_auth = next.metrics.prometheus.require_auth;
        guard.active_config.metrics.prometheus.include_tables =
            next.metrics.prometheus.include_tables;

        if changed_fields.is_empty() {
            RELOAD_LOG.information(format_args!(
                "Reloaded configuration from {} (trigger={}, no hot-reloadable changes; logs_reopened={logs_reopened}).",
                config_path.display(),
                trigger.as_str(),
            ));
        } else {
            RELOAD_LOG.information(format_args!(
                "Reloaded configuration from {} (trigger={}): updated [{}].",
                config_path.display(),
                trigger.as_str(),
                changed_fields.join(", "),
            ));
        }
        if !restart_required.is_empty() {
            RELOAD_LOG.warning(format_args!(
                "Configuration changes requiring a server restart were ignored during hot reload: [{}].",
                restart_required.join(", "),
            ));
        }

        Ok(ReloadReport {
            target: ReloadTarget::Config,
            changed_fields,
            restart_required,
            tls_rotated,
            logs_reopened,
        })
    }

    /**
     * Validate and atomically hot-reload the native TLS certificate chain and private key.
     *
     * When invoked via [`ReloadTrigger::Sql`] (`SYSTEM RELOAD TLS`) with a `config.xml`,
     * re-reads `<native><tls>` from `config.xml` so updated `<certificate>`/`<private_key>`
     * paths are honored. When invoked via [`ReloadTrigger::AutoTlsWatcher`], reloads directly
     * from the active PEM paths without re-parsing `config.xml`.
     *
     * # Errors
     *
     * * `CONFIGURATION_ERROR` if native TLS is disabled, if `<native><tls><enabled>` was turned
     *   off in `config.xml`, or if the PEM files are invalid or mismatched.
     * * `IO_ERROR` if the certificate or private key file cannot be read.
     */
    pub(crate) fn reload_tls(&self, trigger: ReloadTrigger) -> CliResult<ReloadReport> {
        let result = self.reload_tls_inner(trigger);
        match &result {
            Ok(report) => {
                self.metrics.record_success(ReloadTarget::Tls);
                audit::reload(
                    trigger.as_str(),
                    ReloadTarget::Tls.as_str(),
                    true,
                    None,
                    &report.restart_required,
                );
            }
            Err(error) => {
                self.metrics.record_error(ReloadTarget::Tls);
                RELOAD_LOG.error(format_args!(
                    "TLS reload failed (trigger={}): {}; previous TLS certificate preserved.",
                    trigger.as_str(),
                    OneLine(error)
                ));
                audit::reload(
                    trigger.as_str(),
                    ReloadTarget::Tls.as_str(),
                    false,
                    Some(error.error_code()),
                    &[],
                );
            }
        }
        result
    }

    fn reload_tls_inner(&self, trigger: ReloadTrigger) -> CliResult<ReloadReport> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.targets.tls.is_enabled() {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "native TLS is not enabled; enable <native><tls> in config.xml and restart the server",
            ));
        }

        let target_tls_cfg = match (trigger, self.targets.config_path.as_deref()) {
            (ReloadTrigger::Sql, Some(path)) => {
                let parsed = config::load(path)?;
                if !parsed.native.tls.enabled {
                    return Err(Error::new(
                        ErrorCode::ConfigurationError,
                        "disabling <native><tls> requires a server restart; keep <enabled>true</enabled> to rotate certificates",
                    ));
                }
                parsed.native.tls
            }
            _ => guard.active_tls.clone(),
        };

        let old_fingerprint = self.targets.tls.fingerprint();
        let loaded = load_server_config(&target_tls_cfg)?.ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                "enabled <tls> failed to produce a server configuration",
            )
        })?;
        let tls_rotated = Some(loaded.fingerprint) != old_fingerprint;
        let not_after = loaded.not_after_seconds;

        self.targets.tls.swap(loaded);
        self.targets
            .playground
            .update_tls_ca(target_tls_cfg.certificate.clone());
        self.flush_client_tls_caches();

        if trigger == ReloadTrigger::Sql {
            let prev_interval = self
                .targets
                .tls_reload_interval_sec
                .swap(target_tls_cfg.reload_interval_sec, Ordering::AcqRel);
            if prev_interval != target_tls_cfg.reload_interval_sec {
                self.targets.tls_watcher_notify.notify_one();
            }
        }
        guard.active_tls = target_tls_cfg.clone();
        guard.active_config.native.tls = target_tls_cfg;

        let changed_fields = if tls_rotated {
            vec!["native.tls.certificate"]
        } else {
            Vec::new()
        };
        match not_after {
            Some(ts) => RELOAD_LOG.information(format_args!(
                "Reloaded native TLS certificate (trigger={}, changed={tls_rotated}, not_after_unix={ts}).",
                trigger.as_str(),
            )),
            None => RELOAD_LOG.information(format_args!(
                "Reloaded native TLS certificate (trigger={}, changed={tls_rotated}).",
                trigger.as_str(),
            )),
        }

        Ok(ReloadReport {
            target: ReloadTarget::Tls,
            changed_fields,
            restart_required: Vec::new(),
            tls_rotated,
            logs_reopened: false,
        })
    }

    /**
     * Check whether the on-disk TLS PEM files differ from the currently loaded certificate
     * fingerprint; if so, validate and hot-reload them.
     *
     * Returns `Ok(true)` when a reload succeeded, `Ok(false)` when files are unchanged (no-op),
     * or `Err` when files changed (or could not be read) and reload failed.
     */
    pub(crate) fn poll_tls_files_once(&self) -> CliResult<bool> {
        let Some((cert_path, key_path)) = self.active_tls_paths() else {
            return Ok(false);
        };
        let current_fp = self.targets.tls.fingerprint();
        let disk_fp = pem_pair_fingerprint(&cert_path, &key_path).map_err(|error| {
            Error::from(error).with_context(format!(
                "cannot stat/read TLS files ({}, {})",
                cert_path.display(),
                key_path.display()
            ))
        })?;
        if Some(disk_fp) == current_fp {
            return Ok(false);
        }
        self.reload_tls(ReloadTrigger::AutoTlsWatcher)?;
        Ok(true)
    }

    fn flush_client_tls_caches(&self) {
        if let Some(transport) = &self.targets.node_transport {
            transport.clear_tls_cache();
        }
        if let Some(metastore) = &self.targets.metastore {
            metastore.clear_tls_cache();
        }
    }

    /**
     * Mark this node draining (`/readyz` -> `503`, `REQUEST_NODE_STATUS` draining flag)
     * and proactively transfer Raft leadership and shard primary ownership so operators
     * and Kubernetes `preStop` hooks can restart the server with zero dropped queries.
     */
    pub(crate) fn drain_node(&self) {
        self.targets.health.begin_draining();
        self.targets
            .health
            .set_drain_sub_phase(DrainSubPhase::HandingOverLeadership);
        if let Some(nodes) = &self.targets.nodes {
            nodes.set_local_draining(true);
        }
        let timeout_ms = self
            .targets
            .shutdown_handover_timeout_ms
            .load(Ordering::Acquire);
        if let Some(metastore) = &self.targets.metastore {
            metastore.graceful_handover_blocking(Duration::from_millis(timeout_ms));
        }
        self.targets
            .health
            .set_drain_sub_phase(DrainSubPhase::WaitingInFlightQueries);
        RELOAD_LOG.information(format_args!(
            "Node entered draining mode (handover_timeout_ms={timeout_ms})."
        ));
    }
}

impl ReloadAdmin for ReloadController {
    fn reload_config(&self) -> coordinator::Result<()> {
        self.reload_config(ReloadTrigger::Sql).map(|_| ())
    }

    fn reload_tls(&self) -> coordinator::Result<()> {
        self.reload_tls(ReloadTrigger::Sql).map(|_| ())
    }

    fn drain_node(&self) -> coordinator::Result<()> {
        ReloadController::drain_node(self);
        Ok(())
    }
}

/**
 * Background Tokio task that periodically checks the active TLS certificate and private
 * key files when `<native><tls><reload_interval_sec>` is positive.
 *
 * Wakes immediately when the interval is hot-reloaded via `SIGHUP` or `SYSTEM RELOAD CONFIG`
 * and exits cleanly when `shutdown` is notified. If an automatic reload fails mid-rotation
 * (for example, cert written before key), retries after a short bounded backoff until both
 * files match and swap cleanly.
 */
pub(crate) async fn run_tls_watcher(
    controller: Arc<ReloadController>,
    interval_sec: Arc<AtomicU64>,
    notify: Arc<Notify>,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) {
    let mut last_failed = false;
    loop {
        let secs = interval_sec.load(Ordering::Acquire);
        if secs == 0 {
            last_failed = false;
            tokio::select! {
                _ = &mut shutdown => break,
                _ = notify.notified() => continue,
            }
        }
        let configured = Duration::from_secs(secs);
        let wait = if last_failed {
            AUTO_TLS_RETRY_DELAY.min(configured)
        } else {
            configured
        };
        tokio::select! {
            _ = &mut shutdown => break,
            _ = notify.notified() => {
                last_failed = false;
                continue;
            }
            _ = tokio::time::sleep(wait) => {}
        }
        let ctrl = Arc::clone(&controller);
        match tokio::task::spawn_blocking(move || ctrl.poll_tls_files_once()).await {
            Ok(Ok(_)) => {
                last_failed = false;
            }
            Ok(Err(_)) => {
                // Detailed error, metric, and audit entry are already recorded by `reload_tls`
                // (or `poll_tls_files_once` I/O failure).
                last_failed = true;
            }
            Err(join_err) => {
                RELOAD_LOG.error(format_args!("TLS watcher task panicked: {join_err}"));
                last_failed = true;
            }
        }
    }
}

/**
 * Compare `startup` (the topology bound when the server booted) against `candidate` and
 * return every field whose modification requires a full server restart.
 */
pub(crate) fn diff_restart_required(startup: &Config, candidate: &Config) -> Vec<&'static str> {
    let mut out = Vec::new();
    if startup.storage != candidate.storage {
        out.push("storage");
    }
    if startup.native.host != candidate.native.host {
        out.push("native.host");
    }
    if startup.native.port != candidate.native.port {
        out.push("native.port");
    }
    if startup.native.tls.enabled != candidate.native.tls.enabled {
        out.push("native.tls.enabled");
    }
    if startup.http.enabled != candidate.http.enabled {
        out.push("http.enabled");
    }
    if startup.http.host != candidate.http.host {
        out.push("http.host");
    }
    if startup.http.port != candidate.http.port {
        out.push("http.port");
    }
    if startup.http.playground.enabled != candidate.http.playground.enabled {
        out.push("http.playground.enabled");
    }
    if startup.limits.io_threads != candidate.limits.io_threads {
        out.push("limits.io_threads");
    }
    if startup.limits.query_workers != candidate.limits.query_workers {
        out.push("limits.query_workers");
    }
    if startup.cache != candidate.cache {
        out.push("cache");
    }
    if startup.background != candidate.background {
        out.push("background");
    }
    if startup.metrics.prometheus.enabled != candidate.metrics.prometheus.enabled {
        out.push("metrics.prometheus.enabled");
    }
    if startup.metrics.prometheus.host != candidate.metrics.prometheus.host {
        out.push("metrics.prometheus.host");
    }
    if startup.metrics.prometheus.port != candidate.metrics.prometheus.port {
        out.push("metrics.prometheus.port");
    }
    if startup.metrics.prometheus.path != candidate.metrics.prometheus.path {
        out.push("metrics.prometheus.path");
    }
    if startup.client_history != candidate.client_history {
        out.push("client_history");
    }
    if startup.query_log != candidate.query_log {
        out.push("query_log");
    }
    if startup.async_insert != candidate.async_insert {
        out.push("async_insert");
    }
    if startup.backups != candidate.backups {
        out.push("backups");
    }
    if startup.cluster != candidate.cluster {
        out.push("cluster");
    }
    out
}

/** Return the list of hot-reloadable fields that changed between `active` and `next`. */
pub(crate) fn diff_reloadable(
    active: &Config,
    next: &Config,
    tls_rotated: bool,
) -> Vec<&'static str> {
    let mut out = Vec::new();
    if tls_rotated {
        out.push("native.tls.certificate");
    }
    if active.native.tls.reload_interval_sec != next.native.tls.reload_interval_sec
        && active.native.tls.enabled
        && next.native.tls.enabled
    {
        out.push("native.tls.reload_interval_sec");
    }
    if active.native.max_message_size != next.native.max_message_size {
        out.push("native.max_message_size");
    }
    if active.logger != next.logger {
        out.push("logger");
    }
    if active.security != next.security {
        out.push("security.audit_log");
    }
    if active.limits.max_server_memory != next.limits.max_server_memory {
        out.push("limits.max_server_memory");
    }
    if active.limits.max_clients != next.limits.max_clients {
        out.push("limits.max_clients");
    }
    if active.limits.max_running_queries != next.limits.max_running_queries {
        out.push("limits.max_running_queries");
    }
    if active.limits.max_query_time_sec != next.limits.max_query_time_sec {
        out.push("limits.max_query_time_sec");
    }
    if active.limits.max_sort_memory != next.limits.max_sort_memory {
        out.push("limits.max_sort_memory");
    }
    if active.limits.max_group_by_memory != next.limits.max_group_by_memory {
        out.push("limits.max_group_by_memory");
    }
    if active.limits.shutdown_drain_ms != next.limits.shutdown_drain_ms {
        out.push("limits.shutdown_drain_ms");
    }
    if active.limits.shutdown_handover_timeout_ms != next.limits.shutdown_handover_timeout_ms {
        out.push("limits.shutdown_handover_timeout_ms");
    }
    if active.http.playground.max_upload_size != next.http.playground.max_upload_size {
        out.push("http.playground.max_upload_size");
    }
    if active.http.sessions != next.http.sessions {
        out.push("http.sessions");
    }
    if active.metrics.collect_connections != next.metrics.collect_connections {
        out.push("metrics.collect_connections");
    }
    if active.metrics.prometheus.require_auth != next.metrics.prometheus.require_auth {
        out.push("metrics.prometheus.require_auth");
    }
    if active.metrics.prometheus.include_tables != next.metrics.prometheus.include_tables {
        out.push("metrics.prometheus.include_tables");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{LoggerConfig, SecurityConfig};
    use crate::log::LogFormat;
    use std::fs;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn generate_self_signed_pem(cn: &str) -> (String, String) {
        let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();
        (cert.pem(), key_pair.serialize_pem())
    }

    struct TestHarness {
        ctrl: Arc<ReloadController>,
        context: Arc<ServerContext>,
        tls: Arc<LiveTlsConfig>,
        admission: Admission,
        max_msg: Arc<AtomicUsize>,
        drain_ms: Arc<AtomicU64>,
        tls_interval: Arc<AtomicU64>,
        _tmp: tempfile::TempDir,
    }

    fn test_controller(
        config_path: Option<PathBuf>,
        startup_config: Config,
        loaded_tls: Option<LoadedTlsServer>,
    ) -> TestHarness {
        let dir = tempfile::tempdir().unwrap();
        let conn = coordinator::Connection::open_in_memory().unwrap();
        let context = Arc::new(conn.server_context().unwrap());
        context.update_query_defaults(
            startup_config.limits.max_query_time_sec,
            startup_config.limits.max_sort_memory,
            startup_config.limits.max_group_by_memory,
        );
        let tls = Arc::new(LiveTlsConfig::new(loaded_tls));
        let admission = Admission {
            connections: crate::server::Counter::new_connections(startup_config.limits.max_clients),
            queries: crate::server::Counter::new_queries(startup_config.limits.max_running_queries),
        };
        let connections = Connections::new(startup_config.metrics.collect_connections);
        let playground = PlaygroundManager::start(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 24700),
            dir.path(),
            context.access_store(),
            startup_config.native.tls.certificate.clone(),
            startup_config.http.playground.max_upload_size,
        )
        .unwrap();
        let prom_flags = Arc::new(PrometheusLiveFlags::new(
            startup_config.metrics.prometheus.require_auth,
            startup_config.metrics.prometheus.include_tables,
        ));
        let max_msg = Arc::new(AtomicUsize::new(
            startup_config.native.max_message_size as usize,
        ));
        let drain_ms = Arc::new(AtomicU64::new(startup_config.limits.shutdown_drain_ms));
        let handover_ms = Arc::new(AtomicU64::new(
            startup_config.limits.shutdown_handover_timeout_ms,
        ));
        let tls_interval = Arc::new(AtomicU64::new(
            startup_config.native.tls.reload_interval_sec,
        ));
        let health = Arc::new(ServerHealth::new());
        let metrics = Arc::new(ReloadMetrics::new());
        let ctrl = ReloadController::new(
            startup_config,
            ReloadTargets {
                config_path,
                context: Arc::clone(&context),
                tls: Arc::clone(&tls),
                admission: admission.clone(),
                connections,
                playground,
                http_sessions: None,
                prometheus_flags: Some(prom_flags),
                max_message_size: Arc::clone(&max_msg),
                shutdown_drain_ms: Arc::clone(&drain_ms),
                shutdown_handover_timeout_ms: handover_ms,
                tls_reload_interval_sec: Arc::clone(&tls_interval),
                tls_watcher_notify: Arc::new(Notify::new()),
                health,
                nodes: None,
                node_transport: None,
                metastore: None,
                apply_process_loggers: false,
            },
            metrics,
        );
        TestHarness {
            ctrl,
            context,
            tls,
            admission,
            max_msg,
            drain_ms,
            tls_interval,
            _tmp: dir,
        }
    }

    #[test]
    fn diff_restart_required_identifies_structural_fields_only() {
        let startup = Config::default();
        let mut next = Config::default();
        // Hot-reloadable changes should produce zero restart warnings.
        next.limits.max_clients = 128;
        next.limits.max_query_time_sec = 42;
        next.logger.format = LogFormat::Json;
        next.metrics.collect_connections = false;
        assert!(diff_restart_required(&startup, &next).is_empty());

        // Restart-only changes must be explicitly surfaced.
        next.native.port = 24799;
        next.limits.io_threads = 8;
        next.http.enabled = false;
        next.native.tls.enabled = true;
        let restart = diff_restart_required(&startup, &next);
        assert!(restart.contains(&"native.port"));
        assert!(restart.contains(&"limits.io_threads"));
        assert!(restart.contains(&"http.enabled"));
        assert!(restart.contains(&"native.tls.enabled"));
    }

    #[test]
    fn reload_config_validates_before_swap_and_rolls_back_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.xml");
        let (cert1, key1) = generate_self_signed_pem("cert-v1");
        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        fs::write(&cert_path, &cert1).unwrap();
        fs::write(&key_path, &key1).unwrap();

        let initial_xml = format!(
            "<coordinator>\
              <native>\
                <max_message_size>16M</max_message_size>\
                <tls>\
                  <enabled>true</enabled>\
                  <certificate>{}</certificate>\
                  <private_key>{}</private_key>\
                  <reload_interval_sec>30</reload_interval_sec>\
                </tls>\
              </native>\
              <limits>\
                <max_clients>256</max_clients>\
                <max_running_queries>32</max_running_queries>\
                <max_query_time_sec>15</max_query_time_sec>\
                <shutdown_drain_ms>500</shutdown_drain_ms>\
              </limits>\
            </coordinator>",
            cert_path.display(),
            key_path.display()
        );
        fs::write(&cfg_path, &initial_xml).unwrap();
        let startup = config::load(&cfg_path).unwrap();
        let loaded_tls = load_server_config(&startup.native.tls).unwrap();
        let initial_fp = loaded_tls.as_ref().unwrap().fingerprint;

        let h = test_controller(Some(cfg_path.clone()), startup, loaded_tls);

        // 1. Corrupt XML: reload fails and preserves every live value + TLS fingerprint.
        fs::write(&cfg_path, "<coordinator><broken").unwrap();
        let err = h.ctrl.reload_config(ReloadTrigger::Sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert_eq!(h.admission.connections.limit(), 256);
        assert_eq!(h.admission.queries.limit(), 32);
        assert_eq!(h.context.query_defaults_snapshot().max_query_time, 15);
        assert_eq!(h.tls.fingerprint(), Some(initial_fp));
        let snap = h.ctrl.metrics().snapshot();
        assert_eq!(snap.config_error, 1);
        assert!(!snap.last_reload_success);

        // 2. Mismatched cert & key: reload fails cleanly without mutating limits or TLS.
        let (cert2, key2) = generate_self_signed_pem("cert-v2");
        fs::write(&cert_path, &cert2).unwrap(); // cert2 paired with old key1 -> mismatch!
        let updated_xml = format!(
            "<coordinator>\
              <native>\
                <max_message_size>32M</max_message_size>\
                <tls>\
                  <enabled>true</enabled>\
                  <certificate>{}</certificate>\
                  <private_key>{}</private_key>\
                  <reload_interval_sec>120</reload_interval_sec>\
                </tls>\
              </native>\
              <limits>\
                <max_clients>512</max_clients>\
                <max_running_queries>64</max_running_queries>\
                <max_query_time_sec>90</max_query_time_sec>\
                <shutdown_drain_ms>1500</shutdown_drain_ms>\
              </limits>\
            </coordinator>",
            cert_path.display(),
            key_path.display()
        );
        fs::write(&cfg_path, &updated_xml).unwrap();
        let err = h.ctrl.reload_config(ReloadTrigger::Sighup).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert_eq!(h.admission.connections.limit(), 256);
        assert_eq!(h.max_msg.load(Ordering::Acquire), 16 * 1024 * 1024);
        assert_eq!(h.tls.fingerprint(), Some(initial_fp));

        // 3. Complete key rotation: reload succeeds and commits every staged change atomically.
        fs::write(&key_path, &key2).unwrap();
        let report = h.ctrl.reload_config(ReloadTrigger::Sighup).unwrap();
        assert!(report.tls_rotated);
        assert!(report.restart_required.is_empty());
        assert_ne!(h.tls.fingerprint(), Some(initial_fp));
        assert!(h.tls.not_after_seconds().is_some());
        assert_eq!(h.admission.connections.limit(), 512);
        assert_eq!(h.admission.queries.limit(), 64);
        assert_eq!(h.context.query_defaults_snapshot().max_query_time, 90);
        assert_eq!(h.max_msg.load(Ordering::Acquire), 32 * 1024 * 1024);
        assert_eq!(h.drain_ms.load(Ordering::Acquire), 1500);
        assert_eq!(h.tls_interval.load(Ordering::Acquire), 120);
        let snap = h.ctrl.metrics().snapshot();
        assert_eq!(snap.config_success, 1);
        assert_eq!(snap.config_error, 2);
        assert!(snap.last_reload_success);
        assert!(snap.last_reload_timestamp_seconds > 0);
    }

    #[test]
    fn poll_tls_files_once_detects_in_place_rotation_and_skips_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        let (cert1, key1) = generate_self_signed_pem("auto-v1");
        fs::write(&cert_path, &cert1).unwrap();
        fs::write(&key_path, &key1).unwrap();

        let mut startup = Config::default();
        startup.native.tls = TlsConfig {
            enabled: true,
            certificate: Some(cert_path.clone()),
            private_key: Some(key_path.clone()),
            reload_interval_sec: 10,
        };
        let loaded = load_server_config(&startup.native.tls).unwrap();
        let fp1 = loaded.as_ref().unwrap().fingerprint;

        let h = test_controller(None, startup, loaded);

        // Unchanged files: no-op.
        assert!(!h.ctrl.poll_tls_files_once().unwrap());
        assert_eq!(h.ctrl.metrics().snapshot().tls_success, 0);

        // Rotate both files in place: watcher detects fingerprint change and swaps atomically.
        let (cert2, key2) = generate_self_signed_pem("auto-v2");
        fs::write(&cert_path, &cert2).unwrap();
        fs::write(&key_path, &key2).unwrap();
        assert!(h.ctrl.poll_tls_files_once().unwrap());
        assert_ne!(h.tls.fingerprint(), Some(fp1));
        assert_eq!(h.ctrl.metrics().snapshot().tls_success, 1);

        // Second poll after rotation: no-op again.
        assert!(!h.ctrl.poll_tls_files_once().unwrap());
        assert_eq!(h.ctrl.metrics().snapshot().tls_success, 1);
    }

    #[test]
    fn reload_tls_rejects_when_tls_is_disabled() {
        let startup = Config::default();
        let h = test_controller(None, startup, None);
        let err = h.ctrl.reload_tls(ReloadTrigger::Sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert_eq!(h.ctrl.metrics().snapshot().tls_error, 1);
        assert!(!h.ctrl.metrics().snapshot().last_reload_success);
    }

    #[test]
    fn reload_config_rejects_log_and_audit_path_clash_without_mutating_state() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.xml");
        let shared_log = dir.path().join("shared.log");
        let xml = format!(
            "<coordinator>\
              <logger><level>information</level><log>{}</log></logger>\
              <security><audit_log>{}</audit_log></security>\
            </coordinator>",
            shared_log.display(),
            shared_log.display()
        );
        fs::write(&cfg_path, xml).unwrap();
        let startup = Config {
            logger: LoggerConfig::default(),
            security: SecurityConfig::default(),
            ..Config::default()
        };
        let h = test_controller(Some(cfg_path), startup, None);
        let err = h.ctrl.reload_config(ReloadTrigger::Sighup).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
        assert!(err.message().contains("<audit_log>"), "{err}");
    }
}
