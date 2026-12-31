/*!
 * Background server lifecycle management (`start`, `stop`, and `status`), the OS-locked
 * runtime metadata files (`coordinatordb.pid` and `coordinatordb.supervisor.pid`), and
 * the startup/heartbeat pipe shared with `serve` and [`crate::supervisor`].
 *
 * Background startup spawns a fresh detached process in its own Unix session (`setsid`)
 * rather than calling `fork()` after threads or allocators are active. By default `start`
 * launches a lightweight supervisor ([`crate::supervisor`]) that monitors `serve` via a
 * non-blocking pipe heartbeat and automatically restarts it after crashes or hangs.
 * Passing `--no-watchdog` spawns detached `serve` directly without supervision.
 *
 * Liveness is determined strictly by exclusive OS file locks (`std::fs::File::try_lock`)
 * rather than trusting raw PID numbers alone. If a process crashes or the host reboots,
 * the kernel releases the lock automatically so stale PID files can never target an
 * unrelated process.
 */

use crate::CliResult;
use crate::config::{self, Config};
use crate::server;
#[cfg(unix)]
use crate::supervisor::START_TIMEOUT_ENV;
use coordinator::{Error, ErrorCode};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};

/** Name of the OS-locked runtime metadata file held by `coordinatordb serve`. */
pub(crate) const PID_FILE: &str = "coordinatordb.pid";

/** Name of the OS-locked metadata file held continuously by the background supervisor. */
pub(crate) const SUPERVISOR_PID_FILE: &str = "coordinatordb.supervisor.pid";

/** Fallback log file created inside the data directory when `start` runs without `<logger><log>`. */
pub(crate) const DEFAULT_LOG_FILE: &str = "coordinator-server.log";

/** Internal environment variable carrying the readiness/heartbeat pipe descriptor to `serve`. */
pub(crate) const READY_FD_ENV: &str = "COORDINATOR_READY_FD";

/** Internal environment variable carrying the startup pipe descriptor to the supervisor. */
pub(crate) const SUPERVISOR_READY_FD_ENV: &str = "COORDINATOR_SUPERVISOR_READY_FD";

/** Internal environment variable enabling periodic heartbeats (in milliseconds) on `READY_FD_ENV`. */
pub(crate) const HEARTBEAT_MS_ENV: &str = "COORDINATOR_HEARTBEAT_MS";

/** Internal environment variable recording the fallback stderr log file opened by `start`. */
pub(crate) const BACKGROUND_LOG_ENV: &str = "COORDINATOR_BACKGROUND_LOG_FILE";

/** Internal environment variable passing `--watchdog-interval` to the supervisor. */
pub(crate) const WATCHDOG_INTERVAL_ENV: &str = "COORDINATOR_WATCHDOG_INTERVAL_SECS";

/** Internal environment variable passing `--watchdog-failures` to the supervisor. */
pub(crate) const WATCHDOG_FAILURES_ENV: &str = "COORDINATOR_WATCHDOG_FAILURES";

/** Default seconds `start` waits for the spawned server to report readiness. */
pub(crate) const DEFAULT_START_TIMEOUT_SECS: u64 = 60;

/** Default seconds `stop` waits for graceful shutdown after `SIGTERM`. */
pub(crate) const DEFAULT_STOP_TIMEOUT_SECS: u64 = 30;

/** Default watchdog heartbeat interval in seconds. */
pub(crate) const DEFAULT_WATCHDOG_INTERVAL_SECS: u64 = 5;

/** Default consecutive missed watchdog intervals before treating the server as hung. */
pub(crate) const DEFAULT_WATCHDOG_FAILURES: u32 = 3;

/** Maximum time `stop --force` waits for the kernel to release locks after `SIGKILL`. */
#[cfg(unix)]
const FORCE_KILL_WAIT: Duration = Duration::from_secs(5);

/** Polling interval while waiting for a stopping server to release its OS locks. */
#[cfg(unix)]
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(50);

/** Bounded retry window when reading metadata from a PID file that was just locked. */
const METADATA_READ_RETRY: Duration = Duration::from_millis(500);

/** Maximum bytes accepted from the startup readiness pipe. */
#[cfg(unix)]
const MAX_READY_MESSAGE_BYTES: usize = 64 * 1024;

/** Maximum iterations when resolving concurrent `flock` + `unlink` races on PID files. */
const LOCK_ACQUIRE_ATTEMPTS: usize = 16;

/** Watchdog configuration for `coordinatordb start`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WatchdogConfig {
    /** When `true` (default), `start` runs `serve` under the auto-restarting supervisor. */
    pub(crate) enabled: bool,
    /** Probe interval in seconds (default [`DEFAULT_WATCHDOG_INTERVAL_SECS`]). */
    pub(crate) interval_secs: u64,
    /** Missed intervals before restarting a hung server (default [`DEFAULT_WATCHDOG_FAILURES`]). */
    pub(crate) max_failures: u32,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_secs: DEFAULT_WATCHDOG_INTERVAL_SECS,
            max_failures: DEFAULT_WATCHDOG_FAILURES,
        }
    }
}

impl WatchdogConfig {
    /**
     * Period at which `serve` writes heartbeat ticks to the supervisor pipe: half the
     * probe interval (clamped to at least 200 ms) so minor scheduling jitter never
     * causes false hang detections.
     */
    pub(crate) fn heartbeat_period_ms(self) -> u64 {
        self.interval_secs.saturating_mul(500).max(200)
    }

    /** Total silence duration after which the supervisor considers `serve` hung. */
    pub(crate) fn hang_timeout(self) -> Duration {
        Duration::from_secs(
            self.interval_secs
                .saturating_mul(u64::from(self.max_failures))
                .max(1),
        )
    }
}

/**
 * Snapshot of a running server's identity and endpoints stored as JSON inside
 * `<data_dir>/coordinatordb.pid` and returned over the startup readiness pipe.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerMetadata {
    /** Operating-system process identifier of the running `coordinatordb serve` process. */
    pub(crate) pid: u32,
    /** Operating-system PID of the supervising watchdog process when started with watchdog enabled. */
    pub(crate) supervisor_pid: Option<u32>,
    /** Absolute path to the server's data directory. */
    pub(crate) data_dir: PathBuf,
    /** Bound native TCP socket address (e.g. `127.0.0.1:24700`). */
    pub(crate) native_addr: String,
    /** Bound HTTP socket address when `<http><enabled>` is true. */
    pub(crate) http_addr: Option<String>,
    /** Whether the browser Playground is enabled on the HTTP listener. */
    pub(crate) playground: bool,
    /** Absolute path to `config.xml` when one was loaded. */
    pub(crate) config_path: Option<PathBuf>,
    /** Active log file path (`<logger><log>` or the fallback background log file). */
    pub(crate) log_file: Option<PathBuf>,
}

impl ServerMetadata {
    /** Serialize this metadata record as a compact JSON object. */
    pub(crate) fn to_json(&self) -> String {
        let mut object = serde_json::Map::new();
        object.insert("pid".to_owned(), serde_json::Value::from(self.pid));
        if let Some(supervisor_pid) = self.supervisor_pid {
            object.insert(
                "supervisor_pid".to_owned(),
                serde_json::Value::from(supervisor_pid),
            );
        }
        object.insert(
            "data_dir".to_owned(),
            serde_json::Value::String(self.data_dir.to_string_lossy().into_owned()),
        );
        object.insert(
            "native_addr".to_owned(),
            serde_json::Value::String(self.native_addr.clone()),
        );
        if let Some(http_addr) = &self.http_addr {
            object.insert(
                "http_addr".to_owned(),
                serde_json::Value::String(http_addr.clone()),
            );
        }
        object.insert(
            "playground".to_owned(),
            serde_json::Value::Bool(self.playground),
        );
        if let Some(config_path) = &self.config_path {
            object.insert(
                "config_path".to_owned(),
                serde_json::Value::String(config_path.to_string_lossy().into_owned()),
            );
        }
        if let Some(log_file) = &self.log_file {
            object.insert(
                "log_file".to_owned(),
                serde_json::Value::String(log_file.to_string_lossy().into_owned()),
            );
        }
        serde_json::Value::Object(object).to_string()
    }

    /** Parse a [`ServerMetadata`] record from JSON text. */
    pub(crate) fn from_json(text: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
        let object = value.as_object()?;
        let pid = u32::try_from(object.get("pid")?.as_u64()?).ok()?;
        let supervisor_pid = object
            .get("supervisor_pid")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok());
        let data_dir = PathBuf::from(object.get("data_dir")?.as_str()?);
        let native_addr = object.get("native_addr")?.as_str()?.to_owned();
        let http_addr = object
            .get("http_addr")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let playground = object
            .get("playground")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let config_path = object
            .get("config_path")
            .and_then(|v| v.as_str())
            .map(PathBuf::from);
        let log_file = object
            .get("log_file")
            .and_then(|v| v.as_str())
            .map(PathBuf::from);
        Some(Self {
            pid,
            supervisor_pid,
            data_dir,
            native_addr,
            http_addr,
            playground,
            config_path,
            log_file,
        })
    }
}

/** Explicit lifecycle state persisted in `<data_dir>/coordinatordb.supervisor.pid`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SupervisorState {
    Starting,
    Running,
    Restarting,
    Stopping,
}

impl SupervisorState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Restarting => "restarting",
            Self::Stopping => "stopping",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "starting" => Some(Self::Starting),
            "running" => Some(Self::Running),
            "restarting" => Some(Self::Restarting),
            "stopping" => Some(Self::Stopping),
            _ => None,
        }
    }
}

/**
 * Snapshot of a live supervisor persisted in `<data_dir>/coordinatordb.supervisor.pid`
 * and updated whenever the supervised `serve` process starts, restarts, or stops.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SupervisorMetadata {
    pub(crate) supervisor_pid: u32,
    pub(crate) server_pid: Option<u32>,
    pub(crate) state: SupervisorState,
    pub(crate) restarts: u64,
    pub(crate) last_restart_reason: Option<String>,
    pub(crate) data_dir: PathBuf,
    pub(crate) native_addr: Option<String>,
    pub(crate) http_addr: Option<String>,
    pub(crate) playground: bool,
    pub(crate) config_path: Option<PathBuf>,
    pub(crate) log_file: Option<PathBuf>,
    pub(crate) watchdog_interval_secs: u64,
    pub(crate) watchdog_failures: u32,
}

impl SupervisorMetadata {
    /** Serialize this supervisor metadata record as compact JSON. */
    pub(crate) fn to_json(&self) -> String {
        let mut object = serde_json::Map::new();
        object.insert(
            "supervisor_pid".to_owned(),
            serde_json::Value::from(self.supervisor_pid),
        );
        if let Some(server_pid) = self.server_pid {
            object.insert("server_pid".to_owned(), serde_json::Value::from(server_pid));
        }
        object.insert(
            "state".to_owned(),
            serde_json::Value::String(self.state.as_str().to_owned()),
        );
        object.insert(
            "restarts".to_owned(),
            serde_json::Value::from(self.restarts),
        );
        if let Some(reason) = &self.last_restart_reason {
            object.insert(
                "last_restart_reason".to_owned(),
                serde_json::Value::String(reason.clone()),
            );
        }
        object.insert(
            "data_dir".to_owned(),
            serde_json::Value::String(self.data_dir.to_string_lossy().into_owned()),
        );
        if let Some(native_addr) = &self.native_addr {
            object.insert(
                "native_addr".to_owned(),
                serde_json::Value::String(native_addr.clone()),
            );
        }
        if let Some(http_addr) = &self.http_addr {
            object.insert(
                "http_addr".to_owned(),
                serde_json::Value::String(http_addr.clone()),
            );
        }
        object.insert(
            "playground".to_owned(),
            serde_json::Value::Bool(self.playground),
        );
        if let Some(config_path) = &self.config_path {
            object.insert(
                "config_path".to_owned(),
                serde_json::Value::String(config_path.to_string_lossy().into_owned()),
            );
        }
        if let Some(log_file) = &self.log_file {
            object.insert(
                "log_file".to_owned(),
                serde_json::Value::String(log_file.to_string_lossy().into_owned()),
            );
        }
        object.insert(
            "watchdog_interval_secs".to_owned(),
            serde_json::Value::from(self.watchdog_interval_secs),
        );
        object.insert(
            "watchdog_failures".to_owned(),
            serde_json::Value::from(self.watchdog_failures),
        );
        serde_json::Value::Object(object).to_string()
    }

    /** Parse a [`SupervisorMetadata`] record from JSON text. */
    pub(crate) fn from_json(text: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
        let object = value.as_object()?;
        let supervisor_pid = u32::try_from(object.get("supervisor_pid")?.as_u64()?).ok()?;
        let server_pid = object
            .get("server_pid")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok());
        let state = SupervisorState::parse(object.get("state")?.as_str()?)?;
        let restarts = object.get("restarts")?.as_u64()?;
        let last_restart_reason = object
            .get("last_restart_reason")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let data_dir = PathBuf::from(object.get("data_dir")?.as_str()?);
        let native_addr = object
            .get("native_addr")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let http_addr = object
            .get("http_addr")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let playground = object
            .get("playground")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let config_path = object
            .get("config_path")
            .and_then(|v| v.as_str())
            .map(PathBuf::from);
        let log_file = object
            .get("log_file")
            .and_then(|v| v.as_str())
            .map(PathBuf::from);
        let watchdog_interval_secs = object
            .get("watchdog_interval_secs")
            .and_then(|v| v.as_u64())
            .unwrap_or(DEFAULT_WATCHDOG_INTERVAL_SECS);
        let watchdog_failures = object
            .get("watchdog_failures")
            .and_then(|v| v.as_u64())
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(DEFAULT_WATCHDOG_FAILURES);
        Some(Self {
            supervisor_pid,
            server_pid,
            state,
            restarts,
            last_restart_reason,
            data_dir,
            native_addr,
            http_addr,
            playground,
            config_path,
            log_file,
            watchdog_interval_secs,
            watchdog_failures,
        })
    }
}

/**
 * Explicit observed state of a server data directory's runtime lock files.
 *
 * Liveness is derived strictly from OS file locks rather than from raw PID values.
 */
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DaemonState {
    /** Neither `coordinatordb.supervisor.pid` nor `coordinatordb.pid` exists. */
    NotRunning,
    /** One or more unlocked stale PID files exist on disk after a crash or reboot. */
    Stale {
        pid: Option<u32>,
        paths: Vec<PathBuf>,
    },
    /** A live unsupervised `coordinatordb serve` holds `coordinatordb.pid`. */
    Running(ServerMetadata),
    /** A live watchdog supervisor holds `coordinatordb.supervisor.pid`. */
    Supervised(SupervisorMetadata),
}

/**
 * Explicit outcome of a [`stop`] attempt, distinguishing graceful termination from
 * forced `SIGKILL` escalation.
 */
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopOutcome {
    /** Server (and supervisor, when present) exited cleanly after `SIGTERM`. */
    Graceful,
    /** Terminated immediately via `SIGKILL` (`--force` without grace period). */
    ForcedImmediate,
    /** Did not exit within the graceful timeout and was terminated via `SIGKILL`. */
    ForcedAfterTimeout(u64),
}

/**
 * Resolved configuration and directory targets shared by `serve`, `start`, `stop`,
 * `status`, and the supervisor so all commands always agree on the same paths.
 */
pub(crate) struct ResolvedTarget {
    /** Absolute path to the loaded `config.xml`, if one was supplied or auto-discovered. */
    pub(crate) config_path: Option<PathBuf>,
    /** Parsed server configuration when a `config.xml` was found. */
    pub(crate) config: Option<Config>,
    /** Absolute path to the database data directory. */
    pub(crate) data_dir: PathBuf,
}

impl ResolvedTarget {
    /**
     * Resolve `config.xml` and the database directory using the exact precedence rules
     * of `coordinatordb serve`: explicit `--config` (else auto-discovered `config.xml`),
     * and explicit `--path` (else `<storage><data_dir>`, else the executable directory).
     *
     * # Errors
     *
     * * `CONFIGURATION_ERROR` - the configuration file is malformed or unreadable.
     * * `IO_ERROR` - path discovery or absolutization failed.
     */
    pub(crate) fn resolve(
        database: Option<PathBuf>,
        config_arg: Option<PathBuf>,
    ) -> CliResult<Self> {
        let config_path = match config_arg {
            Some(path) => Some(path),
            None => server::default_config()?,
        };
        let (config_path, config) = match config_path {
            Some(path) => {
                let loaded = config::load(&path)?;
                let absolute = std::path::absolute(&path).map_err(|error| {
                    Error::from(error)
                        .with_context(format!("cannot resolve config path {}", path.display()))
                })?;
                (Some(absolute), Some(loaded))
            }
            None => (None, None),
        };
        let raw_dir = match database {
            Some(path) => path,
            None => match config.as_ref().and_then(|c| c.storage.data_dir.clone()) {
                Some(path) => path,
                None => server::default_database()?,
            },
        };
        let data_dir = std::path::absolute(&raw_dir).map_err(|error| {
            Error::from(error).with_context(format!(
                "cannot resolve data directory {}",
                raw_dir.display()
            ))
        })?;
        Ok(Self {
            config_path,
            config,
            data_dir,
        })
    }

    /**
     * Fallback stderr log path for background launches when console logging is
     * enabled and `<logger><log>` is omitted.
     */
    pub(crate) fn fallback_log_file(&self) -> Option<PathBuf> {
        let defaults = Config::default();
        let logger = self.config.as_ref().map_or(&defaults.logger, |c| &c.logger);
        if logger.effective_console_level().is_some() && logger.log.is_none() {
            Some(self.data_dir.join(DEFAULT_LOG_FILE))
        } else {
            None
        }
    }

    /** Effective log file path (`<logger><log>` or [`Self::fallback_log_file`]), or `None` when disabled. */
    pub(crate) fn effective_log_file(&self) -> Option<PathBuf> {
        let defaults = Config::default();
        let logger = self.config.as_ref().map_or(&defaults.logger, |c| &c.logger);
        if logger.level.is_some() {
            logger.log.clone().or_else(|| self.fallback_log_file())
        } else {
            self.fallback_log_file()
        }
    }
}

/**
 * Exclusive OS lock guard for `<data_dir>/coordinatordb.pid`.
 *
 * Held by `coordinatordb serve` for the entire lifetime of the server and dropped
 * *after* the database owner releases `system-head.cdb`, so `coordinatordb stop`
 * observes lock release only once all WALs and system logs are flushed.
 */
pub(crate) struct PidFileGuard {
    path: PathBuf,
    file: File,
}

impl PidFileGuard {
    /**
     * Create or open `<data_dir>/coordinatordb.pid`, take an exclusive non-blocking OS
     * lock, and persist `metadata`.
     *
     * # Errors
     *
     * * `DATABASE_IN_USE` - another live CoordinatorDB server holds the PID file lock.
     * * `IO_ERROR` - the PID file cannot be opened, locked, or written.
     */
    pub(crate) fn acquire(data_dir: &Path, metadata: &ServerMetadata) -> CliResult<Self> {
        let path = data_dir.join(PID_FILE);
        let payload = format!("{}\n", metadata.to_json());
        let file = acquire_locked_file(&path, data_dir, &payload)?;
        Ok(Self { path, file })
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        if same_file_on_disk(&self.file, &self.path) {
            let _ = fs::remove_file(&self.path);
        }
        let _ = self.file.unlock();
    }
}

/**
 * Exclusive OS lock guard for `<data_dir>/coordinatordb.supervisor.pid`.
 *
 * Held continuously by the background supervisor across child `serve` restarts so
 * `start`, `stop`, and `status` always observe the active supervisor cleanly.
 */
pub(crate) struct SupervisorPidGuard {
    path: PathBuf,
    file: File,
}

impl SupervisorPidGuard {
    /**
     * Create or open `<data_dir>/coordinatordb.supervisor.pid`, take an exclusive OS
     * lock, and persist `metadata`.
     */
    pub(crate) fn acquire(data_dir: &Path, metadata: &SupervisorMetadata) -> CliResult<Self> {
        let path = data_dir.join(SUPERVISOR_PID_FILE);
        let payload = format!("{}\n", metadata.to_json());
        let file = acquire_locked_file(&path, data_dir, &payload)?;
        Ok(Self { path, file })
    }

    /** Rewrite the locked supervisor PID file in place with updated restart/child state. */
    pub(crate) fn update(&mut self, metadata: &SupervisorMetadata) -> CliResult<()> {
        let payload = format!("{}\n", metadata.to_json());
        write_locked_payload(&mut self.file, &self.path, &payload)
    }
}

impl Drop for SupervisorPidGuard {
    fn drop(&mut self) {
        if same_file_on_disk(&self.file, &self.path) {
            let _ = fs::remove_file(&self.path);
        }
        let _ = self.file.unlock();
    }
}

/** Acquire an inode-verified exclusive OS lock on `path` and write `payload`. */
fn acquire_locked_file(path: &Path, data_dir: &Path, payload: &str) -> CliResult<File> {
    for _ in 0..LOCK_ACQUIRE_ATTEMPTS {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|error| {
                Error::from(error).with_context(format!("cannot open PID file {}", path.display()))
            })?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(Error::new(
                    ErrorCode::DatabaseInUse,
                    format!("CoordinatorDB is already running in {}", data_dir.display()),
                ));
            }
            Err(TryLockError::Error(error)) => {
                return Err(Error::from(error)
                    .with_context(format!("cannot lock PID file {}", path.display())));
            }
        }
        if !same_file_on_disk(&file, path) {
            let _ = file.unlock();
            continue;
        }
        write_locked_payload(&mut file, path, payload)?;
        return Ok(file);
    }
    Err(Error::new(
        ErrorCode::IoError,
        format!("cannot acquire stable lock on PID file {}", path.display()),
    ))
}

fn write_locked_payload(file: &mut File, path: &Path, payload: &str) -> CliResult<()> {
    file.set_len(0).map_err(|error| {
        Error::from(error).with_context(format!("cannot truncate PID file {}", path.display()))
    })?;
    file.seek(SeekFrom::Start(0)).map_err(|error| {
        Error::from(error).with_context(format!("cannot seek PID file {}", path.display()))
    })?;
    file.write_all(payload.as_bytes()).map_err(|error| {
        Error::from(error).with_context(format!("cannot write PID file {}", path.display()))
    })?;
    file.sync_all().map_err(|error| {
        Error::from(error).with_context(format!("cannot sync PID file {}", path.display()))
    })
}

/** Return the fallback background log file path passed by `coordinatordb start`, if any. */
pub(crate) fn background_log_file_from_env() -> Option<PathBuf> {
    std::env::var_os(BACKGROUND_LOG_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/**
 * Non-blocking heartbeat writer owned by a supervised `coordinatordb serve` process.
 *
 * Writes `"H\n"` periodically from the server's Tokio accept loop so the supervisor can
 * distinguish a responsive server under heavy SQL load from a genuinely hung process.
 */
pub(crate) struct HeartbeatWriter {
    file: File,
    period: Duration,
}

impl HeartbeatWriter {
    /** Interval at which `serve` should call [`Self::send_heartbeat`]. */
    pub(crate) fn period(&self) -> Duration {
        self.period
    }

    /**
     * Emit one non-blocking heartbeat tick.
     *
     * # Returns
     *
     * `true` to continue sending heartbeats, or `false` if the supervisor closed the pipe
     * (`BrokenPipe`). `WouldBlock` returns `true` so a slow reader can never stall `serve`.
     */
    pub(crate) fn send_heartbeat(&mut self) -> bool {
        match self.file.write(b"H\n") {
            Ok(_) => true,
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
            {
                true
            }
            Err(_) => false,
        }
    }
}

/**
 * One-shot readiness channel owned by a `coordinatordb serve` child (or supervisor).
 *
 * Setting `FD_CLOEXEC` on acquisition guarantees grandchildren (such as Playground
 * console processes) never inherit the pipe write end. When [`HEARTBEAT_MS_ENV`] is set
 * on a supervised `serve`, [`Self::notify_ready`] transitions the open descriptor into a
 * non-blocking [`HeartbeatWriter`] instead of closing it.
 */
pub(crate) struct ReadyNotifier {
    file: File,
    heartbeat_ms: Option<u64>,
}

impl ReadyNotifier {
    /** Claim the readiness pipe descriptor from [`READY_FD_ENV`], if present. */
    pub(crate) fn from_env() -> Option<Self> {
        let mut notifier = Self::from_env_var(READY_FD_ENV)?;
        notifier.heartbeat_ms = std::env::var(HEARTBEAT_MS_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0);
        Some(notifier)
    }

    /** Claim a readiness pipe descriptor from a named environment variable. */
    pub(crate) fn from_env_var(var_name: &str) -> Option<Self> {
        #[cfg(unix)]
        {
            let raw = std::env::var(var_name).ok()?;
            let fd: RawFd = raw.trim().parse().ok()?;
            // Never claim stdin/stdout/stderr or negative descriptors, and verify the inherited
            // descriptor is actually an open pipe (FIFO) before taking ownership.
            if fd <= 2 {
                return None;
            }
            // SAFETY: `fstat` inspects the descriptor without mutating it; `fcntl` sets `FD_CLOEXEC`
            // on the verified pipe descriptor before wrapping it in `File`.
            unsafe {
                let mut stat: libc::stat = std::mem::zeroed();
                if libc::fstat(fd, &mut stat) != 0 || (stat.st_mode & libc::S_IFMT) != libc::S_IFIFO
                {
                    return None;
                }
                let _ = libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
                Some(Self {
                    file: File::from_raw_fd(fd),
                    heartbeat_ms: None,
                })
            }
        }
        #[cfg(not(unix))]
        {
            let _ = var_name;
            None
        }
    }

    /**
     * Notify the waiting parent that the server is ready for connections.
     *
     * When running under the watchdog supervisor (`COORDINATOR_HEARTBEAT_MS` set), switches
     * the descriptor to `O_NONBLOCK` and returns `Some(HeartbeatWriter)`; otherwise closes
     * the pipe and returns `None`.
     */
    pub(crate) fn notify_ready(mut self, metadata: &ServerMetadata) -> Option<HeartbeatWriter> {
        let mut envelope = serde_json::Map::new();
        envelope.insert(
            "status".to_owned(),
            serde_json::Value::String("ok".to_owned()),
        );
        if let Ok(serde_json::Value::Object(fields)) = serde_json::from_str(&metadata.to_json()) {
            for (key, value) in fields {
                envelope.insert(key, value);
            }
        }
        let line = format!("{}\n", serde_json::Value::Object(envelope));
        let _ = self.file.write_all(line.as_bytes());
        let _ = self.file.flush();

        #[cfg(unix)]
        if let Some(ms) = self.heartbeat_ms {
            let fd = self.file.as_raw_fd();
            // SAFETY: setting `O_NONBLOCK` on our owned pipe write fd ensures future
            // heartbeat writes can never block the Tokio accept loop.
            unsafe {
                let flags = libc::fcntl(fd, libc::F_GETFL);
                if flags != -1 {
                    let _ = libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
                }
            }
            return Some(HeartbeatWriter {
                file: self.file,
                period: Duration::from_millis(ms),
            });
        }
        None
    }

    /** Notify the waiting parent that startup failed with `error` and close the pipe. */
    pub(crate) fn notify_error(mut self, error: &Error) {
        let envelope = serde_json::json!({
            "status": "error",
            "code": error.error_code().number(),
            "message": error.message(),
        });
        let line = format!("{envelope}\n");
        let _ = self.file.write_all(line.as_bytes());
        let _ = self.file.flush();
    }
}

/** Parsed startup handshake payload received over a readiness pipe. */
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadyMessage {
    Ready(ServerMetadata),
    Failed { code: ErrorCode, message: String },
}

impl ReadyMessage {
    pub(crate) fn parse(line: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
        let object = value.as_object()?;
        match object.get("status")?.as_str()? {
            "ok" => Some(Self::Ready(ServerMetadata::from_json(line)?)),
            "error" => {
                let number = u16::try_from(object.get("code")?.as_u64()?).ok()?;
                let code = ErrorCode::from_number(number).unwrap_or(ErrorCode::IoError);
                let message = object.get("message")?.as_str()?.to_owned();
                Some(Self::Failed { code, message })
            }
            _ => None,
        }
    }
}

/**
 * Inspect `<data_dir>/coordinatordb.supervisor.pid` and `<data_dir>/coordinatordb.pid`
 * to determine whether a live supervisor or server owns the directory.
 *
 * Checks the supervisor lock first so restart gaps between child `serve` processes are
 * still recognized as actively supervised.
 *
 * # Errors
 *
 * * `IO_ERROR` - a PID file exists but cannot be opened or tested for a lock.
 */
pub(crate) fn inspect_daemon(data_dir: &Path) -> CliResult<DaemonState> {
    let mut stale_paths = Vec::new();
    let mut stale_pid = None;

    let sup_path = data_dir.join(SUPERVISOR_PID_FILE);
    match inspect_single_lock_file(&sup_path, SupervisorMetadata::from_json)? {
        LockProbe::Live(meta) => return Ok(DaemonState::Supervised(meta)),
        LockProbe::Stale(meta) => {
            stale_pid = meta.map(|m| m.supervisor_pid);
            stale_paths.push(sup_path);
        }
        LockProbe::Missing => {}
    }

    let pid_path = data_dir.join(PID_FILE);
    match inspect_single_lock_file(&pid_path, ServerMetadata::from_json)? {
        LockProbe::Live(meta) => return Ok(DaemonState::Running(meta)),
        LockProbe::Stale(meta) => {
            if stale_pid.is_none() {
                stale_pid = meta.map(|m| m.pid);
            }
            stale_paths.push(pid_path);
        }
        LockProbe::Missing => {}
    }

    if stale_paths.is_empty() {
        Ok(DaemonState::NotRunning)
    } else {
        Ok(DaemonState::Stale {
            pid: stale_pid,
            paths: stale_paths,
        })
    }
}

enum LockProbe<T> {
    Missing,
    Stale(Option<T>),
    Live(T),
}

fn inspect_single_lock_file<T>(
    path: &Path,
    parse: fn(&str) -> Option<T>,
) -> CliResult<LockProbe<T>> {
    let file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(LockProbe::Missing),
        Err(error) => {
            return Err(
                Error::from(error).with_context(format!("cannot open PID file {}", path.display()))
            );
        }
    };
    match file.try_lock() {
        Ok(()) => {
            let parsed = read_file_to_string(&file)
                .ok()
                .and_then(|text| parse(&text));
            let _ = file.unlock();
            Ok(LockProbe::Stale(parsed))
        }
        Err(TryLockError::WouldBlock) => {
            let deadline = Instant::now() + METADATA_READ_RETRY;
            loop {
                match fs::read_to_string(path) {
                    Ok(text) => {
                        if let Some(metadata) = parse(&text) {
                            return Ok(LockProbe::Live(metadata));
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::NotFound => {
                        // The holder unlinked the PID file during clean shutdown while releasing
                        // its lock; report `Missing` instead of failing with a spurious read error.
                        return Ok(LockProbe::Missing);
                    }
                    Err(_) => {}
                }
                if Instant::now() >= deadline {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        format!(
                            "CoordinatorDB holds {} but its metadata could not be read",
                            path.display()
                        ),
                    ));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Err(TryLockError::Error(error)) => Err(Error::from(error)
            .with_context(format!("cannot check lock on PID file {}", path.display()))),
    }
}

/**
 * Start CoordinatorDB as a detached background process (under the auto-restarting
 * watchdog supervisor by default, or directly when `watchdog.enabled` is `false`).
 *
 * Waits until the server reports readiness (or fails) and prints its PID, supervisor
 * policy (when enabled), listening endpoints, and log path.
 *
 * # Errors
 *
 * * `DATABASE_IN_USE` - another CoordinatorDB server or supervisor already runs on the directory.
 * * `CONFIGURATION_ERROR` - `config.xml` is invalid.
 * * `FORMAT_ERROR` - `--path` exists and is not a directory.
 * * `TIMEOUT_EXCEEDED` - the server did not become ready within `--timeout`.
 * * `IO_ERROR` - the detached process or readiness pipe could not be created, or startup failed.
 * * `UNSUPPORTED_FEATURE` - invoked on a non-Unix platform.
 */
pub(crate) fn start(
    listen: &crate::args::ListenOverride,
    database: Option<PathBuf>,
    config: Option<PathBuf>,
    timeout_secs: Option<u64>,
    watchdog: WatchdogConfig,
) -> CliResult<bool> {
    #[cfg(not(unix))]
    {
        let _ = (listen, database, config, timeout_secs, watchdog);
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "background server management (start/stop/status) is supported on Unix systems only",
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        let target = ResolvedTarget::resolve(database, config)?;
        match inspect_daemon(&target.data_dir)? {
            DaemonState::Supervised(sup) => {
                let server_desc = sup
                    .server_pid
                    .map(|pid| format!("pid {pid}, "))
                    .unwrap_or_default();
                return Err(Error::new(
                    ErrorCode::DatabaseInUse,
                    format!(
                        "CoordinatorDB is already running in {} ({}supervisor pid {})",
                        sup.data_dir.display(),
                        server_desc,
                        sup.supervisor_pid
                    ),
                ));
            }
            DaemonState::Running(meta) => {
                return Err(Error::new(
                    ErrorCode::DatabaseInUse,
                    format!(
                        "CoordinatorDB is already running in {} (pid {}, native TCP {})",
                        meta.data_dir.display(),
                        meta.pid,
                        meta.native_addr
                    ),
                ));
            }
            DaemonState::NotRunning | DaemonState::Stale { .. } => {}
        }

        ensure_data_dir(&target.data_dir)?;
        let fallback_log = target.fallback_log_file();
        let stderr_stdio = if watchdog.enabled {
            // Supervised mode logs supervisor events directly and opens the log file per child.
            Stdio::null()
        } else {
            match &fallback_log {
                Some(path) => {
                    let file = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .map_err(|error| {
                            Error::from(error).with_context(format!(
                                "cannot open background log file {}",
                                path.display()
                            ))
                        })?;
                    Stdio::from(file)
                }
                None => Stdio::null(),
            }
        };

        let (read_file, write_fd) = create_ready_pipe()?;
        let executable = std::env::current_exe().map_err(|error| {
            close_raw_fd(write_fd);
            Error::from(error).with_context("cannot locate coordinatordb executable")
        })?;

        let start_timeout_secs = timeout_secs.unwrap_or(DEFAULT_START_TIMEOUT_SECS);
        let mut command = Command::new(&executable);
        command.arg("serve");
        listen.push_args(&mut command);
        command.arg("--path").arg(&target.data_dir);
        if let Some(config_path) = &target.config_path {
            command.arg("--config").arg(config_path);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr_stdio)
            .env_remove(READY_FD_ENV)
            .env_remove(SUPERVISOR_READY_FD_ENV)
            .env_remove(HEARTBEAT_MS_ENV);

        if watchdog.enabled {
            command
                .env(SUPERVISOR_READY_FD_ENV, write_fd.to_string())
                .env(START_TIMEOUT_ENV, start_timeout_secs.to_string())
                .env(WATCHDOG_INTERVAL_ENV, watchdog.interval_secs.to_string())
                .env(WATCHDOG_FAILURES_ENV, watchdog.max_failures.to_string());
        } else {
            command.env(READY_FD_ENV, write_fd.to_string());
            match &fallback_log {
                Some(path) => {
                    command.env(BACKGROUND_LOG_ENV, path);
                }
                None => {
                    command.env_remove(BACKGROUND_LOG_ENV);
                }
            }
        }

        // SAFETY: `pre_exec` runs only async-signal-safe POSIX syscalls (`setsid` and `fcntl`)
        // to place the child in a new session detached from the controlling terminal and allow
        // the readiness pipe write end to survive `exec`.
        unsafe {
            command.pre_exec(move || {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                if libc::fcntl(write_fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let spawn_result = command.spawn();
        close_raw_fd(write_fd);
        let mut child = spawn_result.map_err(|error| {
            Error::from(error).with_context(format!(
                "cannot start background server {}",
                executable.display()
            ))
        })?;
        let child_pid = child.id();
        // Give the supervisor a small cushion above `start_timeout_secs` so its own
        // rich timeout error message (with child PID and log hint) arrives first.
        let parent_wait = Duration::from_secs(if watchdog.enabled {
            start_timeout_secs.saturating_add(5)
        } else {
            start_timeout_secs
        });
        let log_hint = target
            .effective_log_file()
            .map(|path| format!("; inspect {}", path.display()))
            .unwrap_or_default();

        let ready_msg = match read_ready_message(read_file, parent_wait, &log_hint) {
            Ok(msg) => msg,
            Err(err) => {
                // Terminate the entire detached session/process group so a supervised `serve`
                // grandchild is never orphaned when startup times out or fails to report readiness.
                terminate_started_child_group(&mut child, &target.data_dir);
                return Err(err);
            }
        };

        match ready_msg {
            Some(ReadyMessage::Ready(metadata)) => {
                println!("Started CoordinatorDB (pid {})", metadata.pid);
                if let Some(supervisor_pid) = metadata.supervisor_pid {
                    println!(
                        "  Supervisor: pid {supervisor_pid} (watchdog every {}s, {} failures -> restart)",
                        watchdog.interval_secs, watchdog.max_failures
                    );
                }
                print_server_details(&metadata);
                Ok(true)
            }
            Some(ReadyMessage::Failed { code, message }) => {
                if reap_briefly(&mut child, Duration::from_secs(2)).is_none() {
                    terminate_started_child_group(&mut child, &target.data_dir);
                }
                Err(Error::new(code, message))
            }
            None => {
                let status = reap_briefly(&mut child, Duration::from_secs(2));
                if status.is_none() {
                    terminate_started_child_group(&mut child, &target.data_dir);
                }
                let detail = match status {
                    Some(exit) => format!("background server exited early ({exit}){log_hint}"),
                    None => format!(
                        "background server (pid {child_pid}) closed its startup channel without reporting readiness{log_hint}"
                    ),
                };
                Err(Error::new(ErrorCode::IoError, detail))
            }
        }
    }
}

/**
 * Stop a running CoordinatorDB server (and its watchdog supervisor, when present).
 *
 * By default sends `SIGTERM` and waits up to `timeout_secs` (default 30s) for clean
 * shutdown. With `force`:
 *
 * * when `timeout_secs` is omitted or `0`, sends `SIGKILL` immediately (killing the
 *   supervisor first so it cannot respawn, then the server);
 * * when `timeout_secs` is positive, sends `SIGTERM`, waits up to that deadline, and
 *   escalates to `SIGKILL` only if the server or supervisor is still running.
 *
 * # Returns
 *
 * `Ok(true)` when a running server or supervisor was stopped, `Ok(false)` when none was running.
 */
pub(crate) fn stop(
    database: Option<PathBuf>,
    config: Option<PathBuf>,
    timeout_secs: Option<u64>,
    force: bool,
) -> CliResult<bool> {
    #[cfg(not(unix))]
    {
        let _ = (database, config, timeout_secs, force);
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "background server management (start/stop/status) is supported on Unix systems only",
        ));
    }

    #[cfg(unix)]
    {
        let target = ResolvedTarget::resolve(database, config)?;
        let pid_path = target.data_dir.join(PID_FILE);
        let sup_path = target.data_dir.join(SUPERVISOR_PID_FILE);

        match inspect_daemon(&target.data_dir)? {
            DaemonState::NotRunning => {
                println!(
                    "CoordinatorDB is not running ({})",
                    target.data_dir.display()
                );
                Ok(false)
            }
            DaemonState::Stale { paths, .. } => {
                let removed = paths.iter().filter(|p| remove_stale_pid_file(p)).count();
                if removed > 0 {
                    println!(
                        "CoordinatorDB is not running ({}; removed stale PID file)",
                        target.data_dir.display()
                    );
                } else {
                    println!(
                        "CoordinatorDB is not running ({})",
                        target.data_dir.display()
                    );
                }
                Ok(false)
            }
            DaemonState::Supervised(sup) => {
                let sup_pid = validate_signal_pid(sup.supervisor_pid)?;
                let outcome = match (force, timeout_secs) {
                    (true, None | Some(0)) => {
                        force_kill_supervised(sup_pid, &sup_path, &pid_path)?;
                        StopOutcome::ForcedImmediate
                    }
                    (true, Some(grace_secs)) => {
                        let grace = Duration::from_secs(grace_secs);
                        let _ = send_signal_or_already_exited(sup_pid, libc::SIGTERM)?;
                        if wait_until_all_stopped(&[&sup_path, &pid_path], sup_pid, grace)? {
                            StopOutcome::Graceful
                        } else {
                            force_kill_supervised(sup_pid, &sup_path, &pid_path)?;
                            StopOutcome::ForcedAfterTimeout(grace_secs)
                        }
                    }
                    (false, timeout) => {
                        let wait_secs = timeout.unwrap_or(DEFAULT_STOP_TIMEOUT_SECS);
                        let grace = Duration::from_secs(wait_secs);
                        let _ = send_signal_or_already_exited(sup_pid, libc::SIGTERM)?;
                        if wait_until_all_stopped(&[&sup_path, &pid_path], sup_pid, grace)? {
                            StopOutcome::Graceful
                        } else {
                            return Err(Error::new(
                                ErrorCode::TimeoutExceeded,
                                format!(
                                    "CoordinatorDB (supervisor pid {}) did not stop within {wait_secs}s; retry with --force to terminate it immediately",
                                    sup.supervisor_pid
                                ),
                            ));
                        }
                    }
                };
                let label = match sup.server_pid {
                    Some(pid) => format!("pid {pid}, supervisor pid {}", sup.supervisor_pid),
                    None => format!("supervisor pid {}", sup.supervisor_pid),
                };
                print_stop_outcome(outcome, &label);
                Ok(true)
            }
            DaemonState::Running(meta) => {
                let raw_pid = validate_signal_pid(meta.pid)?;
                let outcome = match (force, timeout_secs) {
                    (true, None | Some(0)) => {
                        send_signal_or_already_exited(raw_pid, libc::SIGKILL)?;
                        if !wait_until_all_stopped(&[&pid_path], raw_pid, FORCE_KILL_WAIT)? {
                            return Err(Error::new(
                                ErrorCode::TimeoutExceeded,
                                format!(
                                    "CoordinatorDB (pid {}) did not release its lock within {}s after SIGKILL",
                                    meta.pid,
                                    FORCE_KILL_WAIT.as_secs()
                                ),
                            ));
                        }
                        remove_stale_pid_file(&pid_path);
                        StopOutcome::ForcedImmediate
                    }
                    (true, Some(grace_secs)) => {
                        let grace = Duration::from_secs(grace_secs);
                        if !send_signal_or_already_exited(raw_pid, libc::SIGTERM)?
                            || wait_until_all_stopped(&[&pid_path], raw_pid, grace)?
                        {
                            StopOutcome::Graceful
                        } else {
                            // Re-verify the lock file still belongs to a live CoordinatorDB process
                            // before escalating to `SIGKILL` so a recycled PID is never signaled.
                            let mut target_pid = raw_pid;
                            if let LockProbe::Live(live_meta) =
                                inspect_single_lock_file(&pid_path, ServerMetadata::from_json)?
                            {
                                target_pid = validate_signal_pid(live_meta.pid)?;
                                send_signal_or_already_exited(target_pid, libc::SIGKILL)?;
                            }
                            if !wait_until_all_stopped(&[&pid_path], target_pid, FORCE_KILL_WAIT)? {
                                return Err(Error::new(
                                    ErrorCode::TimeoutExceeded,
                                    format!(
                                        "CoordinatorDB (pid {}) did not release its lock within {}s after SIGKILL",
                                        meta.pid,
                                        FORCE_KILL_WAIT.as_secs()
                                    ),
                                ));
                            }
                            remove_stale_pid_file(&pid_path);
                            StopOutcome::ForcedAfterTimeout(grace_secs)
                        }
                    }
                    (false, timeout) => {
                        let wait_secs = timeout.unwrap_or(DEFAULT_STOP_TIMEOUT_SECS);
                        let grace = Duration::from_secs(wait_secs);
                        if !send_signal_or_already_exited(raw_pid, libc::SIGTERM)?
                            || wait_until_all_stopped(&[&pid_path], raw_pid, grace)?
                        {
                            StopOutcome::Graceful
                        } else {
                            return Err(Error::new(
                                ErrorCode::TimeoutExceeded,
                                format!(
                                    "CoordinatorDB (pid {}) did not stop within {wait_secs}s; retry with --force to terminate it immediately",
                                    meta.pid
                                ),
                            ));
                        }
                    }
                };
                print_stop_outcome(outcome, &format!("pid {}", meta.pid));
                Ok(true)
            }
        }
    }
}

/**
 * Force-kill a supervised server in strict order: `SIGKILL` the supervisor FIRST so it
 * can never spawn a replacement, then `SIGKILL` any active `serve` child, then wait for
 * both OS locks to release and clean up both PID files.
 */
#[cfg(unix)]
fn force_kill_supervised(sup_pid: libc::pid_t, sup_path: &Path, pid_path: &Path) -> CliResult<()> {
    // Re-probe the supervisor lock file right before escalating so we never send `SIGKILL`
    // to a stale/recycled PID if the supervisor already exited during `--timeout`.
    let mut killed_pids: Vec<libc::pid_t> = Vec::new();
    let fresh_sup_server_pid = if let LockProbe::Live(sup) =
        inspect_single_lock_file(sup_path, SupervisorMetadata::from_json)?
    {
        let live_sup_pid = validate_signal_pid(sup.supervisor_pid)?;
        // 1. Kill the live supervisor FIRST so it cannot respawn a replacement child.
        send_signal_or_already_exited(live_sup_pid, libc::SIGKILL)?;
        killed_pids.push(live_sup_pid);
        sup.server_pid
    } else {
        let _ = sup_pid;
        None
    };

    // 2. Kill any currently locked `serve` child (or an in-flight starting child recorded
    //    by the live supervisor right before it was killed).
    let mut server_pids = Vec::new();
    if let LockProbe::Live(meta) = inspect_single_lock_file(pid_path, ServerMetadata::from_json)? {
        server_pids.push(meta.pid);
    }
    if let Some(pid) = fresh_sup_server_pid
        && !server_pids.contains(&pid)
    {
        server_pids.push(pid);
    }
    for pid in server_pids {
        if let Ok(raw_pid) = validate_signal_pid(pid) {
            let _ = send_signal_or_already_exited(raw_pid, libc::SIGKILL);
            if !killed_pids.contains(&raw_pid) {
                killed_pids.push(raw_pid);
            }
        }
    }

    if !wait_until_all_stopped_pids(&[sup_path, pid_path], &killed_pids, FORCE_KILL_WAIT)? {
        return Err(Error::new(
            ErrorCode::TimeoutExceeded,
            format!(
                "CoordinatorDB (supervisor pid {sup_pid}) did not release its locks within {}s after SIGKILL",
                FORCE_KILL_WAIT.as_secs()
            ),
        ));
    }
    remove_stale_pid_file(sup_path);
    remove_stale_pid_file(pid_path);
    Ok(())
}

#[cfg(unix)]
fn print_stop_outcome(outcome: StopOutcome, label: &str) {
    match outcome {
        StopOutcome::Graceful => {
            println!("Stopped CoordinatorDB ({label}).");
        }
        StopOutcome::ForcedImmediate => {
            println!("Force-stopped CoordinatorDB ({label}).");
        }
        StopOutcome::ForcedAfterTimeout(secs) => {
            println!("Force-stopped CoordinatorDB ({label}) after {secs}s graceful timeout.");
        }
    }
}

/**
 * Trigger a zero-downtime configuration and TLS certificate reload on a running
 * CoordinatorDB server by sending `SIGHUP` (directly to `serve` or via its watchdog
 * supervisor).
 *
 * # Returns
 *
 * `Ok(true)` (exit code `0`) when `SIGHUP` was delivered to a live server or supervisor.
 *
 * # Errors
 *
 * * `IO_ERROR` if the server is not running or `SIGHUP` cannot be delivered.
 * * `UNSUPPORTED_FEATURE` on non-Unix platforms where `SIGHUP` is unavailable.
 */
pub(crate) fn reload(database: Option<PathBuf>, config: Option<PathBuf>) -> CliResult<bool> {
    #[cfg(not(unix))]
    {
        let _ = (database, config);
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "signal-based server reload is supported on Unix systems only; use SQL SYSTEM RELOAD CONFIG or SYSTEM RELOAD TLS",
        ));
    }

    #[cfg(unix)]
    {
        signal_running_server(database, config, libc::SIGHUP, "reload", "SIGHUP")
    }
}

/**
 * Mark a running CoordinatorDB server as draining (`/readyz` -> `503`) and trigger
 * proactive Raft/shard leadership handover by sending `SIGUSR1` (directly to `serve`
 * or via its watchdog supervisor).
 *
 * Intended for Kubernetes `preStop` hooks and rolling-upgrade automation prior to
 * `coordinatordb stop` or `SIGTERM`.
 *
 * # Returns
 *
 * `Ok(true)` (exit code `0`) when `SIGUSR1` was delivered to a live server or supervisor.
 *
 * # Errors
 *
 * * `IO_ERROR` if the server is not running or `SIGUSR1` cannot be delivered.
 * * `UNSUPPORTED_FEATURE` on non-Unix platforms where `SIGUSR1` is unavailable.
 */
pub(crate) fn drain(database: Option<PathBuf>, config: Option<PathBuf>) -> CliResult<bool> {
    #[cfg(not(unix))]
    {
        let _ = (database, config);
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "signal-based server drain is supported on Unix systems only; use SQL SYSTEM DRAIN",
        ));
    }

    #[cfg(unix)]
    {
        signal_running_server(database, config, libc::SIGUSR1, "drain", "SIGUSR1")
    }
}

#[cfg(unix)]
fn signal_running_server(
    database: Option<PathBuf>,
    config: Option<PathBuf>,
    sig: libc::c_int,
    action: &str,
    signal_name: &str,
) -> CliResult<bool> {
    let target = ResolvedTarget::resolve(database, config)?;
    match inspect_daemon(&target.data_dir)? {
        DaemonState::NotRunning | DaemonState::Stale { .. } => Err(Error::new(
            ErrorCode::IoError,
            format!(
                "CoordinatorDB is not running ({})",
                target.data_dir.display()
            ),
        )),
        DaemonState::Supervised(sup) => match (sup.state, sup.server_pid) {
            (SupervisorState::Running, Some(server_pid)) => {
                let sup_pid = validate_signal_pid(sup.supervisor_pid)?;
                if !send_signal_or_already_exited(sup_pid, sig)? {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        format!(
                            "CoordinatorDB supervisor (pid {}) exited before {action} signal could be delivered",
                            sup.supervisor_pid
                        ),
                    ));
                }
                println!(
                    "Sent {action} signal ({signal_name}) to CoordinatorDB (pid {server_pid}, supervisor pid {}).",
                    sup.supervisor_pid
                );
                Ok(true)
            }
            (SupervisorState::Starting | SupervisorState::Restarting, _) => Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "CoordinatorDB (supervisor pid {}) is currently {}; retry {action} once it is running",
                    sup.supervisor_pid,
                    sup.state.as_str()
                ),
            )),
            (SupervisorState::Stopping, _) => Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "CoordinatorDB (supervisor pid {}) is stopping and cannot {action}",
                    sup.supervisor_pid
                ),
            )),
            (SupervisorState::Running, None) => Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "CoordinatorDB supervisor (pid {}) has no active server PID yet; retry shortly",
                    sup.supervisor_pid
                ),
            )),
        },
        DaemonState::Running(meta) => {
            let raw_pid = validate_signal_pid(meta.pid)?;
            if !send_signal_or_already_exited(raw_pid, sig)? {
                return Err(Error::new(
                    ErrorCode::IoError,
                    format!(
                        "CoordinatorDB (pid {}) exited before {action} signal could be delivered",
                        meta.pid
                    ),
                ));
            }
            println!(
                "Sent {action} signal ({signal_name}) to CoordinatorDB (pid {}).",
                meta.pid
            );
            Ok(true)
        }
    }
}

/**
 * Report whether a CoordinatorDB server (or supervisor) is currently running for the
 * resolved data directory, printing its PID, watchdog status, endpoints, and log path.
 *
 * # Returns
 *
 * `Ok(true)` (exit code `0`) when a live server or supervisor owns the directory,
 * `Ok(false)` (exit code `1`) when stopped.
 */
pub(crate) fn status(database: Option<PathBuf>, config: Option<PathBuf>) -> CliResult<bool> {
    let target = ResolvedTarget::resolve(database, config)?;
    match inspect_daemon(&target.data_dir)? {
        DaemonState::Supervised(sup) => {
            match (sup.state, sup.server_pid) {
                (SupervisorState::Running, Some(pid)) => {
                    println!("CoordinatorDB is running (pid {pid})");
                }
                (SupervisorState::Restarting, _) => {
                    println!(
                        "CoordinatorDB is restarting (supervisor pid {}, restarts: {})",
                        sup.supervisor_pid, sup.restarts
                    );
                }
                (SupervisorState::Starting, _) => {
                    println!(
                        "CoordinatorDB is starting (supervisor pid {})",
                        sup.supervisor_pid
                    );
                }
                (SupervisorState::Stopping, _) => {
                    println!(
                        "CoordinatorDB is stopping (supervisor pid {})",
                        sup.supervisor_pid
                    );
                }
                (SupervisorState::Running, None) => {
                    println!(
                        "CoordinatorDB is running (supervisor pid {})",
                        sup.supervisor_pid
                    );
                }
            }
            let last_suffix = sup
                .last_restart_reason
                .as_deref()
                .map(|r| format!(", last: {r}"))
                .unwrap_or_default();
            println!(
                "  Supervisor: pid {} (watchdog every {}s, {} failures -> restart; restarts: {}{})",
                sup.supervisor_pid,
                sup.watchdog_interval_secs,
                sup.watchdog_failures,
                sup.restarts,
                last_suffix
            );
            println!("  Data directory: {}", sup.data_dir.display());
            if let Some(native_addr) = &sup.native_addr {
                println!("  Native TCP: {native_addr}");
            }
            if let Some(http_addr) = &sup.http_addr {
                println!("  HTTP: http://{http_addr}");
                if sup.playground {
                    println!("  Playground: http://{http_addr}/play");
                }
            }
            if let Some(log_file) = &sup.log_file {
                println!("  Log file: {}", log_file.display());
            }
            Ok(true)
        }
        DaemonState::Running(meta) => {
            println!("CoordinatorDB is running (pid {})", meta.pid);
            print_server_details(&meta);
            Ok(true)
        }
        DaemonState::Stale { pid, .. } => {
            if let Some(pid) = pid {
                println!(
                    "CoordinatorDB is not running ({}; stale PID file from pid {pid})",
                    target.data_dir.display()
                );
            } else {
                println!(
                    "CoordinatorDB is not running ({}; stale PID file)",
                    target.data_dir.display()
                );
            }
            Ok(false)
        }
        DaemonState::NotRunning => {
            println!(
                "CoordinatorDB is not running ({})",
                target.data_dir.display()
            );
            Ok(false)
        }
    }
}

/** Print human-readable endpoint and path lines shared by `start` and `status`. */
fn print_server_details(meta: &ServerMetadata) {
    println!("  Data directory: {}", meta.data_dir.display());
    println!("  Native TCP: {}", meta.native_addr);
    if let Some(http_addr) = &meta.http_addr {
        println!("  HTTP: http://{http_addr}");
        if meta.playground {
            println!("  Playground: http://{http_addr}/play");
        }
    }
    if let Some(log_file) = &meta.log_file {
        println!("  Log file: {}", log_file.display());
    }
}

/**
 * Ensure `data_dir` exists using the exact single-level contract of
 * `DatabaseDir::open_with_segment_size`.
 */
#[cfg(unix)]
pub(crate) fn ensure_data_dir(data_dir: &Path) -> CliResult<()> {
    match fs::metadata(data_dir) {
        Ok(meta) if !meta.is_dir() => Err(Error::new(
            ErrorCode::FormatError,
            format!("Not a server data directory: {}", data_dir.display()),
        )),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            fs::create_dir(data_dir).map_err(|error| {
                Error::new(
                    ErrorCode::IoError,
                    format!(
                        "Cannot create data directory {}: {error}",
                        data_dir.display()
                    ),
                )
            })
        }
        Err(error) => Err(Error::new(
            ErrorCode::IoError,
            format!("Cannot open data directory {}: {error}", data_dir.display()),
        )),
    }
}

/** Check whether `open_file` still refers to the same inode currently linked at `path`. */
fn same_file_on_disk(open_file: &File, path: &Path) -> bool {
    #[cfg(unix)]
    {
        match (open_file.metadata(), fs::metadata(path)) {
            (Ok(open), Ok(on_disk)) => (open.dev(), open.ino()) == (on_disk.dev(), on_disk.ino()),
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = open_file;
        path.exists()
    }
}

/** Read the full contents of an already open file without trusting its cursor position. */
fn read_file_to_string(file: &File) -> io::Result<String> {
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(0))?;
    let mut content = String::new();
    clone.read_to_string(&mut content)?;
    Ok(content)
}

/** Remove an unlocked stale PID file only if we can lock it and verify its inode first. */
#[cfg(unix)]
pub(crate) fn remove_stale_pid_file(path: &Path) -> bool {
    let Ok(file) = OpenOptions::new().read(true).write(true).open(path) else {
        return false;
    };
    if file.try_lock().is_err() {
        return false;
    }
    let removed = same_file_on_disk(&file, path) && fs::remove_file(path).is_ok();
    let _ = file.unlock();
    removed
}

/**
 * Create a Unix pipe for startup readiness reporting, setting `FD_CLOEXEC` on both
 * ends immediately (the child's `pre_exec` clears `FD_CLOEXEC` on the write end only).
 */
#[cfg(unix)]
pub(crate) fn create_ready_pipe() -> CliResult<(File, RawFd)> {
    let mut fds = [-1 as RawFd; 2];
    // SAFETY: `fds` is a valid two-element buffer for `libc::pipe`.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } == -1 {
        return Err(
            Error::from(io::Error::last_os_error()).with_context("cannot create startup pipe")
        );
    }
    let read_fd = fds[0];
    let write_fd = fds[1];
    // SAFETY: both descriptors were just created by `libc::pipe`.
    unsafe {
        if libc::fcntl(read_fd, libc::F_SETFD, libc::FD_CLOEXEC) == -1
            || libc::fcntl(write_fd, libc::F_SETFD, libc::FD_CLOEXEC) == -1
        {
            let error = io::Error::last_os_error();
            let _ = libc::close(read_fd);
            let _ = libc::close(write_fd);
            return Err(Error::from(error).with_context("cannot configure startup pipe"));
        }
        Ok((File::from_raw_fd(read_fd), write_fd))
    }
}

#[cfg(unix)]
pub(crate) fn close_raw_fd(fd: RawFd) {
    // SAFETY: called once on an owned pipe descriptor that has not been wrapped in `File`.
    unsafe {
        let _ = libc::close(fd);
    }
}

/**
 * Wait up to `timeout` for the spawned process to write one JSON readiness line over
 * `read_file` or close the pipe.
 */
#[cfg(unix)]
fn read_ready_message(
    mut read_file: File,
    timeout: Duration,
    log_hint: &str,
) -> CliResult<Option<ReadyMessage>> {
    let deadline = Instant::now() + timeout;
    let mut buffer = Vec::with_capacity(256);
    let mut chunk = [0u8; 512];
    let fd = read_file.as_raw_fd();

    loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                format!(
                    "CoordinatorDB did not become ready within {}s; pass a larger --timeout for slow recovery{log_hint}",
                    timeout.as_secs()
                ),
            ));
        };
        let poll_ms = remaining.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a valid single `pollfd` struct with our open pipe fd.
        let ready = unsafe { libc::poll(&mut pfd, 1, poll_ms) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::from(error).with_context("cannot wait for server startup"));
        }
        if ready == 0 {
            continue;
        }
        match read_file.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                let remaining_cap = MAX_READY_MESSAGE_BYTES.saturating_sub(buffer.len());
                buffer.extend_from_slice(&chunk[..n.min(remaining_cap)]);
                if buffer.contains(&b'\n') || buffer.len() >= MAX_READY_MESSAGE_BYTES {
                    break;
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => {
                return Err(Error::from(error).with_context("cannot read server startup status"));
            }
        }
    }

    if buffer.is_empty() {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&buffer);
    let first_line = text.lines().next().unwrap_or("");
    Ok(ReadyMessage::parse(first_line))
}

/** Briefly poll a failed child process so its exit status can be included in diagnostics. */
#[cfg(unix)]
fn reap_briefly(
    child: &mut std::process::Child,
    limit: Duration,
) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + limit;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/**
 * Validate that a PID read from a PID file can safely be passed to `libc::kill`.
 *
 * Refuses `0`, `1` (init), the current process, and values exceeding `libc::pid_t::MAX`
 * so a corrupted file can never signal a process group (`kill(0, ...)`) or every process
 * (`kill(-1, ...)`).
 */
#[cfg(unix)]
fn validate_signal_pid(pid: u32) -> CliResult<libc::pid_t> {
    if pid <= 1 || pid == std::process::id() {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("refusing to signal invalid server pid {pid}"),
        ));
    }
    libc::pid_t::try_from(pid).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            format!("server pid {pid} is out of platform range"),
        )
    })
}

/**
 * Send `signal` to `pid`.
 *
 * # Returns
 *
 * `Ok(true)` if the signal was delivered, `Ok(false)` if the process had already exited (`ESRCH`).
 */
#[cfg(unix)]
fn send_signal_or_already_exited(pid: libc::pid_t, signal: libc::c_int) -> CliResult<bool> {
    // SAFETY: `pid` has been validated by `validate_signal_pid` to be `> 1` and not `self`.
    if unsafe { libc::kill(pid, signal) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(false);
    }
    Err(Error::from(error).with_context(format!("cannot signal CoordinatorDB (pid {pid})")))
}

/**
 * Send `signal` to the Unix process group led by `leader_pid` (`kill(-leader_pid, signal)`).
 *
 * Rejects `leader_pid <= 1` so `kill(0, ...)` and `kill(-1, ...)` can never be issued.
 *
 * # Returns
 *
 * `Ok(true)` if at least one member received the signal, `Ok(false)` when no member exists (`ESRCH`).
 */
#[cfg(unix)]
fn send_process_group_signal_or_already_exited(
    leader_pid: libc::pid_t,
    signal: libc::c_int,
) -> CliResult<bool> {
    let Some(pgid) = leader_pid.checked_neg().filter(|&neg| neg < -1) else {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("refusing to signal invalid process group {leader_pid}"),
        ));
    };
    // SAFETY: `pgid < -1` targets only the specific process group led by `leader_pid`.
    if unsafe { libc::kill(pgid, signal) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(false);
    }
    Err(Error::from(error).with_context(format!(
        "cannot signal CoordinatorDB process group {leader_pid}"
    )))
}

/**
 * Terminate a detached background `child` spawned by [`start`] (with `setsid()`) along with
 * any descendant processes in its process group (such as a supervised `serve` grandchild).
 *
 * Sends `SIGTERM` to `child` first so a responsive supervisor or server can drain cleanly.
 * If `child` does not exit within 2 seconds, escalates to `SIGKILL` across the entire
 * process group `-child_pid` before reaping `child` (guaranteeing the PID cannot be
 * recycled), waits briefly for OS file locks to release, and removes any stale PID files.
 */
#[cfg(unix)]
fn terminate_started_child_group(child: &mut std::process::Child, data_dir: &Path) {
    let Ok(raw_pid) = validate_signal_pid(child.id()) else {
        return;
    };
    let _ = send_signal_or_already_exited(raw_pid, libc::SIGTERM);
    if reap_briefly(child, Duration::from_secs(2)).is_none() {
        // `child` is still unreaped, so `raw_pid` is reserved and refers solely to our
        // `setsid()` session/process group. Signal `-raw_pid` first so both the supervisor
        // and any supervised `serve` grandchild terminate together.
        let _ = send_process_group_signal_or_already_exited(raw_pid, libc::SIGKILL);
        let _ = send_signal_or_already_exited(raw_pid, libc::SIGKILL);
        let _ = reap_briefly(child, Duration::from_secs(2));
        let sup_path = data_dir.join(SUPERVISOR_PID_FILE);
        let pid_path = data_dir.join(PID_FILE);
        let _ = wait_until_all_stopped_pids(&[&sup_path, &pid_path], &[], Duration::from_secs(2));
        remove_stale_pid_file(&sup_path);
        remove_stale_pid_file(&pid_path);
    }
}

/** Return `true` when `pid` is still present in the OS process table (`kill(pid, 0)`). */
#[cfg(unix)]
fn is_process_alive(pid: libc::pid_t) -> bool {
    // SAFETY: `pid` was validated to be `> 1`; signal `0` performs only an existence check.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/** Return `true` when `pid_path` exists and another process currently holds its OS lock. */
#[cfg(unix)]
fn is_pid_file_locked(pid_path: &Path) -> CliResult<bool> {
    let file = match OpenOptions::new().read(true).open(pid_path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(Error::from(error)
                .with_context(format!("cannot inspect PID file {}", pid_path.display())));
        }
    };
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            Ok(false)
        }
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(Error::from(error).with_context(format!(
            "cannot test lock on PID file {}",
            pid_path.display()
        ))),
    }
}

/**
 * Wait up to `timeout` for every lock file in `lock_paths` to be released.
 */
#[cfg(unix)]
fn wait_until_all_stopped(
    lock_paths: &[&Path],
    primary_pid: libc::pid_t,
    timeout: Duration,
) -> CliResult<bool> {
    wait_until_all_stopped_pids(lock_paths, &[primary_pid], timeout)
}

#[cfg(unix)]
fn wait_until_all_stopped_pids(
    lock_paths: &[&Path],
    pids: &[libc::pid_t],
    timeout: Duration,
) -> CliResult<bool> {
    let deadline = Instant::now() + timeout;
    loop {
        let mut any_locked = false;
        for path in lock_paths {
            if is_pid_file_locked(path)? {
                any_locked = true;
                break;
            }
        }
        if !any_locked {
            let settle_until = (Instant::now() + Duration::from_millis(100)).min(deadline);
            while pids.iter().any(|&pid| is_process_alive(pid)) && Instant::now() < settle_until {
                std::thread::sleep(Duration::from_millis(10));
            }
            return Ok(true);
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Ok(false);
        };
        std::thread::sleep(STOP_POLL_INTERVAL.min(remaining));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "coordinator_daemon_unit_{}_{}_{}",
            std::process::id(),
            nonce,
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        dir
    }

    #[test]
    fn metadata_round_trips_json_with_spaces_and_optional_fields() {
        let meta = ServerMetadata {
            pid: 42424,
            supervisor_pid: Some(42420),
            data_dir: PathBuf::from("/tmp/my db/data"),
            native_addr: "127.0.0.1:24700".to_owned(),
            http_addr: Some("127.0.0.1:24702".to_owned()),
            playground: true,
            config_path: Some(PathBuf::from("/etc/coordinator db/config.xml")),
            log_file: Some(PathBuf::from("/var/log/coordinator/server.log")),
        };
        let encoded = meta.to_json();
        let decoded = ServerMetadata::from_json(&encoded).expect("valid JSON metadata");
        assert_eq!(decoded, meta);

        let minimal = ServerMetadata {
            pid: 7,
            supervisor_pid: None,
            data_dir: PathBuf::from("/data"),
            native_addr: "[::1]:24700".to_owned(),
            http_addr: None,
            playground: false,
            config_path: None,
            log_file: None,
        };
        let decoded_minimal =
            ServerMetadata::from_json(&minimal.to_json()).expect("valid minimal metadata");
        assert_eq!(decoded_minimal, minimal);
    }

    #[test]
    fn supervisor_metadata_round_trips_json() {
        let sup = SupervisorMetadata {
            supervisor_pid: 1001,
            server_pid: Some(1002),
            state: SupervisorState::Restarting,
            restarts: 3,
            last_restart_reason: Some("missed heartbeat for 15s".to_owned()),
            data_dir: PathBuf::from("/srv/my db"),
            native_addr: Some("127.0.0.1:24700".to_owned()),
            http_addr: Some("127.0.0.1:24702".to_owned()),
            playground: true,
            config_path: Some(PathBuf::from("/etc/coordinatordb/config.xml")),
            log_file: Some(PathBuf::from("/srv/my db/coordinator-server.log")),
            watchdog_interval_secs: 5,
            watchdog_failures: 3,
        };
        let decoded =
            SupervisorMetadata::from_json(&sup.to_json()).expect("valid supervisor metadata");
        assert_eq!(decoded, sup);
    }

    #[test]
    fn watchdog_config_computes_heartbeat_and_hang_timeout() {
        let default = WatchdogConfig::default();
        assert!(default.enabled);
        assert_eq!(default.heartbeat_period_ms(), 2500);
        assert_eq!(default.hang_timeout(), Duration::from_secs(15));

        let fast = WatchdogConfig {
            enabled: true,
            interval_secs: 1,
            max_failures: 2,
        };
        assert_eq!(fast.heartbeat_period_ms(), 500);
        assert_eq!(fast.hang_timeout(), Duration::from_secs(2));
    }

    #[test]
    fn ready_message_parses_ok_and_error_envelopes() {
        let meta = ServerMetadata {
            pid: 99,
            supervisor_pid: Some(88),
            data_dir: PathBuf::from("/srv/db"),
            native_addr: "127.0.0.1:24700".to_owned(),
            http_addr: None,
            playground: false,
            config_path: None,
            log_file: None,
        };
        let ok_line = r#"{"status":"ok","pid":99,"supervisor_pid":88,"data_dir":"/srv/db","native_addr":"127.0.0.1:24700","playground":false}"#;
        assert_eq!(
            ReadyMessage::parse(ok_line),
            Some(ReadyMessage::Ready(meta))
        );

        let err_line = r#"{"status":"error","code":3002,"message":"database is in use"}"#;
        assert_eq!(
            ReadyMessage::parse(err_line),
            Some(ReadyMessage::Failed {
                code: ErrorCode::DatabaseInUse,
                message: "database is in use".to_owned(),
            })
        );
    }

    #[test]
    fn pid_and_supervisor_guards_lock_update_and_clean_up() {
        let dir = temp_dir();
        assert_eq!(inspect_daemon(&dir).unwrap(), DaemonState::NotRunning);

        let sup = SupervisorMetadata {
            supervisor_pid: std::process::id(),
            server_pid: None,
            state: SupervisorState::Starting,
            restarts: 0,
            last_restart_reason: None,
            data_dir: dir.clone(),
            native_addr: None,
            http_addr: None,
            playground: false,
            config_path: None,
            log_file: None,
            watchdog_interval_secs: 5,
            watchdog_failures: 3,
        };
        let mut sup_guard = SupervisorPidGuard::acquire(&dir, &sup).unwrap();
        assert_eq!(
            inspect_daemon(&dir).unwrap(),
            DaemonState::Supervised(sup.clone())
        );

        let updated = SupervisorMetadata {
            server_pid: Some(std::process::id()),
            state: SupervisorState::Running,
            restarts: 1,
            last_restart_reason: Some("exited unexpectedly (signal 9)".to_owned()),
            native_addr: Some("127.0.0.1:24700".to_owned()),
            ..sup
        };
        sup_guard.update(&updated).unwrap();
        assert_eq!(
            inspect_daemon(&dir).unwrap(),
            DaemonState::Supervised(updated)
        );

        drop(sup_guard);
        assert!(!dir.join(SUPERVISOR_PID_FILE).exists());
        assert_eq!(inspect_daemon(&dir).unwrap(), DaemonState::NotRunning);

        let meta = ServerMetadata {
            pid: std::process::id(),
            supervisor_pid: None,
            data_dir: dir.clone(),
            native_addr: "127.0.0.1:24700".to_owned(),
            http_addr: Some("127.0.0.1:24702".to_owned()),
            playground: true,
            config_path: None,
            log_file: None,
        };
        let guard = PidFileGuard::acquire(&dir, &meta).unwrap();
        assert_eq!(
            inspect_daemon(&dir).unwrap(),
            DaemonState::Running(meta.clone())
        );

        let second = PidFileGuard::acquire(&dir, &meta);
        assert_eq!(second.err().unwrap().error_code(), ErrorCode::DatabaseInUse);

        drop(guard);
        assert!(!dir.join(PID_FILE).exists());
        assert_eq!(inspect_daemon(&dir).unwrap(), DaemonState::NotRunning);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_pid_file_is_detected_and_overwritten_on_acquire() {
        let dir = temp_dir();
        let pid_path = dir.join(PID_FILE);
        let stale = ServerMetadata {
            pid: 999_999,
            supervisor_pid: None,
            data_dir: dir.clone(),
            native_addr: "127.0.0.1:24700".to_owned(),
            http_addr: None,
            playground: false,
            config_path: None,
            log_file: None,
        };
        fs::write(&pid_path, format!("{}\n", stale.to_json())).unwrap();

        assert_eq!(
            inspect_daemon(&dir).unwrap(),
            DaemonState::Stale {
                pid: Some(999_999),
                paths: vec![pid_path],
            }
        );

        let fresh = ServerMetadata {
            pid: std::process::id(),
            ..stale
        };
        let guard = PidFileGuard::acquire(&dir, &fresh).unwrap();
        assert_eq!(inspect_daemon(&dir).unwrap(), DaemonState::Running(fresh));
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn validate_signal_pid_rejects_unsafe_values() {
        assert_eq!(
            validate_signal_pid(0).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            validate_signal_pid(1).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            validate_signal_pid(std::process::id())
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            validate_signal_pid(u32::MAX).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(validate_signal_pid(42424).unwrap(), 42424);
    }

    #[cfg(unix)]
    #[test]
    fn send_process_group_signal_rejects_unsafe_pgids() {
        assert_eq!(
            send_process_group_signal_or_already_exited(0, libc::SIGKILL)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            send_process_group_signal_or_already_exited(1, libc::SIGKILL)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            send_process_group_signal_or_already_exited(-5, libc::SIGKILL)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
    }

    #[cfg(unix)]
    #[test]
    fn terminate_started_child_group_kills_session_leader_and_grandchild() {
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        let dir = temp_dir();
        let grandchild_pid_file = dir.join("grandchild.pid");
        let stale_pid = dir.join(PID_FILE);
        let stale_sup = dir.join(SUPERVISOR_PID_FILE);
        fs::write(&stale_pid, "{}\n").unwrap();
        fs::write(&stale_sup, "{}\n").unwrap();

        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg("trap '' TERM; sleep 60 & echo $! > \"$1\"; wait")
            .arg("--")
            .arg(&grandchild_pid_file)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // SAFETY: `setsid` is async-signal-safe and mirrors `daemon::start`.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().expect("spawn detached sh");

        let deadline = Instant::now() + Duration::from_secs(5);
        let grandchild_pid = loop {
            if let Ok(text) = fs::read_to_string(&grandchild_pid_file)
                && let Ok(pid) = text.trim().parse::<u32>()
                && pid > 1
            {
                break validate_signal_pid(pid).expect("valid grandchild pid");
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for grandchild pid file"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(
            is_process_alive(grandchild_pid),
            "grandchild should be running before cleanup"
        );

        terminate_started_child_group(&mut child, &dir);

        assert!(
            child.try_wait().expect("try_wait").is_some(),
            "session leader child should be reaped"
        );
        let death_deadline = Instant::now() + Duration::from_secs(2);
        while is_process_alive(grandchild_pid) && Instant::now() < death_deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !is_process_alive(grandchild_pid),
            "grandchild in detached process group must not be orphaned"
        );
        assert!(
            !stale_pid.exists(),
            "stale server PID file should be removed"
        );
        assert!(
            !stale_sup.exists(),
            "stale supervisor PID file should be removed"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
