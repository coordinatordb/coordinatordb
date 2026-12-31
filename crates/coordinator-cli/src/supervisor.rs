/*!
 * Detached background supervisor (watchdog) that keeps `coordinatordb serve` running
 * across unexpected crashes and hangs without requiring `sudo`, `systemd`, or Docker.
 *
 * The supervisor runs as a single-threaded Unix process with minimal memory footprint:
 *
 * 1. Holds an exclusive OS lock on `<data_dir>/coordinatordb.supervisor.pid` for its
 *    entire lifetime so `start`, `stop`, and `status` stay race-free even during child
 *    restarts.
 * 2. Spawns `coordinatordb serve` with an inherited startup/heartbeat pipe. While the
 *    server is starting or recovering from disk, the supervisor waits up to `--timeout`
 *    without interfering. On initial startup failure it forwards the exact [`Error`] to
 *    `coordinatordb start` and exits cleanly.
 * 3. Once running, `serve` writes a 2-byte non-blocking heartbeat (`"H\n"`) from its main
 *    Tokio accept loop every `interval / 2` seconds. Zero sockets or client slots are
 *    consumed, so heavy SQL queries in `QueryWorkerPool` never trigger false restarts and
 *    the watchdog works identically with HTTP disabled, TLS enabled, or RBAC enabled.
 * 4. If `serve` exits unexpectedly (crash, panic, OOM) the pipe returns EOF immediately
 *    and the supervisor restarts it with capped exponential backoff (`1s..=30s`).
 * 5. If `serve` stops sending heartbeats for `interval * failures` seconds (deadlock,
 *    `SIGSTOP`, reactor stall), the supervisor logs a warning, sends `SIGTERM`, escalates
 *    to `SIGKILL` after a short grace period, reaps the child, cleans up any stale PID
 *    file, and spawns a fresh `serve`.
 * 6. On `SIGTERM`/`SIGINT` (from `coordinatordb stop`), the supervisor transitions to
 *    `Stopping`, forwards `SIGTERM` to the active `serve`, waits for clean WAL flush and
 *    exit, removes `coordinatordb.supervisor.pid`, and exits `0`.
 */

use crate::CliResult;
#[cfg(unix)]
use crate::daemon::{
    BACKGROUND_LOG_ENV, DEFAULT_START_TIMEOUT_SECS, DEFAULT_WATCHDOG_FAILURES,
    DEFAULT_WATCHDOG_INTERVAL_SECS, HEARTBEAT_MS_ENV, PID_FILE, READY_FD_ENV, ReadyMessage,
    ResolvedTarget, ServerMetadata, SupervisorMetadata, SupervisorPidGuard, SupervisorState,
    WATCHDOG_FAILURES_ENV, WATCHDOG_INTERVAL_ENV, WatchdogConfig, close_raw_fd, create_ready_pipe,
    ensure_data_dir, remove_stale_pid_file,
};
use crate::daemon::{ReadyNotifier, SUPERVISOR_READY_FD_ENV};
#[cfg(unix)]
use crate::log::{Level as LogLevel, format_standalone_record};
use coordinator::{Error, ErrorCode};
#[cfg(unix)]
use std::fs::OpenOptions;
#[cfg(unix)]
use std::io::{self, ErrorKind, Read, Write};
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
#[cfg(unix)]
use std::process::{Child, Command, ExitStatus, Stdio};
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

#[cfg(unix)]
use std::os::unix::io::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};

/** Internal environment variable passing the initial startup readiness timeout to the supervisor. */
pub(crate) const START_TIMEOUT_ENV: &str = "COORDINATOR_START_TIMEOUT_SECS";

/** Maximum poll slice in the supervisor so `STOP_REQUESTED` is checked promptly even without EINTR. */
#[cfg(unix)]
const POLL_SLICE: Duration = Duration::from_millis(200);

/** Grace period after `SIGTERM` when recovering a hung child before escalating to `SIGKILL`. */
#[cfg(unix)]
const HANG_TERM_GRACE: Duration = Duration::from_secs(3);

/** Maximum wait for a `SIGKILL`'d child to be reaped by `waitpid`. */
#[cfg(unix)]
const KILL_REAP_WAIT: Duration = Duration::from_secs(5);

/** Initial backoff delay before restarting a crashed server. */
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/** Maximum backoff delay between consecutive restarts when the server keeps failing. */
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/** Minimum healthy uptime after which exponential restart backoff resets to [`INITIAL_BACKOFF`]. */
#[cfg(unix)]
const BACKOFF_RESET_UPTIME: Duration = Duration::from_secs(60);

/** Maximum bytes buffered while reading the single initial JSON readiness line from `serve`. */
#[cfg(unix)]
const MAX_READY_LINE_BYTES: usize = 64 * 1024;

/** Set by the async-signal-safe `SIGTERM`/`SIGINT` handler when `coordinatordb stop` signals us. */
#[cfg(unix)]
static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

/** Set by the async-signal-safe `SIGHUP` handler when `coordinatordb reload` or `kill -HUP` signals us. */
#[cfg(unix)]
static RELOAD_REQUESTED: AtomicBool = AtomicBool::new(false);

/** Set by the async-signal-safe `SIGUSR1` handler when `coordinatordb drain` or `kill -USR1` signals us. */
#[cfg(unix)]
static DRAIN_REQUESTED: AtomicBool = AtomicBool::new(false);

/** Explicit top-level phase of the supervisor state machine. */
#[cfg(unix)]
enum SupervisorPhase {
    /** Waiting for the very first `serve` child to report readiness to `coordinatordb start`. */
    InitialStart,
    /** Monitoring a live `serve` child for heartbeats and unexpected exits. */
    Running {
        child: Child,
        pipe_read: std::fs::File,
        started_at: Instant,
    },
    /** Waiting out backoff (or immediately respawning) after a crash or hang recovery. */
    Restarting,
    /** Operator requested shutdown via `SIGTERM`/`SIGINT`; draining child and exiting. */
    Stopping,
}

/** Why a running `serve` child ended or had to be terminated. */
#[cfg(unix)]
#[derive(Debug)]
enum ChildLoss {
    /** Operator signalled the supervisor to stop. */
    StopRequested,
    /** Child process exited or died on its own. */
    Exited(String),
    /** Child stopped sending heartbeats for the full watchdog hang window. */
    Hung(String),
}

/** Runtime configuration passed into [`run_loop`] for the supervised server. */
#[cfg(unix)]
struct SupervisorLaunch {
    executable: PathBuf,
    listen: crate::args::ListenOverride,
    target: ResolvedTarget,
    fallback_log: Option<PathBuf>,
    supervisor_log: Option<PathBuf>,
    start_timeout: Duration,
    watchdog: WatchdogConfig,
}

/**
 * Check whether this process was spawned as a background supervisor by `coordinatordb start`.
 *
 * When [`SUPERVISOR_READY_FD_ENV`] is present, claims that pipe descriptor and runs the
 * supervisor loop until stopped, returning `Some(CliResult<bool>)`. Otherwise returns `None`
 * so normal `coordinatordb serve` execution proceeds.
 */
pub(crate) fn maybe_run_from_env(
    listen: &crate::args::ListenOverride,
    database: Option<PathBuf>,
    config: Option<PathBuf>,
) -> Option<CliResult<bool>> {
    let notifier = ReadyNotifier::from_env_var(SUPERVISOR_READY_FD_ENV)?;
    Some(run_from_env(notifier, listen, database, config))
}

#[cfg(not(unix))]
fn run_from_env(
    notifier: ReadyNotifier,
    _listen: &crate::args::ListenOverride,
    _database: Option<PathBuf>,
    _config: Option<PathBuf>,
) -> CliResult<bool> {
    let error = Error::new(
        ErrorCode::UnsupportedFeature,
        "background supervisor is supported on Unix systems only",
    );
    notifier.notify_error(&error);
    Err(error)
}

#[cfg(unix)]
fn run_from_env(
    notifier: ReadyNotifier,
    listen: &crate::args::ListenOverride,
    database: Option<PathBuf>,
    config: Option<PathBuf>,
) -> CliResult<bool> {
    let mut initial_notifier = Some(notifier);
    let setup = (|| -> CliResult<(SupervisorLaunch, SupervisorPidGuard)> {
        install_signal_handlers()?;
        let target = ResolvedTarget::resolve(database, config)?;
        ensure_data_dir(&target.data_dir)?;
        let executable = std::env::current_exe()
            .map_err(|error| Error::from(error).with_context("cannot locate executable"))?;
        let fallback_log = target.fallback_log_file();
        let supervisor_log = target.effective_log_file();
        let start_timeout = Duration::from_secs(
            parse_env_u64(START_TIMEOUT_ENV).unwrap_or(DEFAULT_START_TIMEOUT_SECS),
        );
        let interval_secs =
            parse_env_u64(WATCHDOG_INTERVAL_ENV).unwrap_or(DEFAULT_WATCHDOG_INTERVAL_SECS);
        let max_failures = parse_env_u64(WATCHDOG_FAILURES_ENV)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(DEFAULT_WATCHDOG_FAILURES);
        let watchdog = WatchdogConfig {
            enabled: true,
            interval_secs,
            max_failures,
        };
        let initial_meta = SupervisorMetadata {
            supervisor_pid: std::process::id(),
            server_pid: None,
            state: SupervisorState::Starting,
            restarts: 0,
            last_restart_reason: None,
            data_dir: target.data_dir.clone(),
            native_addr: None,
            http_addr: None,
            playground: false,
            config_path: target.config_path.clone(),
            log_file: supervisor_log.clone(),
            watchdog_interval_secs: watchdog.interval_secs,
            watchdog_failures: watchdog.max_failures,
        };
        let guard = SupervisorPidGuard::acquire(&target.data_dir, &initial_meta)?;
        Ok((
            SupervisorLaunch {
                executable,
                listen: listen.clone(),
                target,
                fallback_log,
                supervisor_log,
                start_timeout,
                watchdog,
            },
            guard,
        ))
    })();

    let (launch, mut guard) = match setup {
        Ok(pair) => pair,
        Err(error) => {
            if let Some(notifier) = initial_notifier.take() {
                notifier.notify_error(&error);
            }
            return Ok(false);
        }
    };

    let outcome = run_loop(&launch, &mut guard, &mut initial_notifier);
    drop(guard);
    outcome
}

#[cfg(unix)]
fn run_loop(
    launch: &SupervisorLaunch,
    guard: &mut SupervisorPidGuard,
    initial_notifier: &mut Option<ReadyNotifier>,
) -> CliResult<bool> {
    let mut phase = SupervisorPhase::InitialStart;
    let mut restarts: u64 = 0;
    let mut last_restart_reason: Option<String> = None;
    let mut backoff = INITIAL_BACKOFF;
    let mut last_server_meta: Option<ServerMetadata> = None;

    loop {
        if STOP_REQUESTED.load(Ordering::SeqCst)
            && !matches!(phase, SupervisorPhase::Running { .. })
        {
            phase = SupervisorPhase::Stopping;
        }
        match phase {
            SupervisorPhase::Stopping => {
                log_supervisor(launch, LogLevel::Information, "Supervisor stopped.");
                return Ok(true);
            }
            SupervisorPhase::InitialStart | SupervisorPhase::Restarting => {
                let is_initial = matches!(phase, SupervisorPhase::InitialStart);
                let (mut child, mut pipe_read) = match spawn_managed_serve(launch) {
                    Ok(spawned) => spawned,
                    Err(error) => {
                        if is_initial {
                            if let Some(notifier) = initial_notifier.take() {
                                notifier.notify_error(&error);
                            }
                            return Ok(false);
                        }
                        let reason = format!("cannot spawn server: {}", error.message());
                        log_supervisor(launch, LogLevel::Error, &reason);
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(reason);
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if !sleep_interruptible(backoff) {
                            phase = SupervisorPhase::Stopping;
                            continue;
                        }
                        backoff = next_backoff(backoff);
                        continue;
                    }
                };

                let child_pid = child.id();
                update_supervisor_state(
                    guard,
                    launch,
                    Some(child_pid),
                    if is_initial {
                        SupervisorState::Starting
                    } else {
                        SupervisorState::Restarting
                    },
                    restarts,
                    last_restart_reason.as_deref(),
                    last_server_meta.as_ref(),
                );

                match wait_child_ready(&mut pipe_read, launch.start_timeout) {
                    ChildReadyOutcome::Ready(mut meta) => {
                        meta.supervisor_pid = Some(std::process::id());
                        last_server_meta = Some(meta.clone());
                        update_supervisor_state(
                            guard,
                            launch,
                            Some(meta.pid),
                            SupervisorState::Running,
                            restarts,
                            last_restart_reason.as_deref(),
                            Some(&meta),
                        );
                        if is_initial {
                            if let Some(notifier) = initial_notifier.take() {
                                notifier.notify_ready(&meta);
                            }
                            log_supervisor(
                                launch,
                                LogLevel::Information,
                                &format!(
                                    "Supervising CoordinatorDB (pid {}, watchdog every {}s, {} failures -> restart).",
                                    meta.pid,
                                    launch.watchdog.interval_secs,
                                    launch.watchdog.max_failures
                                ),
                            );
                        } else {
                            log_supervisor(
                                launch,
                                LogLevel::Information,
                                &format!(
                                    "Restarted CoordinatorDB (pid {}, restart #{restarts}).",
                                    meta.pid
                                ),
                            );
                        }
                        phase = SupervisorPhase::Running {
                            child,
                            pipe_read,
                            started_at: Instant::now(),
                        };
                    }
                    ChildReadyOutcome::Failed(error) => {
                        drop(pipe_read);
                        if reap_child_within(&mut child, Duration::from_secs(2)).is_none() {
                            terminate_hung_child(&mut child, &launch.target.data_dir);
                        }
                        if is_initial {
                            if let Some(notifier) = initial_notifier.take() {
                                notifier.notify_error(&error);
                            }
                            return Ok(false);
                        }
                        let reason = format!("restart failed: {}", error.message());
                        log_supervisor(
                            launch,
                            LogLevel::Error,
                            &format!("{reason}; retrying in {}s.", backoff.as_secs()),
                        );
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(reason);
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if !sleep_interruptible(backoff) {
                            phase = SupervisorPhase::Stopping;
                        } else {
                            backoff = next_backoff(backoff);
                            phase = SupervisorPhase::Restarting;
                        }
                    }
                    ChildReadyOutcome::ExitedEarly => {
                        drop(pipe_read);
                        let status = reap_child_within(&mut child, Duration::from_secs(2));
                        if status.is_none() {
                            terminate_hung_child(&mut child, &launch.target.data_dir);
                        }
                        let log_hint = launch
                            .supervisor_log
                            .as_deref()
                            .map(|p| format!("; inspect {}", p.display()))
                            .unwrap_or_default();
                        let detail = match status {
                            Some(exit) => format!(
                                "background server exited early ({}){log_hint}",
                                describe_exit(exit)
                            ),
                            None => format!(
                                "background server (pid {child_pid}) exited before reporting readiness{log_hint}"
                            ),
                        };
                        if is_initial {
                            if let Some(notifier) = initial_notifier.take() {
                                notifier.notify_error(&Error::new(ErrorCode::IoError, detail));
                            }
                            return Ok(false);
                        }
                        log_supervisor(
                            launch,
                            LogLevel::Error,
                            &format!("{detail}; retrying in {}s.", backoff.as_secs()),
                        );
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(detail);
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if !sleep_interruptible(backoff) {
                            phase = SupervisorPhase::Stopping;
                        } else {
                            backoff = next_backoff(backoff);
                            phase = SupervisorPhase::Restarting;
                        }
                    }
                    ChildReadyOutcome::TimedOut => {
                        drop(pipe_read);
                        let log_hint = launch
                            .supervisor_log
                            .as_deref()
                            .map(|p| format!("; inspect {}", p.display()))
                            .unwrap_or_default();
                        let detail = format!(
                            "CoordinatorDB (pid {child_pid}) did not become ready within {}s; pass a larger --timeout for slow recovery{log_hint}",
                            launch.start_timeout.as_secs()
                        );
                        terminate_hung_child(&mut child, &launch.target.data_dir);
                        if is_initial {
                            if let Some(notifier) = initial_notifier.take() {
                                notifier
                                    .notify_error(&Error::new(ErrorCode::TimeoutExceeded, detail));
                            }
                            return Ok(false);
                        }
                        log_supervisor(
                            launch,
                            LogLevel::Error,
                            &format!("{detail}; retrying in {}s.", backoff.as_secs()),
                        );
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(detail);
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if !sleep_interruptible(backoff) {
                            phase = SupervisorPhase::Stopping;
                        } else {
                            backoff = next_backoff(backoff);
                            phase = SupervisorPhase::Restarting;
                        }
                    }
                    ChildReadyOutcome::StopRequested => {
                        drop(pipe_read);
                        if is_initial && let Some(notifier) = initial_notifier.take() {
                            notifier.notify_error(&Error::new(
                                ErrorCode::QueryWasCancelled,
                                "background server startup was interrupted by a stop signal",
                            ));
                        }
                        stop_child_gracefully(&mut child);
                        phase = SupervisorPhase::Stopping;
                    }
                }
            }
            SupervisorPhase::Running {
                mut child,
                mut pipe_read,
                started_at,
            } => {
                let child_pid = child.id();
                RELOAD_REQUESTED.store(false, Ordering::SeqCst);
                DRAIN_REQUESTED.store(false, Ordering::SeqCst);
                let loss = monitor_running_child(
                    launch,
                    &mut child,
                    &mut pipe_read,
                    launch.watchdog.hang_timeout(),
                );
                drop(pipe_read);

                let was_short_lived = started_at.elapsed() < BACKOFF_RESET_UPTIME;
                if !was_short_lived {
                    backoff = INITIAL_BACKOFF;
                }

                match loss {
                    ChildLoss::StopRequested => {
                        update_supervisor_state(
                            guard,
                            launch,
                            Some(child_pid),
                            SupervisorState::Stopping,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        log_supervisor(
                            launch,
                            LogLevel::Information,
                            &format!(
                                "Received stop signal; stopping CoordinatorDB (pid {child_pid})."
                            ),
                        );
                        stop_child_gracefully(&mut child);
                        phase = SupervisorPhase::Stopping;
                    }
                    ChildLoss::Exited(reason) => {
                        let clean_pid = launch.target.data_dir.join(PID_FILE);
                        remove_stale_pid_file(&clean_pid);
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(reason.clone());
                        log_supervisor(
                            launch,
                            LogLevel::Warning,
                            &format!(
                                "CoordinatorDB (pid {child_pid}) {reason}; restarting in {}s (restart #{restarts}).",
                                backoff.as_secs()
                            ),
                        );
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if !sleep_interruptible(backoff) {
                            phase = SupervisorPhase::Stopping;
                        } else {
                            backoff = next_backoff(backoff);
                            phase = SupervisorPhase::Restarting;
                        }
                    }
                    ChildLoss::Hung(reason) => {
                        restarts = restarts.saturating_add(1);
                        last_restart_reason = Some(reason.clone());
                        log_supervisor(
                            launch,
                            LogLevel::Warning,
                            &format!(
                                "CoordinatorDB (pid {child_pid}) {reason}; terminating and restarting (restart #{restarts})."
                            ),
                        );
                        update_supervisor_state(
                            guard,
                            launch,
                            Some(child_pid),
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        terminate_hung_child(&mut child, &launch.target.data_dir);
                        // Clear the dead server PID immediately so a recycled PID
                        // can never be targeted during any backoff sleep.
                        update_supervisor_state(
                            guard,
                            launch,
                            None,
                            SupervisorState::Restarting,
                            restarts,
                            last_restart_reason.as_deref(),
                            last_server_meta.as_ref(),
                        );
                        if STOP_REQUESTED.load(Ordering::SeqCst) {
                            phase = SupervisorPhase::Stopping;
                        } else if was_short_lived {
                            if !sleep_interruptible(backoff) {
                                phase = SupervisorPhase::Stopping;
                            } else {
                                backoff = next_backoff(backoff);
                                phase = SupervisorPhase::Restarting;
                            }
                        } else {
                            phase = SupervisorPhase::Restarting;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(unix)]
enum ChildReadyOutcome {
    Ready(ServerMetadata),
    Failed(Error),
    ExitedEarly,
    TimedOut,
    StopRequested,
}

/** Spawn one managed `coordinatordb serve` child with an attached readiness/heartbeat pipe. */
#[cfg(unix)]
fn spawn_managed_serve(launch: &SupervisorLaunch) -> CliResult<(Child, std::fs::File)> {
    let stderr_stdio = match &launch.fallback_log {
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
    };

    let (read_file, write_fd) = create_ready_pipe()?;
    let mut command = Command::new(&launch.executable);
    command.arg("serve");
    launch.listen.push_args(&mut command);
    command.arg("--path").arg(&launch.target.data_dir);
    if let Some(config_path) = &launch.target.config_path {
        command.arg("--config").arg(config_path);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr_stdio)
        .env_remove(SUPERVISOR_READY_FD_ENV)
        .env_remove(START_TIMEOUT_ENV)
        .env_remove(WATCHDOG_INTERVAL_ENV)
        .env_remove(WATCHDOG_FAILURES_ENV)
        .env(READY_FD_ENV, write_fd.to_string())
        .env(
            HEARTBEAT_MS_ENV,
            launch.watchdog.heartbeat_period_ms().to_string(),
        );
    match &launch.fallback_log {
        Some(path) => {
            command.env(BACKGROUND_LOG_ENV, path);
        }
        None => {
            command.env_remove(BACKGROUND_LOG_ENV);
        }
    }

    // SAFETY: `pre_exec` performs only async-signal-safe POSIX calls: resets signal
    // dispositions back to default so the child installs its own Tokio handlers cleanly,
    // and clears `FD_CLOEXEC` on `write_fd` so the pipe write end survives `exec`.
    unsafe {
        command.pre_exec(move || {
            let _ = libc::signal(libc::SIGTERM, libc::SIG_DFL);
            let _ = libc::signal(libc::SIGINT, libc::SIG_DFL);
            let _ = libc::signal(libc::SIGHUP, libc::SIG_DFL);
            let _ = libc::signal(libc::SIGUSR1, libc::SIG_DFL);
            let _ = libc::signal(libc::SIGPIPE, libc::SIG_DFL);
            if libc::fcntl(write_fd, libc::F_SETFD, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let spawn_result = command.spawn();
    close_raw_fd(write_fd);
    let child = spawn_result.map_err(|error| {
        Error::from(error).with_context(format!(
            "cannot start supervised server {}",
            launch.executable.display()
        ))
    })?;
    Ok((child, read_file))
}

/**
 * Wait up to `timeout` for the child `serve` process to write its single JSON readiness
 * line on `pipe_read`, waking promptly if `STOP_REQUESTED` fires.
 *
 * Reads one byte at a time until `\n` so subsequent heartbeat bytes remain untouched in
 * the kernel pipe buffer for [`monitor_running_child`].
 */
#[cfg(unix)]
fn wait_child_ready(pipe_read: &mut std::fs::File, timeout: Duration) -> ChildReadyOutcome {
    let deadline = Instant::now() + timeout;
    let mut line = Vec::with_capacity(256);
    let fd = pipe_read.as_raw_fd();

    loop {
        if STOP_REQUESTED.load(Ordering::SeqCst) {
            return ChildReadyOutcome::StopRequested;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return ChildReadyOutcome::TimedOut;
        };
        let slice_ms = remaining
            .min(POLL_SLICE)
            .as_millis()
            .clamp(1, i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a valid `pollfd` for our open pipe read descriptor.
        let ready = unsafe { libc::poll(&mut pfd, 1, slice_ms) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == ErrorKind::Interrupted {
                continue;
            }
            return ChildReadyOutcome::ExitedEarly;
        }
        if ready == 0 {
            continue;
        }
        let mut byte = [0u8; 1];
        match pipe_read.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                if line.len() < MAX_READY_LINE_BYTES {
                    line.push(byte[0]);
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => return ChildReadyOutcome::ExitedEarly,
        }
    }

    if line.is_empty() {
        return ChildReadyOutcome::ExitedEarly;
    }
    let text = String::from_utf8_lossy(&line);
    match ReadyMessage::parse(&text) {
        Some(ReadyMessage::Ready(meta)) => ChildReadyOutcome::Ready(meta),
        Some(ReadyMessage::Failed { code, message }) => {
            ChildReadyOutcome::Failed(Error::new(code, message))
        }
        None => ChildReadyOutcome::ExitedEarly,
    }
}

/**
 * Monitor a running `serve` child via its heartbeat pipe until it exits, hangs past
 * `hang_timeout`, or `STOP_REQUESTED` becomes true.
 */
#[cfg(unix)]
fn monitor_running_child(
    launch: &SupervisorLaunch,
    child: &mut Child,
    pipe_read: &mut std::fs::File,
    hang_timeout: Duration,
) -> ChildLoss {
    let fd = pipe_read.as_raw_fd();
    let mut last_heartbeat = Instant::now();
    let mut scratch = [0u8; 256];

    loop {
        if STOP_REQUESTED.load(Ordering::SeqCst) {
            return ChildLoss::StopRequested;
        }
        if RELOAD_REQUESTED.swap(false, Ordering::SeqCst) {
            forward_signal(launch, child, libc::SIGHUP, "reload", "SIGHUP");
        }
        if DRAIN_REQUESTED.swap(false, Ordering::SeqCst) {
            forward_signal(launch, child, libc::SIGUSR1, "drain", "SIGUSR1");
        }
        if let Ok(Some(exit)) = child.try_wait() {
            return ChildLoss::Exited(format!("exited unexpectedly ({})", describe_exit(exit)));
        }
        let elapsed = last_heartbeat.elapsed();
        if elapsed >= hang_timeout {
            return ChildLoss::Hung(format!("missed heartbeat for {}s", hang_timeout.as_secs()));
        }
        let remaining = hang_timeout - elapsed;
        let slice_ms = remaining
            .min(POLL_SLICE)
            .as_millis()
            .clamp(1, i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a valid `pollfd` for our open pipe read descriptor.
        let ready = unsafe { libc::poll(&mut pfd, 1, slice_ms) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == ErrorKind::Interrupted {
                continue;
            }
            if let Ok(Some(exit)) = child.try_wait() {
                return ChildLoss::Exited(format!("exited unexpectedly ({})", describe_exit(exit)));
            }
            continue;
        }
        if ready == 0 {
            continue;
        }
        match pipe_read.read(&mut scratch) {
            Ok(0) => {
                // Pipe EOF: child closed heartbeat channel or died; reap to capture exit status.
                // If the child is still alive after closing its heartbeat pipe, treat it as hung
                // so the supervisor terminates and reaps it before spawning a replacement.
                return match reap_child_within(child, Duration::from_secs(2)) {
                    Some(exit) => {
                        ChildLoss::Exited(format!("exited unexpectedly ({})", describe_exit(exit)))
                    }
                    None => ChildLoss::Hung(
                        "closed its heartbeat channel unexpectedly and did not exit".to_owned(),
                    ),
                };
            }
            Ok(_) => {
                last_heartbeat = Instant::now();
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                if let Ok(Some(exit)) = child.try_wait() {
                    return ChildLoss::Exited(format!(
                        "exited unexpectedly ({})",
                        describe_exit(exit)
                    ));
                }
            }
        }
    }
}

/** Forward `sig` (`SIGHUP` or `SIGUSR1`) to the running `serve` child process without restarting it. */
#[cfg(unix)]
fn forward_signal(
    launch: &SupervisorLaunch,
    child: &Child,
    sig: libc::c_int,
    action: &str,
    signal_name: &str,
) {
    let pid = child.id();
    if let Ok(raw_pid) = libc::pid_t::try_from(pid)
        && raw_pid > 1
    {
        // SAFETY: `raw_pid` is our direct child process.
        let rc = unsafe { libc::kill(raw_pid, sig) };
        if rc == 0 {
            log_supervisor(
                launch,
                LogLevel::Information,
                &format!("Forwarded {action} signal ({signal_name}) to CoordinatorDB (pid {pid})."),
            );
        } else {
            let err = io::Error::last_os_error();
            log_supervisor(
                launch,
                LogLevel::Warning,
                &format!("Failed to forward {signal_name} to CoordinatorDB (pid {pid}): {err}"),
            );
        }
    }
}

/** Forward `SIGTERM` to `child` and wait for it to finish flushing and exit cleanly. */
#[cfg(unix)]
fn stop_child_gracefully(child: &mut Child) {
    let pid = child.id();
    if let Ok(raw_pid) = libc::pid_t::try_from(pid)
        && raw_pid > 1
    {
        // SAFETY: `raw_pid` is our direct child process.
        unsafe {
            let _ = libc::kill(raw_pid, libc::SIGTERM);
        }
    }
    let _ = child.wait();
}

/**
 * Terminate a hung child process: send `SIGTERM` first for [`HANG_TERM_GRACE`], then
 * escalate to `SIGKILL`, reap the process so no zombie remains, and remove any stale PID file.
 */
#[cfg(unix)]
fn terminate_hung_child(child: &mut Child, data_dir: &Path) {
    let pid = child.id();
    if let Ok(raw_pid) = libc::pid_t::try_from(pid)
        && raw_pid > 1
    {
        // SAFETY: `raw_pid` is our direct child process.
        unsafe {
            let _ = libc::kill(raw_pid, libc::SIGTERM);
        }
        if reap_child_within(child, HANG_TERM_GRACE).is_none() {
            // SAFETY: `raw_pid` is our direct child process and did not exit on `SIGTERM`.
            unsafe {
                let _ = libc::kill(raw_pid, libc::SIGKILL);
            }
            let _ = reap_child_within(child, KILL_REAP_WAIT);
        }
    } else {
        let _ = child.kill();
        let _ = reap_child_within(child, KILL_REAP_WAIT);
    }
    remove_stale_pid_file(&data_dir.join(PID_FILE));
}

/** Poll `child.try_wait()` up to `limit` so finished children are reaped promptly. */
#[cfg(unix)]
fn reap_child_within(child: &mut Child, limit: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + limit;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        let remaining = deadline.checked_duration_since(Instant::now())?;
        std::thread::sleep(Duration::from_millis(25).min(remaining));
    }
}

/** Sleep up to `duration`, returning `false` immediately if `STOP_REQUESTED` becomes true. */
#[cfg(unix)]
fn sleep_interruptible(duration: Duration) -> bool {
    let deadline = Instant::now() + duration;
    loop {
        if STOP_REQUESTED.load(Ordering::SeqCst) {
            return false;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return true;
        };
        std::thread::sleep(Duration::from_millis(100).min(remaining));
    }
}

/** Exponential restart backoff capped at [`MAX_BACKOFF`]. */
fn next_backoff(current: Duration) -> Duration {
    current.saturating_mul(2).min(MAX_BACKOFF)
}

/** Persist updated supervisor metadata to `coordinatordb.supervisor.pid` (best-effort). */
#[cfg(unix)]
fn update_supervisor_state(
    guard: &mut SupervisorPidGuard,
    launch: &SupervisorLaunch,
    server_pid: Option<u32>,
    state: SupervisorState,
    restarts: u64,
    last_restart_reason: Option<&str>,
    server_meta: Option<&ServerMetadata>,
) {
    let meta = SupervisorMetadata {
        supervisor_pid: std::process::id(),
        server_pid,
        state,
        restarts,
        last_restart_reason: last_restart_reason.map(ToOwned::to_owned),
        data_dir: launch.target.data_dir.clone(),
        native_addr: server_meta.map(|m| m.native_addr.clone()),
        http_addr: server_meta.and_then(|m| m.http_addr.clone()),
        playground: server_meta.is_some_and(|m| m.playground),
        config_path: launch.target.config_path.clone(),
        log_file: launch.supervisor_log.clone(),
        watchdog_interval_secs: launch.watchdog.interval_secs,
        watchdog_failures: launch.watchdog.max_failures,
    };
    let _ = guard.update(&meta);
}

/**
 * Append one `Supervisor` log record to the active log file using the configured
 * `<logger><format>` and respecting `<logger><level>`.
 */
#[cfg(unix)]
fn log_supervisor(launch: &SupervisorLaunch, level: LogLevel, message: &str) {
    let Some(path) = launch.supervisor_log.as_deref() else {
        return;
    };
    let defaults = crate::config::LoggerConfig::default();
    let logger = launch
        .target
        .config
        .as_ref()
        .map_or(&defaults, |c| &c.logger);
    let threshold = if logger.log.is_some() {
        logger.level
    } else {
        logger.effective_console_level()
    };
    if !threshold.is_some_and(|limit| level <= limit) {
        return;
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = std::fs::create_dir_all(parent);
    }
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    let line = format_standalone_record(logger.format, level, "Supervisor", message);
    let _ = file.write_all(line.as_bytes());
}

/** Human-readable description of a child `ExitStatus` including Unix signal numbers. */
#[cfg(unix)]
fn describe_exit(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        format!("exit code {code}")
    } else if let Some(sig) = status.signal() {
        format!("signal {sig}")
    } else {
        status.to_string()
    }
}

#[cfg(unix)]
fn parse_env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.trim().parse::<u64>().ok()
}

#[cfg(unix)]
extern "C" fn handle_stop_signal(_sig: libc::c_int) {
    STOP_REQUESTED.store(true, Ordering::SeqCst);
}

#[cfg(unix)]
extern "C" fn handle_reload_signal(_sig: libc::c_int) {
    RELOAD_REQUESTED.store(true, Ordering::SeqCst);
}

#[cfg(unix)]
extern "C" fn handle_drain_signal(_sig: libc::c_int) {
    DRAIN_REQUESTED.store(true, Ordering::SeqCst);
}

/**
 * Install async-signal-safe `SIGTERM`/`SIGINT`/`SIGHUP`/`SIGUSR1` handlers (without `SA_RESTART` so
 * `libc::poll` wakes immediately on signal delivery) and ignore `SIGPIPE`.
 */
#[cfg(unix)]
fn install_signal_handlers() -> CliResult<()> {
    STOP_REQUESTED.store(false, Ordering::SeqCst);
    RELOAD_REQUESTED.store(false, Ordering::SeqCst);
    DRAIN_REQUESTED.store(false, Ordering::SeqCst);
    // SAFETY: `sigaction` registers async-signal-safe handlers performing only atomic
    // stores, and `SIG_IGN` prevents broken-pipe termination on child crashes.
    unsafe {
        let mut stop_action: libc::sigaction = std::mem::zeroed();
        stop_action.sa_sigaction = handle_stop_signal as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut stop_action.sa_mask);
        stop_action.sa_flags = 0;
        if libc::sigaction(libc::SIGTERM, &stop_action, std::ptr::null_mut()) == -1 {
            return Err(Error::from(io::Error::last_os_error())
                .with_context("cannot install SIGTERM handler for supervisor"));
        }
        if libc::sigaction(libc::SIGINT, &stop_action, std::ptr::null_mut()) == -1 {
            return Err(Error::from(io::Error::last_os_error())
                .with_context("cannot install SIGINT handler for supervisor"));
        }
        let mut reload_action: libc::sigaction = std::mem::zeroed();
        reload_action.sa_sigaction = handle_reload_signal as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut reload_action.sa_mask);
        reload_action.sa_flags = 0;
        if libc::sigaction(libc::SIGHUP, &reload_action, std::ptr::null_mut()) == -1 {
            return Err(Error::from(io::Error::last_os_error())
                .with_context("cannot install SIGHUP handler for supervisor"));
        }
        let mut drain_action: libc::sigaction = std::mem::zeroed();
        drain_action.sa_sigaction = handle_drain_signal as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut drain_action.sa_mask);
        drain_action.sa_flags = 0;
        if libc::sigaction(libc::SIGUSR1, &drain_action, std::ptr::null_mut()) == -1 {
            return Err(Error::from(io::Error::last_os_error())
                .with_context("cannot install SIGUSR1 handler for supervisor"));
        }
        let _ = libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_backoff_doubles_and_caps_at_max() {
        let mut delay = INITIAL_BACKOFF;
        assert_eq!(delay, Duration::from_secs(1));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(2));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(4));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(8));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(16));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(30));
        delay = next_backoff(delay);
        assert_eq!(delay, Duration::from_secs(30));
    }
}
