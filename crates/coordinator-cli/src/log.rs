/*!
 * The server log: one record per write, on the console (`stderr`) and in the log
 * files of `<logger>` (see `config`), encoded as either human-readable text or
 * single-line JSON Lines (`<format>text|json</format>`).
 *
 * Text format (default):
 *
 * ```text
 * 2026.10.22 18:44:22.729326 [ 37071306 ] {} <Information> Application: Starting CoordinatorDB 0.1.0
 * 2026.10.22 18:44:45.092030 [ 37071967 ] {78cd5982-ba08-4b81-b973-d68deb491850} <Debug> executeQuery: (from 127.0.0.1:53304)
 * SELECT 1 AS connected
 * 2026.10.22 18:44:45.093110 [ 37071967 ] {78cd5982-ba08-4b81-b973-d68deb491850} <Debug> executeQuery: Query finished: 1 row in set. Elapsed: 0.001 sec. (from 127.0.0.1:53304)
 * ```
 *
 * JSON Lines format (`<format>json</format>`):
 *
 * ```json
 * {"timestamp":"2026-10-22T18:44:22.729326Z","timestamp_ns":1792694662729326000,"level":"information","source":"Application","thread_id":37071306,"message":"Starting CoordinatorDB 0.1.0"}
 * {"timestamp":"2026-10-22T18:44:45.092030Z","timestamp_ns":1792694685092030000,"level":"debug","source":"executeQuery","thread_id":37071967,"query_id":"78cd5982-ba08-4b81-b973-d68deb491850","message":"(from 127.0.0.1:53304)\nSELECT 1 AS connected"}
 * ```
 *
 * Where a record goes after [`init`]:
 *
 * * `stderr` gets every record at or above `<console_level>` (which inherits
 *   `<level>` when omitted);
 * * `<log>` gets every record at or above `<level>`;
 * * `<errorlog>` gets the `Error` and `Fatal` records at or above `<level>`.
 *
 * Records below both active thresholds return in a single atomic load before
 * reading the clock, formatting arguments, or running SQL secret redaction.
 * The files are written before the console, so a record seen on the console is
 * already in its files. Each file rotates by size into numbered archives (see
 * [`Destination`]).
 */

use crate::CliResult;
use crate::config::LoggerConfig;
use crate::system::{LocalTime, local_time, thread_id, utc_time};
pub use coordinator::QueryId;
use coordinator::{Error, ErrorCode};
use std::cell::RefCell;
use std::ffi::OsStr;
use std::fmt::{self, Write as _};
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::SystemTime;

/**
 * Output encoding for server diagnostic records written to `stderr` and log files.
 */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogFormat {
    /** Classic human-readable server log lines with local timestamps (default). */
    #[default]
    Text,
    /** One compact RFC 8259 JSON object per line with UTC RFC 3339 and nanosecond timestamps. */
    Json,
}

/**
 * How important a record is; its name is printed between `<` and `>` in text logs
 * and as a lowercase `"level"` string in JSON logs. The order is importance:
 * `Fatal` is the most important, `Debug` the least, so a configured threshold lets
 * through every record that compares `<=` to it.
 */
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /** The server cannot go on: a startup step failed, and the process exits. */
    Fatal,
    /** A request or a session failed; the server goes on. */
    Error,
    /** An optional operation failed and the server can continue serving requests. */
    Warning,
    /** A step of normal operation: startup, a client connecting or leaving. */
    Information,
    /** Detail for diagnosis: every query start and successful completion. */
    Debug,
}

impl Level {
    /** The title-case name used in text records: `Fatal`, `Error`, `Warning`, `Information`, `Debug`. */
    fn name(self) -> &'static str {
        match self {
            Self::Fatal => "Fatal",
            Self::Error => "Error",
            Self::Warning => "Warning",
            Self::Information => "Information",
            Self::Debug => "Debug",
        }
    }

    /** The canonical lowercase name used in JSON records and `<logger><level>`. */
    fn lowercase_name(self) -> &'static str {
        match self {
            Self::Fatal => "fatal",
            Self::Error => "error",
            Self::Warning => "warning",
            Self::Information => "information",
            Self::Debug => "debug",
        }
    }

    /** Numeric rank (`1..=5`) used by the lock-free [`MAX_ENABLED_RANK`] fast path (`0` = disabled). */
    const fn rank(self) -> u8 {
        match self {
            Self::Fatal => 1,
            Self::Error => 2,
            Self::Warning => 3,
            Self::Information => 4,
            Self::Debug => 5,
        }
    }

    /** Convert an optional level threshold into a numeric rank (`None` -> `0`). */
    const fn option_rank(level: Option<Self>) -> u8 {
        match level {
            None => 0,
            Some(level) => level.rank(),
        }
    }
}

/**
 * Highest numeric [`Level::rank`] accepted by either `stderr` or any configured log file.
 *
 * Defaults to `Debug` before [`init`] runs so early startup diagnostics always reach
 * `stderr`. Updated once by [`init`] with `Release` ordering so disabled levels skip
 * formatting and secret redaction via a single `Acquire` load.
 */
static MAX_ENABLED_RANK: AtomicU8 = AtomicU8::new(Level::Debug.rank());

/**
 * Return `true` when at least one active destination (`stderr` or a configured log file)
 * will accept a record at `level`.
 *
 * Callers on hot paths (such as per-query `Debug` logging) can check this before
 * allocating or pre-redacting arguments that would otherwise be discarded.
 */
#[inline]
pub fn is_enabled(level: Level) -> bool {
    level.rank() <= MAX_ENABLED_RANK.load(Ordering::Acquire)
}

/** Reusable per-thread scratch buffers so logging performs zero heap allocations once warmed. */
struct ThreadBuffers {
    /** Raw formatted message body prior to SQL secret redaction. */
    message: String,
    /** Final formatted record (text or JSON) ready for a single `write_all`. */
    line: String,
}

impl ThreadBuffers {
    fn new() -> Self {
        Self {
            message: String::with_capacity(KEPT_CAPACITY),
            line: String::with_capacity(KEPT_CAPACITY),
        }
    }

    fn reset(&mut self) {
        self.message.clear();
        self.message.shrink_to(KEPT_CAPACITY);
        self.line.clear();
        self.line.shrink_to(KEPT_CAPACITY);
    }
}

thread_local! {
    /** Scratch buffers reused across log records on this thread. */
    static BUFFERS: RefCell<ThreadBuffers> = RefCell::new(ThreadBuffers::new());
}

/** The capacity each thread-local buffer keeps between records. */
const KEPT_CAPACITY: usize = 4096;

/**
 * A source of log records: every record it writes carries its name.
 *
 * # Examples
 *
 * ```text
 * const TCP_SERVER: Logger = Logger::new("TCPServer");
 * TCP_SERVER.information(format_args!("(from {peer}) Client connected."));
 * // 2026.10.22 18:44:28.331955 [ 37071967 ] {} <Information> TCPServer: (from 127.0.0.1:64360) Client connected.
 *
 * const EXECUTE_QUERY: Logger = Logger::new("executeQuery");
 * EXECUTE_QUERY.write(Level::Debug, Some(&id), format_args!("(from {peer})\n{sql}"));
 * ```
 */
pub struct Logger {
    source: &'static str,
}

impl Logger {
    /** A logger whose records name `source`, such as `Application`. */
    pub const fn new(source: &'static str) -> Self {
        Self { source }
    }

    /** Return `true` if any active destination accepts `level`. */
    #[inline]
    pub fn is_enabled(&self, level: Level) -> bool {
        is_enabled(level)
    }

    /** Write `message` as a [`Level::Fatal`] record outside any query (see [`Logger::write`]). */
    pub fn fatal(&self, message: fmt::Arguments<'_>) {
        self.write(Level::Fatal, None, message);
    }

    /** Write `message` as a [`Level::Error`] record outside any query (see [`Logger::write`]). */
    pub fn error(&self, message: fmt::Arguments<'_>) {
        self.write(Level::Error, None, message);
    }

    /** Write `message` as a [`Level::Warning`] record outside any query (see [`Logger::write`]). */
    pub fn warning(&self, message: fmt::Arguments<'_>) {
        self.write(Level::Warning, None, message);
    }

    /** Write `message` as a [`Level::Information`] record outside any query (see [`Logger::write`]). */
    pub fn information(&self, message: fmt::Arguments<'_>) {
        self.write(Level::Information, None, message);
    }

    /**
     * Write one record with the current time and thread to the active destinations
     * that accept `level` (log files first, then `stderr`).
     *
     * When `level` is below both the console threshold and the file threshold, returns
     * immediately without reading the clock, formatting `message`, or running SQL
     * secret redaction. Otherwise, formats `message`, redacts SQL secrets before
     * encoding (so JSON escaping remains valid after redaction), renders the record
     * into this thread's reused buffer, and writes it with one `write_all` per
     * destination so records from different threads never interleave.
     *
     * # Parameters
     *
     * * `level` - how important the record is.
     * * `query` - the query the record is about, or `None`.
     * * `message` - the text of the record; may span multiple lines.
     */
    pub fn write(&self, level: Level, query: Option<&QueryId>, message: fmt::Arguments<'_>) {
        if !is_enabled(level) {
            return;
        }
        let runtime = current_runtime();
        let (format, write_console, has_files) = match runtime.as_ref() {
            Some(rt) => (
                rt.format,
                rt.accepts_console(level),
                rt.files_for(level).is_some(),
            ),
            None => (LogFormat::Text, true, false),
        };
        if !write_console && !has_files {
            return;
        }
        let now = SystemTime::now();
        let tid = thread_id();
        BUFFERS.with_borrow_mut(|buffers| {
            buffers.message.clear();
            // Writing to a `String` cannot fail.
            let _ = buffers.message.write_fmt(message);
            let redacted = coordinator_sql::redact_sql_secrets(&buffers.message);
            buffers.line.clear();
            format_record_with(
                &mut buffers.line,
                format,
                now,
                tid,
                level,
                query,
                self.source,
                redacted.as_ref(),
            );
            let bytes = buffers.line.as_bytes();
            if let Some(files) = runtime.as_ref().and_then(|rt| rt.files_for(level)) {
                files.write(level, bytes);
            }
            if write_console {
                let _ = io::stderr().lock().write_all(bytes);
            }
            buffers.reset();
        });
    }
}

/**
 * Append `value` as a quoted JSON string to `out`, escaping `"`, `\`, and every ASCII
 * control byte (`0x00..=0x1f`) while preserving valid UTF-8.
 *
 * Scans raw bytes and copies unescaped spans in bulk so plain ASCII/UTF-8 text is
 * copied with a single slice append instead of per-character branching.
 */
pub(crate) fn write_json_str(out: &mut String, value: &str) {
    out.push('"');
    let bytes = value.as_bytes();
    let mut start = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        let escaped = match byte {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            b'\n' => Some("\\n"),
            b'\r' => Some("\\r"),
            b'\t' => Some("\\t"),
            0x08 => Some("\\b"),
            0x0c => Some("\\f"),
            0x00..=0x1f => None,
            _ => continue,
        };
        if start < index {
            out.push_str(&value[start..index]);
        }
        if let Some(sequence) = escaped {
            out.push_str(sequence);
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(out, "\\u{byte:04x}");
        }
        start = index + 1;
    }
    if start < value.len() {
        out.push_str(&value[start..]);
    }
    out.push('"');
}

/**
 * Format one standalone log record (with SQL secret redaction applied) in `format`.
 *
 * Used by auxiliary processes (such as the background watchdog supervisor) so their
 * entries match the server's configured `<logger><format>`.
 */
#[cfg(unix)]
pub(crate) fn format_standalone_record(
    format: LogFormat,
    level: Level,
    source: &str,
    message: &str,
) -> String {
    let redacted = coordinator_sql::redact_sql_secrets(message);
    let mut out = String::with_capacity(redacted.len() + 128);
    format_record_with(
        &mut out,
        format,
        SystemTime::now(),
        thread_id(),
        level,
        None,
        source,
        redacted.as_ref(),
    );
    out
}

/**
 * Format one already-redacted record into `out` according to `format`.
 *
 * In `LogFormat::Json` mode uses pure-Rust UTC calendar conversion (`utc_time`),
 * avoiding `localtime_r` time-zone locks on multi-threaded workloads.
 */
#[allow(clippy::too_many_arguments)]
fn format_record_with(
    out: &mut String,
    format: LogFormat,
    now: SystemTime,
    thread: u64,
    level: Level,
    query: Option<&QueryId>,
    source: &str,
    message: &str,
) {
    match format {
        LogFormat::Text => {
            let time = local_time(now);
            format_text_record(out, &time, thread, level, query, source, message);
        }
        LogFormat::Json => {
            let (time, timestamp_ns) = utc_time(now);
            format_json_record(
                out,
                &time,
                timestamp_ns,
                thread,
                level,
                query,
                source,
                message,
            );
        }
    }
}

/**
 * Append one text-format record, with its trailing newline, to `out`.
 *
 * # Parameters
 *
 * * `time` - when the record was written, in local time.
 * * `thread` - the id of the writing thread.
 * * `query` - the query id between the braces, or `None` for empty braces.
 * * `level`, `source`, `message` - the rest of the record (see the module
 *   documentation).
 *
 * # Examples
 *
 * ```text
 * format_text_record(&mut line, &time, 37071306, Level::Information, None, "Application", "Ready for connections.");
 * // line: "2026.10.22 18:44:22.772922 [ 37071306 ] {} <Information> Application: Ready for connections.\n"
 * ```
 */
fn format_text_record(
    out: &mut String,
    time: &LocalTime,
    thread: u64,
    level: Level,
    query: Option<&QueryId>,
    source: &str,
    message: &str,
) {
    let LocalTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
        microsecond,
    } = *time;
    // Writing to a `String` cannot fail.
    let _ = write!(
        out,
        "{year:04}.{month:02}.{day:02} {hour:02}:{minute:02}:{second:02}.{microsecond:06} [ {thread} ] {{"
    );
    if let Some(query) = query {
        let _ = write!(out, "{query}");
    }
    let _ = writeln!(out, "}} <{}> {source}: {message}", level.name());
}

/**
 * Append one single-line JSON Lines record, terminated by `\n`, to `out`.
 *
 * Fields emitted: `timestamp` (RFC 3339 UTC with microseconds), `timestamp_ns`
 * (Unix nanoseconds, matching `<security><audit_log>`), `level` (lowercase),
 * `source`, `thread_id`, optional `query_id`, and `message`.
 */
#[allow(clippy::too_many_arguments)]
fn format_json_record(
    out: &mut String,
    time: &LocalTime,
    timestamp_ns: u128,
    thread: u64,
    level: Level,
    query: Option<&QueryId>,
    source: &str,
    message: &str,
) {
    let LocalTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
        microsecond,
    } = *time;
    // Writing to a `String` cannot fail.
    let _ = write!(
        out,
        "{{\"timestamp\":\"{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{microsecond:06}Z\",\
         \"timestamp_ns\":{timestamp_ns},\"level\":\"{}\",\"source\":",
        level.lowercase_name()
    );
    write_json_str(out, source);
    let _ = write!(out, ",\"thread_id\":{thread}");
    if let Some(query) = query {
        let _ = write!(out, ",\"query_id\":\"{query}\"");
    }
    out.push_str(",\"message\":");
    write_json_str(out, message);
    out.push_str("}\n");
}

/** Active logging configuration swapped atomically by [`init`] and [`apply`]. */
static RUNTIME: RwLock<Option<Arc<LogRuntime>>> = RwLock::new(None);

/** Clone a reference to the active [`LogRuntime`], if initialized. */
fn current_runtime() -> Option<Arc<LogRuntime>> {
    RUNTIME
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/** Staged, fully validated logging runtime ready to be swapped in atomically by [`apply`]. */
pub(crate) struct StagedLogRuntime {
    runtime: Arc<LogRuntime>,
    max_rank: u8,
}

/** Immutable logging dispatch state installed by [`init`] or hot-reloaded by [`apply`]. */
struct LogRuntime {
    /** Encoding for both `stderr` and log files. */
    format: LogFormat,
    /** Least important level written to `stderr`, or `None` when console logging is disabled. */
    console_level: Option<Level>,
    /** Configured rotating log files, when `<level>` is not `none` and a file path is set. */
    files: Option<Files>,
}

impl LogRuntime {
    #[inline]
    fn accepts_console(&self, level: Level) -> bool {
        self.console_level.is_some_and(|limit| level <= limit)
    }

    #[inline]
    fn files_for(&self, level: Level) -> Option<&Files> {
        self.files.as_ref().filter(|files| level <= files.level)
    }
}

/**
 * The log files of `<logger>` and the level they take.
 *
 * Each file has its own lock, and a record never holds both, so a slow error log
 * does not delay records that only go to the general log.
 */
struct Files {
    /** The least important level written to the files. */
    level: Level,
    /** `<log>`: every record at or above `level`. */
    log: Option<Mutex<Destination>>,
    /** `<errorlog>`: the `Error` and `Fatal` records at or above `level`. */
    errorlog: Option<Mutex<Destination>>,
}

impl Files {
    /** Write the formatted `record` of `level` to the files that take it. */
    fn write(&self, level: Level, record: &[u8]) {
        if level > self.level {
            return;
        }
        if let Some(log) = &self.log {
            lock(log).write(record);
        }
        if level <= Level::Error
            && let Some(errorlog) = &self.errorlog
        {
            lock(errorlog).write(record);
        }
    }
}

/**
 * Configure server log formatting, console filtering, and rotating log files from
 * `config`.
 *
 * Always installs `<format>` and `<console_level>` (inheriting `<level>` when
 * omitted), even when no log files are configured or `<level>` is `none`. When
 * `<level>` is not `none` and `<log>` or `<errorlog>` is named, parent directories
 * are created, archives numbered above `<count>` are deleted, and each file is
 * opened for appending. Only the first successful call takes effect; the server
 * makes it once before its first record.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` - `log` and `errorlog` are the same file, or one is a
 *   numbered archive of the other (`a.log` and `a.log.3`): the rotation of one
 *   would rename or delete the other. Both paths are compared after their
 *   directories are resolved, so symbolic links do not hide a clash.
 * * `IO_ERROR` `cannot open log <path>: ...` - a directory cannot be created, an
 *   archive cannot be deleted, or the file cannot be opened.
 *
 * # Examples
 *
 * ```text
 * log::init(&config.logger)?;
 * APPLICATION.information(format_args!("Ready for connections."));
 * // respects <level>, <console_level>, and <format> across stderr and files
 * ```
 */
/**
 * Validate `config` and open any configured rotating log files into a [`StagedLogRuntime`]
 * without modifying the currently active global logger.
 *
 * Call [`apply`] once every other staged reload artifact has succeeded so failed reloads
 * leave the live logger completely untouched. Reopening the same path works cleanly with
 * external `logrotate` workflows.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` when `<log>` and `<errorlog>` collide or overlap archives.
 * * `IO_ERROR` when parent directories cannot be created, archives cannot be pruned, or
 *   a log file cannot be opened.
 */
pub(crate) fn prepare(config: &LoggerConfig) -> CliResult<StagedLogRuntime> {
    let files = if let Some(level) = config.level {
        let log = config.log.as_deref().map(resolve).transpose()?;
        let errorlog = config.errorlog.as_deref().map(resolve).transpose()?;
        if let (Some(log), Some(errorlog)) = (&log, &errorlog) {
            check_path_clash("<log>", log, "<errorlog>", errorlog)?;
        }
        let open =
            |path: PathBuf| Destination::open(path, config.size, config.count).map(Mutex::new);
        let opened = Files {
            level,
            log: log.map(open).transpose()?,
            errorlog: errorlog.map(open).transpose()?,
        };
        (opened.log.is_some() || opened.errorlog.is_some()).then_some(opened)
    } else {
        None
    };

    let console_level = config.effective_console_level();
    let max_rank =
        Level::option_rank(console_level).max(files.as_ref().map_or(0, |f| f.level.rank()));
    Ok(StagedLogRuntime {
        runtime: Arc::new(LogRuntime {
            format: config.format,
            console_level,
            files,
        }),
        max_rank,
    })
}

/**
 * Atomically activate a previously staged [`StagedLogRuntime`] and update the lock-free
 * [`MAX_ENABLED_RANK`] fast-path threshold.
 */
pub(crate) fn apply(staged: StagedLogRuntime) {
    *RUNTIME.write().unwrap_or_else(PoisonError::into_inner) = Some(staged.runtime);
    MAX_ENABLED_RANK.store(staged.max_rank, Ordering::Release);
}

pub fn init(config: &LoggerConfig) -> CliResult<()> {
    let staged = prepare(config)?;
    apply(staged);
    Ok(())
}

/**
 * Reject two configured rotating log files when they resolve to the same path
 * or when either is a numbered archive (`.N`) of the other.
 *
 * # Errors
 *
 * `CONFIGURATION_ERROR` when the paths overlap.
 */
pub(crate) fn check_path_clash(
    first_label: &str,
    first: &Path,
    second_label: &str,
    second: &Path,
) -> CliResult<()> {
    if is_same_or_archive(first, second) || is_same_or_archive(second, first) {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!(
                "{first_label} {} and {second_label} {} must be different files, \
                 and neither may be a numbered archive of the other",
                first.display(),
                second.display()
            ),
        ));
    }
    Ok(())
}

/**
 * Create the parent directories of the log file `path` and return the path with
 * its directory resolved (symbolic links and `..` removed); the file itself may not
 * exist yet.
 *
 * # Errors
 *
 * `IO_ERROR` `cannot open log <path>: ...`.
 */
fn resolve(path: &Path) -> CliResult<PathBuf> {
    resolve_path(path, "log")
}

/**
 * Create the parent directories of `path` and return the path with its directory
 * canonicalized so symbolic links and `..` do not hide clashes with other rotating
 * log files.
 *
 * # Errors
 *
 * * `CONFIGURATION_ERROR` when `path` does not name a file.
 * * `IO_ERROR` `cannot open <kind> <path>: ...` when the parent directory cannot
 *   be created or canonicalized.
 */
pub(crate) fn resolve_path(path: &Path, kind: &str) -> CliResult<PathBuf> {
    let cannot_open = |error: io::Error| {
        Error::from(error).with_context(format!("cannot open {kind} {}", path.display()))
    };
    let Some(name) = path.file_name() else {
        return Err(Error::new(
            ErrorCode::ConfigurationError,
            format!("{} does not name a file", path.display()),
        ));
    };
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    fs::create_dir_all(directory).map_err(cannot_open)?;
    Ok(fs::canonicalize(directory).map_err(cannot_open)?.join(name))
}

/** `true` when `other` is `path` itself or one of its archives `<path>.N`. */
pub(crate) fn is_same_or_archive(path: &Path, other: &Path) -> bool {
    path == other
        || (path.parent() == other.parent()
            && path
                .file_name()
                .zip(other.file_name())
                .is_some_and(|(base, name)| archive_number(base, name).is_some()))
}

/**
 * The digits `N` when the file name `name` is the archive `<base>.N`: one or more
 * ASCII digits without a leading zero, as [`Destination`] names its archives.
 * Other names, such as `a.log.01` or `a.log.old`, are not archives and are never
 * touched.
 */
fn archive_number<'a>(base: &OsStr, name: &'a OsStr) -> Option<&'a [u8]> {
    let digits = name
        .as_encoded_bytes()
        .strip_prefix(base.as_encoded_bytes())?
        .strip_prefix(b".")?;
    let canonical = digits
        .first()
        .is_some_and(|first| (b'1'..=b'9').contains(first))
        && digits.iter().all(u8::is_ascii_digit);
    canonical.then_some(digits)
}

/**
 * One log file and its rotation.
 *
 * Before a record is written, the file rotates if it is not empty and the record
 * would take it past `limit`: `<path>.count` is deleted, every archive `.N` is
 * renamed to `.N+1`, the file becomes `.1` (the newest archive), and a new empty
 * file takes its place. With a count of 0 the file is emptied instead. A record is
 * never split, so a record longer than `limit` fills a file of its own.
 *
 * The length is tracked here instead of asked of the file system, and the archives
 * present are counted once, when the file is opened, so a rotation renames only the
 * archives that exist: a huge `count` costs nothing.
 */
pub(crate) struct Destination {
    path: PathBuf,
    file: File,
    /** The bytes in the file. */
    len: u64,
    /** Maximum bytes a file takes before it rotates. */
    limit: u64,
    /** Maximum numbered archives kept (`.1` is newest); 0 truncates in place. */
    count: usize,
    /** The highest archive number present, at most `count`. */
    archives: usize,
    /** Log source name reported on console error records (for example `Logger` or `AuditLog`). */
    source: &'static str,
    /** Human-readable file kind used in I/O error messages (for example `log` or `audit log`). */
    kind: &'static str,
    /**
     * `true` once a failure was reported, until the next successful write: a full
     * disk is reported once, not once per record.
     */
    failing: bool,
    /**
     * `true` when `rotate` moved `path` to `.1` but opening the new `path` failed, so
     * `file` still points at `.1` and must be reopened before writing again.
     */
    needs_reopen: bool,
}

/** The source of the records about the log files themselves. */
const LOGGER: Logger = Logger::new("Logger");

impl Destination {
    /**
     * Delete the archives of `path` numbered above `count`, then open `path` for
     * appending, creating it if needed.
     *
     * # Errors
     *
     * `IO_ERROR` `cannot open log <path>: ...`.
     */
    fn open(path: PathBuf, limit: u64, count: usize) -> CliResult<Self> {
        Self::open_with_label(path, limit, count, LOGGER.source, "log")
    }

    /**
     * Delete archives of `path` numbered above `count`, then open `path` for
     * appending with custom diagnostic `source` and `kind` labels.
     *
     * # Errors
     *
     * `IO_ERROR` `cannot open <kind> <path>: ...`.
     */
    pub(crate) fn open_with_label(
        path: PathBuf,
        limit: u64,
        count: usize,
        source: &'static str,
        kind: &'static str,
    ) -> CliResult<Self> {
        let cannot_open = |error: io::Error| {
            Error::from(error).with_context(format!("cannot open {kind} {}", path.display()))
        };
        let archives = prune_archives(&path, count).map_err(cannot_open)?;
        let file = File::options()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(cannot_open)?;
        let len = file.metadata().map_err(cannot_open)?.len();
        Ok(Self {
            path,
            file,
            len,
            limit,
            count,
            archives,
            source,
            kind,
            failing: false,
            needs_reopen: false,
        })
    }

    /**
     * Append the formatted `record`, rotating first if it does not fit (see
     * [`Destination`]).
     *
     * Failures do not stop the server; the record still reaches the console. A
     * failed rotation keeps writing to the current file and is retried after another
     * `limit` bytes, not before every record. The first failure after a success is
     * reported on the console only, as an `Error` record of `self.source`.
     */
    pub(crate) fn write(&mut self, record: &[u8]) {
        if self.needs_reopen {
            match File::options().create(true).append(true).open(&self.path) {
                Ok(file) => {
                    self.file = file;
                    self.len = self.file.metadata().map(|m| m.len()).unwrap_or(0);
                    self.needs_reopen = false;
                }
                Err(error) => {
                    self.report("cannot reopen", &error);
                    return;
                }
            }
        }
        let len = record.len() as u64;
        if self.len > 0 && self.len.saturating_add(len) > self.limit {
            if let Err(error) = self.rotate() {
                self.report("cannot rotate", &error);
                if self.needs_reopen {
                    return;
                }
            }
            self.len = 0;
        }
        match self.file.write_all(record) {
            Ok(()) => {
                self.len = self.len.saturating_add(len);
                self.failing = false;
            }
            Err(error) => self.report("cannot write", &error),
        }
    }

    /** Move the file to `.1`, shifting the older archives, or empty it when `count` is 0. */
    fn rotate(&mut self) -> io::Result<()> {
        if self.count == 0 {
            // The file is open for appending, so the next write lands at the new end.
            return self.file.set_len(0);
        }
        if self.archives == self.count {
            remove_if_present(&self.archive(self.count))?;
            self.archives -= 1;
        }
        for number in (1..=self.archives).rev() {
            rename_if_present(&self.archive(number), &self.archive(number + 1))?;
        }
        fs::rename(&self.path, self.archive(1))?;
        self.archives += 1;
        self.needs_reopen = true;
        self.file = File::options().create(true).append(true).open(&self.path)?;
        self.needs_reopen = false;
        Ok(())
    }

    /** The path of archive `number`: `<path>.<number>`. */
    fn archive(&self, number: usize) -> PathBuf {
        let mut path = self.path.clone().into_os_string();
        path.push(format!(".{number}"));
        path.into()
    }

    /**
     * Report `error` on the console unless a failure is already reported. The
     * record is formatted into its own buffer using the active [`LogFormat`] and
     * skips the files: this runs inside [`Logger::write`], which holds the thread's
     * buffer, and the files are what failed.
     */
    fn report(&mut self, what: &str, error: &io::Error) {
        if std::mem::replace(&mut self.failing, true) {
            return;
        }
        let format = current_runtime().map_or(LogFormat::Text, |r| r.format);
        let error = Error::new(
            ErrorCode::IoError,
            format!("{what} {} {}: {error}", self.kind, self.path.display()),
        );
        let mut line = String::with_capacity(256);
        format_record_with(
            &mut line,
            format,
            SystemTime::now(),
            thread_id(),
            Level::Error,
            None,
            self.source,
            &error.to_string(),
        );
        let _ = io::stderr().lock().write_all(line.as_bytes());
    }
}

/**
 * Delete the archives of `path` numbered above `count` and return the highest
 * number left, 0 when there is none.
 */
fn prune_archives(path: &Path, count: usize) -> io::Result<usize> {
    let (Some(directory), Some(base)) = (path.parent(), path.file_name()) else {
        return Ok(0);
    };
    let mut highest = 0;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(digits) = archive_number(base, &name) else {
            continue;
        };
        // The digits are ASCII; a number too large for `usize` is above any count.
        match std::str::from_utf8(digits)
            .ok()
            .and_then(|digits| digits.parse::<usize>().ok())
        {
            Some(number) if number <= count => highest = highest.max(number),
            _ => fs::remove_file(entry.path())?,
        }
    }
    Ok(highest)
}

/** Delete `path`; a file that is already gone is fine (an operator may delete archives). */
fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/** Rename `from` to `to`; a missing `from` (a gap in the archives) is skipped. */
fn rename_if_present(from: &Path, to: &Path) -> io::Result<()> {
    match fs::rename(from, to) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/**
 * Take a file's lock. A poisoned lock is taken anyway: the destination stays
 * consistent between writes, and losing the log over one panicked thread would be
 * worse.
 */
fn lock(destination: &Mutex<Destination>) -> MutexGuard<'_, Destination> {
    destination.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicU64, Ordering};

    /** A fresh, empty directory under the system temporary directory. */
    fn temp_directory() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "coordinator_log_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir(&directory).unwrap();
        directory
    }

    /** The contents of `path`, or `None` when it does not exist. */
    fn read(path: &Path) -> Option<String> {
        fs::read_to_string(path).ok()
    }

    /** `<directory>/<name>` */
    fn at(directory: &Path, name: &str) -> PathBuf {
        directory.join(name)
    }

    #[test]
    fn records_use_the_reference_line_format() {
        let time = LocalTime {
            year: 2026,
            month: 1,
            day: 2,
            hour: 3,
            minute: 4,
            second: 5,
            microsecond: 6,
        };
        let mut line = String::new();
        let peer = "127.0.0.1:64360";
        format_text_record(
            &mut line,
            &time,
            37071967,
            Level::Information,
            None,
            "TCPServer",
            &format!("(from {peer}) Client connected."),
        );
        assert_eq!(
            line,
            "2026.01.02 03:04:05.000006 [ 37071967 ] {} <Information> TCPServer: \
             (from 127.0.0.1:64360) Client connected.\n"
        );

        // A query record: the id between the braces, the SQL on its own lines.
        let id = QueryId::from_bits(0x78cd_5982_ba08_4b81_b973_d68d_eb49_1850);
        line.clear();
        format_text_record(
            &mut line,
            &time,
            22031840,
            Level::Debug,
            Some(&id),
            "executeQuery",
            &format!("(from {peer})\nSELECT 1\nFROM t"),
        );
        assert_eq!(
            line,
            "2026.01.02 03:04:05.000006 [ 22031840 ] {78cd5982-ba08-4b81-b973-d68deb491850} <Debug> executeQuery: \
             (from 127.0.0.1:64360)\nSELECT 1\nFROM t\n"
        );
    }

    #[test]
    fn json_records_are_valid_single_line_json_with_expected_fields() {
        let time = LocalTime {
            year: 2026,
            month: 1,
            day: 2,
            hour: 3,
            minute: 4,
            second: 5,
            microsecond: 6,
        };
        let timestamp_ns = 1_767_323_045_000_006_000u128;

        // Without query_id: field is omitted rather than null.
        let mut line = String::new();
        format_json_record(
            &mut line,
            &time,
            timestamp_ns,
            37071967,
            Level::Information,
            None,
            "TCPServer",
            "(from 127.0.0.1:64360) Client connected.",
        );
        assert!(line.ends_with('\n'));
        assert_eq!(line.lines().count(), 1, "{line}");
        let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["timestamp"], "2026-01-02T03:04:05.000006Z");
        assert_eq!(parsed["timestamp_ns"], timestamp_ns as u64);
        assert_eq!(parsed["level"], "information");
        assert_eq!(parsed["source"], "TCPServer");
        assert_eq!(parsed["thread_id"], 37071967);
        assert!(parsed.get("query_id").is_none());
        assert_eq!(
            parsed["message"],
            "(from 127.0.0.1:64360) Client connected."
        );

        // With query_id, multiline SQL, quotes, backslashes, and UTF-8.
        let id = QueryId::from_bits(0x78cd_5982_ba08_4b81_b973_d68d_eb49_1850);
        line.clear();
        let message = "(from 127.0.0.1:64360)\nSELECT \"a\\b\", 'привет'\nFROM t";
        format_json_record(
            &mut line,
            &time,
            timestamp_ns,
            22031840,
            Level::Debug,
            Some(&id),
            "executeQuery",
            message,
        );
        assert_eq!(
            line.lines().count(),
            1,
            "multiline SQL must stay one JSON line: {line}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["level"], "debug");
        assert_eq!(parsed["query_id"], "78cd5982-ba08-4b81-b973-d68deb491850");
        assert_eq!(parsed["message"], message);
    }

    #[test]
    fn write_json_str_escapes_control_characters_and_preserves_utf8() {
        let mut raw = String::from("a\"b\\c\nd\re\tf\u{0008}g\u{000c}h");
        for code in 0u8..=0x1f {
            raw.push(code as char);
        }
        raw.push_str("—тест🚀");
        let mut encoded = String::new();
        write_json_str(&mut encoded, &raw);
        let decoded: String = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, raw);
    }

    #[test]
    fn standalone_json_record_redacts_sql_secrets_before_escaping() {
        #[cfg(unix)]
        {
            let line = format_standalone_record(
                LogFormat::Json,
                Level::Warning,
                "Supervisor",
                "CREATE USER alice WITH PASSWORD 'super\"secret'\nnext line",
            );
            assert_eq!(line.lines().count(), 1, "{line}");
            let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(parsed["level"], "warning");
            assert_eq!(parsed["source"], "Supervisor");
            let msg = parsed["message"].as_str().unwrap();
            assert!(!msg.contains("super\"secret"), "{msg}");
            assert!(msg.contains("PASSWORD '***'"), "{msg}");
            assert!(msg.contains('\n'), "{msg}");
        }
    }

    #[test]
    fn log_runtime_filters_console_and_files_independently() {
        let all = [
            Level::Fatal,
            Level::Error,
            Level::Warning,
            Level::Information,
            Level::Debug,
        ];
        // Console inherits level when console_level is None.
        let cfg = LoggerConfig {
            level: Some(Level::Information),
            ..LoggerConfig::default()
        };
        assert_eq!(cfg.effective_console_level(), Some(Level::Information));

        // Explicit console_level overrides file level in both directions.
        let quiet_console = LoggerConfig {
            level: Some(Level::Debug),
            console_level: Some(Some(Level::Warning)),
            ..LoggerConfig::default()
        };
        let runtime = LogRuntime {
            format: LogFormat::Json,
            console_level: quiet_console.effective_console_level(),
            files: Some(Files {
                level: Level::Debug,
                log: None,
                errorlog: None,
            }),
        };
        for level in all {
            assert_eq!(
                runtime.accepts_console(level),
                level <= Level::Warning,
                "{level:?}"
            );
            assert!(runtime.files_for(level).is_some(), "{level:?}");
        }

        // Silenced console (`none`) rejects every level on stderr.
        let muted = LogRuntime {
            format: LogFormat::Text,
            console_level: None,
            files: None,
        };
        for level in all {
            assert!(!muted.accepts_console(level), "{level:?}");
            assert!(muted.files_for(level).is_none(), "{level:?}");
        }
    }

    #[test]
    fn query_ids_are_random_version_4_uuids() {
        let mut seen = HashSet::new();
        for _ in 0..10_000 {
            let text = QueryId::random().to_string();
            let bytes = text.as_bytes();
            assert_eq!(bytes.len(), 36, "{text}");
            for (index, &byte) in bytes.iter().enumerate() {
                if [8, 13, 18, 23].contains(&index) {
                    assert_eq!(byte, b'-', "{text}");
                } else {
                    assert!(
                        byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
                        "{text}"
                    );
                }
            }
            assert_eq!(bytes[14], b'4', "{text}: version");
            assert!(b"89ab".contains(&bytes[19]), "{text}: variant");
            assert!(seen.insert(text));
        }
        // Each thread has its own generator, seeded apart.
        let other = std::thread::spawn(QueryId::random).join().unwrap();
        assert!(!seen.contains(&other.to_string()));
    }

    #[test]
    fn levels_order_by_importance() {
        assert!(Level::Fatal < Level::Error && Level::Error < Level::Warning);
        assert!(Level::Warning < Level::Information && Level::Information < Level::Debug);
    }

    #[test]
    fn files_take_the_records_their_level_allows() {
        let all = [
            Level::Fatal,
            Level::Error,
            Level::Warning,
            Level::Information,
            Level::Debug,
        ];
        for configured in all {
            let directory = temp_directory();
            let open = |name| {
                Some(Mutex::new(
                    Destination::open(at(&directory, name), u64::MAX, 1).unwrap(),
                ))
            };
            let files = Files {
                level: configured,
                log: open("all.log"),
                errorlog: open("errors.log"),
            };
            for level in all {
                files.write(level, format!("{}\n", level.name()).as_bytes());
            }
            let expected = |filter: &dyn Fn(Level) -> bool| {
                let kept = all.iter().filter(|&&level| filter(level));
                kept.map(|level| format!("{}\n", level.name()))
                    .collect::<String>()
            };
            assert_eq!(
                read(&at(&directory, "all.log")).unwrap(),
                expected(&|level| level <= configured)
            );
            assert_eq!(
                read(&at(&directory, "errors.log")).unwrap(),
                expected(&|level| level <= configured && level <= Level::Error),
                "{configured:?}"
            );
            fs::remove_dir_all(&directory).unwrap();
        }
    }

    #[test]
    fn rotation_keeps_count_archives_newest_first() {
        let directory = temp_directory();
        let path = at(&directory, "a.log");
        let mut destination = Destination::open(path.clone(), 10, 2).unwrap();
        for record in ["one 1\n", "two 2\n", "three\n", "four\n"] {
            destination.write(record.as_bytes());
        }
        // Two records of 6 bytes exceed 10, so each record rotated the one before.
        assert_eq!(read(&path).unwrap(), "four\n");
        assert_eq!(read(&at(&directory, "a.log.1")).unwrap(), "three\n");
        assert_eq!(read(&at(&directory, "a.log.2")).unwrap(), "two 2\n");
        assert_eq!(read(&at(&directory, "a.log.3")), None);
        // Records that fit share a file.
        destination.write(b"5\n");
        assert_eq!(read(&path).unwrap(), "four\n5\n");
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn a_record_is_never_split() {
        let directory = temp_directory();
        let path = at(&directory, "a.log");
        let long = "x".repeat(25) + "\n";
        let mut destination = Destination::open(path.clone(), 10, 3).unwrap();
        // Into an empty file the long record goes at once, past the limit.
        destination.write(long.as_bytes());
        assert_eq!(read(&path).unwrap(), long);
        destination.write(b"ab\n");
        assert_eq!(read(&path).unwrap(), "ab\n");
        destination.write(long.as_bytes());
        assert_eq!(read(&path).unwrap(), long);
        assert_eq!(read(&at(&directory, "a.log.1")).unwrap(), "ab\n");
        assert_eq!(read(&at(&directory, "a.log.2")).unwrap(), long);
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn a_count_of_zero_empties_the_file() {
        let directory = temp_directory();
        let path = at(&directory, "a.log");
        let mut destination = Destination::open(path.clone(), 10, 0).unwrap();
        for record in ["one 1\n", "two 2\n", "three\n"] {
            destination.write(record.as_bytes());
        }
        assert_eq!(read(&path).unwrap(), "three\n");
        assert_eq!(
            fs::read_dir(&directory).unwrap().count(),
            1,
            "an archive was kept"
        );
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn opening_continues_the_file_and_drops_archives_above_the_count() {
        let directory = temp_directory();
        let path = at(&directory, "a.log");
        fs::write(&path, "old 1\n").unwrap();
        for name in [
            "a.log.1",
            "a.log.2",
            "a.log.3",
            "a.log.4",
            "a.log.12",
            "a.log.99999999999999999999999",
        ] {
            fs::write(at(&directory, name), name).unwrap();
        }
        // Not archives: kept whatever the count.
        for name in ["a.log.01", "a.log.0", "a.log.old", "a.log.1.gz", "b.log.9"] {
            fs::write(at(&directory, name), name).unwrap();
        }
        let mut destination = Destination::open(path.clone(), 10, 2).unwrap();
        let mut names: Vec<String> = fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(
            names,
            [
                "a.log",
                "a.log.0",
                "a.log.01",
                "a.log.1",
                "a.log.1.gz",
                "a.log.2",
                "a.log.old",
                "b.log.9"
            ]
        );

        // The file is continued: its 6 bytes count toward the limit.
        destination.write(b"new 1\n");
        assert_eq!(read(&path).unwrap(), "new 1\n");
        assert_eq!(read(&at(&directory, "a.log.1")).unwrap(), "old 1\n");
        assert_eq!(read(&at(&directory, "a.log.2")).unwrap(), "a.log.1");
        assert_eq!(read(&at(&directory, "a.log.3")), None);
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn gaps_in_the_archives_are_skipped() {
        let directory = temp_directory();
        let path = at(&directory, "a.log");
        fs::write(&path, "current\n").unwrap();
        fs::write(at(&directory, "a.log.3"), "third").unwrap();
        let mut destination = Destination::open(path.clone(), 10, 5).unwrap();
        destination.write(b"next\n");
        assert_eq!(read(&at(&directory, "a.log.1")).unwrap(), "current\n");
        assert_eq!(read(&at(&directory, "a.log.2")), None);
        assert_eq!(read(&at(&directory, "a.log.4")).unwrap(), "third");
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn a_file_clashes_with_itself_and_its_archives() {
        let clash = |a: &str, b: &str| is_same_or_archive(Path::new(a), Path::new(b));
        assert!(clash("/l/a.log", "/l/a.log"));
        assert!(clash("/l/a.log", "/l/a.log.1"));
        assert!(clash("/l/a.log", "/l/a.log.17"));
        assert!(
            !clash("/l/a.log.1", "/l/a.log"),
            "the caller checks both ways"
        );
        assert!(!clash("/l/a.log", "/l/a.log.01"));
        assert!(!clash("/l/a.log", "/l/a.log.x"));
        assert!(!clash("/l/a.log", "/l/b.log.1"));
        assert!(!clash("/l/a.log", "/m/a.log.1"));
    }

    #[test]
    fn init_refuses_clashing_files_after_resolving_links() {
        let directory = temp_directory();
        let config = LoggerConfig {
            log: Some(at(&directory, "a.log")),
            // The same directory, reached through `sub/..`.
            errorlog: Some(directory.join("sub").join("..").join("a.log.2")),
            ..LoggerConfig::default()
        };
        let error = init(&config).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
        assert!(
            error.message().contains(" must be different files"),
            "{error}"
        );
        assert!(
            RUNTIME
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .is_none()
        );
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn prepare_stages_reopened_files_and_format_without_mutating_global_runtime() {
        let directory = temp_directory();
        let log_path = at(&directory, "reopen.log");
        let cfg1 = LoggerConfig {
            level: Some(Level::Information),
            console_level: Some(Some(Level::Warning)),
            format: LogFormat::Text,
            log: Some(log_path.clone()),
            errorlog: None,
            size: 1024,
            count: 2,
        };
        let staged1 = prepare(&cfg1).unwrap();
        assert_eq!(staged1.runtime.format, LogFormat::Text);
        assert_eq!(staged1.runtime.console_level, Some(Level::Warning));
        assert_eq!(staged1.max_rank, Level::Information.rank());
        staged1
            .runtime
            .files
            .as_ref()
            .unwrap()
            .write(Level::Information, b"before-rotate\n");

        // Simulate external logrotate moving the active file out of the way.
        let rotated = at(&directory, "reopen.log.moved");
        fs::rename(&log_path, &rotated).unwrap();

        let cfg2 = LoggerConfig {
            level: Some(Level::Debug),
            console_level: Some(Some(Level::Error)),
            format: LogFormat::Json,
            log: Some(log_path.clone()),
            errorlog: None,
            size: 2048,
            count: 3,
        };
        let staged2 = prepare(&cfg2).unwrap();
        assert_eq!(staged2.runtime.format, LogFormat::Json);
        assert_eq!(staged2.runtime.console_level, Some(Level::Error));
        assert_eq!(staged2.max_rank, Level::Debug.rank());
        staged2
            .runtime
            .files
            .as_ref()
            .unwrap()
            .write(Level::Information, b"after-rotate\n");

        assert_eq!(read(&rotated).unwrap(), "before-rotate\n");
        assert_eq!(read(&log_path).unwrap(), "after-rotate\n");
        fs::remove_dir_all(&directory).unwrap();
    }
}
