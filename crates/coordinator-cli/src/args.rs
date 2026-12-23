/*! Command-line arguments for the server, interactive client, and batch queries. */

use crate::config::{DEFAULT_HOST, DEFAULT_HTTP_PORT};
use crate::connection_string::{ConnectionString, DEFAULT_PORT};
use crate::ping::{DEFAULT_PING_TIMEOUT_SECS, validate_ping_url};
use coordinator::{Error, ErrorCode};
use std::borrow::Cow;
use std::ffi::OsString;
use std::path::PathBuf;

pub const HELP: &str = "Usage:
  coordinator-db init [--path DIRECTORY] [--force]
  coordinator-db serve [--addr HOST:PORT] [--path PATH] [--config PATH]
  coordinator-db start [--addr HOST:PORT] [--path PATH] [--config PATH] [--timeout SECONDS]
                       [--no-watchdog | --watchdog-interval SECONDS --watchdog-failures COUNT]
  coordinator-db stop [--path PATH] [--config PATH] [--timeout SECONDS] [--force]
  coordinator-db status [--path PATH] [--config PATH]
  coordinator-db ping [--url URL | --addr HOST:PORT [--tcp] | --config PATH [--tcp]] [--timeout SECONDS]
  coordinator-db backup [--path PATH] [--config PATH] --to DIRECTORY
                        [--remote-prefix PREFIX] [--remote-connection NAME]
                        [--base-backup DIRECTORY]
  coordinator-db restore --from DIRECTORY [--path PATH] [--config PATH]
                         [--journal DIRECTORY] [--at TIME]
                         [--remote-prefix PREFIX] [--remote-connection NAME]
  coordinator-db client [--tcp] [CONNECTION_STRING] [--ask-password] [client options]
  coordinator-db [--tcp] [CONNECTION_STRING] [--query SQL | --queries-file PATH | SQL] [client options]

Options:
  --tcp                       Use native TCP (default for client/query; raw TCP connect probe for ping)
  --ask-password              Prompt for a password on the terminal without echoing it
  --addr HOST:PORT            Native listen address for serve/start (port 0 picks a free port),
                              or target HOST:PORT for ping (port 1..=65535)
  --url URL                   Plain http:// URL for ping (default http://127.0.0.1:24702/ping)
  --path PATH                 Target directory for init, or database directory for server/backup/restore commands
  --force                     Overwrite existing files in init, or send SIGKILL in stop (immediately, or after --timeout)
  --timeout SECONDS           Readiness timeout for start (default 60), graceful shutdown wait for stop (default 30),
                              or overall probe deadline for ping (default 5)
  --no-watchdog               Disable the auto-restarting watchdog supervisor in start
  --watchdog-interval SECONDS Watchdog heartbeat interval for start (default 5)
  --watchdog-failures COUNT   Consecutive missed watchdog intervals before restarting a hung server (default 3)
  --config PATH               XML server configuration
  --to DIRECTORY      New backup destination (required for backup)
  --from DIRECTORY    Existing backup image (required for restore)
  --remote-prefix PREFIX
                      Isolated S3/R2 prefix for server-side remote backup blobs, or target
                      prefix override for restore (<PREFIX>/<disk>)
  --remote-connection NAME
                      Named S3/R2 <connection> from config.xml for cross-bucket backup/restore
  --base-backup DIRECTORY
                      Previous backup directory for incremental object-blob deduplication
  --journal DIRECTORY Committed recovery journal; defaults to the backup's journal
  --at TIME           Restore time: Unix nanoseconds or RFC 3339; defaults to now
  -q, --query SQL     Run SQL; may be repeated and may contain multiple statements
  --queries-file PATH Read SQL from a file; may be repeated
  -n, --multiquery    Obsolete no-op: multiple statements are always supported
  -m, --multiline     Wait for ;, \\G, or \\G; before executing interactive input
  --interactive       Process batch inputs, then enter the interactive console
  --ignore-error      Report batch errors, continue, and exit successfully
  --format NAME       Output format (table, tsv, one_field_per_line, csv,
                      csv_with_column_names, csv_with_column_names_and_types,
                      tsv_with_column_names, tsv_with_column_names_and_types,
                      binary_rows_with_column_names,
                      binary_rows_with_column_names_and_types, json_lines,
                      arrow_stream, arrow_file, parquet, binary_column_blocks,
                      numpy, message_pack, protobuf, xlsx, chart)
  --output-format NAME  Alias for --format
  --vertical          Use one_field_per_line output
  -v, --version       Print the database version
  -h, --help          Print this help

Without CONNECTION_STRING, the client connects to default@127.0.0.1:24700/default.
CONNECTION_STRING is coordinatordb://user:password@host:port/database.
User and database default to default, password to empty, and native port to 24700.
Percent-encode URI components. Use tls=true for native TLS and optionally tls_ca=PATH
for a PEM root certificate chain; public WebPKI roots are used without tls_ca.
Prefer --ask-password: a password in process arguments may be saved in shell history.

Without --multiline, Enter submits interactive SQL without requiring a semicolon.
In batch mode the first error stops execution and gives a nonzero exit status.

Serve listens on native TCP at 127.0.0.1:24700 and HTTP at 127.0.0.1:24702 by default.
--addr overrides only native TCP; <http> in the XML configures HTTP independently.
HTTP SQL is at / and Playground is at /play. Run 'coordinator-db init' to generate
config.xml and users.xml.example.";

/** Options shared by batch and interactive query processing. */
#[derive(Debug, Default)]
pub struct ConsoleOptions {
    pub interactive: bool,
    pub multiline: bool,
    pub ignore_error: bool,
    pub format: Option<String>,
    pub settings: Vec<coordinator_sql::Setting>,
}

/** Target endpoint resolved by `coordinator-db ping`. */
#[derive(Debug, PartialEq, Eq)]
pub enum PingTarget {
    /** Plain `http://` URL probed with `GET` expecting a 2xx response status. */
    HttpUrl(String),
    /** Raw TCP `host:port` endpoint probed with a TCP connect handshake. */
    TcpAddr(String),
    /** Server XML configuration whose HTTP or native TCP endpoint is auto-detected. */
    Config { path: PathBuf, force_tcp: bool },
}

#[derive(Debug)]
pub enum Command {
    Help,
    Version,
    Init {
        directory: Option<PathBuf>,
        force: bool,
    },
    Serve {
        addr: Option<String>,
        db: Option<PathBuf>,
        config: Option<PathBuf>,
    },
    Start {
        addr: Option<String>,
        db: Option<PathBuf>,
        config: Option<PathBuf>,
        timeout: Option<u64>,
        no_watchdog: bool,
        watchdog_interval: Option<u64>,
        watchdog_failures: Option<u32>,
    },
    Stop {
        db: Option<PathBuf>,
        config: Option<PathBuf>,
        timeout: Option<u64>,
        force: bool,
    },
    Status {
        db: Option<PathBuf>,
        config: Option<PathBuf>,
    },
    Ping {
        target: PingTarget,
        timeout_secs: u64,
    },
    Backup {
        db: Option<PathBuf>,
        config: Option<PathBuf>,
        to: PathBuf,
        remote_prefix: Option<String>,
        remote_connection: Option<String>,
        base_backup: Option<PathBuf>,
    },
    Restore {
        db: Option<PathBuf>,
        config: Option<PathBuf>,
        from: PathBuf,
        journal: Option<PathBuf>,
        at: Option<String>,
        remote_prefix: Option<String>,
        remote_connection: Option<String>,
    },
    Client {
        connection: ConnectionString,
        ask_password: bool,
        options: ConsoleOptions,
    },
    Query {
        connection: ConnectionString,
        ask_password: bool,
        queries: Vec<String>,
        files: Vec<PathBuf>,
        options: ConsoleOptions,
    },
}

#[derive(Debug)]
pub struct UsageError {
    pub error: Error,
    pub show_help: bool,
}

fn usage(message: impl Into<Cow<'static, str>>, show_help: bool) -> UsageError {
    UsageError {
        error: Error::new(ErrorCode::ConfigurationError, message),
        show_help,
    }
}

#[derive(PartialEq)]
enum Mode {
    Init,
    Serve,
    Start,
    Stop,
    Status,
    Ping,
    Backup,
    Restore,
    Client,
    Query,
}

/** Upper bound for `--timeout SECONDS` (24 hours) so `Instant::now() + Duration` cannot overflow. */
const MAX_TIMEOUT_SECS: u64 = 86_400;

/** Upper bound for `--watchdog-interval SECONDS` (1 hour). */
const MAX_WATCHDOG_INTERVAL_SECS: u64 = 3_600;

/** Upper bound for `--watchdog-failures COUNT`. */
const MAX_WATCHDOG_FAILURES: u32 = 100;

/** Parse command-line arguments while preserving repeated query order. */
pub fn parse_args(args: impl Iterator<Item = OsString>) -> Result<Command, UsageError> {
    let mut args = args.peekable();
    let Some(first) = args.peek() else {
        return Ok(Command::Help);
    };
    let mode = match first.to_str() {
        Some("-h" | "--help") => return Ok(Command::Help),
        Some("-v" | "--version") => return Ok(Command::Version),
        Some("init") => Mode::Init,
        Some("serve") => Mode::Serve,
        Some("start") => Mode::Start,
        Some("stop") => Mode::Stop,
        Some("status") => Mode::Status,
        Some("ping") => Mode::Ping,
        Some("backup") => Mode::Backup,
        Some("restore") => Mode::Restore,
        Some("client") => Mode::Client,
        _ => Mode::Query,
    };
    if mode != Mode::Query {
        args.next();
    }
    let is_client_mode = matches!(mode, Mode::Client | Mode::Query);
    let mut addr = None;
    let mut ping_url = None;
    let mut ping_tcp = false;
    let mut db = None;
    let mut force = false;
    let mut timeout = None;
    let mut no_watchdog = false;
    let mut watchdog_interval = None;
    let mut watchdog_failures = None;
    let mut config = None;
    let mut to = None;
    let mut from = None;
    let mut remote_prefix = None;
    let mut remote_connection = None;
    let mut base_backup = None;
    let mut journal = None;
    let mut at = None;
    let mut queries = Vec::new();
    let mut files = Vec::new();
    let mut positional = None;
    let mut connection = None;
    let mut ask_password = false;
    let mut options = ConsoleOptions::default();
    while let Some(option) = args.next() {
        let text = option.to_str();
        match text {
            Some("-h" | "--help") => return Ok(Command::Help),
            Some("-v" | "--version") => return Ok(Command::Version),
            Some("--addr") if matches!(mode, Mode::Serve | Mode::Start | Mode::Ping) => {
                let value = args
                    .next()
                    .ok_or_else(|| usage("--addr requires HOST:PORT", false))?
                    .into_string()
                    .map_err(|_| usage("--addr must be UTF-8", false))?;
                check_addr(&value)?;
                if mode == Mode::Ping
                    && value
                        .rsplit_once(':')
                        .and_then(|(_, port)| port.parse::<u16>().ok())
                        == Some(0)
                {
                    return Err(usage(
                        "--addr port must be between 1 and 65535 for ping",
                        false,
                    ));
                }
                addr = Some(value);
            }
            Some("--url") if mode == Mode::Ping => {
                let value = args
                    .next()
                    .ok_or_else(|| usage("--url requires URL", false))?
                    .into_string()
                    .map_err(|_| usage("--url must be UTF-8", false))?;
                let validated = validate_ping_url(&value).map_err(|error| UsageError {
                    error,
                    show_help: false,
                })?;
                ping_url = Some(validated);
            }
            Some("--tcp") if is_client_mode => {}
            Some("--tcp") if mode == Mode::Ping => ping_tcp = true,
            Some("--ask-password") if is_client_mode => ask_password = true,
            Some("--path") if !is_client_mode && mode != Mode::Ping => {
                db = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| usage("--path requires a path", false))?,
                ));
            }
            Some("--force") if matches!(mode, Mode::Init | Mode::Stop) => force = true,
            Some("--timeout") if matches!(mode, Mode::Start | Mode::Stop | Mode::Ping) => {
                let raw = args
                    .next()
                    .ok_or_else(|| usage("--timeout requires SECONDS", false))?
                    .into_string()
                    .map_err(|_| usage("--timeout must be UTF-8", false))?;
                let secs = raw.parse::<u64>().map_err(|_| {
                    usage(
                        format!("invalid --timeout {raw}: expected non-negative integer seconds"),
                        false,
                    )
                })?;
                if matches!(mode, Mode::Start | Mode::Ping) && secs == 0 {
                    let cmd = if mode == Mode::Start { "start" } else { "ping" };
                    return Err(usage(
                        format!("--timeout must be at least 1 second for {cmd}"),
                        false,
                    ));
                }
                if secs > MAX_TIMEOUT_SECS {
                    return Err(usage(
                        format!("--timeout must not exceed {MAX_TIMEOUT_SECS} seconds"),
                        false,
                    ));
                }
                timeout = Some(secs);
            }
            Some("--no-watchdog") if mode == Mode::Start => no_watchdog = true,
            Some("--watchdog-interval") if mode == Mode::Start => {
                let raw = args
                    .next()
                    .ok_or_else(|| usage("--watchdog-interval requires SECONDS", false))?
                    .into_string()
                    .map_err(|_| usage("--watchdog-interval must be UTF-8", false))?;
                let secs = raw.parse::<u64>().map_err(|_| {
                    usage(
                        format!(
                            "invalid --watchdog-interval {raw}: expected integer seconds from 1 to {MAX_WATCHDOG_INTERVAL_SECS}"
                        ),
                        false,
                    )
                })?;
                if secs == 0 || secs > MAX_WATCHDOG_INTERVAL_SECS {
                    return Err(usage(
                        format!(
                            "--watchdog-interval must be between 1 and {MAX_WATCHDOG_INTERVAL_SECS} seconds"
                        ),
                        false,
                    ));
                }
                watchdog_interval = Some(secs);
            }
            Some("--watchdog-failures") if mode == Mode::Start => {
                let raw = args
                    .next()
                    .ok_or_else(|| usage("--watchdog-failures requires COUNT", false))?
                    .into_string()
                    .map_err(|_| usage("--watchdog-failures must be UTF-8", false))?;
                let count = raw.parse::<u32>().map_err(|_| {
                    usage(
                        format!(
                            "invalid --watchdog-failures {raw}: expected integer count from 1 to {MAX_WATCHDOG_FAILURES}"
                        ),
                        false,
                    )
                })?;
                if count == 0 || count > MAX_WATCHDOG_FAILURES {
                    return Err(usage(
                        format!(
                            "--watchdog-failures must be between 1 and {MAX_WATCHDOG_FAILURES}"
                        ),
                        false,
                    ));
                }
                watchdog_failures = Some(count);
            }
            Some("--config")
                if matches!(
                    mode,
                    Mode::Serve
                        | Mode::Start
                        | Mode::Stop
                        | Mode::Status
                        | Mode::Ping
                        | Mode::Backup
                        | Mode::Restore
                ) =>
            {
                config = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| usage("--config requires a path", false))?,
                ));
            }
            Some("--to") if mode == Mode::Backup => {
                to = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| usage("--to requires a path", false))?,
                ));
            }
            Some("--from") if mode == Mode::Restore => {
                from = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| usage("--from requires a path", false))?,
                ));
            }
            Some("--remote-prefix") if matches!(mode, Mode::Backup | Mode::Restore) => {
                remote_prefix = Some(
                    args.next()
                        .ok_or_else(|| usage("--remote-prefix requires a prefix", false))?
                        .into_string()
                        .map_err(|_| usage("--remote-prefix must be UTF-8", false))?,
                );
            }
            Some("--remote-connection") if matches!(mode, Mode::Backup | Mode::Restore) => {
                remote_connection = Some(
                    args.next()
                        .ok_or_else(|| {
                            usage("--remote-connection requires a connection name", false)
                        })?
                        .into_string()
                        .map_err(|_| usage("--remote-connection must be UTF-8", false))?,
                );
            }
            Some("--base-backup") if mode == Mode::Backup => {
                base_backup =
                    Some(PathBuf::from(args.next().ok_or_else(|| {
                        usage("--base-backup requires a directory", false)
                    })?));
            }
            Some("--journal") if mode == Mode::Restore => {
                journal = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| usage("--journal requires a path", false))?,
                ));
            }
            Some("--at") if mode == Mode::Restore => {
                at = Some(
                    args.next()
                        .ok_or_else(|| usage("--at requires a time", false))?
                        .into_string()
                        .map_err(|_| usage("--at must be UTF-8", false))?,
                );
            }
            Some("-q" | "--query") if mode == Mode::Query => {
                queries.push(
                    args.next()
                        .ok_or_else(|| usage("--query requires SQL", false))?
                        .into_string()
                        .map_err(|_| usage("--query must be UTF-8", false))?,
                );
            }
            Some("--queries-file") if mode == Mode::Query => {
                files
                    .push(PathBuf::from(args.next().ok_or_else(|| {
                        usage("--queries-file requires a path", false)
                    })?));
            }
            Some("-n" | "--multiquery") if is_client_mode => {}
            Some("-m" | "--multiline") if is_client_mode => options.multiline = true,
            Some("--interactive") if is_client_mode => options.interactive = true,
            Some("--ignore-error") if is_client_mode => options.ignore_error = true,
            Some("--vertical") if is_client_mode => {
                options.format = Some("one_field_per_line".to_owned());
            }
            Some("--format" | "--output-format") if is_client_mode => {
                options.format = Some(
                    args.next()
                        .ok_or_else(|| usage("--format requires a name", false))?
                        .into_string()
                        .map_err(|_| usage("--format must be UTF-8", false))?,
                );
            }
            Some(name)
                if is_client_mode
                    && name.starts_with("--")
                    && coordinator::is_query_setting(&name[2..]) =>
            {
                let value = args
                    .next()
                    .ok_or_else(|| usage(format!("--{} requires a value", &name[2..]), false))?
                    .into_string()
                    .map_err(|_| usage("query setting value must be UTF-8", false))?;
                let setting =
                    coordinator::parse_query_setting(&name[2..], &value).map_err(|error| {
                        UsageError {
                            error,
                            show_help: false,
                        }
                    })?;
                options.settings.push(setting);
            }
            _ if is_client_mode && !option.to_string_lossy().starts_with('-') => {
                let value = option
                    .into_string()
                    .map_err(|_| usage("positional argument must be UTF-8", false))?;
                let looks_like_uri = value.split_once("://").is_some_and(|(scheme, _)| {
                    scheme
                        .chars()
                        .next()
                        .is_some_and(|first| first.is_ascii_alphabetic())
                        && scheme.chars().all(|character| {
                            character.is_ascii_alphanumeric()
                                || matches!(character, '+' | '-' | '.')
                        })
                });
                let is_connection =
                    mode == Mode::Client || looks_like_uri || value.starts_with("coordinatordb:");
                if is_connection {
                    if connection.replace(value).is_some() {
                        return Err(usage("only one connection string is allowed", false));
                    }
                } else if mode == Mode::Query {
                    if positional.replace(value).is_some() {
                        return Err(usage("only one positional SQL string is allowed", false));
                    }
                } else {
                    return Err(usage(
                        "expected a coordinatordb:// connection string",
                        false,
                    ));
                }
            }
            _ => {
                return Err(usage(
                    format!("unknown option: {}", option.to_string_lossy()),
                    false,
                ));
            }
        }
    }
    if let Some(sql) = positional {
        if !queries.is_empty() || !files.is_empty() {
            return Err(usage(
                "positional SQL cannot be combined with --query or --queries-file",
                false,
            ));
        }
        queries.push(sql);
    }
    if !queries.is_empty() && !files.is_empty() {
        return Err(usage(
            "--query and --queries-file cannot be used together",
            false,
        ));
    }
    if no_watchdog && (watchdog_interval.is_some() || watchdog_failures.is_some()) {
        return Err(usage(
            "--no-watchdog cannot be combined with --watchdog-interval or --watchdog-failures",
            false,
        ));
    }
    let connection = if matches!(mode, Mode::Client | Mode::Query) {
        let input = connection.unwrap_or_else(|| "coordinatordb://127.0.0.1".to_owned());
        let parsed = ConnectionString::parse(&input, DEFAULT_PORT).map_err(|error| UsageError {
            error,
            show_help: false,
        })?;
        if ask_password && parsed.has_password() {
            return Err(usage(
                "--ask-password cannot be combined with a password in the connection string",
                false,
            ));
        }
        Some(parsed)
    } else {
        None
    };
    Ok(match mode {
        Mode::Init => Command::Init {
            directory: db,
            force,
        },
        Mode::Serve => Command::Serve { addr, db, config },
        Mode::Start => Command::Start {
            addr,
            db,
            config,
            timeout,
            no_watchdog,
            watchdog_interval,
            watchdog_failures,
        },
        Mode::Stop => Command::Stop {
            db,
            config,
            timeout,
            force,
        },
        Mode::Status => Command::Status { db, config },
        Mode::Ping => {
            if ping_url.is_some() && (addr.is_some() || config.is_some() || ping_tcp) {
                return Err(usage(
                    "--url cannot be combined with --addr, --config, or --tcp",
                    false,
                ));
            }
            if addr.is_some() && config.is_some() {
                return Err(usage("--addr cannot be combined with --config", false));
            }
            let target = if let Some(url) = ping_url {
                PingTarget::HttpUrl(url)
            } else if let Some(path) = config {
                PingTarget::Config {
                    path,
                    force_tcp: ping_tcp,
                }
            } else if let Some(host_port) = addr {
                if ping_tcp {
                    PingTarget::TcpAddr(host_port)
                } else {
                    let constructed = format!("http://{host_port}/ping");
                    let validated =
                        validate_ping_url(&constructed).map_err(|error| UsageError {
                            error,
                            show_help: false,
                        })?;
                    PingTarget::HttpUrl(validated)
                }
            } else if ping_tcp {
                PingTarget::TcpAddr(format!("{DEFAULT_HOST}:{DEFAULT_PORT}"))
            } else {
                PingTarget::HttpUrl(format!("http://{DEFAULT_HOST}:{DEFAULT_HTTP_PORT}/ping"))
            };
            Command::Ping {
                target,
                timeout_secs: timeout.unwrap_or(DEFAULT_PING_TIMEOUT_SECS),
            }
        }
        Mode::Backup => Command::Backup {
            db,
            config,
            to: to.ok_or_else(|| usage("backup requires --to DIRECTORY", false))?,
            remote_prefix,
            remote_connection,
            base_backup,
        },
        Mode::Restore => Command::Restore {
            db,
            config,
            from: from.ok_or_else(|| usage("restore requires --from DIRECTORY", false))?,
            journal,
            at,
            remote_prefix,
            remote_connection,
        },
        Mode::Client => Command::Client {
            connection: connection.expect("client connection was validated"),
            ask_password,
            options,
        },
        Mode::Query if queries.is_empty() && files.is_empty() => Command::Client {
            connection: connection.expect("query connection was validated"),
            ask_password,
            options,
        },
        Mode::Query => Command::Query {
            connection: connection.expect("query connection was validated"),
            ask_password,
            queries,
            files,
            options,
        },
    })
}

/** Validate a bracketed-IPv6-aware HOST:PORT address without resolving it. */
fn check_addr(addr: &str) -> Result<(), UsageError> {
    let valid = addr.rsplit_once(':').is_some_and(|(host, port)| {
        let host_ok = match host
            .strip_prefix('[')
            .and_then(|inner| inner.strip_suffix(']'))
        {
            Some(inner) => !inner.is_empty(),
            None => !host.is_empty() && !host.contains([':', '[', ']']),
        };
        host_ok && port.parse::<u16>().is_ok()
    });
    if valid {
        Ok(())
    } else {
        Err(usage(
            format!("invalid --addr {addr}: expected HOST:PORT with a port from 0 to 65535"),
            false,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn parse_client_args(args: &[&str]) -> Result<Command, UsageError> {
        parse_args(
            ["--tcp", "coordinatordb://localhost"]
                .into_iter()
                .chain(args.iter().copied())
                .map(OsString::from),
        )
    }

    #[test]
    fn addresses_must_be_host_and_port() {
        for addr in [
            "127.0.0.1:24700",
            "0.0.0.0:0",
            "[::1]:0",
            "[::1]:65535",
            "localhost:24700",
            "db.example.com:1",
        ] {
            assert!(check_addr(addr).is_ok(), "{addr}");
        }
        let invalid = [
            "",
            "24700",
            ":24700",
            "localhost",
            "localhost:",
            "localhost:-1",
            "localhost:65536",
            "localhost:70000",
            "::1:24700",
            "[]:1",
            "[::1:1",
        ];
        for addr in invalid {
            let error = check_addr(addr).unwrap_err().error;
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError, "{addr}");
        }
    }

    #[test]
    fn repeated_queries_keep_their_order_and_multiquery_is_a_noop() {
        let command = parse_client_args(&["-n", "-q", "SELECT 1", "--query", "SELECT 2"]).unwrap();
        let Command::Query { queries, .. } = command else {
            panic!("expected query mode")
        };
        assert_eq!(queries, ["SELECT 1", "SELECT 2"]);
    }

    #[test]
    fn query_setting_flags_follow_the_shared_names() {
        for name in [
            "max_workers",
            "max_query_memory",
            "max_query_time",
            "max_sort_memory",
            "max_group_by_memory",
            "merge_min_rows_per_task",
            "wait_for_mutations",
            "wait_for_deletes",
            "wait_for_alter",
            "async_insert",
            "wait_for_async_insert",
            "wait_for_async_insert_timeout",
            "async_insert_max_data_size",
            "async_insert_busy_timeout_ms",
            "async_insert_stale_timeout_ms",
        ] {
            let flag = format!("--{name}");
            let command = parse_client_args(&["--query", "SELECT 1", flag.as_str(), "1"]).unwrap();
            let Command::Query { options, .. } = command else {
                panic!("expected query mode")
            };
            assert_eq!(options.settings.len(), 1);
            assert_eq!(options.settings[0].name, name);
        }
    }

    #[test]
    fn format_setting_flags_use_the_renamed_typed_options() {
        for (name, value) in [
            ("regexp_value_format", "JSON"),
            ("regexp_skip_unmatched_lines", "1"),
            ("protobuf_schema", "event.proto:Event"),
            ("protobuf_schema_directory", "schemas"),
            ("protobuf_generate_schema", "0"),
            ("messagepack_columns_per_row", "2"),
            ("messagepack_uuid_format", "STRING"),
            ("parquet_rows_per_group", "10"),
            ("parquet_bytes_per_group", "1024"),
            ("max_input_temp_file_bytes", "2048"),
            ("chart_kind", "heatmap"),
            ("chart_render", "text"),
            ("chart_x_column", "x"),
            ("chart_y_columns", "y"),
            ("chart_series_column", "series"),
            ("chart_value_columns", "v"),
            ("chart_heading", "Demo"),
            ("chart_text_cols", "80"),
            ("chart_text_rows", "20"),
            ("chart_svg_width", "600"),
            ("chart_svg_height", "300"),
            ("chart_heatmap_bins", "20"),
            ("max_chart_rows", "100"),
            ("chart_color", "off"),
            ("chart_charset", "ascii"),
        ] {
            let flag = format!("--{name}");
            let command = parse_client_args(&["--query", "SELECT 1", &flag, value]).unwrap();
            let Command::Query { options, .. } = command else {
                panic!("expected query mode")
            };
            assert_eq!(options.settings.len(), 1);
            assert_eq!(options.settings[0].name, name);
        }
    }

    #[test]
    fn client_and_query_default_to_a_local_native_connection() {
        for args in [
            &["client"][..],
            &["client", "--tcp"][..],
            &["--query", "SELECT 1"][..],
        ] {
            let command = parse_args(args.iter().copied().map(OsString::from)).unwrap();
            let connection = match command {
                Command::Client { connection, .. } | Command::Query { connection, .. } => {
                    connection
                }
                _ => panic!("expected client or query mode"),
            };
            assert_eq!(connection.address, "127.0.0.1:24700");
            assert_eq!(connection.user, "default");
            assert_eq!(connection.password(), "");
            assert_eq!(connection.database, "default");
            assert!(!connection.tls);
        }
    }

    #[test]
    fn positional_sql_and_password_rules_are_checked_before_connecting() {
        let command = parse_args(
            ["--tcp", "coordinatordb://localhost", "SELECT 1"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        let Command::Query { queries, .. } = command else {
            panic!("expected query mode")
        };
        assert_eq!(queries, ["SELECT 1"]);
        let command = parse_args(
            [
                "--tcp",
                "coordinatordb://localhost",
                "SELECT 'https://example.com'",
            ]
            .into_iter()
            .map(OsString::from),
        )
        .unwrap();
        let Command::Query { queries, .. } = command else {
            panic!("expected query mode")
        };
        assert_eq!(queries, ["SELECT 'https://example.com'"]);

        let error = parse_args(
            ["--tcp", "--ask-password", "coordinatordb://user:@localhost"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap_err();
        assert!(error.error.message().contains("cannot be combined"));
        assert!(!error.error.message().contains("user:@"));

        let command = parse_args(
            ["--tcp", "coordinatordb://localhost?tls=true&tls_ca=ca.pem"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        let Command::Client { connection, .. } = command else {
            panic!("expected TLS client mode")
        };
        assert!(connection.tls);
        assert_eq!(connection.tls_ca, Some(PathBuf::from("ca.pem")));
    }

    #[test]
    fn init_accepts_path_and_force_and_rejects_other_options() {
        let command = parse_args(["init"].into_iter().map(OsString::from)).unwrap();
        assert!(matches!(
            command,
            Command::Init {
                directory: None,
                force: false
            }
        ));

        let command = parse_args(
            ["init", "--path", "/etc/coordinatordb", "--force"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        let Command::Init { directory, force } = command else {
            panic!("expected init mode")
        };
        assert_eq!(directory, Some(PathBuf::from("/etc/coordinatordb")));
        assert!(force);

        for invalid in [
            &["init", "--path"][..],
            &["init", "--config", "config.xml"][..],
            &["init", "--addr", "127.0.0.1:24700"][..],
            &["init", "--tcp"][..],
            &["init", "--format", "csv"][..],
            &["init", "extra"][..],
        ] {
            let error = parse_args(invalid.iter().copied().map(OsString::from)).unwrap_err();
            assert_eq!(
                error.error.error_code(),
                ErrorCode::ConfigurationError,
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn start_stop_and_status_parse_and_validate_options() {
        let command = parse_args(
            [
                "start",
                "--addr",
                "127.0.0.1:0",
                "--path",
                "/srv/db",
                "--config",
                "/etc/coordinatordb/config.xml",
                "--timeout",
                "90",
                "--watchdog-interval",
                "2",
                "--watchdog-failures",
                "4",
            ]
            .into_iter()
            .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            command,
            Command::Start {
                addr: Some(ref a),
                db: Some(ref d),
                config: Some(ref c),
                timeout: Some(90),
                no_watchdog: false,
                watchdog_interval: Some(2),
                watchdog_failures: Some(4),
            } if a == "127.0.0.1:0"
                && d == Path::new("/srv/db")
                && c == Path::new("/etc/coordinatordb/config.xml")
        ));

        let command =
            parse_args(["start", "--no-watchdog"].into_iter().map(OsString::from)).unwrap();
        assert!(matches!(
            command,
            Command::Start {
                no_watchdog: true,
                watchdog_interval: None,
                watchdog_failures: None,
                ..
            }
        ));

        let command = parse_args(
            ["stop", "--path", "/srv/db", "--timeout", "10", "--force"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            command,
            Command::Stop {
                db: Some(ref d),
                config: None,
                timeout: Some(10),
                force: true,
            } if d == Path::new("/srv/db")
        ));

        let command = parse_args(
            ["stop", "--force", "--timeout", "0"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            command,
            Command::Stop {
                db: None,
                config: None,
                timeout: Some(0),
                force: true,
            }
        ));

        let command = parse_args(
            ["status", "--path", "/srv/db", "--config", "config.xml"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            command,
            Command::Status {
                db: Some(ref d),
                config: Some(ref c),
            } if d == Path::new("/srv/db") && c == Path::new("config.xml")
        ));

        for invalid in [
            &["start", "--force"][..],
            &["start", "--timeout", "0"][..],
            &["start", "--timeout", "abc"][..],
            &["start", "--timeout", "86401"][..],
            &["start", "--no-watchdog", "--watchdog-interval", "2"][..],
            &["start", "--no-watchdog", "--watchdog-failures", "2"][..],
            &["start", "--watchdog-interval", "0"][..],
            &["start", "--watchdog-interval", "3601"][..],
            &["start", "--watchdog-failures", "0"][..],
            &["start", "--watchdog-failures", "101"][..],
            &["stop", "--no-watchdog"][..],
            &["stop", "--addr", "127.0.0.1:24700"][..],
            &["stop", "--timeout"][..],
            &["stop", "--timeout", "-1"][..],
            &["status", "--force"][..],
            &["status", "--timeout", "5"][..],
            &["status", "--addr", "127.0.0.1:24700"][..],
            &["status", "extra"][..],
        ] {
            let error = parse_args(invalid.iter().copied().map(OsString::from)).unwrap_err();
            assert_eq!(
                error.error.error_code(),
                ErrorCode::ConfigurationError,
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn old_query_setting_flags_are_unknown_options() {
        for old in [
            "regexp_escaping",
            "regexp_skip_unmatched",
            "format_schema",
            "format_schema_path",
            "protobuf_auto_schema",
            "msgpack_columns",
            "msgpack_uuid",
            "parquet_row_group_rows",
            "parquet_row_group_bytes",
            "max_input_spool_bytes",
            "max_threads",
            "max_memory_usage",
            "max_execution_time",
            "max_bytes_before_external_sort",
            "max_bytes_before_external_group_by",
            "merge_tree_min_rows_for_concurrent_read",
            "mutations_sync",
            "lightweight_deletes_sync",
            "alter_sync",
        ] {
            let flag = format!("--{old}");
            let error =
                parse_client_args(&["--query", "SELECT 1", flag.as_str(), "1"]).unwrap_err();
            assert_eq!(error.error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.error.message().contains(&flag), "{error:?}");
        }
    }

    #[test]
    fn backup_and_restore_parse_remote_and_incremental_flags() {
        let cmd = parse_args(
            [
                "backup",
                "--config",
                "/etc/coordinatordb/config.xml",
                "--to",
                "/backups/day2",
                "--remote-prefix",
                "backups/day2",
                "--remote-connection",
                "dr_r2",
                "--base-backup",
                "/backups/day1",
            ]
            .into_iter()
            .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Backup {
                db: None,
                config: Some(ref cfg),
                ref to,
                remote_prefix: Some(ref rp),
                remote_connection: Some(ref rc),
                base_backup: Some(ref bb),
            } if cfg == Path::new("/etc/coordinatordb/config.xml")
                && to == Path::new("/backups/day2")
                && rp == "backups/day2"
                && rc == "dr_r2"
                && bb == Path::new("/backups/day1")
        ));

        let cmd = parse_args(
            [
                "restore",
                "--from",
                "/backups/day2",
                "--path",
                "/var/lib/coordinatordb/restored",
                "--config",
                "/etc/coordinatordb/config.xml",
                "--remote-prefix",
                "restored/test",
                "--remote-connection",
                "dr_r2",
            ]
            .into_iter()
            .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Restore {
                db: Some(ref db),
                config: Some(ref cfg),
                ref from,
                journal: None,
                at: None,
                remote_prefix: Some(ref rp),
                remote_connection: Some(ref rc),
            } if db == Path::new("/var/lib/coordinatordb/restored")
                && cfg == Path::new("/etc/coordinatordb/config.xml")
                && from == Path::new("/backups/day2")
                && rp == "restored/test"
                && rc == "dr_r2"
        ));

        for invalid in [
            &["backup", "--to", "/b", "--remote-prefix"][..],
            &["backup", "--to", "/b", "--remote-connection"][..],
            &["backup", "--to", "/b", "--base-backup"][..],
            &["restore", "--from", "/b", "--base-backup", "/b0"][..],
            &["restore", "--from", "/b", "--remote-prefix"][..],
            &["restore", "--from", "/b", "--remote-connection"][..],
        ] {
            let error = parse_args(invalid.iter().copied().map(OsString::from)).unwrap_err();
            assert_eq!(
                error.error.error_code(),
                ErrorCode::ConfigurationError,
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn ping_parses_defaults_targets_and_rejects_invalid_combinations() {
        let cmd = parse_args(["ping"].into_iter().map(OsString::from)).unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::HttpUrl(ref url),
                timeout_secs: 5,
            } if url == "http://127.0.0.1:24702/ping"
        ));

        let cmd = parse_args(["ping", "--tcp"].into_iter().map(OsString::from)).unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::TcpAddr(ref addr),
                timeout_secs: 5,
            } if addr == "127.0.0.1:24700"
        ));

        let cmd = parse_args(
            ["ping", "--url", "http://[::1]:24702/ping", "--timeout", "3"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::HttpUrl(ref url),
                timeout_secs: 3,
            } if url == "http://[::1]:24702/ping"
        ));

        let cmd = parse_args(
            ["ping", "--addr", "[::1]:24702"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::HttpUrl(ref url),
                timeout_secs: 5,
            } if url == "http://[::1]:24702/ping"
        ));

        let cmd = parse_args(
            [
                "ping",
                "--addr",
                "127.0.0.1:24700",
                "--tcp",
                "--timeout",
                "10",
            ]
            .into_iter()
            .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::TcpAddr(ref addr),
                timeout_secs: 10,
            } if addr == "127.0.0.1:24700"
        ));

        let cmd = parse_args(
            ["ping", "--config", "/etc/coordinatordb/config.xml", "--tcp"]
                .into_iter()
                .map(OsString::from),
        )
        .unwrap();
        assert!(matches!(
            cmd,
            Command::Ping {
                target: PingTarget::Config {
                    ref path,
                    force_tcp: true,
                },
                timeout_secs: 5,
            } if path == Path::new("/etc/coordinatordb/config.xml")
        ));

        for invalid in [
            &["ping", "--url", "https://127.0.0.1:24702/ping"][..],
            &["ping", "--url", "http://user:pw@127.0.0.1:24702/ping"][..],
            &["ping", "--url", "http://127.0.0.1:24702/ping#frag"][..],
            &["ping", "--url", "http://127.0.0.1:0/ping"][..],
            &["ping", "--url", "http://127.0.0.1:24702/ping", "--tcp"][..],
            &[
                "ping",
                "--url",
                "http://127.0.0.1:24702/ping",
                "--addr",
                "127.0.0.1:24702",
            ][..],
            &[
                "ping",
                "--url",
                "http://127.0.0.1:24702/ping",
                "--config",
                "config.xml",
            ][..],
            &[
                "ping",
                "--addr",
                "127.0.0.1:24700",
                "--config",
                "config.xml",
            ][..],
            &["ping", "--addr", "127.0.0.1:0"][..],
            &["ping", "--timeout", "0"][..],
            &["ping", "--timeout", "86401"][..],
            &["ping", "--path", "/var/lib/coordinatordb"][..],
            &["ping", "extra"][..],
        ] {
            let error = parse_args(invalid.iter().copied().map(OsString::from)).unwrap_err();
            assert_eq!(
                error.error.error_code(),
                ErrorCode::ConfigurationError,
                "{invalid:?}"
            );
        }
    }
}
