/*!
 * `coordinator` — the command-line executable: a database server with native TCP
 * and HTTP listeners, and an interactive SQL client that talks to it over native TCP.
 *
 * - `coordinatordb init [--path DIRECTORY] [--force]` writes the embedded starter
 *   `config.xml` file into the working directory or `DIRECTORY` (see [`init`]).
 * - `coordinatordb serve [--addr HOST:PORT | [-h HOST] [-p PORT]] [--path PATH] [--config PATH]` opens one
 *   server data directory and serves every client on its own connection (see
 *   [`server`]).
 * - `coordinatordb start [--addr HOST:PORT | [-h HOST] [-p PORT]] [--path PATH] [--config PATH] [--timeout SECONDS] [--no-watchdog | --watchdog-interval SECONDS --watchdog-failures COUNT]`
 *   spawns a detached background watchdog supervisor (or direct `serve` with `--no-watchdog`),
 *   waits for readiness, and prints its PID and endpoints (see [`daemon`] and [`supervisor`]).
 * - `coordinatordb stop [--path PATH] [--config PATH] [--timeout SECONDS] [--force]`
 *   stops the running server gracefully with `SIGTERM`, or terminates a hung server with
 *   `SIGKILL` when `--force` is given (see [`daemon`]).
 * - `coordinatordb status [--path PATH] [--config PATH]` reports whether a server is
 *   running for the data directory and exits `0` when running or `1` otherwise (see [`daemon`]).
 * - `coordinatordb ping [--url URL | --addr HOST:PORT [--tcp] | [-h HOST] [-p PORT] [--tcp] | --config PATH [--tcp]] [--timeout SECONDS]`
 *   probes an HTTP or native TCP endpoint and prints `Ok.` with exit code `0` when healthy
 *   (see [`ping`]).
 *   It logs its startup, every client that connects and leaves, every query, and
 *   every failure in the engine log format, to stderr and to the log files the
 *   configuration file names (see [`config`] and [`log`], with the host facts from
 *   [`system`]).
 * - `coordinatordb client [--tcp] [CONNECTION_STRING | [-h HOST] [-p PORT]] [--ask-password]` reads SQL from a terminal or a pipe,
 *   sends each finished statement to the server, and prints the result (see
 *   [`client`]). In a terminal, Tab completes keywords and names; the server
 *   computes the candidates on the client's session (see [`complete`]). Up and
 *   Down recall the statements of this and earlier sessions from
 *   a per-user history (see [`history`]). Lines such as `help`, `exit`, and
 *   `import` are console commands (see [`console`]); `help` shows the built-in manual
 *   (see [`help`]).
 * - `coordinatordb [--tcp] [CONNECTION_STRING | [-h HOST] [-p PORT]] --query SQL` executes each
 *   statement in order, prints every result, and exits (see [`client::run_query`]).
 *
 * Native clients speak the length-prefixed protocol in [`protocol`]; the server sends
 * typed rows and the client renders them. HTTP serves the same SQL engine through [`http`],
 * including the embedded Playground at `/play`. Streaming INSERT payloads use bounded
 * native frames or HTTP body chunks. This file parses arguments, dispatches, and maps
 * the outcome to an exit code.
 *
 * Every error the executable prints, on either side, is one stderr line with the
 * error's permanent code and name (see `docs/operations/error-codes.mdx`), with any control
 * character of its text escaped (see [`error_line`]):
 *
 * ```text
 * CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope
 * ```
 *
 * # Exit codes
 *
 * * `0` - help or the version was printed, interactive input ended, or batch SQL
 *   succeeded; batch errors ignored by `--ignore-error` also return success.
 * * `1` - bad arguments or configuration, a fatal I/O or protocol error, a refused
 *   session, or the first unignored batch SQL error.
 *
 * # Examples
 *
 * ```text
 * $ coordinatordb serve
 * 2026.10.22 18:44:22.729326 [ 37071306 ] {} <Information> Application: Starting CoordinatorDB 0.1.23
 * 2026.10.22 18:44:22.729784 [ 37071306 ] {} <Information> Application: OS name: Darwin
 * 2026.10.22 18:44:22.729810 [ 37071306 ] {} <Information> Application: CPU: 12 core(s) (aarch64), PID: 48219
 * 2026.10.22 18:44:22.729878 [ 37071306 ] {} <Information> Application: Available RAM: 16.00 GiB (17179869184 bytes)
 * 2026.10.22 18:44:22.729884 [ 37071306 ] {} <Information> Application: Memory limit: unlimited (part cache: 64.00 MiB, uncompressed cache: off)
 * 2026.10.22 18:44:22.729896 [ 37071306 ] {} <Information> Application: Opening database /path/to/target/release/data
 * 2026.10.22 18:44:22.730090 [ 37071306 ] {} <Information> Application: Loaded 1 database(s), 0 table(s) in 0.012 sec.
 * 2026.10.22 18:44:22.730112 [ 37071306 ] {} <Information> Application: Total disk space: 460.43 GiB (494384795648 bytes)
 * 2026.10.22 18:44:22.730118 [ 37071306 ] {} <Information> Application: Available disk space: 124.50 GiB (133680857088 bytes)
 * 2026.10.22 18:44:22.772438 [ 37071306 ] {} <Information> Application: Listening for native protocol (tcp): 127.0.0.1:24700
 * 2026.10.22 18:44:22.772922 [ 37071306 ] {} <Information> Application: Ready for connections.
 *
 * $ echo "SELECT 1 + 1 AS two;" | coordinatordb client
 * 2
 *
 * $ coordinatordb --query "SELECT 1"
 * 1
 *
 * $ coordinatordb --tcp 'coordinatordb://default@127.0.0.1:1/default' --query "SELECT 1"
 * CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot connect to 127.0.0.1:1: Connection refused (os error 61)
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod args;
mod audit;
mod backup;
mod bootstrap;
mod client;
mod cluster_transport;
mod complete;
mod config;
mod connection_string;
mod connections;
mod console;
mod daemon;
mod dtx_participant;
mod error_line;
mod health;
mod help;
mod history;
mod http;
mod http_session;
mod init;
mod input;
mod log;
mod metastore;
mod ping;
mod playground;
mod prometheus;
mod protocol;
mod reload;
mod render;
mod replication;
mod runtime;
mod script;
mod server;
mod summary;
mod supervisor;
mod system;
mod tls;

use args::Command;
use coordinator::Error;
use error_line::OneLine;
use std::process::ExitCode;

/** Query workers frequently release column buffers allocated on another thread. */
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/** The product name in the client banner and the manual pages. */
pub const PRODUCT: &str = "coordinatordb";

/**
 * The release of this build, from the workspace version. The client reports it in
 * its hello and banner, the server in its hello response, the manual in its page
 * footers.
 */
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/**
 * The result type of the fallible top-level steps. Any error is fatal: [`main`]
 * prints its line and exits with code 1. Errors of other types become an [`Error`]
 * where they occur, with a code chosen there or by `Error::report`.
 */
type CliResult<T> = Result<T, Error>;

/**
 * Parse the arguments, run the chosen command, and map the outcome to an exit code.
 *
 * # Returns
 *
 * [`ExitCode::SUCCESS`] when the command succeeded, [`ExitCode::FAILURE`] when the
 * arguments are invalid, a fatal error occurred, or `--query` hit an SQL error.
 */
fn main() -> ExitCode {
    // Install the workspace's chosen rustls crypto provider once before any TLS
    // listener, client, or HTTPS request builds a rustls config.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let command = match args::parse_args(std::env::args_os().skip(1)) {
        Ok(command) => command,
        Err(usage) => {
            eprintln!("{}", OneLine(&usage.error));
            if usage.show_help {
                eprintln!("\n{}", args::HELP);
            }
            return ExitCode::FAILURE;
        }
    };
    // `Ok(false)` is a failure already reported to stderr: an SQL error in `--query`,
    // a server that refused the session, or a server whose startup failed after
    // its log was set up (logged as a `Fatal` record).
    let outcome = match command {
        Command::Help => {
            println!("{}", args::HELP);
            Ok(true)
        }
        Command::Version => {
            println!("{PRODUCT} {VERSION}");
            Ok(true)
        }
        Command::Init { directory, force } => init::init(directory.as_deref(), force),
        Command::Serve { listen, db, config } => server::serve(&listen, db, config),
        Command::Start {
            listen,
            db,
            config,
            timeout,
            no_watchdog,
            watchdog_interval,
            watchdog_failures,
        } => {
            let defaults = daemon::WatchdogConfig::default();
            let watchdog = daemon::WatchdogConfig {
                enabled: !no_watchdog,
                interval_secs: watchdog_interval.unwrap_or(defaults.interval_secs),
                max_failures: watchdog_failures.unwrap_or(defaults.max_failures),
            };
            daemon::start(&listen, db, config, timeout, watchdog)
        }
        Command::Stop {
            db,
            config,
            timeout,
            force,
        } => daemon::stop(db, config, timeout, force),
        Command::Status { db, config } => daemon::status(db, config),
        Command::Reload { db, config } => daemon::reload(db, config),
        Command::Drain { db, config } => daemon::drain(db, config),
        Command::Ping {
            target,
            timeout_secs,
        } => ping::ping(target, timeout_secs),
        Command::Backup {
            db,
            config,
            to,
            remote_prefix,
            remote_connection,
            base_backup,
        } => (|| {
            let database = backup::database(db, config.as_deref())?;
            let storage = backup::storage(config.as_deref())?;
            let options = backup::BackupOptions {
                remote_prefix,
                remote_connection,
                base_backup,
            };
            backup::backup(&database, &to, &storage, &options).map(|()| true)
        })(),
        Command::Restore {
            db,
            config,
            from,
            journal,
            at,
            remote_prefix,
            remote_connection,
        } => (|| {
            let database = backup::database(db, config.as_deref())?;
            let storage = backup::storage(config.as_deref())?;
            let at = at.as_deref().map(backup::timestamp).transpose()?;
            let options = backup::RestoreOptions {
                remote_prefix,
                remote_connection,
            };
            backup::restore(&from, &database, journal.as_deref(), at, storage, &options)
                .map(|()| true)
        })(),
        Command::Client {
            connection,
            ask_password,
            options,
        } => client::run(&connection, ask_password, &options),
        Command::Query {
            connection,
            ask_password,
            queries,
            files,
            options,
        } => client::run_query(&connection, ask_password, &queries, &files, &options),
    };
    match outcome {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("{}", OneLine(&error));
            ExitCode::FAILURE
        }
    }
}
