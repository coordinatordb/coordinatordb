/*!
 * Client sessions execute scripts one statement at a time on one connection and
 * print every result. Batch stops at the first error unless `--ignore-error` is
 * present; an interactive error returns to the prompt. `input` controls ordinary
 * Enter submission, `-m` terminators, and trailing-backslash continuation;
 * `script` owns statement boundaries and error recovery.
 *
 * The hello checks the protocol, authenticates the user, and selects the database. Typed request settings
 * travel with each statement; formatted INSERT payloads stream separately.
 * Interactive output defaults to Table with a row summary, batch output
 * to undecorated TSV. Query `FORMAT`, CLI format options, and interactive
 * `\G` select rendering on the client.
 *
 * The terminal uses `rustyline` for editing, server-backed completion, and
 * multiline history stored in `system.client_history`. `help` opens the manual and `exit`
 * leaves. Batch input may come from repeated queries, files, positional SQL, or
 * stdin; `--interactive` runs a batch prelude and then the REPL on the same session.
 *
 * Every error prints one permanent-coded stderr line, preserving the server's
 * text exactly (see `protocol::error_response`).
 *
 * # Examples
 *
 * ```text
 * $ coordinatordb client --tcp 'coordinatordb://default@localhost/default'
 * coordinatordb client version 0.1.23 (official build).
 * Connecting to 127.0.0.1:24700 as user 'default' (database 'default').
 * Connected to coordinatordb server version 0.1.23.
 * coordinatordb SQL console. Type 'help' for commands, 'exit' or Ctrl+D to quit.
 * data> SELECT 1 AS one
 * ┌─one─┐
 * │   1 │
 * └─────┘
 *
 * 1 row in set. Elapsed: 0.001 sec.
 *
 * data> exit
 * ```
 */

use crate::args::ConsoleOptions;
use crate::connection_string::ConnectionString;
use crate::console::{self, ConsoleCommand};
use crate::error_line::OneLine;
use crate::help::man::{self, Style};
use crate::history::{self, HistoryTransport, ServerHistory};
use crate::input::{self, InputBuffer};
use crate::protocol::{
    ClientMetadata, MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, STATUS_ERROR, STATUS_OK,
    decode_completion, decode_error, decode_hello, decode_history, decode_result, message_size,
    read_frame, read_frame_with_limit, write_completion_request_with_limit,
    write_hello_v23_with_flags, write_hello_with_metadata, write_history_append_with_limit,
    write_history_load_with_limit, write_import_with_limit, write_insert_data, write_insert_end,
    write_insert_with_limit, write_query_settings_with_limit,
};
use crate::render::{Format, render, render_seekable, render_with_terminal};
use crate::script::{ErrorPolicy, execute_script};
use crate::summary::summary;
use crate::{CliResult, PRODUCT, VERSION};
use coordinator::{Error, ErrorCode, FormatOptions};
use coordinator_fileformat::output::{OutputSink, SeekableOutputSink};
use rustyline::completion::Completer;
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::{DefaultHistory, History};
use rustyline::validate::Validator;
use rustyline::{CompletionType, Config, Context, Editor, Helper};
use std::borrow::Cow;
use std::io::{self, BufWriter, IsTerminal, Seek, Write};
use std::net::TcpStream;
use std::time::Instant;

/** The fatal `IO_ERROR` for a connection the server closed. */
fn server_closed() -> Error {
    Error::new(ErrorCode::IoError, "server closed the connection")
}

/** The fatal `PROTOCOL_ERROR` for a response that breaks the protocol. */
fn invalid_response() -> Error {
    Error::new(ErrorCode::ProtocolError, "invalid server response")
}

/** Resolve one output name or report the client-side configuration error. */
fn named_format(name: &str) -> CliResult<Format> {
    Format::from_name(name).ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("Unknown output format {name}"),
        )
    })
}

fn requested_format(options: &ConsoleOptions) -> CliResult<Option<Format>> {
    options.format.as_deref().map(named_format).transpose()
}

fn requested_format_options(options: &ConsoleOptions) -> CliResult<FormatOptions> {
    coordinator::format_options_with_settings(&FormatOptions::default(), &options.settings)
}

fn statement_format_options(base: &FormatOptions, sql: &str) -> CliResult<(FormatOptions, bool)> {
    let ast = coordinator_sql::parse(sql)?;
    let [statement] = ast.statements.as_slice() else {
        return Ok((base.clone(), false));
    };
    let settings: &[coordinator_sql::Setting] = match statement {
        coordinator_sql::Statement::Select(select) => &select.settings,
        coordinator_sql::Statement::AlterTable(alter) => &alter.settings,
        coordinator_sql::Statement::Update(update) => &update.settings,
        coordinator_sql::Statement::Delete(delete) => &delete.settings,
        coordinator_sql::Statement::Merge(merge) => &merge.settings,
        coordinator_sql::Statement::Set(settings) => settings,
        _ => &[],
    };
    let is_set = matches!(statement, coordinator_sql::Statement::Set(_));
    Ok((
        coordinator::format_options_with_settings(base, settings)?,
        is_set,
    ))
}

#[cfg(unix)]
fn reopen_terminal_input() -> io::Result<()> {
    use std::os::fd::{AsRawFd, IntoRawFd};
    if io::stdin().is_terminal() {
        return Ok(());
    }
    let tty = std::fs::OpenOptions::new().read(true).open("/dev/tty")?;
    let fd = tty.as_raw_fd();
    if fd == 0 {
        let _ = tty.into_raw_fd();
        return Ok(());
    }
    // SAFETY: `fd` is an open file descriptor owned by `tty`, and duplicating onto fd 0 is valid
    // on Unix; any OS error is returned via `last_os_error`.
    if unsafe { libc::dup2(fd, 0) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(unix))]
fn reopen_terminal_input() -> io::Result<()> {
    Ok(())
}

/** Format the interactive connection line with user, target database, and optional TLS indicator. */
fn format_connecting_line(connection: &ConnectionString) -> String {
    if connection.tls {
        format!(
            "Connecting to {} as user '{}' (database '{}', TLS).",
            connection.address, connection.user, connection.database
        )
    } else {
        format!(
            "Connecting to {} as user '{}' (database '{}').",
            connection.address, connection.user, connection.database
        )
    }
}

/** Return a warning when the connected server reports a different release version than the client. */
fn format_version_mismatch_warning(client_version: &str, server_version: &str) -> Option<String> {
    (client_version != server_version).then(|| {
        format!(
            "Warning: client version ({client_version}) differs from server version ({server_version})."
        )
    })
}

/** Print the post-handshake interactive console banner and any client/server version warning. */
fn print_connected_banner(server: &ServerInfo) {
    eprintln!("Connected to {PRODUCT} server version {}.", server.version);
    if let Some(warning) = format_version_mismatch_warning(VERSION, &server.version) {
        eprintln!("{warning}");
    }
    eprintln!("{PRODUCT} SQL console. Type 'help' for commands, 'exit' or Ctrl+D to quit.");
}

/**
 * Connect with the parsed connection string and run the session until `exit` or the end of
 * stdin.
 *
 * In a terminal the banner goes to stderr: the client release and the address
 * before connecting (so a failed connection shows where it went), then the server
 * release and how to get help once the hello succeeded.
 *
 * Ordinary interactive Enter submits immediately; `-m` waits for its terminator.
 * Batch scripts are read fully and executed statement by statement. Every result
 * is printed to stdout (see [`Output`]).
 *
 * # Returns
 *
 * `Ok(true)` after an interactive session or a successful/ignored batch,
 * `Ok(false)` after the first unignored batch error or a refused session.
 *
 * # Errors
 *
 * * `IO_ERROR` `cannot connect to <addr>: ...` - no server is listening.
 * * `PROTOCOL_ERROR` `the server speaks protocol version N, this client speaks the current version` -
 *   the hello response names another protocol version.
 * * `IO_ERROR` `server closed the connection` - the server went away mid-session.
 * * `PROTOCOL_ERROR` - a response that breaks the protocol (`invalid server
 *   response`) or announces an oversized frame (`frame exceeds the configured limit`).
 * * `IO_ERROR` - stdin is not UTF-8 or cannot be read, or stdout cannot be written.
 * * The terminal cannot be set up: `IO_ERROR` for an I/O failure, otherwise
 *   `UNKNOWN_ERROR` (see `Error::report`).
 *
 * # Examples
 *
 * ```text
 * $ printf 'SELECT 1 AS one; SELECT 2 AS two;\n' | coordinatordb client --tcp 'coordinatordb://default@localhost/default'
 * 1
 * 2
 * ```
 */
pub fn run(
    connection: &ConnectionString,
    ask_password: bool,
    options: &ConsoleOptions,
) -> CliResult<bool> {
    let output_format = requested_format(options)?;
    let format_options = requested_format_options(options)?;
    let terminal = io::stdin().is_terminal();
    if terminal {
        eprintln!("{PRODUCT} client version {VERSION} (official build).");
        eprintln!("{}", format_connecting_line(connection));
    }
    let Some((stream, server)) = connect(connection, ask_password)? else {
        return Ok(false);
    };
    let stdout_terminal = io::stdout().is_terminal();
    let style = if stdout_terminal {
        Style::Bold
    } else {
        Style::Plain
    };
    let output = if terminal {
        Output::Interactive
    } else {
        Output::Batch
    };
    let history = terminal.then(Vec::new);
    let mut session = Session {
        stream,
        max_message_size: server.max_message_size,
        buffer: InputBuffer::default(),
        style,
        output,
        stdout_terminal,
        highlighting: std::env::var_os("COORDINATORDB_PLAYGROUND").is_some(),
        history,
        error_policy: if options.ignore_error {
            ErrorPolicy::Ignore
        } else {
            ErrorPolicy::Stop
        },
        multiline: options.multiline,
        output_format,
        format_options,
        settings: options.settings.clone(),
    };
    if !terminal {
        let succeeded = run_piped(&mut session)?;
        if !succeeded || !options.interactive {
            return Ok(succeeded);
        }
        reopen_terminal_input()?;
        session.output = Output::Interactive;
        session.history = Some(Vec::new());
    }
    print_connected_banner(&server);
    run_terminal(session, &server.database).map(|()| true)
}

/** Read all batch input, then execute it as one script on the session. */
fn run_piped(session: &mut Session) -> CliResult<bool> {
    let mut script = String::new();
    io::Read::read_to_string(&mut io::stdin().lock(), &mut script)?;
    let mut out = RenderDestination::stdout();
    session.submit_script(&script, &mut out)
}

/**
 * The session loop for a terminal: `rustyline` reads each line with the prompt for
 * `database` (see [`prompts`]), and the session is its helper, so Tab asks the
 * server for completions.
 *
 * Persisted history is loaded from `system.client_history` first (see `history`). Each
 * statement the session sends and each `help` command becomes one entry of the history,
 * and after every input line, also the last one, newly added entries are appended on the
 * server in one request, so a paste of many statements costs one round trip.
 *
 * # Errors
 *
 * The fatal errors of [`run`], and a terminal that cannot be switched to raw mode.
 */
fn run_terminal(session: Session, database: &str) -> CliResult<()> {
    // `List` works like bash and psql: the first Tab inserts the longest common
    // prefix of the candidates, the second lists them all. A statement run twice
    // in a row is recalled once.
    let config = Config::builder()
        .completion_type(CompletionType::List)
        .max_history_size(history::MAX_ENTRIES)
        .and_then(|builder| builder.history_ignore_dups(true))
        .map_err(|error| Error::report(&error))?
        .build();
    let mut editor = Editor::<Session, DefaultHistory>::with_config(config)
        .map_err(|error| Error::report(&error))?;
    let mut remote_history = ServerHistory::open(&session, editor.history_mut());
    editor.set_helper(Some(session));
    let (prompt, continuation) = prompts(database);
    let mut out = RenderDestination::stdout();
    loop {
        let continues = editor
            .helper()
            .is_some_and(|session| !session.buffer.is_empty());
        let mut entry = match editor.readline(if continues { &continuation } else { &prompt }) {
            Ok(entry) => entry,
            Err(ReadlineError::Eof) => {
                writeln!(out)?;
                let finished = session_of(&mut editor).finish(&mut out);
                remember(&mut editor, &mut remote_history, finished.is_ok())?;
                if finished.is_ok() {
                    remote_history.flush(session_of(&mut editor));
                }
                return finished.map(|_| ());
            }
            Err(ReadlineError::Interrupted) => return Ok(()),
            // An I/O failure keeps IO_ERROR; a terminal error from the OS is foreign.
            Err(error) => return Err(Error::report(&error)),
        };
        // A paste or recalled multiline statement remains one submission.
        entry.push('\n');
        let fed = session_of(&mut editor).feed_entry(entry, &mut out);
        // Saved before a fatal error ends the session when the connection is still usable.
        remember(&mut editor, &mut remote_history, fed.is_ok())?;
        if fed? == Step::Exit {
            remote_history.flush(session_of(&mut editor));
            return Ok(());
        }
    }
}

/** The session the editor holds as its helper. */
fn session_of(editor: &mut Editor<Session, DefaultHistory>) -> &mut Session {
    editor
        .helper_mut()
        .expect("run_terminal sets the helper before reading")
}

/**
 * Move the entries the session collected (see [`Session::history`]) into the
 * editor's history, and append newly added entries to `system.client_history`
 * when `persist` is true (see `ServerHistory::append`, which reports failures itself).
 *
 * # Errors
 *
 * None in practice: rustyline's in-memory history never fails to add an entry, but
 * its interface returns a `Result`.
 */
fn remember(
    editor: &mut Editor<Session, DefaultHistory>,
    store: &mut ServerHistory,
    persist: bool,
) -> CliResult<()> {
    let mut entries = session_of(editor).history.take().unwrap_or_default();
    let mut appended = Vec::new();
    for entry in entries.drain(..) {
        if editor
            .history_mut()
            .add_owned(entry.clone())
            .map_err(|error| Error::report(&error))?
        {
            appended.push(entry);
        }
    }
    // The emptied vector goes back, so its capacity is reused by the next line.
    session_of(editor).history = Some(entries);
    if persist && !appended.is_empty() {
        store.append(session_of(editor), &appended);
    }
    Ok(())
}

/**
 * The prompts for a session on `database`: the name followed by `> ` for a new
 * statement, and `...> ` for its continuation lines, right-aligned under the name
 * so both `>` stay in one column. Control characters in the name print as `?`, so
 * a file name cannot inject terminal escape sequences.
 *
 * # Returns
 *
 * The main prompt and the continuation prompt.
 *
 * # Examples
 *
 * ```text
 * prompts("data") -> ("data> ", " ...> ")
 * prompts("db")   -> ("db> ",   "..> ")
 * ```
 */
fn prompts(database: &str) -> (String, String) {
    let name: String = database
        .chars()
        .map(|character| {
            if character.is_control() {
                '?'
            } else {
                character
            }
        })
        .collect();
    let width = name.chars().count();
    let dots = &"..."[..width.min(3)];
    (format!("{name}> "), format!("{dots:>width$}> "))
}

/**
 * How [`submit`] prints a result, chosen like the console chooses its
 * default format: by whether the session is interactive.
 */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Output {
    /**
     * Pipes and `--query`: [`Format::TSV`], nothing else, so scripts can
     * parse the output.
     */
    Batch,
    /**
     * A terminal: [`Format::TABLE`], then an empty line, the row count
     * and the elapsed time (see [`summary`]), and an empty line before the next
     * prompt.
     */
    Interactive,
}

enum RenderDestination<'a> {
    Stream(Box<dyn OutputSink + 'a>),
    Seekable(Box<dyn SeekableOutputSink + 'a>),
}

impl<'a> RenderDestination<'a> {
    fn stdout() -> Self {
        // On BSD/macOS, `lseek(0, SEEK_CUR)` succeeds on TTY character devices even though a
        // terminal is not a seekable regular file; keep terminals on the streaming path so
        // TTY-aware formats receive terminal context and dimensions.
        // Duplicate fd 1 rather than opening `/dev/stdout` so Linux preserves the existing open
        // file description (offset and `O_APPEND`), and stay on the streaming path when `O_APPEND`
        // is set so `>>` appends are never clobbered by seeks.
        #[cfg(unix)]
        if !io::stdout().is_terminal() {
            use std::os::fd::FromRawFd;
            // SAFETY: `fcntl(STDOUT_FILENO, F_GETFL)` queries status flags on fd 1 without mutating state.
            let flags = unsafe { libc::fcntl(libc::STDOUT_FILENO, libc::F_GETFL) };
            if flags >= 0 && (flags & libc::O_APPEND) == 0 {
                // SAFETY: `dup(STDOUT_FILENO)` returns a newly owned fd (or -1 on error).
                let dup_fd = unsafe { libc::dup(libc::STDOUT_FILENO) };
                if dup_fd >= 0 {
                    // SAFETY: `dup_fd` is a valid, freshly duplicated file descriptor owned solely by `file`.
                    let mut file = unsafe { std::fs::File::from_raw_fd(dup_fd) };
                    if file.stream_position().is_ok() {
                        return Self::Seekable(Box::new(file));
                    }
                }
            }
        }
        Self::Stream(Box::new(io::stdout()))
    }

    fn render_result(
        &mut self,
        result: &crate::protocol::ResultSet<'_>,
        format: Format,
        style: Style,
        options: &FormatOptions,
        is_terminal: bool,
    ) -> CliResult<()> {
        match self {
            Self::Stream(out) => {
                let mut out = BufWriter::new(&mut **out);
                render_with_terminal(result, format, style, options, is_terminal, &mut out)?;
                out.flush()?;
                Ok(())
            }
            Self::Seekable(out) => render_seekable(result, format, style, options, &mut **out),
        }
    }
}

impl Write for RenderDestination<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Stream(out) => out.write(bytes),
            Self::Seekable(out) => out.write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Stream(out) => out.flush(),
            Self::Seekable(out) => out.flush(),
        }
    }
}

/** What the session loop does after a line. */
#[derive(PartialEq)]
enum Step {
    /** Read the next line. */
    Continue,
    /** The user typed `exit`. */
    Exit,
}

/** What the server reported in its hello response. */
struct ServerInfo {
    /** The server release (`0.1.0`). */
    version: String,
    /** The name of the served database (`data`). */
    database: String,
    /** The frame payload limit advertised by the server. */
    max_message_size: usize,
}

/**
 * One client session: the connection, the statement being typed, how headings
 * (manual sections, the column names of a result table) are printed, how results
 * are printed, and in a terminal the entries for the history. In a terminal it is
 * also the `rustyline` helper, so a completion request sees the earlier lines of
 * the statement.
 */
struct Session {
    stream: crate::tls::ClientStream,
    max_message_size: usize,
    buffer: InputBuffer,
    style: Style,
    output: Output,
    stdout_terminal: bool,
    highlighting: bool,
    /**
     * The history entries (see `history`) collected since [`run_terminal`] last
     * took them, in order: each statement sent, a statement typed on several lines
     * as one entry, and each `help` command line, without the final line break.
     * `exit` and the statement it discards are not entries. `None` with
     * piped input, which keeps no history.
     */
    history: Option<Vec<String>>,
    error_policy: ErrorPolicy,
    multiline: bool,
    output_format: Option<Format>,
    format_options: FormatOptions,
    settings: Vec<coordinator_sql::Setting>,
}

impl Session {
    /** Handle one rustyline entry; pasted multiline text arrives in this same call. */
    fn feed_entry(
        &mut self,
        mut entry: String,
        out: &mut RenderDestination<'_>,
    ) -> CliResult<Step> {
        let lines: Vec<&str> = entry
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect();
        let imports: Option<Vec<&str>> = if lines.len() > 1 {
            lines
                .into_iter()
                .map(
                    |line| match console::recognize(line, self.buffer.is_empty()) {
                        Some(ConsoleCommand::Import(upload)) => Some(upload),
                        _ => None,
                    },
                )
                .collect()
        } else {
            None
        };
        if let Some(uploads) = imports {
            record(&mut self.history, &entry);
            for upload in uploads {
                self.import(upload, out)?;
            }
            return Ok(Step::Continue);
        }
        if self.buffer.is_empty()
            && entry.lines().count() > 1
            && entry.lines().any(|line| {
                matches!(
                    console::recognize(line, true),
                    Some(ConsoleCommand::Import(_))
                )
            })
        {
            record(&mut self.history, &entry);
            return self.feed_mixed_entry(&entry, out);
        }
        match console::recognize(&entry, self.buffer.is_empty()) {
            Some(ConsoleCommand::Exit) => return Ok(Step::Exit),
            Some(ConsoleCommand::Help(topic)) => {
                record(&mut self.history, &entry);
                man::show(topic, self.style, out)?;
                return Ok(Step::Continue);
            }
            Some(ConsoleCommand::Import(upload)) => {
                record(&mut self.history, &entry);
                self.import(upload, out)?;
                return Ok(Step::Continue);
            }
            None => {}
        }
        if input::strip_extender(&mut entry) {
            self.buffer.push(&entry);
            return Ok(Step::Continue);
        }
        self.buffer.push(&entry);
        if self.multiline && !input::terminated(self.buffer.as_str()) {
            return Ok(Step::Continue);
        }
        self.send(out)?;
        Ok(Step::Continue)
    }

    /** Execute SQL and console imports from one pasted entry in their original order. */
    fn feed_mixed_entry(
        &mut self,
        entry: &str,
        out: &mut RenderDestination<'_>,
    ) -> CliResult<Step> {
        let mut sql = String::new();
        for line in entry.lines() {
            let import = match console::recognize(line, true) {
                Some(ConsoleCommand::Import(upload)) => Some(upload),
                _ => None,
            };
            if let Some(upload) = import {
                if sql.is_empty() {
                    self.import(upload, out)?;
                    continue;
                }
                if complete_sql_script(&sql) {
                    if !self.submit_script(&sql, out)? {
                        return Ok(Step::Continue);
                    }
                    sql.clear();
                    self.import(upload, out)?;
                    continue;
                }
            }
            sql.push_str(line);
            sql.push('\n');
        }
        if sql.trim().is_empty() {
            return Ok(Step::Continue);
        }
        if input::strip_extender(&mut sql) {
            self.buffer.push(&sql);
            return Ok(Step::Continue);
        }
        if self.multiline && !input::terminated(&sql) {
            self.buffer.push(&sql);
            return Ok(Step::Continue);
        }
        self.submit_script(&sql, out)?;
        Ok(Step::Continue)
    }

    /**
     * End of input: send an unfinished statement anyway, so the server reports
     * its error.
     *
     * # Errors
     *
     * The fatal errors of [`submit`].
     */
    fn finish(&mut self, out: &mut RenderDestination<'_>) -> CliResult<bool> {
        if self.buffer.has_sql() {
            self.submit_buffer(out)
        } else {
            Ok(true)
        }
    }

    /** Submit a terminal buffer, returning to the prompt even after an SQL error. */
    fn send(&mut self, out: &mut RenderDestination<'_>) -> CliResult<()> {
        self.submit_buffer(out).map(|_| ())
    }

    /** Execute the buffered script statement by statement and then clear it. */
    fn submit_buffer(&mut self, out: &mut RenderDestination<'_>) -> CliResult<bool> {
        let buffer = std::mem::take(&mut self.buffer);
        if self.output == Output::Interactive && !buffer.has_sql() {
            return Ok(true);
        }
        record(&mut self.history, buffer.as_str());
        self.submit_script(buffer.as_str(), out)
    }

    /** Execute any script; interactive submissions always stop their remainder on error. */
    fn submit_script(&mut self, script: &str, out: &mut RenderDestination<'_>) -> CliResult<bool> {
        let policy = if self.output == Output::Interactive {
            ErrorPolicy::Stop
        } else {
            self.error_policy
        };
        let trimmed = script.trim_end();
        let (script, vertical) = if self.output == Output::Interactive && trimmed.ends_with("\\G;")
        {
            (&script[..trimmed.len() - 3], true)
        } else if self.output == Output::Interactive && trimmed.ends_with("\\G") {
            (&script[..trimmed.len() - 2], true)
        } else {
            (script, false)
        };
        if self.output == Output::Interactive
            && matches!(coordinator_sql::parse_statement_prefix(script), Ok(None))
        {
            eprintln!(
                "{}",
                OneLine(Error::new(ErrorCode::SyntaxError, "Empty query"))
            );
            return Ok(false);
        }
        execute_script(script, policy, |sql, query_format, formatted_insert| {
            if let Some(insert) = formatted_insert {
                let statement = StatementOptions {
                    settings: &self.settings,
                    format_options: &self.format_options,
                    output_format: None,
                    stdout_terminal: self.stdout_terminal,
                };
                return submit_insert(
                    &self.stream,
                    out,
                    insert,
                    self.output,
                    self.style,
                    self.max_message_size,
                    statement,
                );
            }
            let (format_options, is_set) = match statement_format_options(&self.format_options, sql)
            {
                Ok(parsed) => parsed,
                Err(error) => {
                    eprintln!("{}", OneLine(error));
                    return Ok(false);
                }
            };
            let mut statement = StatementOptions {
                settings: &self.settings,
                format_options: &format_options,
                output_format: None,
                stdout_terminal: self.stdout_terminal,
            };
            let format = if vertical {
                if query_format.is_some() {
                    eprintln!(
                        "{}",
                        OneLine(Error::new(
                            ErrorCode::SyntaxError,
                            "Cannot use FORMAT and \\G at the same time"
                        ))
                    );
                    return Ok(false);
                }
                Some(Format::RECORDS)
            } else if let Some(name) = query_format {
                match named_format(name) {
                    Ok(format) => Some(format),
                    Err(error) => {
                        eprintln!("{}", OneLine(error));
                        return Ok(false);
                    }
                }
            } else {
                self.output_format
            };
            statement.output_format = format;
            let succeeded = submit(
                &self.stream,
                out,
                sql,
                self.output,
                self.style,
                self.max_message_size,
                statement,
            )?;
            if succeeded && is_set {
                self.format_options = format_options;
            }
            Ok(succeeded)
        })
    }

    /** Import an uploaded file through this connection and print the actual table name. */
    fn import(&mut self, upload: &str, out: &mut RenderDestination<'_>) -> CliResult<()> {
        let mut stream = &self.stream;
        if let Err(error) = write_import_with_limit(&mut stream, upload, self.max_message_size) {
            let error = map_unsent_request_error(error, "Import request", self.max_message_size)?;
            eprintln!("{}", OneLine(error));
            return Ok(());
        }
        let response = read_frame_with_limit(&mut stream, self.max_message_size)
            .map_err(closed)?
            .ok_or_else(server_closed)?;
        match response.split_first() {
            Some((&STATUS_OK, body)) => {
                let table = std::str::from_utf8(body)
                    .map_err(|_| Error::new(ErrorCode::ProtocolError, "invalid server response"))?;
                writeln!(out, "Created table {}.\n", table)?;
                out.flush()?;
                Ok(())
            }
            Some((&STATUS_ERROR, body)) => {
                let (_, text) = decode_error(body).ok_or_else(invalid_response)?;
                eprintln!("{}", OneLine(text));
                Ok(())
            }
            _ => Err(invalid_response()),
        }
    }

    /**
     * Ask the server for the completions of the word that ends at byte `pos` of
     * `line`, the current line of the statement in [`Session::buffer`].
     *
     * # Returns
     *
     * The start of the word in `line` and the candidates, or `None` when there is
     * nothing to offer: the server answered with an error, the connection failed
     * (the next statement reports that), the text is too long for one request, or
     * the word starts on an earlier line, where the editor cannot replace it.
     */
    fn completions(&self, line: &str, pos: usize) -> Option<(usize, Vec<String>)> {
        let earlier = self.buffer.as_str();
        let text = [earlier, line].concat();
        let mut stream = &self.stream;
        write_completion_request_with_limit(
            &mut stream,
            &text,
            earlier.len() + pos,
            self.max_message_size,
        )
        .ok()?;
        let response = read_frame_with_limit(&mut stream, self.max_message_size).ok()??;
        let (&status, body) = response.split_first()?;
        if status != STATUS_OK {
            return None;
        }
        let (start, candidates) = decode_completion(body)?;
        // Check the offset against the line: `rustyline` panics on a range that is out
        // of bounds or splits a character.
        let start = start
            .checked_sub(earlier.len())
            .filter(|&start| start <= pos && line.is_char_boundary(start))?;
        Some((start, candidates.into_iter().map(str::to_owned).collect()))
    }
}

impl HistoryTransport for Session {
    fn load_history(&self, limit: usize) -> Result<Vec<String>, String> {
        let mut stream = &self.stream;
        write_history_load_with_limit(&mut stream, limit, self.max_message_size)
            .map_err(|e| OneLine(closed(e)).to_string())?;
        let response = read_frame_with_limit(&mut stream, self.max_message_size)
            .map_err(|e| OneLine(closed(e)).to_string())?
            .ok_or_else(|| OneLine(server_closed()).to_string())?;
        match response.split_first() {
            Some((&STATUS_OK, body)) => decode_history(body)
                .map(|entries| entries.into_iter().map(str::to_owned).collect())
                .ok_or_else(|| OneLine(invalid_response()).to_string()),
            Some((&STATUS_ERROR, body)) => {
                let (_, text) =
                    decode_error(body).ok_or_else(|| OneLine(invalid_response()).to_string())?;
                Err(OneLine(text).to_string())
            }
            _ => Err(OneLine(invalid_response()).to_string()),
        }
    }

    fn append_history(&self, entries: &[String]) -> Result<(), String> {
        let max_entry = self.max_message_size.saturating_sub(9);
        let mut idx = 0;
        while idx < entries.len() {
            if entries[idx].is_empty() || entries[idx].len() > max_entry {
                idx += 1;
                continue;
            }
            let start = idx;
            let mut used = 5usize; // kind + count
            while idx < entries.len() {
                let needed = 4usize.saturating_add(entries[idx].len());
                if used.saturating_add(needed) > self.max_message_size {
                    break;
                }
                used += needed;
                idx += 1;
            }
            if idx == start {
                idx += 1;
                continue;
            }
            let chunk = &entries[start..idx];
            let mut stream = &self.stream;
            write_history_append_with_limit(&mut stream, chunk, self.max_message_size)
                .map_err(|e| OneLine(closed(e)).to_string())?;
            let response = read_frame_with_limit(&mut stream, self.max_message_size)
                .map_err(|e| OneLine(closed(e)).to_string())?
                .ok_or_else(|| OneLine(server_closed()).to_string())?;
            match response.split_first() {
                Some((&STATUS_OK, [])) => {}
                Some((&STATUS_ERROR, body)) => {
                    let (_, text) = decode_error(body)
                        .ok_or_else(|| OneLine(invalid_response()).to_string())?;
                    return Err(OneLine(text).to_string());
                }
                _ => return Err(OneLine(invalid_response()).to_string()),
            }
        }
        Ok(())
    }

    fn flush_history(&self) -> Result<(), String> {
        let mut stream = &self.stream;
        write_history_append_with_limit(&mut stream, &[], self.max_message_size)
            .map_err(|e| OneLine(closed(e)).to_string())?;
        let response = read_frame_with_limit(&mut stream, self.max_message_size)
            .map_err(|e| OneLine(closed(e)).to_string())?
            .ok_or_else(|| OneLine(server_closed()).to_string())?;
        match response.split_first() {
            Some((&STATUS_OK, [])) => Ok(()),
            Some((&STATUS_ERROR, body)) => {
                let (_, text) =
                    decode_error(body).ok_or_else(|| OneLine(invalid_response()).to_string())?;
                Err(OneLine(text).to_string())
            }
            _ => Err(OneLine(invalid_response()).to_string()),
        }
    }
}

impl Completer for Session {
    type Candidate = String;

    /**
     * Tab: the server's completions of the word before the cursor. Failures give no
     * candidates rather than an error, which would end `readline`.
     */
    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<String>)> {
        Ok(self.completions(line, pos).unwrap_or((pos, Vec::new())))
    }
}

// The editor needs a full `Helper`; hints and validation keep their defaults
// (none), because statements are finished by `InputBuffer`, not by the editor.
impl Hinter for Session {
    type Hint = String;
}
impl Highlighter for Session {
    fn highlight<'l>(&self, line: &'l str, _pos: usize) -> Cow<'l, str> {
        if self.highlighting {
            highlight_sql(line)
        } else {
            Cow::Borrowed(line)
        }
    }

    fn highlight_char(
        &self,
        _line: &str,
        _pos: usize,
        _kind: rustyline::highlight::CmdKind,
    ) -> bool {
        self.highlighting
    }
}
impl Validator for Session {}
impl Helper for Session {}

/** Color SQL keywords, functions, literals, and comments; ordinary text keeps the terminal foreground. */
fn highlight_sql(line: &str) -> Cow<'_, str> {
    use coordinator_sql::TokenKind;

    let parsed = coordinator_sql::tokenize_lossy(line);
    let keyword_mask =
        coordinator_sql::highlight_keywords(&line[..parsed.error_start.unwrap_or(line.len())]);
    let mut highlighted = String::with_capacity(line.len() + 64);
    let mut offset = 0;
    for (index, token) in parsed.tokens.iter().enumerate() {
        if token.kind == TokenKind::Eof {
            break;
        }
        push_sql_trivia(&mut highlighted, &line[offset..token.start]);
        let style = match &token.kind {
            TokenKind::Keyword(_) | TokenKind::Ident
                if keyword_mask.get(index).copied().unwrap_or(false) =>
            {
                Some("\x1b[1;34m")
            }
            TokenKind::Str(_) | TokenKind::Blob(_) => Some("\x1b[38;5;58m"),
            TokenKind::Number(_) => Some("\x1b[90m"),
            TokenKind::Param(_) => Some("\x1b[36m"),
            _ => None,
        };
        if let Some(style) = style {
            push_sql_span(&mut highlighted, token.text(line), style);
        } else {
            highlighted.push_str(token.text(line));
        }
        offset = token.end;
    }
    let error_start = parsed.error_start.unwrap_or(line.len());
    push_sql_trivia(&mut highlighted, &line[offset..error_start]);
    if let Some(start) = parsed.error_start {
        let rest = &line[start..];
        let style = match rest.as_bytes() {
            [b'\'' | b'$', ..] | [b'x' | b'X' | b'b' | b'B', b'\'', ..] => Some("\x1b[38;5;124m"),
            [b'"' | b'`', ..] => None,
            _ => Some("\x1b[38;5;203m"),
        };
        if let Some(style) = style {
            push_sql_span(&mut highlighted, rest, style);
        } else {
            highlighted.push_str(rest);
        }
    }
    if highlighted == line {
        Cow::Borrowed(line)
    } else {
        Cow::Owned(highlighted)
    }
}

/** Append one source span with an ANSI style, preserving its exact text. */
fn push_sql_span(out: &mut String, text: &str, style: &str) {
    if text.is_empty() {
        return;
    }
    out.push_str(style);
    out.push_str(text);
    out.push_str("\x1b[0m");
}

/** Append whitespace unchanged and color every engine-supported comment in a token gap. */
fn push_sql_trivia(out: &mut String, text: &str) {
    let bytes = text.as_bytes();
    let mut plain = 0;
    let mut at = 0;
    while at < bytes.len() {
        let pair = (bytes[at], bytes.get(at + 1).copied());
        let line_comment = matches!(
            pair,
            (b'-', Some(b'-')) | (b'/', Some(b'/')) | (b'#', Some(b'!' | b' '))
        );
        let block_comment = pair == (b'/', Some(b'*'));
        if !line_comment && !block_comment {
            at += 1;
            continue;
        }
        out.push_str(&text[plain..at]);
        let end = if line_comment {
            bytes[at..]
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(bytes.len(), |offset| at + offset)
        } else {
            sql_block_comment_end(bytes, at)
        };
        push_sql_span(out, &text[at..end], "\x1b[90m");
        at = end;
        plain = end;
    }
    out.push_str(&text[plain..]);
}

/** Find the end of a possibly nested block comment, including an unterminated trailing one. */
fn sql_block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1usize;
    let mut at = start + 2;
    while at < bytes.len() {
        match (bytes[at], bytes.get(at + 1).copied()) {
            (b'/', Some(b'*')) => {
                depth += 1;
                at += 2;
            }
            (b'*', Some(b'/')) => {
                depth -= 1;
                at += 2;
                if depth == 0 {
                    return at;
                }
            }
            _ => at += 1,
        }
    }
    bytes.len()
}

/** Whether `script` contains only complete SQL statements and their trailing trivia. */
fn complete_sql_script(script: &str) -> bool {
    let mut offset = 0;
    let mut statement = false;
    while !script[offset..].trim().is_empty() {
        match coordinator_sql::parse_statement_prefix(&script[offset..]) {
            Ok(Some(coordinator_sql::StatementPrefix::Statement { consumed, .. })) => {
                offset += consumed;
                statement = true;
            }
            Ok(Some(coordinator_sql::StatementPrefix::Empty { consumed })) => {
                offset += consumed;
            }
            _ => return false,
        }
    }
    statement
}

/**
 * Add `text` to `history` (see [`Session::history`]) without its trailing
 * whitespace, when the session keeps one. A free function, so it can borrow the
 * history while the caller reads the statement from the session's buffer.
 *
 * # Examples
 *
 * ```text
 * record(&mut history, "SELECT 1,\n  2\n");   // history ends with "SELECT 1,\n  2"
 * ```
 */
fn record(history: &mut Option<Vec<String>>, text: &str) {
    if let Some(history) = history {
        history.push(text.trim_end().to_owned());
    }
}

/**
 * Execute repeated query strings and query files in argument order, or read batch
 * stdin. Statements run separately on one connection and every result is printed.
 * `--interactive` continues into the REPL on that same connection.
 *
 * # Returns
 *
 * `Ok(true)` after successful or ignored batch input and an optional REPL,
 * `Ok(false)` after the first unignored batch error or a refused session.
 *
 * # Errors
 *
 * The same fatal errors as [`run`]: `cannot connect to <addr>: ...`, `server
 * closed the connection`, `invalid server response`, or a failed write to stdout.
 *
 * # Examples
 *
 * ```text
 * $ coordinatordb --tcp 'coordinatordb://default@localhost/default' --query "SELECT 1 AS one"
 * 1
 *
 * $ coordinatordb --tcp 'coordinatordb://default@localhost/default' --query "SELECT * FROM nope"; echo "exit code $?"
 * CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope
 * exit code 1
 * ```
 */
pub fn run_query(
    connection: &ConnectionString,
    ask_password: bool,
    queries: &[String],
    files: &[std::path::PathBuf],
    options: &ConsoleOptions,
) -> CliResult<bool> {
    let output_format = requested_format(options)?;
    let format_options = requested_format_options(options)?;
    let Some((stream, server)) = connect(connection, ask_password)? else {
        return Ok(false);
    };
    let mut session = Session {
        stream,
        max_message_size: server.max_message_size,
        buffer: InputBuffer::default(),
        style: Style::Plain,
        output: Output::Batch,
        stdout_terminal: io::stdout().is_terminal(),
        highlighting: false,
        history: None,
        error_policy: if options.ignore_error {
            ErrorPolicy::Ignore
        } else {
            ErrorPolicy::Stop
        },
        multiline: options.multiline,
        output_format,
        format_options,
        settings: options.settings.clone(),
    };
    let mut out = RenderDestination::stdout();
    let mut succeeded = true;
    for sql in queries {
        succeeded = session.submit_script(sql, &mut out)?;
        if !succeeded {
            break;
        }
    }
    if succeeded {
        for path in files {
            let sql = std::fs::read_to_string(path)?;
            succeeded = session.submit_script(&sql, &mut out)?;
            if !succeeded {
                break;
            }
        }
    }
    let no_sources = queries.is_empty() && files.is_empty();
    if succeeded && no_sources && !io::stdin().is_terminal() {
        let mut sql = String::new();
        io::Read::read_to_string(&mut io::stdin().lock(), &mut sql)?;
        succeeded = session.submit_script(&sql, &mut out)?;
    }
    if !succeeded {
        return Ok(false);
    }
    if options.interactive || (no_sources && io::stdin().is_terminal()) {
        reopen_terminal_input()?;
        drop(out);
        session.output = Output::Interactive;
        session.style = if io::stdout().is_terminal() {
            Style::Bold
        } else {
            Style::Plain
        };
        session.history = Some(Vec::new());
        print_connected_banner(&server);
        run_terminal(session, &server.database).map(|()| true)
    } else {
        Ok(true)
    }
}

#[cfg(unix)]
fn prompt_password() -> CliResult<String> {
    use std::os::fd::AsRawFd;

    struct EchoGuard {
        fd: std::os::fd::RawFd,
        original: libc::termios,
    }
    impl Drop for EchoGuard {
        fn drop(&mut self) {
            // SAFETY: `self.fd` stays open until `terminal` drops after `_guard`, and
            // `self.original` was populated by `tcgetattr` on that same descriptor.
            unsafe {
                libc::tcsetattr(self.fd, libc::TCSANOW, &self.original);
            }
        }
    }

    let terminal = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")?;
    let fd = terminal.as_raw_fd();
    let mut original = std::mem::MaybeUninit::<libc::termios>::uninit();
    // SAFETY: `fd` is an open TTY descriptor and `original.as_mut_ptr()` is valid for writing a
    // `libc::termios` struct.
    if unsafe { libc::tcgetattr(fd, original.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: `tcgetattr` returned 0 above, so `original` is fully initialized.
    let original = unsafe { original.assume_init() };
    let mut hidden = original;
    hidden.c_lflag &= !(libc::ECHO | libc::ECHONL);
    // SAFETY: `fd` is an open TTY descriptor and `hidden` is a valid initialized `libc::termios`.
    if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &hidden) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // rpassword prints its prompt before configuring the terminal. Disabling echo first
    // closes that race; its own mode changes and restoration compose with this guard.
    let _guard = EchoGuard { fd, original };
    rpassword::prompt_password("Password: ").map_err(|error| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot read a hidden password from the terminal: {error}"),
        )
    })
}

#[cfg(not(unix))]
fn prompt_password() -> CliResult<String> {
    rpassword::prompt_password("Password: ").map_err(|error| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot read a hidden password from the terminal: {error}"),
        )
    })
}

/**
 * Connect to the parsed address and exchange an authenticated hello. `TCP_NODELAY` is set,
 * since every request is one small frame followed by a wait for the response.
 *
 * # Returns
 *
 * The connection, ready for queries, and what the server reported about itself;
 * or `None` when the server answered the hello with a protocol or authentication
 * error, which is then printed to stderr as the server sent it.
 *
 * # Errors
 *
 * * `IO_ERROR` `cannot connect to <addr>: ...` - no server is listening, or the
 *   socket option cannot be set.
 * * `PROTOCOL_ERROR` `the server speaks protocol version N, this client speaks the current version`.
 * * `IO_ERROR` `server closed the connection`, `PROTOCOL_ERROR` `invalid server
 *   response`.
 */
fn connect(
    connection: &ConnectionString,
    ask_password: bool,
) -> CliResult<Option<(crate::tls::ClientStream, ServerInfo)>> {
    let prompted = ask_password.then(prompt_password).transpose()?;
    let password = prompted.as_deref().unwrap_or_else(|| connection.password());
    let client_name = if std::env::var_os("COORDINATORDB_PLAYGROUND").is_some() {
        "CoordinatorDB Playground"
    } else {
        "CoordinatorDB client"
    };
    let os_user = crate::system::os_user();
    let hostname = crate::system::hostname();
    let agent = crate::system::client_agent();
    let open_and_hello = |use_legacy_v23: bool| -> CliResult<
        Result<(crate::tls::ClientStream, ServerInfo), (u16, String)>,
    > {
        let addr = &connection.address;
        let cannot_connect =
            |error: io::Error| Error::from(error).with_context(format!("cannot connect to {addr}"));
        let stream = TcpStream::connect(addr).map_err(cannot_connect)?;
        stream.set_nodelay(true).map_err(cannot_connect)?;
        let mut stream = crate::tls::connect(stream, connection)?;
        let meta = ClientMetadata {
            os_user: &os_user,
            client_hostname: &hostname,
            client_agent: &agent,
            client_revision: u64::from(if use_legacy_v23 { 23 } else { PROTOCOL_VERSION }),
        };
        if use_legacy_v23 {
            write_hello_v23_with_flags(
                &mut stream,
                0,
                client_name,
                VERSION,
                &connection.user,
                password,
                &connection.database,
                meta,
            )
            .map_err(closed)?;
        } else {
            write_hello_with_metadata(
                &mut stream,
                client_name,
                VERSION,
                &connection.user,
                password,
                &connection.database,
                meta,
            )
            .map_err(closed)?;
        }
        let response = read_frame(&mut stream)
            .map_err(closed)?
            .ok_or_else(server_closed)?;
        match response.split_first() {
            Some((&STATUS_OK, body)) => {
                let hello = decode_hello(body).ok_or_else(invalid_response)?;
                if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&hello.protocol) {
                    let message = format!(
                        "the server speaks protocol version {}, this client supports {MIN_PROTOCOL_VERSION}..={PROTOCOL_VERSION}",
                        hello.protocol
                    );
                    return Err(Error::new(ErrorCode::IncompatibleProtocolVersion, message));
                }
                let server = ServerInfo {
                    version: hello.version.to_owned(),
                    database: hello.database.to_owned(),
                    max_message_size: hello.max_message_size as usize,
                };
                Ok(Ok((stream, server)))
            }
            Some((&STATUS_ERROR, body)) => {
                let (code, text) = decode_error(body).ok_or_else(invalid_response)?;
                Ok(Err((code, text.to_owned())))
            }
            _ => Err(invalid_response()),
        }
    };

    match open_and_hello(false)? {
        Ok(connected) => Ok(Some(connected)),
        Err((code, _))
            if ErrorCode::from_number(code) == Some(ErrorCode::ProtocolError)
                && MIN_PROTOCOL_VERSION < PROTOCOL_VERSION =>
        {
            // One-step transparent downgrade for legacy v23 (`0.1.49`) servers.
            match open_and_hello(true)? {
                Ok(connected) => Ok(Some(connected)),
                Err((_, text)) => {
                    eprintln!("{}", OneLine(&text));
                    Ok(None)
                }
            }
        }
        Err((_, text)) => {
            // The server's own line, with its code: wrapping it would hide the code.
            eprintln!("{}", OneLine(&text));
            Ok(None)
        }
    }
}

/**
 * Send `sql` as one request and print the response.
 *
 * A result is printed to `out` as `output` says, with the column names of a table
 * in `style`. An SQL error is printed to stderr exactly as the server sent it and
 * is not an `Err`, so an interactive session continues. SQL that does not fit in
 * the server's negotiated frame limit is reported the same way, as
 * `REQUEST_TOO_LARGE`, without being sent.
 *
 * The elapsed time of [`Output::Interactive`] runs from sending the request to
 * receiving the whole response: the server's work and the network, without the
 * printing.
 *
 * # Returns
 *
 * `Ok(true)` when the server ran the SQL, `Ok(false)` after an SQL error.
 *
 * # Errors
 *
 * `IO_ERROR` `server closed the connection`, `PROTOCOL_ERROR` `invalid server
 * response` (also for a result set that does not decode), or `IO_ERROR` for a
 * failed write to `out`.
 */
#[derive(Clone, Copy)]
struct StatementOptions<'a> {
    settings: &'a [coordinator_sql::Setting],
    format_options: &'a FormatOptions,
    output_format: Option<Format>,
    stdout_terminal: bool,
}

fn submit_insert(
    mut stream: &crate::tls::ClientStream,
    out: &mut RenderDestination<'_>,
    insert: &coordinator_sql::FormattedInsert,
    output: Output,
    style: Style,
    max_message_size: usize,
    statement: StatementOptions<'_>,
) -> CliResult<bool> {
    let started = Instant::now();
    if let Err(error) = write_insert_with_limit(
        &mut stream,
        &insert.prefix,
        &insert.format,
        statement.settings,
        max_message_size,
    ) {
        let error = map_unsent_request_error(error, "SQL", max_message_size)?;
        eprintln!("{}", OneLine(error));
        return Ok(false);
    }
    let chunk_size = (64 * 1024).min(max_message_size.saturating_sub(1)).max(1);
    for chunk in insert.data.as_bytes().chunks(chunk_size) {
        write_insert_data(&mut stream, chunk, max_message_size).map_err(closed)?;
    }
    let values_terminated =
        insert.format.eq_ignore_ascii_case("sql_values") && insert.data.trim_end().ends_with(';');
    if !values_terminated && !io::stdin().is_terminal() {
        if !insert.data.is_empty() && !insert.data.ends_with(['\n', '\r']) {
            write_insert_data(&mut stream, b"\n", max_message_size).map_err(closed)?;
        }
        let mut input = io::stdin().lock();
        let mut chunk = vec![0u8; chunk_size];
        loop {
            let read = io::Read::read(&mut input, &mut chunk)?;
            if read == 0 {
                break;
            }
            write_insert_data(&mut stream, &chunk[..read], max_message_size).map_err(closed)?;
        }
    }
    write_insert_end(&mut stream, max_message_size).map_err(closed)?;
    let response = read_frame_with_limit(&mut stream, max_message_size)
        .map_err(closed)?
        .ok_or_else(server_closed)?;
    let elapsed = started.elapsed();
    let Some((&status, body)) = response.split_first() else {
        return Err(invalid_response());
    };
    match status {
        STATUS_OK => {
            let result = decode_result(body).ok_or_else(invalid_response)?;
            if output == Output::Interactive {
                let mut out = BufWriter::new(out);
                render(
                    &result,
                    Format::TABLE,
                    style,
                    statement.format_options,
                    &mut out,
                )?;
                writeln!(out, "\n{}\n", summary(0, elapsed))?;
                out.flush()?;
            }
            Ok(true)
        }
        STATUS_ERROR => {
            let (_, text) = decode_error(body).ok_or_else(invalid_response)?;
            eprintln!("{}", OneLine(text));
            Ok(false)
        }
        _ => Err(invalid_response()),
    }
}

fn submit(
    mut stream: &crate::tls::ClientStream,
    out: &mut RenderDestination<'_>,
    sql: &str,
    output: Output,
    style: Style,
    max_message_size: usize,
    statement: StatementOptions<'_>,
) -> CliResult<bool> {
    // The payload is the kind byte plus the SQL.
    if sql.len() >= max_message_size {
        let error = Error::new(
            ErrorCode::RequestTooLarge,
            format!(
                "SQL exceeds the {} request limit",
                message_size(max_message_size)
            ),
        );
        eprintln!("{}", OneLine(error));
        return Ok(false);
    }
    let started = Instant::now();
    if let Err(error) =
        write_query_settings_with_limit(&mut stream, sql, statement.settings, max_message_size)
    {
        let error = map_unsent_request_error(error, "SQL", max_message_size)?;
        eprintln!("{}", OneLine(error));
        return Ok(false);
    }
    let response = read_frame_with_limit(&mut stream, max_message_size)
        .map_err(closed)?
        .ok_or_else(server_closed)?;
    let elapsed = started.elapsed();
    let Some((&status, body)) = response.split_first() else {
        return Err(invalid_response());
    };
    match status {
        STATUS_OK => {
            // The whole result is checked before the first line is printed.
            let result = decode_result(body).ok_or_else(invalid_response)?;
            let format = statement.output_format.unwrap_or(match output {
                Output::Batch => Format::TSV,
                Output::Interactive => Format::TABLE,
            });
            if statement.stdout_terminal && !format.is_tty_friendly() {
                eprintln!(
                    "{}",
                    OneLine(Error::new(
                        ErrorCode::UnsupportedFeature,
                        format!(
                            "Format {} cannot be written to a terminal; redirect stdout to a file or pipe",
                            format.name()
                        )
                    ))
                );
                return Ok(false);
            }
            if let Err(error) = out.render_result(
                &result,
                format,
                style,
                statement.format_options,
                statement.stdout_terminal,
            ) {
                if error.error_code() == ErrorCode::IoError {
                    return Err(error);
                }
                eprintln!("{}", OneLine(error));
                return Ok(false);
            }
            if output == Output::Interactive && format.is_tty_friendly() {
                writeln!(out, "\n{}\n", summary(result.row_count, elapsed))?;
            }
            out.flush()?;
            Ok(true)
        }
        STATUS_ERROR => {
            let (_, text) = decode_error(body).ok_or_else(invalid_response)?;
            eprintln!("{}", OneLine(text));
            Ok(false)
        }
        _ => Err(invalid_response()),
    }
}

/**
 * Classify a failure from writing a single initial request frame before any bytes
 * leave the client.
 *
 * `io::ErrorKind::InvalidInput` means the encoder rejected the frame locally (for
 * example, it exceeded `max_message_size`) without writing to the socket, so the
 * connection remains synchronized and the session can report `REQUEST_TOO_LARGE`
 * and continue. Any other I/O error is fatal to the connection.
 *
 * # Returns
 *
 * `Ok(error)` for a recoverable client-side `REQUEST_TOO_LARGE` error.
 *
 * # Errors
 *
 * Fatal connection error mapped through [`closed`].
 */
fn map_unsent_request_error(
    error: io::Error,
    subject: &str,
    max_message_size: usize,
) -> CliResult<Error> {
    if error.kind() == io::ErrorKind::InvalidInput {
        return Ok(Error::new(
            ErrorCode::RequestTooLarge,
            format!(
                "{subject} exceeds the {} request limit",
                message_size(max_message_size)
            ),
        ));
    }
    Err(closed(error))
}

/**
 * Map a socket error to the fatal client error: the errors a server shutdown
 * produces become `IO_ERROR` `server closed the connection`; anything else keeps its
 * code (`PROTOCOL_ERROR` for an oversized frame from [`read_frame`], otherwise
 * `IO_ERROR`).
 */
fn closed(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::BrokenPipe
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::UnexpectedEof => server_closed(),
        _ => error.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompts_align_the_continuation_under_the_name() {
        assert_eq!(prompts("data"), ("data> ".to_owned(), " ...> ".to_owned()));
        assert_eq!(prompts("app"), ("app> ".to_owned(), "...> ".to_owned()));
        assert_eq!(prompts("db"), ("db> ".to_owned(), "..> ".to_owned()));
        assert_eq!(prompts("café"), ("café> ".to_owned(), " ...> ".to_owned()));
        assert_eq!(prompts("a\x1b[31m").0, "a?[31m> ");
    }

    #[test]
    fn statement_options_override_session_options_without_leaking() {
        let session = FormatOptions {
            regexp_pattern: "session".to_owned(),
            ..FormatOptions::default()
        };
        let (statement, is_set) = statement_format_options(
            &session,
            "SELECT 1 SETTINGS regexp_pattern = 'statement', arrow_compression = 'none'",
        )
        .unwrap();
        assert!(!is_set);
        assert_eq!(statement.regexp_pattern, "statement");
        assert_eq!(
            statement.arrow_compression,
            coordinator::ArrowCompression::None
        );
        assert_eq!(session.regexp_pattern, "session");
        assert_eq!(
            session.arrow_compression,
            coordinator::ArrowCompression::Lz4Frame
        );

        let (set, is_set) = statement_format_options(
            &session,
            "SET regexp_pattern = 'persistent', messagepack_uuid_format = 'STRING'",
        )
        .unwrap();
        assert!(is_set);
        assert_eq!(set.regexp_pattern, "persistent");
        assert_eq!(
            set.messagepack_uuid_format,
            coordinator::MessagePackUuidFormat::String
        );
    }

    #[test]
    fn sql_highlighting_keeps_ordinary_text_in_the_terminal_foreground() {
        let highlighted = highlight_sql(
            "SELECT sum(total) AS \"result\" FROM events WHERE total >= 42 AND name = 'x' -- note",
        );
        assert!(highlighted.contains("\x1b[1;34mSELECT\x1b[0m"));
        assert!(highlighted.contains("sum(total)"));
        assert!(highlighted.contains("\x1b[38;5;58m'x'\x1b[0m"));
        assert!(highlighted.contains("\x1b[90m42\x1b[0m"));
        assert!(highlighted.contains("\x1b[90m-- note\x1b[0m"));
        assert!(!highlighted.contains("\x1b[36m"));
        assert!(!highlighted.contains("\x1b[38;5;28m"));
        assert!(!highlighted.contains("\x1b[38;5;166m"));
        assert!(!highlighted.contains("\x1b[38;5;241m"));

        let incomplete = highlight_sql("SELECT /* outer /* nested */ still */ 'unfinished");
        assert!(incomplete.contains("\x1b[1;34mSELECT\x1b[0m"));
        assert!(incomplete.contains("\x1b[90m/* outer /* nested */ still */\x1b[0m"));
        assert!(incomplete.contains("\x1b[38;5;124m'unfinished\x1b[0m"));

        let invalid = highlight_sql("SELECT 123abc");
        assert!(invalid.contains("\x1b[1;34mSELECT\x1b[0m"));
        assert!(invalid.contains("\x1b[38;5;203m123abc\x1b[0m"));
    }

    #[test]
    fn sql_highlighting_uses_parser_context() {
        let tables = highlight_sql("show tables;");
        assert!(tables.contains("\x1b[1;34mshow\x1b[0m"));
        assert!(tables.contains("\x1b[1;34mtables\x1b[0m"));

        let invalid = highlight_sql("show table;");
        assert!(invalid.contains("\x1b[1;34mshow\x1b[0m"));
        assert!(!invalid.contains("\x1b[1;34mtable\x1b[0m"));

        let create = highlight_sql("CREATE TABLE t (id Int32)");
        assert!(create.contains("\x1b[1;34mTABLE\x1b[0m"));
        assert!(create.contains("\x1b[1;34mInt32\x1b[0m"));

        let literals = highlight_sql("SELECT true, false, null");
        assert!(literals.contains("\x1b[1;34mtrue\x1b[0m"));
        assert!(literals.contains("\x1b[1;34mfalse\x1b[0m"));
        assert!(literals.contains("\x1b[1;34mnull\x1b[0m"));

        let alias = highlight_sql("SELECT 1 AS left");
        assert!(alias.contains("\x1b[1;34mAS\x1b[0m"));
        assert!(!alias.contains("\x1b[1;34mleft\x1b[0m"));
    }

    #[test]
    fn connecting_line_shows_user_database_and_optional_tls() {
        let plain =
            ConnectionString::parse("coordinatordb://default@127.0.0.1:24700/default", 24700)
                .unwrap();
        assert_eq!(
            format_connecting_line(&plain),
            "Connecting to 127.0.0.1:24700 as user 'default' (database 'default')."
        );

        let tls = ConnectionString::parse(
            "coordinatordb://admin@db.example.com:24700/analytics?tls=true",
            24700,
        )
        .unwrap();
        assert_eq!(
            format_connecting_line(&tls),
            "Connecting to db.example.com:24700 as user 'admin' (database 'analytics', TLS)."
        );
    }

    #[test]
    fn version_mismatch_warning_triggers_only_when_versions_differ() {
        assert_eq!(format_version_mismatch_warning("0.1.23", "0.1.23"), None);
        assert_eq!(
            format_version_mismatch_warning("0.1.22", "0.1.23").as_deref(),
            Some("Warning: client version (0.1.22) differs from server version (0.1.23).")
        );
    }

    #[test]
    fn unsent_oversized_insert_and_import_frames_stay_recoverable() {
        let mut wire = Vec::new();
        let insert_err =
            write_insert_with_limit(&mut wire, "INSERT INTO t FORMAT csv", "csv", &[], 8)
                .unwrap_err();
        assert!(wire.is_empty());
        let mapped = map_unsent_request_error(insert_err, "SQL", 8).unwrap();
        assert_eq!(mapped.error_code(), ErrorCode::RequestTooLarge);

        let import_err =
            write_import_with_limit(&mut wire, "upload-token-too-long", 8).unwrap_err();
        assert!(wire.is_empty());
        let mapped = map_unsent_request_error(import_err, "Import request", 8).unwrap();
        assert_eq!(mapped.error_code(), ErrorCode::RequestTooLarge);

        let fatal = map_unsent_request_error(
            io::Error::new(io::ErrorKind::BrokenPipe, "closed"),
            "SQL",
            8,
        )
        .unwrap_err();
        assert_eq!(fatal.error_code(), ErrorCode::IoError);
    }
}
