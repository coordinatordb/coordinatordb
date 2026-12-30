/*!
 * End-to-end tests of the `coordinatordb` executable: a real `coordinatordb serve`
 * process on a free port with a database in a temporary directory, driven by
 * `coordinatordb client` processes with piped stdin or on a pseudo-terminal, and by
 * raw native-protocol and HTTP sockets, including Playground delivery and authentication.
 *
 * Covered: values and data surviving a server restart, a client session that goes
 * on after an SQL error and ends at `exit`, the default database directory `data` next
 * to the executable whatever the current directory, a second server on the same database
 * refused with `DATABASE_IN_USE`, clients sharing the schema and the rows, the refused
 * transaction statements, statement boundaries in multi-line input
 * (comments, `;` inside literals, statements without a final `;`),
 * the one-shot `--query` form with its exit codes, Tab completion requests
 * answered from the client's own session, the hello that opens every session, the
 * `help` manual in the client, the history file of a client on a pseudo-terminal
 * (recorded, recalled with Up, untouched by piped input), the server log (the startup records, a record from
 * the client's thread when a client connects and leaves, a record with a query id
 * for every query), the log files of the configuration file (the default
 * `config.xml` in the working directory or next to the executable, the levels, the
 * error log, rotation by size
 * with numbered archives, invalid configurations), and errors: the code and the
 * line in every error response, the same line on the client's stderr and in the
 * server's `Error` record, the frame limits in both directions, and the client's
 * own errors against fake servers.
 */

use coordinator_fileformat::leb128::read_var_uint;
use coordinator_fileformat::value_codec::read_value;
use coordinator_types::{DataType, ErrorCode, Value};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/** The executable under test, built by cargo for this test target. */
const BINARY: &str = env!("CARGO_BIN_EXE_coordinatordb");

/** The protocol version the executable speaks (`protocol::PROTOCOL_VERSION`). */
const PROTOCOL_VERSION: u32 = 23;

/** The largest payload a frame may carry (`protocol::MAX_FRAME`). */
const MAX_FRAME: usize = 16 * 1024 * 1024;

/** How long a client may take to finish. */
const PROCESS_TIMEOUT: Duration = Duration::from_secs(60);

/** How long the server may take to report its listening address under build load. */
const SERVER_STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

/** Create a fresh, empty directory under the system temporary directory. */
fn temp_directory() -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = std::env::temp_dir().join(format!(
        "coordinator_cli_{}_{}_{}",
        std::process::id(),
        nonce,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&directory).unwrap();
    directory
}

/** One record of the server log, parsed by [`parse_record`]. */
#[derive(Debug)]
struct Record {
    /** `YYYY.MM.DD HH:MM:SS.ffffff`, in the server's local time. */
    time: String,
    /** The id of the thread that wrote the record. */
    thread: u64,
    /** The query id between the braces; empty outside a query. */
    query: String,
    /** `Information`, `Debug`, `Error`, `Fatal`. */
    level: String,
    /** The part of the server that wrote the record: `Application`, `TCPServer`, ... */
    source: String,
    /** The first message line; a query start's SQL follows as [`Line::Text`]. */
    message: String,
}

/**
 * Parse a line of the server log in the engine format:
 * `YYYY.MM.DD HH:MM:SS.ffffff [ <thread id> ] {<query id>} <Level> <Source>: <message>`.
 *
 * # Returns
 *
 * `None` when `line` does not start a record: a further line of a record's message
 * (the SQL of a query), or an error printed before the log was set up.
 *
 * # Examples
 *
 * ```text
 * parse_record("2026.10.22 18:44:22.772922 [ 37071306 ] {} <Information> Application: Ready for connections.")
 * // Some(Record { thread: 37071306, query: "", level: "Information", source: "Application", .. })
 * ```
 */
fn parse_record(line: &str) -> Option<Record> {
    const TIME_SHAPE: &str = "0000.00.00 00:00:00.000000";
    let (time, rest) = line.split_at_checked(TIME_SHAPE.len())?;
    let shaped = time.bytes().zip(TIME_SHAPE.bytes()).all(|(byte, shape)| {
        if shape == b'0' {
            byte.is_ascii_digit()
        } else {
            byte == shape
        }
    });
    if !shaped {
        return None;
    }
    let (thread, rest) = rest.strip_prefix(" [ ")?.split_once(" ] {")?;
    let (query, rest) = rest.split_once("} <")?;
    let (level, rest) = rest.split_once("> ")?;
    let (source, message) = rest.split_once(": ")?;
    Some(Record {
        time: time.to_owned(),
        thread: thread.parse().ok()?,
        query: query.to_owned(),
        level: level.to_owned(),
        source: source.to_owned(),
        message: message.to_owned(),
    })
}

/**
 * `true` when `id` has the shape of a random UUID: 36 lowercase hex digits and
 * dashes, version 4, variant `10`.
 */
fn is_query_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, &byte)| {
            let dash = [8, 13, 18, 23].contains(&index);
            if dash {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
        && bytes[14] == b'4'
        && b"89ab".contains(&bytes[19])
}

/** One line the server writes to stderr. */
#[derive(Debug)]
enum Line {
    /** A line that starts a record. */
    Record(Record),
    /**
     * Any other line: a further line of the record before it (the SQL of a query), or
     * an error printed before the log was set up.
     */
    Text(String),
}

/**
 * The next record on `lines` that `matches` accepts; the lines before it are
 * skipped.
 *
 * # Panics
 *
 * No such record arrives within [`PROCESS_TIMEOUT`].
 */
fn next_record(lines: &mpsc::Receiver<Line>, matches: impl Fn(&Record) -> bool) -> Record {
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    loop {
        let line = deadline
            .checked_duration_since(Instant::now())
            .and_then(|left| lines.recv_timeout(left).ok());
        match line {
            Some(Line::Record(record)) if matches(&record) => return record,
            Some(_) => {}
            None => panic!("the server logged no such record"),
        }
    }
}

/**
 * The next query-start `Debug` record of `executeQuery` on `lines`, after checking
 * that the lines that follow it are `sql`, line by line. Successful-completion
 * records are skipped: they have no SQL continuation.
 *
 * # Parameters
 *
 * * `sql` - the SQL as the server logs it: without trailing whitespace, with
 *   control characters other than line feeds and tabs escaped.
 *
 * # Panics
 *
 * No such record arrives within [`PROCESS_TIMEOUT`], or its SQL differs.
 */
fn next_query(lines: &mpsc::Receiver<Line>, sql: &str) -> Record {
    let record = next_record(lines, |record| {
        record.level == "Debug"
            && record.source == "executeQuery"
            && record.message.starts_with("(from ")
    });
    for expected in sql.split('\n') {
        match lines.recv_timeout(PROCESS_TIMEOUT) {
            Ok(Line::Text(line)) => assert_eq!(line, expected, "{record:?}"),
            other => panic!("{record:?} is not followed by {expected:?} but by {other:?}"),
        }
    }
    record
}

/**
 * Check an elapsed time in the server log's `<seconds>.<milliseconds>` form.
 *
 * # Panics
 *
 * The value is not a finite, nonnegative number with exactly three decimal places.
 */
fn assert_elapsed(elapsed: &str) {
    let (seconds, milliseconds) = elapsed
        .split_once('.')
        .unwrap_or_else(|| panic!("invalid elapsed time {elapsed:?}"));
    assert!(
        !seconds.is_empty() && seconds.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid elapsed time {elapsed:?}"
    );
    assert_eq!(milliseconds.len(), 3, "invalid elapsed time {elapsed:?}");
    assert!(
        milliseconds.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid elapsed time {elapsed:?}"
    );
    assert!(
        elapsed.parse::<f64>().is_ok_and(f64::is_finite),
        "invalid elapsed time {elapsed:?}"
    );
}

/**
 * Remove and validate the ` (elapsed: <seconds> sec)` suffix of a failed-query
 * record, leaving the message that preceded the addition of query timings.
 *
 * # Panics
 *
 * The suffix or its three-decimal duration is malformed.
 */
fn strip_error_elapsed(message: &str) -> &str {
    let message = message
        .strip_suffix(" sec)")
        .expect("the failed-query record has no elapsed suffix");
    let (message, elapsed) = message
        .rsplit_once(" (elapsed: ")
        .expect("the failed-query record has no elapsed field");
    assert_elapsed(elapsed);
    message
}

/** A `coordinatordb serve` process started by [`spawn_server`]. */
struct Spawned {
    child: Child,
    /** The bound address from `Listening for native protocol (tcp): <address>`. */
    address: String,
    /** The actual HTTP address, or `None` when HTTP is disabled. */
    http_address: Option<String>,
    /** The database path from `Opening database <path>`. */
    database: PathBuf,
    /** The startup records, from `Starting ...` to `Ready for connections.` */
    startup: Vec<Record>,
    /** The stderr lines written after startup, in order. */
    lines: mpsc::Receiver<Line>,
}

/**
 * Start `binary serve <args>` in `cwd` and wait for its `Ready for connections.`
 * record.
 *
 * The server's stderr is read on a thread of its own for as long as the process
 * runs, so the server never blocks on a full pipe. Its lines arrive on
 * [`Spawned::lines`].
 *
 * # Panics
 *
 * The server is not ready within [`PROCESS_TIMEOUT`], exits first, or does not
 * report its address and database; the panic shows what it wrote, and the server
 * is killed.
 *
 * # Examples
 *
 * ```text
 * let args = ["--addr".as_ref(), "127.0.0.1:0".as_ref()];
 * let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
 * ```
 */
/**
 * Place a copy of the test executable at `dest`, preferring a hard link so Linux
 * does not open `dest` for writing and risk `ETXTBSY` when sibling test threads fork.
 */
fn copy_binary(dest: &Path) {
    if std::fs::hard_link(BINARY, dest).is_err() {
        std::fs::copy(BINARY, dest).unwrap();
    }
}

fn spawn_server(binary: &Path, args: &[&OsStr], cwd: &Path) -> Spawned {
    spawn_server_with_env(binary, args, cwd, &[])
}

fn spawn_server_with_env(
    binary: &Path,
    args: &[&OsStr],
    cwd: &Path,
    env: &[(&str, &str)],
) -> Spawned {
    let mut child = {
        let mut attempts = 0;
        loop {
            let mut command = Command::new(binary);
            command
                .arg("serve")
                .args(args)
                .current_dir(cwd)
                .stdout(Stdio::null())
                .stderr(Stdio::piped());
            for (key, value) in env {
                command.env(key, value);
            }
            match command.spawn() {
                Ok(child) => break child,
                Err(error)
                    if error.kind() == std::io::ErrorKind::ExecutableFileBusy && attempts < 20 =>
                {
                    attempts += 1;
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("failed to spawn {}: {error}", binary.display()),
            }
        }
    };
    let stderr = child.stderr.take().unwrap();
    let (sender, lines) = mpsc::channel();
    thread::spawn(move || {
        // Nobody may be listening; the pipe is still drained.
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = sender.send(parse_record(&line).map_or(Line::Text(line), Line::Record));
        }
    });
    let deadline = Instant::now() + SERVER_STARTUP_TIMEOUT;
    let mut startup = Vec::new();
    let mut other = Vec::new();
    loop {
        let line = deadline
            .checked_duration_since(Instant::now())
            .and_then(|left| lines.recv_timeout(left).ok());
        match line {
            Some(Line::Record(record)) => {
                let ready = record.message == "Ready for connections.";
                startup.push(record);
                if ready {
                    break;
                }
            }
            Some(Line::Text(line)) => other.push(line),
            None => {
                let _ = child.kill();
                panic!("server did not start: {startup:#?}, {other:?}");
            }
        }
    }
    let field = |prefix: &str| {
        startup
            .iter()
            .find_map(|record| record.message.strip_prefix(prefix))
            .map(str::to_owned)
    };
    let (Some(address), Some(database)) = (
        field("Listening for native protocol (tcp): ")
            .or_else(|| field("Listening for native protocol (tcp+tls): ")),
        field("Opening database "),
    ) else {
        let _ = child.kill();
        panic!("no address or database in the startup records: {startup:#?}");
    };
    Spawned {
        child,
        address,
        http_address: field("Listening for HTTP protocol (http): "),
        database: database.into(),
        startup,
        lines,
    }
}

/**
 * Run `binary client --tcp <connection-string>` with `input` piped to its stdin.
 *
 * # Panics
 *
 * The client does not exit within [`PROCESS_TIMEOUT`].
 */
fn native(address: &str) -> String {
    native_credentials(address, "default", "", "default")
}

fn native_credentials(address: &str, user: &str, password: &str, database: &str) -> String {
    let credentials = if password.is_empty() {
        user.to_owned()
    } else {
        format!("{user}:{password}")
    };
    format!("coordinatordb://{credentials}@{address}/{database}")
}

fn run_client(binary: &Path, address: &str, input: &str) -> Output {
    run(binary, &["client", "--tcp", &native(address)], input)
}

/**
 * Run `binary <args>` with `input` piped to its stdin and collect its output.
 *
 * # Panics
 *
 * The process does not exit within [`PROCESS_TIMEOUT`].
 *
 * # Examples
 *
 * ```text
 * let output = run(BINARY.as_ref(), &["--tcp", &native(&address), "--query", "SELECT 1"], "");
 * ```
 */
fn run(binary: &Path, args: &[&str], input: &str) -> Output {
    run_command(Command::new(binary).args(args), input)
}

/** [`run`] for binary INSERT payloads that are not UTF-8. */
fn run_bytes(binary: &Path, args: &[&str], input: &[u8]) -> Output {
    run_command(Command::new(binary).args(args), input)
}

/**
 * [`run`] for a prepared command, such as one with its own environment: pipe
 * `input` to its stdin and collect its output.
 *
 * # Panics
 *
 * The process does not exit within [`PROCESS_TIMEOUT`].
 *
 * # Examples
 *
 * ```text
 * let output = run_command(Command::new(BINARY).args(["client", "--tcp", &native(&address)]).env("HOME", &home), "SELECT 1\n");
 * ```
 */
fn run_command(command: &mut Command, input: impl AsRef<[u8]>) -> Output {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let input = input.as_ref().to_vec();
    let writer = thread::spawn(move || {
        // Ignore BrokenPipe if the child exits early (e.g. argument error); dropping
        // stdin closes the write end so the child sees EOF.
        let _ = stdin.write_all(&input);
    });
    let out_reader = thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        buf
    });
    let err_reader = thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let status = child.wait().unwrap();
            let _ = writer.join();
            let stdout = out_reader.join().unwrap_or_default();
            let stderr = err_reader.join().unwrap_or_default();
            panic!(
                "{command:?} timed out: {:?}",
                Output {
                    status,
                    stdout,
                    stderr,
                }
            );
        }
        thread::sleep(Duration::from_millis(10));
    };
    let _ = writer.join();
    let stdout = out_reader.join().unwrap();
    let stderr = err_reader.join().unwrap();
    Output {
        status,
        stdout,
        stderr,
    }
}

/**
 * A running `coordinatordb serve` with its own temporary directory. Dropping it
 * kills the server and deletes the directory.
 */
struct Server {
    child: Option<Child>,
    directory: PathBuf,
    address: String,
    http_address: String,
    /** `<dir>/config.xml` when the server was started with a configuration file. */
    config: Option<PathBuf>,
    /** Extra environment variables passed to `coordinatordb serve`. */
    env: Vec<(String, String)>,
    /** The startup records captured before `Ready for connections.`. */
    startup: Vec<Record>,
    /** The stderr lines of the running server process after its startup. */
    lines: Option<mpsc::Receiver<Line>>,
}

impl Server {
    /** Create a fresh temporary directory and start a server on `<dir>/data`. */
    fn new() -> Self {
        Self::with_config("<coordinator><http><port>0</port></http></coordinator>")
    }

    fn with_playground() -> Self {
        Self::with_config(
            "<coordinator><http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
        )
    }

    /**
     * Create a fresh temporary directory, write `xml` to `<dir>/config.xml`, and start
     * a server on `<dir>/data` with `--config <dir>/config.xml`, so relative log
     * paths in `xml` land in the directory.
     */
    fn with_config(xml: &str) -> Self {
        let directory = temp_directory();
        let config = directory.join("config.xml");
        let xml = if xml.contains("<http>") {
            xml.to_owned()
        } else {
            xml.replace(
                "</coordinator>",
                "<http><port>0</port></http></coordinator>",
            )
        };
        std::fs::write(&config, xml).unwrap();
        Self::start_in(directory, Some(config))
    }

    /** Start a server in `directory` with the given configuration file. */
    fn start_in(directory: PathBuf, config: Option<PathBuf>) -> Self {
        Self::start_in_with_env(directory, config, &[])
    }

    /** Start a server in `directory` with the given configuration file and environment variables. */
    fn start_in_with_env(
        directory: PathBuf,
        config: Option<PathBuf>,
        env: &[(&str, &str)],
    ) -> Self {
        let mut server = Self {
            child: None,
            directory,
            address: String::new(),
            http_address: String::new(),
            config,
            env: env
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            startup: Vec::new(),
            lines: None,
        };
        server.start();
        server
    }

    /**
     * Start the server on `127.0.0.1:0` with `--path <dir>/data` (and `--config`
     * when the server has one) and keep the bound address it reports.
     *
     * # Panics
     *
     * The server does not start within [`PROCESS_TIMEOUT`].
     */
    fn start(&mut self) {
        let database = self.directory.join("data");
        let mut args = vec![
            "--addr".as_ref(),
            "127.0.0.1:0".as_ref(),
            "--path".as_ref(),
            database.as_os_str(),
        ];
        if let Some(config) = &self.config {
            args.extend(["--config".as_ref(), config.as_os_str()]);
        }
        let env_refs: Vec<(&str, &str)> = self
            .env
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let spawned = spawn_server_with_env(BINARY.as_ref(), &args, &self.directory, &env_refs);
        self.child = Some(spawned.child);
        self.address = spawned.address;
        self.http_address = spawned.http_address.unwrap_or_default();
        self.startup = spawned.startup;
        self.lines = Some(spawned.lines);
    }

    /** The stderr lines of the running server. */
    fn lines(&self) -> &mpsc::Receiver<Line> {
        self.lines.as_ref().expect("the server is running")
    }

    /**
     * The message of the next `Error` record, which must be a `TCPHandler` record
     * outside any query: a failed request that is not a query, or a failed session.
     *
     * # Panics
     *
     * No `Error` record arrives within [`PROCESS_TIMEOUT`], or it is another kind.
     */
    fn handler_error(&self) -> String {
        let record = next_record(self.lines(), |record| record.level == "Error");
        assert_eq!(
            (record.source.as_str(), record.query.as_str()),
            ("TCPHandler", ""),
            "{record:?}"
        );
        record.message
    }

    /**
     * The next `Error` record, which must be the `executeQuery` record of a failed
     * query, with its query id.
     *
     * # Panics
     *
     * No `Error` record arrives within [`PROCESS_TIMEOUT`], or it is another kind.
     */
    fn query_failure(&self) -> Record {
        let record = next_record(self.lines(), |record| record.level == "Error");
        assert_eq!(record.source, "executeQuery", "{record:?}");
        assert!(is_query_id(&record.query), "{record:?}");
        record
    }

    /** The next `Debug` record of `executeQuery`, with `sql` as its logged SQL (see [`next_query`]). */
    fn query_record(&self, sql: &str) -> Record {
        next_query(self.lines(), sql)
    }

    /**
     * The successful-completion record for `started`, with the same query id and
     * thread. Its entire message is checked against the expected returned `rows` and
     * `peer`, apart from the duration.
     *
     * # Panics
     *
     * No such record arrives within [`PROCESS_TIMEOUT`], its identity differs, or its
     * row count, message, or three-decimal duration is malformed.
     */
    fn query_success(&self, started: &Record, rows: usize, peer: &str) -> Record {
        let record = next_record(self.lines(), |record| {
            record.level == "Debug"
                && record.source == "executeQuery"
                && record.query == started.query
                && record.message.starts_with("Query finished:")
        });
        assert_eq!(record.thread, started.thread, "{record:?}");
        let noun = if rows == 1 { "row" } else { "rows" };
        let prefix = format!("Query finished: {rows} {noun} in set. Elapsed: ");
        let suffix = format!(" sec. (from {peer})");
        let elapsed = record
            .message
            .strip_prefix(prefix.as_str())
            .and_then(|message| message.strip_suffix(suffix.as_str()))
            .unwrap_or_else(|| panic!("invalid successful-completion record {record:?}"));
        assert_elapsed(elapsed);
        record
    }

    /** Kill the server process and wait for it to exit. */
    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /**
     * Run `coordinatordb client` against this server with `input` piped to its stdin.
     *
     * # Panics
     *
     * The client does not exit within [`PROCESS_TIMEOUT`].
     */
    fn client(&self, input: &str) -> Output {
        run_client(BINARY.as_ref(), &self.address, input)
    }

    /**
     * Open a raw protocol connection with 5 s read and write timeouts and exchange
     * the hello, so the connection is ready for queries.
     *
     * # Panics
     *
     * The server refuses the hello.
     */
    fn socket(&self) -> TcpStream {
        let mut socket = self.raw_socket();
        let (status, body) = hello(&mut socket, PROTOCOL_VERSION);
        assert_eq!(
            status,
            0,
            "hello failed: {}",
            String::from_utf8_lossy(&body)
        );
        socket
    }

    /** Open a raw protocol connection with 30 s timeouts, before any hello. */
    fn raw_socket(&self) -> TcpStream {
        let socket = TcpStream::connect(&self.address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        socket
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/** One complete response from the real HTTP listener. */
#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
    peer: String,
}

impl HttpResponse {
    fn text(&self) -> &str {
        std::str::from_utf8(&self.body).expect("text HTTP response")
    }
}

/** Send one HTTP/1.1 request and decode its complete chunked or fixed-length body. */
fn http(address: &str, method: &str, path: &str, authorization: Option<&str>) -> HttpResponse {
    http_with_body(address, method, path, authorization, &[])
}

/** Send a binary-safe fixed-length request and decode a complete response. */
fn http_with_body(
    address: &str,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    body: &[u8],
) -> HttpResponse {
    let mut response = http_raw(address, method, path, authorization, body);
    if response
        .headers
        .get("transfer-encoding")
        .is_some_and(|value| value == "chunked")
    {
        response.body = decode_chunked(&response.body);
    }
    response
}

/** Send a fixed-length request and retain the raw response body, including chunk framing. */
fn http_raw(
    address: &str,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    body: &[u8],
) -> HttpResponse {
    let mut socket = TcpStream::connect(address).unwrap();
    let peer = socket.local_addr().unwrap().to_string();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let authorization = authorization
        .map(|value| format!("Authorization: {value}\r\n"))
        .unwrap_or_default();
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nUser-Agent: phase3-test\r\n\
         Connection: close\r\n{authorization}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .unwrap();
    socket.write_all(body).unwrap();
    read_http(&mut socket, peer)
}

fn http_preflight(address: &str) -> HttpResponse {
    let mut socket = TcpStream::connect(address).unwrap();
    let peer = socket.local_addr().unwrap().to_string();
    write!(
        socket,
        "OPTIONS / HTTP/1.1\r\nHost: {address}\r\nOrigin: https://example.com\r\n\
         Access-Control-Request-Method: POST\r\n\
         Access-Control-Request-Headers: Authorization, Content-Type\r\n\
         Connection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    read_http(&mut socket, peer)
}

fn assert_cors(response: &HttpResponse) {
    assert_eq!(
        response
            .headers
            .get("access-control-allow-origin")
            .map(String::as_str),
        Some("*")
    );
    assert_eq!(
        response
            .headers
            .get("access-control-allow-methods")
            .map(String::as_str),
        Some("GET, POST, OPTIONS")
    );
    assert_eq!(
        response
            .headers
            .get("access-control-allow-headers")
            .map(String::as_str),
        Some("Authorization, Content-Type")
    );
    assert!(
        !response
            .headers
            .contains_key("access-control-allow-credentials")
    );
}

/** Send formatted input as separately framed chunks through the real HTTP parser. */
fn http_chunked(address: &str, path: &str, chunks: &[&[u8]]) -> HttpResponse {
    let mut socket = TcpStream::connect(address).unwrap();
    let peer = socket.local_addr().unwrap().to_string();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        socket,
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nUser-Agent: phase3-test\r\n\
         Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
    )
    .unwrap();
    for chunk in chunks {
        write!(socket, "{:x}\r\n", chunk.len()).unwrap();
        socket.write_all(chunk).unwrap();
        socket.write_all(b"\r\n").unwrap();
    }
    socket.write_all(b"0\r\n\r\n").unwrap();
    let mut response = read_http(&mut socket, peer);
    if response
        .headers
        .get("transfer-encoding")
        .is_some_and(|value| value == "chunked")
    {
        response.body = decode_chunked(&response.body);
    }
    response
}

/** Read one connection-close response without assuming that its body is UTF-8. */
fn read_http(socket: &mut TcpStream, peer: String) -> HttpResponse {
    let mut bytes = Vec::new();
    socket.read_to_end(&mut bytes).unwrap();
    let split = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP header boundary");
    let head = std::str::from_utf8(&bytes[..split]).expect("HTTP headers are UTF-8");
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .expect("HTTP status")
        .parse()
        .unwrap();
    let headers = lines
        .map(|line| {
            let (name, value) = line.split_once(':').expect("HTTP header");
            (name.to_ascii_lowercase(), value.trim().to_owned())
        })
        .collect();
    HttpResponse {
        status,
        headers,
        body: bytes[split + 4..].to_vec(),
        peer,
    }
}

/** Decode a complete chunked body and require its zero-length terminal chunk. */
fn decode_chunked(bytes: &[u8]) -> Vec<u8> {
    let mut offset = 0;
    let mut decoded = Vec::new();
    loop {
        let line_end = bytes[offset..]
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|position| offset + position)
            .expect("chunk size line");
        let size_text = std::str::from_utf8(&bytes[offset..line_end]).unwrap();
        let size = usize::from_str_radix(size_text.split(';').next().unwrap(), 16).unwrap();
        offset = line_end + 2;
        if size == 0 {
            assert_eq!(&bytes[offset..], b"\r\n", "complete chunked trailer");
            return decoded;
        }
        let end = offset + size;
        assert!(end + 2 <= bytes.len(), "complete chunk data");
        decoded.extend_from_slice(&bytes[offset..end]);
        assert_eq!(&bytes[end..end + 2], b"\r\n");
        offset = end + 2;
    }
}

/**
 * A `coordinatordb client` on a pseudo-terminal, so it runs as in a real terminal:
 * with the banner, the prompt, line editing, and the history file. The test types
 * keys into it and waits for the text it prints. Dropping it kills the client.
 *
 * # Examples
 *
 * ```text
 * let mut terminal = Terminal::start(&server.address, &home);
 * terminal.expect("default> ");
 * terminal.type_keys("SELECT 1\r");
 * terminal.expect("1 row in set.");
 * ```
 */
#[cfg(unix)]
struct Terminal {
    child: Child,
    /** The controlling side of the pseudo-terminal: bytes written to it are typed. */
    master: std::fs::File,
    /** What the client prints, read by a thread so the client never blocks on output. */
    chunks: mpsc::Receiver<Vec<u8>>,
    /** Everything the client printed so far. */
    output: Vec<u8>,
    /** Where the next [`Terminal::expect`] starts to search `output`. */
    offset: usize,
}

#[cfg(unix)]
impl Terminal {
    /**
     * Start `coordinatordb client --tcp <connection-string>` on a new 120-column
     * pseudo-terminal, with `HOME` set to `home` and `TERM=xterm`.
     *
     * # Panics
     *
     * The pseudo-terminal cannot be opened or the client cannot be started.
     */
    fn start(address: &str, home: &Path) -> Self {
        Self::start_with_args(address, home, &[])
    }

    fn start_with_args(address: &str, home: &Path, args: &[&str]) -> Self {
        Self::start_with_connection(&native(address), home, args)
    }

    fn start_with_connection(connection: &str, home: &Path, args: &[&str]) -> Self {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::process::CommandExt;
        let (mut master, mut slave) = (-1, -1);
        let mut size = libc::winsize {
            ws_row: 40,
            ws_col: 120,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // No name buffer and no terminal attributes: the defaults are what a terminal
        // emulator gets.
        let (name, attributes) = (std::ptr::null_mut(), std::ptr::null_mut::<libc::termios>());
        // SAFETY: the out-pointers are valid for the call.
        // macOS `openpty` takes `*mut winsize` while Linux takes `*const winsize`.
        #[allow(clippy::unnecessary_mut_passed)]
        let opened = unsafe { libc::openpty(&mut master, &mut slave, name, attributes, &mut size) };
        assert_eq!(opened, 0, "openpty: {}", std::io::Error::last_os_error());
        // SAFETY: openpty returned two open descriptors that nothing else owns.
        let (master, slave) =
            unsafe { (OwnedFd::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
        // openpty does not set close-on-exec: without it, a process another test
        // starts meanwhile would inherit the terminal and keep it open.
        for fd in [&master, &slave] {
            // SAFETY: `fd` is an open descriptor owned above.
            assert_ne!(
                unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) },
                -1
            );
        }
        let mut command = Command::new(BINARY);
        command
            .args(["client", "--tcp", connection])
            .args(args)
            .env("HOME", home)
            .env("TERM", "xterm")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        // A controlling terminal is required by TTY-only APIs such as password input.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                // `TIOCSCTTY` is `c_uint` on macOS (widening to `c_ulong`), but matches
                // `ioctl`'s request type directly on Linux.
                #[allow(clippy::useless_conversion)]
                if libc::ioctl(0, libc::TIOCSCTTY.into(), 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        // The command holds copies of the terminal side; dropping it leaves the
        // client their only holder, so the reads end when it exits.
        drop(command);
        let mut reader = std::fs::File::from(master.try_clone().unwrap());
        let (sender, chunks) = mpsc::channel();
        thread::spawn(move || {
            let mut buffer = [0; 4096];
            // A read returns 0 (macOS) or fails with EIO (Linux) once the client exited.
            while let Ok(read @ 1..) = reader.read(&mut buffer) {
                if sender.send(buffer[..read].to_vec()).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            master: master.into(),
            chunks,
            output: Vec::new(),
            offset: 0,
        }
    }

    /**
     * Type `keys`: text, `\r` for Enter, an escape sequence such as `\x1b[A` for Up.
     */
    fn type_keys(&mut self, keys: &str) {
        self.master.write_all(keys.as_bytes()).unwrap();
    }

    /**
     * Wait until the client prints `text` after the previous match, and move past it.
     *
     * # Panics
     *
     * `text` does not come within [`PROCESS_TIMEOUT`], or the client exits first.
     */
    fn expect(&mut self, text: &str) {
        let deadline = Instant::now() + PROCESS_TIMEOUT;
        loop {
            let unread = &self.output[self.offset..];
            if let Some(end) = find_plain_text_end(unread, text.as_bytes()) {
                self.offset += end;
                return;
            }
            match deadline
                .checked_duration_since(Instant::now())
                .and_then(|left| self.chunks.recv_timeout(left).ok())
            {
                Some(chunk) => self.output.extend_from_slice(&chunk),
                None => panic!("no {text:?} in {:?}", String::from_utf8_lossy(unread)),
            }
        }
    }

    /**
     * Wait for the client to exit.
     *
     * # Panics
     *
     * The client does not exit within [`PROCESS_TIMEOUT`], or exits with a failure.
     */
    fn wait(&mut self) {
        let deadline = Instant::now() + PROCESS_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "{status}: {:?}",
                    String::from_utf8_lossy(&self.output)
                );
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the client did not exit: {:?}",
                String::from_utf8_lossy(&self.output)
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(unix)]
impl Drop for Terminal {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/**
 * Send one request frame whose payload is the concatenation of `parts`, and return
 * the response's status byte and the rest of its payload.
 */
fn request(socket: &mut TcpStream, parts: &[&[u8]]) -> (u8, Vec<u8>) {
    let payload = parts.concat();
    socket
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(&payload).unwrap();
    let mut header = [0; 4];
    socket.read_exact(&mut header).unwrap();
    let mut response = vec![0; u32::from_be_bytes(header) as usize];
    socket.read_exact(&mut response).unwrap();
    (response[0], response.split_off(1))
}

/**
 * Send a hello for protocol version `protocol` and return the response's status
 * byte and the rest of its payload.
 */
fn hello(socket: &mut TcpStream, protocol: u32) -> (u8, Vec<u8>) {
    hello_database(socket, protocol, "default")
}

/** Start a session in the requested database using the versioned hello frame. */
fn hello_database(socket: &mut TcpStream, protocol: u32, database: &str) -> (u8, Vec<u8>) {
    hello_credentials(socket, protocol, "default", "", database)
}

fn hello_credentials(
    socket: &mut TcpStream,
    protocol: u32,
    user: &str,
    password: &str,
    database: &str,
) -> (u8, Vec<u8>) {
    let version = b"0.0.1-test";
    let client = b"raw-test-client";
    let os_user = b"raw-os";
    let hostname = b"raw-host";
    let agent = b"raw-agent";
    request(
        socket,
        &[
            &[2],
            &protocol.to_be_bytes(),
            &[0],
            &(version.len() as u16).to_be_bytes(),
            version,
            &(client.len() as u16).to_be_bytes(),
            client,
            &(os_user.len() as u16).to_be_bytes(),
            &(hostname.len() as u16).to_be_bytes(),
            &(agent.len() as u16).to_be_bytes(),
            &u64::from(protocol).to_be_bytes(),
            os_user,
            hostname,
            agent,
            &(user.len() as u16).to_be_bytes(),
            user.as_bytes(),
            &(password.len() as u16).to_be_bytes(),
            password.as_bytes(),
            database.as_bytes(),
        ],
    )
}

/**
 * Send `sql` as a query request and return the response's status byte and the rest
 * of its payload: the encoded result set, or the error (see [`error_of`]).
 */
fn query(socket: &mut TcpStream, sql: &str) -> (u8, Vec<u8>) {
    let Ok(ast) = coordinator_sql::parse(sql) else {
        return request(socket, &[&[0], sql.as_bytes()]);
    };
    if ast.statement_sources.is_empty() {
        return request(socket, &[&[0], sql.as_bytes()]);
    }
    let mut response = (0, Vec::new());
    for statement in ast.statement_sources {
        response = request(socket, &[&[0], statement.as_bytes()]);
    }
    response
}

/**
 * Decode the body of an error response (`protocol::error_response`).
 *
 * # Returns
 *
 * The 2-byte big-endian code and the error's line.
 *
 * # Panics
 *
 * The body is shorter than the code, the line is not UTF-8, or the code differs
 * from the number in the line's `code=N` field: the two must always agree.
 */
fn error_of(body: &[u8]) -> (u16, String) {
    let (code, text) = body.split_at(2);
    let code = u16::from_be_bytes([code[0], code[1]]);
    let text = String::from_utf8(text.to_vec()).unwrap();
    assert!(
        text.starts_with(&format!("CoordinatorDB::Exception [code={code} name=")),
        "{code}: {text}"
    );
    (code, text)
}

/**
 * Send `sql` as a query request and return the error the server answers with.
 *
 * # Panics
 *
 * The query succeeds, or the error body is malformed (see [`error_of`]).
 */
fn query_error(socket: &mut TcpStream, sql: &str) -> (u16, String) {
    let (status, body) = query(socket, sql);
    assert_eq!(status, 1, "{sql}: the query succeeded");
    error_of(&body)
}

/**
 * Decode the rows of a query response body (`protocol::result_response`): read the
 * column count, skip each column's name and parse its type, then decode each
 * length-prefixed RowBinary row by the column types.
 *
 * # Panics
 *
 * The body is truncated, a type name names no type, or a row does not decode.
 */
fn result_rows(body: &[u8]) -> Vec<Vec<Value>> {
    /** Read the varint at `offset` and move past it. */
    fn varint(body: &[u8], offset: &mut usize) -> usize {
        let mut remaining = &body[*offset..];
        let value = read_var_uint(&mut remaining).expect("a truncated result");
        *offset = body.len() - remaining.len();
        value as usize
    }
    /** Read the length-prefixed bytes at `offset` and move past them. */
    fn prefixed<'a>(body: &'a [u8], offset: &mut usize) -> &'a [u8] {
        let length = varint(body, offset);
        let bytes = &body[*offset..*offset + length];
        *offset += length;
        bytes
    }
    let mut offset = 0;
    let mut types = Vec::new();
    for _ in 0..varint(body, &mut offset) {
        prefixed(body, &mut offset);
        let name = std::str::from_utf8(prefixed(body, &mut offset)).expect("a UTF-8 type name");
        types.push(DataType::from_name(name).expect("a known type"));
    }
    let mut rows = Vec::new();
    while offset < body.len() {
        let mut row = prefixed(body, &mut offset);
        rows.push(
            types
                .iter()
                .map(|ty| read_value(ty, &mut row).expect("a value of the column type"))
                .collect(),
        );
        assert!(row.is_empty(), "trailing RowBinary bytes");
    }
    rows
}

/**
 * Run `SELECT count(*) FROM t` on `socket` and return the count.
 *
 * # Panics
 *
 * The query fails or does not return one integer.
 */
fn count_rows(socket: &mut TcpStream) -> u64 {
    let (status, body) = query(socket, "SELECT count(*) FROM t");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    match result_rows(&body).as_slice() {
        [row] => match row.as_slice() {
            [Value::UInt64(count)] => *count,
            other => panic!("count(*) returned {other:?}"),
        },
        other => panic!("count(*) returned {other:?}"),
    }
}

/**
 * Send a completion request for the word that ends at byte `cursor` of `text`.
 *
 * # Returns
 *
 * The offset where the word starts and the candidates.
 *
 * # Panics
 *
 * The server answers with an error or a malformed body.
 */
fn completions(socket: &mut TcpStream, text: &str, cursor: usize) -> (usize, Vec<String>) {
    let (status, body) = request(
        socket,
        &[&[1], &(cursor as u32).to_be_bytes(), text.as_bytes()],
    );
    assert_eq!(
        status,
        0,
        "completion failed: {}",
        String::from_utf8_lossy(&body)
    );
    let (start, candidates) = body.split_at(4);
    let candidates = std::str::from_utf8(candidates).unwrap();
    let candidates = if candidates.is_empty() {
        Vec::new()
    } else {
        candidates.split('\n').map(str::to_owned).collect()
    };
    (
        u32::from_be_bytes(start.try_into().unwrap()) as usize,
        candidates,
    )
}

#[test]
fn server_and_client_preserve_values_after_restart() {
    let mut server = Server::new();
    // A string is bytes: the 0 byte prints escaped, the byte that is not UTF-8 as `\xFF`.
    let row = "1\tHello;café\t\\u{0}\\xFF\tNULL";
    let output = server.client(
        "CREATE TABLE t(id Int64 NULL, text String NULL, bytes String NULL, empty Int64 NULL);\n\
         INSERT INTO t VALUES (1, 'Hello;café', X'00FF', NULL);\n\
         SELECT * FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(row),
        "{output:?}"
    );

    server.stop();
    server.start();
    // End of input also sends SQL that has no final semicolon.
    let output = server.client("SELECT * FROM t");
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(row),
        "{output:?}"
    );

    // Float64 text omits an unnecessary decimal suffix, as to_string(500.0) does.
    let output = server.client("SELECT 500.0 AS r;\n");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "500\n");

    let failed = server.client("SELECT * FROM absent;\n");
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    assert_eq!(
        String::from_utf8_lossy(&failed.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );
}

#[test]
fn batch_stops_at_the_first_error_and_ignore_error_continues() {
    let server = Server::new();
    let output = server.client("SELECT * FROM absent;\nSELECT 1 AS one;\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );

    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        "SELECT * FROM absent;\nSELECT 1 AS one; SELECT 2 AS two;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n2\n");
}

#[test]
fn serve_defaults_to_data_db_and_config_xml() {
    // A copy of the executable in its own directory, started from another one, so
    // the default database and configuration are in a directory the test owns.
    let executable_directory = temp_directory();
    let working_directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![executable_directory.clone(), working_directory.clone()],
    };
    let binary = executable_directory.join("coordinatordb");
    copy_binary(&binary);
    // The relative log path starts in the directory of the configuration file.
    let config = "<coordinator><http><port>0</port></http><logger><log>logs/server.log</log></logger></coordinator>";
    std::fs::write(executable_directory.join("config.xml"), config).unwrap();

    // Only --addr is given: the address is overridden, the database and
    // configuration paths are not.
    let args = ["--addr".as_ref(), "127.0.0.1:0".as_ref()];
    let spawned = spawn_server(&binary, &args, &working_directory);
    cleanup.child = Some(spawned.child);
    let output = run_client(&binary, &spawned.address, "CREATE TABLE t(x Int64 NULL);\n");
    assert!(output.status.success(), "{output:?}");

    // The log names the path with its symbolic links kept (on macOS the temporary
    // directory is under the link `/var`), so both sides are resolved.
    let expected = std::fs::canonicalize(&executable_directory).unwrap();
    assert_eq!(std::fs::canonicalize(&spawned.database).unwrap(), expected);
    assert!(
        expected.join("system-head.cdb").is_file(),
        "system-head.cdb was not created next to the executable"
    );
    assert!(
        expected.join("default-head.cdb").is_file(),
        "default-head.cdb was not created next to the executable"
    );
    assert!(
        !working_directory.join("system-head.cdb").exists()
            && !working_directory.join("default-head.cdb").exists()
            && !working_directory.join("data").exists(),
        "data was created in the working directory"
    );

    // The configuration next to the executable was read: its log file holds the
    // startup.
    let log_beside = executable_directory.join("logs/server.log");
    let log = std::fs::read_to_string(&log_beside).unwrap();
    assert!(
        log.contains("> Application: Ready for connections.\n"),
        "{log}"
    );
    assert!(
        !working_directory.join("logs").exists(),
        "the log path started in the working directory"
    );

    // A `config.xml` in the working directory comes first, and its relative paths
    // start there.
    let mut child = cleanup.child.take().unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    let before = std::fs::read_to_string(&log_beside).unwrap();
    let config = "<coordinator><http><port>0</port></http><logger><log>here.log</log></logger></coordinator>";
    std::fs::write(working_directory.join("config.xml"), config).unwrap();
    cleanup.child = Some(spawn_server(&binary, &args, &working_directory).child);
    let log = std::fs::read_to_string(working_directory.join("here.log")).unwrap();
    assert!(
        log.contains("> Application: Ready for connections.\n"),
        "{log}"
    );
    assert_eq!(
        std::fs::read_to_string(&log_beside).unwrap(),
        before,
        "the file next to the executable was read"
    );
}

/**
 * Kills a server and deletes temporary directories when a test ends, including
 * when an assertion panics.
 */
struct Cleanup {
    child: Option<Child>,
    directories: Vec<PathBuf>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        for directory in &self.directories {
            let _ = std::fs::remove_dir_all(directory);
        }
    }
}

/** The local time to the minute as `date` prints it: `YYYY.MM.DD HH:MM`. */
fn local_minute() -> String {
    let output = Command::new("date")
        .arg("+%Y.%m.%d %H:%M")
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}

#[test]
fn server_logs_its_startup_and_every_client_session() {
    let directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let database = directory.join("data");
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let before = local_minute();
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);
    let after = local_minute();

    // `Application` records from the main thread, in local time, outside any query.
    let main_thread = spawned.startup[0].thread;
    for record in &spawned.startup {
        assert!(
            matches!(record.level.as_str(), "Information" | "Warning"),
            "{record:?}"
        );
        assert_eq!(record.source.as_str(), "Application", "{record:?}");
        assert_eq!(record.thread, main_thread, "{record:?}");
        assert_eq!(record.query, "", "{record:?}");
        let minute = &record.time[..before.len()];
        assert!(
            before.as_str() <= minute && minute <= after.as_str(),
            "{record:?} is not local time"
        );
    }
    fn take_level<'a>(
        records: &mut std::iter::Peekable<std::slice::Iter<'a, Record>>,
        all: &[Record],
        expected: &str,
    ) -> &'a str {
        let record = records
            .next()
            .unwrap_or_else(|| panic!("too few startup records: {all:#?}"));
        assert_eq!(record.level, expected, "{record:?}");
        record.message.as_str()
    }
    let all = &spawned.startup;
    let mut records = all.iter().peekable();
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Starting CoordinatorDB {}", env!("CARGO_PKG_VERSION"))
    );
    let uname = Command::new("uname").arg("-s").output().unwrap();
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "OS name: {}",
            String::from_utf8_lossy(&uname.stdout).trim_end()
        )
    );
    let cpu_line = take_level(&mut records, all, "Information");
    assert!(
        cpu_line.starts_with("CPU: ")
            && cpu_line.contains(&format!(" core(s) ({}), PID: ", std::env::consts::ARCH)),
        "unexpected CPU/PID log line: {cpu_line}"
    );
    let parse_size_record = |message: &str, prefix: &str| -> u64 {
        let value = message.strip_prefix(prefix).expect(message);
        let (readable, bytes) = value
            .strip_suffix(" bytes)")
            .and_then(|value| value.split_once(" ("))
            .expect(value);
        let bytes: u64 = bytes.parse().unwrap();
        let (number, unit) = readable.split_once(' ').unwrap();
        let exponent = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"]
            .iter()
            .position(|name| *name == unit)
            .unwrap();
        if bytes == 0 {
            assert_eq!(exponent, 0, "{readable} should use bytes for zero");
        } else {
            assert!(
                (1..1024).contains(&(bytes >> (10 * exponent))),
                "{readable} is not the largest unit"
            );
        }
        assert_eq!(
            number,
            format!("{:.2}", bytes as f64 / 1024f64.powi(exponent as i32))
        );
        bytes
    };
    // The memory is reported where the server reads it (see `system::physical_memory`):
    // `Available RAM: 16.00 GiB (17179869184 bytes)`, the byte count and the same
    // count in its largest binary unit with two decimals.
    if cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    )) {
        let bytes = parse_size_record(
            take_level(&mut records, all, "Information"),
            "Available RAM: ",
        );
        assert!(bytes > 0, "available RAM should be positive");
        #[cfg(target_os = "macos")]
        {
            let memsize = Command::new("sysctl")
                .args(["-n", "hw.memsize"])
                .output()
                .unwrap();
            assert_eq!(
                bytes.to_string(),
                String::from_utf8_lossy(&memsize.stdout).trim_end()
            );
        }
    }
    assert_eq!(
        take_level(&mut records, all, "Information"),
        "Memory limit: unlimited (part cache: 64.00 MiB, uncompressed cache: off)"
    );
    if records
        .peek()
        .is_some_and(|record| record.message.starts_with("Low open-file limit "))
    {
        let warning = take_level(&mut records, all, "Warning");
        assert!(warning.contains("recommended >= 65536"), "{warning}");
    }
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Config file: {}", config.display())
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Opening database {}", database.display())
    );
    let loaded_line = take_level(&mut records, all, "Information");
    let elapsed = loaded_line
        .strip_prefix("Loaded 1 database(s), 0 table(s) in ")
        .and_then(|rest| rest.strip_suffix(" sec."))
        .unwrap_or_else(|| panic!("unexpected loaded catalog line: {loaded_line}"));
    assert_elapsed(elapsed);
    let total_disk = parse_size_record(
        take_level(&mut records, all, "Information"),
        "Total disk space: ",
    );
    let available_disk = parse_size_record(
        take_level(&mut records, all, "Information"),
        "Available disk space: ",
    );
    assert!(total_disk > 0, "total disk space should be positive");
    assert!(
        available_disk <= total_disk,
        "available disk space ({available_disk}) exceeded total ({total_disk})"
    );
    if records
        .peek()
        .is_some_and(|record| record.message.starts_with("Low disk space: "))
    {
        let warning = take_level(&mut records, all, "Warning");
        assert!(warning.ends_with(" free"), "{warning}");
    }
    let runtime_line = take_level(&mut records, all, "Information");
    assert!(
        runtime_line.starts_with("Async I/O runtime ready: "),
        "unexpected runtime log line: {runtime_line}"
    );
    assert_eq!(
        take_level(&mut records, all, "Warning"),
        "Authentication: disabled (no users configured); connections run as 'default' without a password."
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Listening for native protocol (tcp): {}", spawned.address)
    );
    let port = spawned
        .address
        .strip_prefix("127.0.0.1:")
        .expect(&spawned.address);
    assert_ne!(port.parse::<u16>().unwrap(), 0);
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "Listening for HTTP protocol (http): {}",
            spawned.http_address.as_deref().unwrap()
        )
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "Playground: http://{}/play",
            spawned.http_address.as_deref().unwrap()
        )
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        "Ready for connections."
    );
    assert!(
        records.next().is_none(),
        "unexpected trailing startup records: {all:#?}",
    );

    // A session: `TCPServer` records from the client's own thread, the second one
    // once the client closes its socket.
    let mut socket = TcpStream::connect(&spawned.address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let peer = socket.local_addr().unwrap();
    assert_eq!(hello(&mut socket, PROTOCOL_VERSION).0, 0);
    drop(socket);
    let session: Vec<Record> = (0..2)
        .map(|_| next_record(&spawned.lines, |_| true))
        .collect();
    for (record, event) in session.iter().zip(["connected", "disconnected"]) {
        assert_eq!(
            (record.level.as_str(), record.source.as_str()),
            ("Information", "TCPServer"),
            "{record:?}"
        );
        assert_eq!(record.message, format!("(from {peer}) Client {event}."));
    }
    // Async TCP sessions run on Tokio I/O worker threads (never the main thread)
    // and may migrate between worker threads across `.await` points.
    assert_ne!(session[0].thread, main_thread);
    assert_ne!(session[1].thread, main_thread);
}

#[test]
fn clients_share_schema_and_rows() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    assert_eq!(query(&mut second, "SELECT 1").0, 0);
    assert_eq!(
        query(
            &mut first,
            "CREATE TABLE t(x Int64 NULL); INSERT INTO t VALUES (1)"
        )
        .0,
        0
    );
    assert_eq!(count_rows(&mut second), 1);

    // Every statement commits on its own: a row is there for the other client at once.
    assert_eq!(query(&mut first, "INSERT INTO t VALUES (2)").0, 0);
    assert_eq!(count_rows(&mut second), 2, "committed row not visible");
    assert_eq!(query(&mut second, "INSERT INTO t VALUES (3)").0, 0);
    assert_eq!(count_rows(&mut first), 3, "committed row not visible");
}

#[test]
fn system_connections_show_live_sessions_and_remove_closed_ones() {
    fn text(value: &Value) -> &str {
        match value {
            Value::String(bytes) => std::str::from_utf8(bytes).unwrap(),
            other => panic!("not a String: {other:?}"),
        }
    }
    fn number(value: &Value) -> u64 {
        match value {
            Value::UInt64(number) => *number,
            other => panic!("not a UInt64: {other:?}"),
        }
    }

    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let _before_hello = server.raw_socket();
    let first_port = u64::from(first.local_addr().unwrap().port());
    let second_port = u64::from(second.local_addr().unwrap().port());
    let server_port = u64::from(
        server
            .address
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port(),
    );
    let sql = "SELECT connection_id, connection_protocol, peer_ip, peer_port, listen_port, user_name, \
               connection_state, query_id, client_application, client_major_version, client_minor_version, \
               client_patch_version, connected_at, last_query_at \
               FROM system.client_connections ORDER BY connection_id";
    let (status, body) = query(&mut first, sql);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let logged = next_query(server.lines(), sql);
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 2, "the socket before HELLO must not be listed");
    let first_row = rows
        .iter()
        .find(|row| number(&row[3]) == first_port)
        .expect("querying connection");
    let second_row = rows
        .iter()
        .find(|row| number(&row[3]) == second_port)
        .expect("idle connection");
    let first_id = first_row[0].as_u128().expect("UUID");
    let second_id = second_row[0].as_u128().expect("UUID");
    assert_ne!(first_id, second_id);
    for id in [first_id, second_id] {
        assert_ne!(id, 0);
        assert_eq!((id >> 76) & 0xF, 4);
        assert_eq!((id >> 62) & 0x3, 0x2);
    }
    for row in [&first_row, &second_row] {
        assert_eq!(text(&row[1]), "TCP");
        assert_eq!(row[2].as_u128(), Some(0xffff_7f00_0001));
        assert_eq!(number(&row[4]), server_port);
        assert_eq!(text(&row[5]), "default");
        assert_eq!(text(&row[8]), "raw-test-client");
        assert_eq!(number(&row[9]), 0);
        assert_eq!(number(&row[10]), 0);
        assert_eq!(number(&row[11]), 1);
        assert!(number(&row[12]) > 0);
    }
    assert_eq!(text(&first_row[6]), "active");
    assert_eq!(text(&first_row[7]), logged.query);
    assert!(is_query_id(text(&first_row[7])));
    assert!(number(&first_row[13]) > 0);
    assert_eq!(text(&second_row[6]), "idle");
    assert_eq!(text(&second_row[7]), "");
    assert_eq!(second_row[13], Value::Null);

    let idle_sql = format!(
        "SELECT connection_state, query_id, last_query_at FROM system.client_connections \
         WHERE peer_port = {first_port} AND user_name = 'default'"
    );
    let (status, body) = query(&mut second, &idle_sql);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 1);
    assert_eq!(text(&rows[0][0]), "idle");
    assert_eq!(text(&rows[0][1]), "");
    assert!(number(&rows[0][2]) > 0);

    drop(second);
    next_record(server.lines(), |record| {
        record.source == "TCPServer"
            && record.message == format!("(from 127.0.0.1:{second_port}) Client disconnected.")
    });
    let (status, body) = query(&mut first, "SELECT count() FROM system.client_connections");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(1)]]);
}

#[test]
fn system_connections_are_empty_when_collection_is_disabled() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>false</collect_connections></metrics></coordinator>",
    );
    let mut socket = server.socket();
    let (status, body) = query(&mut socket, "SELECT count() FROM system.client_connections");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(0)]]);
}

#[test]
fn system_connections_track_streaming_inserts_and_failed_queries() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let mut observer = server.socket();
    assert_eq!(
        query(
            &mut observer,
            "CREATE TABLE t(x Int64) ENGINE = MemoryStore"
        )
        .0,
        0
    );
    let mut inserting = server.socket();
    let inserting_port = inserting.local_addr().unwrap().port();
    let status_sql = format!(
        "SELECT connection_state, query_id, last_query_at FROM system.client_connections \
         WHERE peer_port = {inserting_port}"
    );
    let observe = |socket: &mut TcpStream| {
        let (status, body) = query(socket, &status_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        assert_eq!(rows.len(), 1);
        rows.into_iter().next().unwrap()
    };

    // An INSERT with settings count 0 and a three-byte CSV format name. It remains
    // active while the server waits for the first data or end frame.
    let prefix = "INSERT INTO t";
    let mut payload = vec![4, 0, 0, 0, 3];
    payload.extend_from_slice(b"csv");
    payload.extend_from_slice(prefix.as_bytes());
    inserting
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    inserting.write_all(&payload).unwrap();
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let active = loop {
        let row = observe(&mut observer);
        if row[0] == Value::string("active") {
            break row;
        }
        assert!(Instant::now() < deadline, "INSERT did not become active");
        thread::sleep(Duration::from_millis(10));
    };
    let Value::String(query_id) = &active[1] else {
        panic!("not a query id: {:?}", active[1]);
    };
    assert!(is_query_id(std::str::from_utf8(query_id).unwrap()));
    assert!(matches!(active[2], Value::UInt64(seconds) if seconds > 0));

    let (status, body) = request(&mut inserting, &[&[6]]);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let idle = observe(&mut observer);
    assert_eq!(idle[0], Value::string("idle"));
    assert_eq!(idle[1], Value::string(""));
    assert!(matches!(idle[2], Value::UInt64(seconds) if seconds > 0));

    let (code, _) = query_error(&mut inserting, "SELECT * FROM absent");
    assert_eq!(code, 1002);
    let failed = observe(&mut observer);
    assert_eq!(failed[0], Value::string("idle"));
    assert_eq!(failed[1], Value::string(""));
    assert!(matches!(failed[2], Value::UInt64(seconds) if seconds > 0));
}

/**
 * The transaction statements answer with their whole line, and the session goes on:
 * nothing is open afterwards, so the next statement commits for every client.
 */
#[test]
fn transaction_statements_work_and_invalid_states_report_their_line() {
    let server = Server::new();
    let mut socket = server.socket();
    let mut other = server.socket();
    assert_eq!(query(&mut socket, "CREATE TABLE t(x Int64 NULL)").0, 0);

    for (sql, code, expected) in [
        (
            "COMMIT",
            1014,
            "CoordinatorDB::Exception [code=1014 name=INVALID_TRANSACTION_STATE]: There is no current transaction.",
        ),
        (
            "ROLLBACK",
            1014,
            "CoordinatorDB::Exception [code=1014 name=INVALID_TRANSACTION_STATE]: There is no current transaction.",
        ),
    ] {
        assert_eq!(
            query_error(&mut socket, sql),
            (code, expected.to_owned()),
            "{sql}"
        );
    }

    // Uncommitted writes stay invisible to sibling TCP sessions and roll back cleanly.
    assert_eq!(query(&mut socket, "BEGIN TRANSACTION").0, 0);
    assert_eq!(query(&mut socket, "INSERT INTO t VALUES (99)").0, 0);
    assert_eq!(count_rows(&mut socket), 1, "RYOW inside TCP transaction");
    assert_eq!(
        count_rows(&mut other),
        0,
        "uncommitted row leaked to sibling"
    );
    assert_eq!(query(&mut socket, "ROLLBACK").0, 0);
    assert_eq!(count_rows(&mut other), 0, "rolled-back row remained");

    // Committed writes become visible atomically to sibling TCP sessions.
    assert_eq!(query(&mut socket, "START TRANSACTION").0, 0);
    assert_eq!(query(&mut socket, "INSERT INTO t VALUES (1)").0, 0);
    assert_eq!(query(&mut socket, "COMMIT").0, 0);
    assert_eq!(count_rows(&mut other), 1, "committed row not visible");

    // Dropping a TCP connection mid-transaction rolls back automatically.
    {
        let mut transient = server.socket();
        assert_eq!(query(&mut transient, "BEGIN").0, 0);
        assert_eq!(query(&mut transient, "INSERT INTO t VALUES (777)").0, 0);
    }
    assert_eq!(
        count_rows(&mut other),
        1,
        "dropped TCP tx must auto-rollback"
    );
}

/**
 * Reads of different clients run at the same time, and a read does not hold up a
 * writer: while one client's long `SELECT` runs, another client's `SELECT` and
 * `INSERT` are answered.
 */
#[test]
fn a_long_select_does_not_hold_up_other_clients() {
    let server = Server::new();
    let mut long = server.socket();
    long.set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    let mut other = server.socket();
    assert_eq!(query(&mut other, "CREATE TABLE t(x Int64)").0, 0);
    next_query(server.lines(), "CREATE TABLE t(x Int64)");
    // Ten million rows of a cross join: seconds of work, while the others take milliseconds.
    let long_sql = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) \
                    SELECT count() FROM n a, n b, n c WHERE c.i <= 10";
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let running = scope.spawn(|| {
            let response = query(&mut long, long_sql);
            done.store(true, Ordering::SeqCst);
            response
        });
        // The server logs a query right before it runs it.
        next_query(server.lines(), long_sql);
        assert_eq!(query(&mut other, "SELECT 1").0, 0);
        assert_eq!(query(&mut other, "INSERT INTO t VALUES (1)").0, 0);
        assert!(
            !done.load(Ordering::SeqCst),
            "the long SELECT ended before the others were answered"
        );
        let (status, body) = running.join().unwrap();
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(result_rows(&body), [[Value::UInt64(10_000_000)]]);
    });
    assert_eq!(count_rows(&mut other), 1);
}

/**
 * Every client reads another client's Memory writes, and the server restores them after restart.
 */
#[test]
fn clients_share_and_restore_the_rows_of_a_memory_table() {
    let mut server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let values = |socket: &mut TcpStream| {
        let (status, body) = query(socket, "SELECT x FROM m ORDER BY x");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        result_rows(&body)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        query(
            &mut first,
            "CREATE TABLE m(x Int64) ENGINE = MemoryStore; INSERT INTO m VALUES (1)"
        )
        .0,
        0
    );
    assert_eq!(values(&mut second), [Value::Int64(1)]);

    assert_eq!(query(&mut first, "INSERT INTO m VALUES (2)").0, 0);
    assert_eq!(
        values(&mut second),
        [Value::Int64(1), Value::Int64(2)],
        "committed row not visible"
    );
    assert_eq!(
        query(
            &mut second,
            "ALTER TABLE m DELETE WHERE x = 1; ALTER TABLE m UPDATE x = 20 WHERE 1"
        )
        .0,
        0
    );
    assert_eq!(values(&mut first), [Value::Int64(20)]);

    drop((first, second));
    server.stop();
    server.start();
    let mut client = server.socket();
    assert_eq!(values(&mut client), [Value::Int64(20)]);
    assert_eq!(query(&mut client, "INSERT INTO m VALUES (5)").0, 0);
    assert_eq!(values(&mut client), [Value::Int64(5), Value::Int64(20)]);
}

/**
 * Column ALTER and row mutations run through the client, and the committed schema and
 * values of a `ColumnStore` table survive a server restart. `MemoryStore` applies its mutations
 * synchronously and keeps no mutation queue.
 */
#[test]
fn client_mutations_and_column_alters_survive_a_server_restart() {
    let mut server = Server::new();
    let output = server.client(
        "CREATE TABLE t(k Int64, v String) ENGINE = ColumnStore ORDER BY k;\n\
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');\n\
         ALTER TABLE t ADD COLUMN n Int64 DEFAULT k * 10;\n\
         ALTER TABLE t UPDATE v = 'u' WHERE k = 2 SETTINGS wait_for_mutations = 2;\n\
         DELETE FROM t WHERE k = 1;\n\
         ALTER TABLE t RENAME COLUMN v TO label, MODIFY COLUMN n String;\n\
         SELECT k, label, n FROM t ORDER BY k;\n\
         SELECT count() AS pending FROM system.table_changes WHERE table_name = 't' AND is_complete = 0;\n\
         CREATE TABLE m(k Int64, v String) ENGINE = MemoryStore;\n\
         INSERT INTO m VALUES (1, 'a'), (2, 'b');\n\
         ALTER TABLE m UPDATE v = 'u' WHERE k = 2;\n\
         ALTER TABLE m DELETE WHERE k = 1;\n\
         SELECT k, v FROM m;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\tu\t20\n3\tc\t30\n0\n2\tu\n"
    );
    server.stop();
    server.start();
    let output = server.client("SELECT k, label, n FROM t ORDER BY k;\nSELECT k, v FROM m;\n");
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\tu\t20\n3\tc\t30\n2\tu\n"
    );
}

/**
 * A client's `SET` holds for its own session and a statement's `SETTINGS` for the
 * statement: the memory limit one client sets fails its sort with the line the engine
 * gives in process, and leaves another client's sort alone.
 */
#[test]
fn query_settings_hold_for_one_session_and_statement_settings_for_one_statement() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let values: Vec<String> = (0..300).map(|i| format!("({i}, 'row {i}')")).collect();
    let setup = format!(
        "CREATE TABLE m(k Int64, s String) ENGINE = ColumnStore ORDER BY k; INSERT INTO m VALUES {}",
        values.join(", ")
    );
    assert_eq!(query(&mut first, &setup).0, 0);
    let sort = "SELECT s FROM m ORDER BY s";
    // The engine in process gives the message the server's line carries.
    let mut local = coordinator::Connection::open_in_memory().unwrap();
    local.execute(&setup).unwrap();
    let message = local
        .query(&format!(
            "{sort} SETTINGS max_workers = 1, max_query_memory = 1"
        ))
        .unwrap_err()
        .message()
        .to_string();
    assert!(
        message.starts_with("memory limit (for query) exceeded: would use "),
        "{message}"
    );
    let limited =
        format!("CoordinatorDB::Exception [code=6001 name=QUERY_MEMORY_LIMIT_EXCEEDED]: {message}");

    assert_eq!(
        query(&mut first, "SET max_workers = 1, max_query_memory = 1").0,
        0
    );
    assert_eq!(query_error(&mut first, sort), (6001, limited.clone()));
    let (status, body) = query(&mut second, sort);
    assert_eq!(
        status,
        0,
        "another session has no limit: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(result_rows(&body).len(), 300);
    // A statement's own settings take over the session's for the statement only.
    let (status, body) = query(&mut first, &format!("{sort} SETTINGS max_query_memory = 0"));
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(query_error(&mut first, sort), (6001, limited));
    // A failed `SET` changes nothing.
    assert_eq!(
        query_error(&mut first, "SET max_query_memory = 0, max_threadz = 1"),
        (
            1073,
            "CoordinatorDB::Exception [code=1073 name=UNKNOWN_SETTING]: unknown setting max_threadz"
                .to_string()
        )
    );
    assert_eq!(
        query_error(&mut first, "SELECT 1 SETTINGS max_workers = -1"),
        (
            1074,
            "CoordinatorDB::Exception [code=1074 name=INVALID_SETTING_VALUE]: setting max_workers takes an integer from 0, not -1"
                .to_string()
        )
    );
    assert_eq!(query_error(&mut first, sort).0, 6001);
    assert_eq!(query(&mut first, "SET max_query_memory = 0").0, 0);
    let (status, body) = query(&mut first, &format!("{sort} LIMIT 2"));
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        result_rows(&body),
        [[Value::string("row 0")], [Value::string("row 1")]]
    );
}

#[test]
fn client_accepts_multiline_sql_comments_and_quoted_semicolons() {
    let server = Server::new();
    let output = server.client(
        "-- comment with ;\n\
         /* block comment;\n\
         over two lines; */\n\
         CREATE TABLE t(x String NULL);\n\
         INSERT INTO t VALUES ('first;value'), ('second;value'); -- trailing comment\n\
         SELECT x FROM t WHERE x IN (\n\
         'first;value',\n\
         'second;value'\n\
         ) ORDER BY\n\
         x;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.ends_with("first;value\nsecond;value\n"), "{text}");
}

#[test]
fn batch_prints_every_result_and_accepts_a_final_statement_without_semicolon() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(x Int64 NULL);\n\
         INSERT INTO t VALUES\n\
         (1),\n\
         (2)\n\
         ;\n\
         SELECT count(*) AS n FROM t;\n\
         SELECT x FROM t ORDER BY\n\
         x DESC;\n\
         SELECT 'a\n\
         b' AS s;\n\
         SELECT 1; SELECT 2 AS two\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\n2\n1\na\\nb\n1\n2\n"
    );
}

#[test]
fn batch_keeps_a_multiline_array_in_one_statement() {
    let server = Server::new();
    let output = server.client("SELECT [\n1,\n2\n] AS a; SELECT 1 AS one\n");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "[1,2]\n1\n");
}

#[test]
fn streaming_csv_preserves_data_and_does_not_add_a_blank_row() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv 1,'a;b'\n\
         2,\"x\"\"y\"\"\"\n\n\
         SELECT a, b FROM t ORDER BY a;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "1\t'a;b'\n2\tx\"y\"\n"
    );
}

#[test]
fn streaming_supports_crlf_boundaries_and_appends_stdin_with_a_line_feed() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv 1,'first'\r\n\r\n\
         SELECT a, b FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\t'first'\n");

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO t FORMAT csv 2,'second'",
            "--tcp",
            &native(&server.address),
        ],
        "3,'third'\n",
    );
    assert!(output.status.success(), "{output:?}");
    let rows = server.client("SELECT a, b FROM t ORDER BY a\n");
    assert_eq!(
        String::from_utf8_lossy(&rows.stdout),
        "1\t'first'\n2\t'second'\n3\t'third'\n"
    );
}

#[test]
fn empty_values_payload_is_rejected() {
    let server = Server::new();
    let output =
        server.client("CREATE TABLE t(a Int64) Engine = MemoryStore; INSERT INTO t VALUES ;");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
}

#[test]
fn streaming_insert_is_atomic_for_memory_tables() {
    let server = Server::new();
    let mut csv = (0..1000)
        .map(|index| format!("{index},'row {index}'"))
        .collect::<Vec<_>>();
    csv.push("1000".to_owned());
    let script = format!(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv {}\n\n",
        csv.join("\n")
    );
    let output = server.client(&script);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let count = server.client("SELECT count() FROM t\n");
    assert_eq!(String::from_utf8_lossy(&count.stdout), "0\n");
}

#[test]
fn version_options_print_the_release_without_starting_a_server() {
    for args in [
        &["--version"][..],
        &["-v"][..],
        &["serve", "--version"][..],
        &["client", "-v"][..],
    ] {
        let output = run(BINARY.as_ref(), args, "");
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("coordinatordb {}\n", env!("CARGO_PKG_VERSION"))
        );
    }
}

#[test]
fn query_option_runs_sql_once_and_reports_errors_by_exit_code() {
    let server = Server::new();
    let addr = server.address.as_str();

    // Several statements in one --query run in order and print every result.
    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "CREATE TABLE t(x Int64 NULL); INSERT INTO t VALUES (1), (2); SELECT count(*) AS n FROM t",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "2\n");

    // --addr may come first; a statement without rows has no batch decoration.
    let output = run(
        BINARY.as_ref(),
        &[
            "--tcp",
            &native(addr),
            "--query",
            "INSERT INTO t VALUES (3)",
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");

    // An SQL error is printed once and gives exit code 1.
    let output = run(
        BINARY.as_ref(),
        &["--query", "SELECT * FROM absent", "--tcp", &native(addr)],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );

    // No server at the address: a fatal IO_ERROR with exit code 1. The discard port
    // avoids a race with a probe listener that another parallel test could reuse.
    let closed = "127.0.0.1:9";
    let output = run(
        BINARY.as_ref(),
        &["--query", "SELECT 1", "--tcp", &native(closed)],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let prefix =
        format!("CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot connect to {closed}: ");
    assert!(
        stderr.starts_with(&prefix) && stderr.ends_with("\n"),
        "{output:?}"
    );
    assert_eq!(stderr.lines().count(), 1, "{output:?}");

    // The data written through --query is the server's data.
    let output = server.client("SELECT count(*) AS n FROM t\n");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "3\n");
}

#[test]
fn repeated_queries_files_positional_sql_formats_and_settings() {
    let server = Server::new();
    let addr = server.address.as_str();
    let output = run(
        BINARY.as_ref(),
        &[
            "-n",
            "-q",
            "SELECT 1",
            "--query",
            "SELECT 2",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n2\n");

    let output = run(BINARY.as_ref(), &["SELECT 3", "--tcp", &native(addr)], "");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "3\n");

    let directory = temp_directory();
    let first = directory.join("first.sql");
    let second = directory.join("second.sql");
    std::fs::write(&first, "SELECT 4").unwrap();
    std::fs::write(&second, "SELECT 5").unwrap();
    let output = run(
        BINARY.as_ref(),
        &[
            "--queries-file",
            first.as_os_str().to_str().unwrap(),
            "--queries-file",
            second.as_os_str().to_str().unwrap(),
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "4\n5\n");

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 6 AS six",
            "--vertical",
            "--max_workers",
            "1",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("Row 1:") && stdout.contains("six: 6"),
        "{stdout}"
    );

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 1",
            "--max_workers",
            "-1",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("setting max_workers takes an integer from 0")
    );

    // Argument errors are CONFIGURATION_ERROR; the usage text follows only when the
    // command itself is unknown or incomplete.
    let invalid_addr = |addr: &str| {
        format!("invalid --addr {addr}: expected HOST:PORT with a port from 0 to 65535")
    };
    for (args, message, usage) in [
        (&["--query"][..], "--query requires SQL", false),
        (
            &["client", "--query", "SELECT 1"][..],
            "unknown option: --query",
            false,
        ),
        (&["--bogus"][..], "unknown option: --bogus", false),
        (
            &["--query", "SELECT 1", "--addr", "24700"][..],
            "unknown option: --addr",
            false,
        ),
        (
            &["--query", "SELECT 1", "--database", "default"][..],
            "unknown option: --database",
            false,
        ),
        (
            &["serve", "--addr", "[::1:1"][..],
            invalid_addr("[::1:1").as_str(),
            false,
        ),
    ] {
        let output = run(BINARY.as_ref(), args, "");
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let line =
            format!("CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: {message}\n");
        if usage {
            assert!(
                stderr.starts_with(&format!("{line}\nUsage:\n")),
                "{args:?}: {output:?}"
            );
        } else {
            assert_eq!(stderr, line, "{args:?}");
        }
    }
}

#[test]
fn csv_and_json_output_match_reference_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    const QUERY: &str = "SELECT to_uint8(1) AS id, 'a,\"b\"' AS s, NULL AS n, [1,2] AS a, tuple(1,'x') AS t, to_date('2024-01-05') AS d, true AS b, 'café α' AS nonascii";
    const ROW: &str = "1,\"a,\"\"b\"\"\",\\N,\"[1,2]\",1,\"x\",\"2024-01-05\",true,\"café α\"\n";
    let formats = [
        ("csv", ROW.to_owned()),
        (
            "csv_with_column_names",
            format!("\"id\",\"s\",\"n\",\"a\",\"t.1\",\"t.2\",\"d\",\"b\",\"nonascii\"\n{ROW}"),
        ),
        (
            "json_lines",
            "{\"id\":1,\"s\":\"a,\\\"b\\\"\",\"n\":null,\"a\":[1,2],\"t\":[1,\"x\"],\"d\":\"2024-01-05\",\"b\":true,\"nonascii\":\"café α\"}\n".to_owned(),
        ),
    ];
    let expect = |output: Output, expected: &str| {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stderr, b"", "{output:?}");
        assert_eq!(output.stdout, expected.as_bytes(), "{output:?}");
    };

    // Golden bytes captured from Reference 26.8.36.3 with default settings.
    for (format, expected) in &formats {
        expect(
            server.client(&format!("{QUERY} FORMAT {format}\n")),
            expected,
        );
        for option in ["--format", "--output-format"] {
            expect(
                run(
                    BINARY.as_ref(),
                    &["--query", QUERY, option, format, "--tcp", &native(addr)],
                    "",
                ),
                expected,
            );
        }
    }
    expect(
        server.client(&format!("{QUERY} FORMAT jSoN_LiNeS\n")),
        &formats[2].1,
    );

    // Empty CSV/JSON results have no records; csv_with_column_names still has its one header.
    for (format, expected) in [
        ("csv", ""),
        ("csv_with_column_names", "\"id\"\n"),
        ("json_lines", ""),
    ] {
        expect(
            server.client(&format!("SELECT 1 AS id WHERE 0 FORMAT {format}\n")),
            expected,
        );
    }

    // Existing formats, defaults, and option precedence remain byte-compatible.
    expect(server.client("SELECT 1 AS one\n"), "1\n");
    expect(
        server.client("SELECT 1 AS one FORMAT table\n"),
        "┌─one─┐\n│   1 │\n└─────┘\n",
    );
    expect(
        server.client("SELECT 1 AS one FORMAT one_field_per_line\n"),
        "Row 1:\n─────\none: 1\n",
    );
    expect(
        run(
            BINARY.as_ref(),
            &[
                "--query",
                "SELECT 1 AS one",
                "--vertical",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        "Row 1:\n─────\none: 1\n",
    );
    expect(
        run(
            BINARY.as_ref(),
            &[
                "--query",
                &format!("{QUERY} FORMAT json_lines"),
                "--format",
                "csv",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        &formats[2].1,
    );
}

#[test]
fn removed_format_names_fail_in_query_and_output_options() {
    let server = Server::new();
    for name in [
        "Arrow",
        "ArrowStream",
        "BinaryBlocks",
        "BinaryRows",
        "BinaryRowsWithHeader",
        "BinaryRowsWithTypes",
        "CSVWithHeader",
        "CSVWithTypes",
        "JSONLines",
        "MessagePack",
        "Npy",
        "Records",
        "SQLValues",
        "TSVWithHeader",
        "TSVWithTypes",
        "Native",
        "MsgPack",
        "JSONEachRow",
        "CSVWithNames",
        "CSVWithNamesAndTypes",
        "TabSeparated",
        "TabSeparatedWithNames",
        "TabSeparatedWithNamesAndTypes",
        "RowBinary",
        "RowBinaryWithNames",
        "RowBinaryWithNamesAndTypes",
        "Values",
        "PrettyCompact",
        "Vertical",
    ] {
        for spelling in [name.to_owned(), name.to_ascii_lowercase()] {
            let expected = format!(
                "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: Unknown output format {spelling}\n"
            );
            for (index, output) in [
                server.client(&format!("SELECT 1 FORMAT {spelling}\n")),
                run(
                    BINARY.as_ref(),
                    &[
                        "--query",
                        "SELECT 1",
                        "--format",
                        &spelling,
                        "--tcp",
                        &native(&server.address),
                    ],
                    "",
                ),
                run(
                    BINARY.as_ref(),
                    &[
                        "--query",
                        "SELECT 1",
                        "--output-format",
                        &spelling,
                        "--tcp",
                        &native(&server.address),
                    ],
                    "",
                ),
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(output.status.code(), Some(1), "{spelling}: {output:?}");
                assert!(output.stdout.is_empty(), "{spelling}: {output:?}");
                // VALUES stays a reserved SQL keyword, so this output clause fails in the parser.
                let expected = if index == 0 && name == "Values" {
                    "CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: expected ';' or end of input after statement, near 'FORMAT' (byte offset 9)\n"
                } else {
                    &expected
                };
                assert_eq!(output.stderr, expected.as_bytes(), "{spelling}");
            }
        }
    }
}

#[test]
fn sql_values_input_is_case_insensitive_and_values_remains_a_keyword() {
    let server = Server::new();
    let created = server.client("CREATE TABLE sql_values_cli(id UInt8) ENGINE = MemoryStore\n");
    assert!(created.status.success(), "{created:?}");
    for name in ["sql_values", "sQl_VaLuEs"] {
        let output = server.client(&format!(
            "INSERT INTO sql_values_cli FORMAT {name}\n(7),(8)\n"
        ));
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }
    let output = server.client(
        "INSERT INTO sql_values_cli VALUES (9); SELECT id FROM sql_values_cli ORDER BY id\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(output.stdout, b"7\n7\n8\n8\n9\n");
}

#[test]
fn binary_blocks_output_and_insert_match_reference_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let golden = include_bytes!("../../coordinator/tests/golden/formats/simple.native");
    let first_block = &golden[..42];
    let query = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name FORMAT binary_column_blocks";
    for output in [
        server.client(query),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "binary_column_blocks",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--output-format",
                "binary_column_blocks",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, first_block, "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT binary_column_blocks\n");
    assert!(empty.status.success(), "{empty:?}");
    assert!(empty.stdout.is_empty(), "{empty:?}");

    let created = server.client(
        "CREATE TABLE binary_blocks_cli(id Int32, name Nullable(String)) ENGINE = MemoryStore\n",
    );
    assert!(created.status.success(), "{created:?}");
    let inserted = run(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO binary_blocks_cli FORMAT binary_column_blocks",
            "--tcp",
            &native(addr),
        ],
        std::str::from_utf8(golden).unwrap(),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM binary_blocks_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\tNULL\n"
    );
}

#[test]
fn npy_output_matches_numpy_and_binary_insert_works_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let simple = include_bytes!("../../coordinator/tests/golden/formats/simple.npy");
    let query = "SELECT * FROM (SELECT to_int32(1) AS id UNION ALL SELECT to_int32(2)) ORDER BY id FORMAT numpy";
    for output in [
        server.client(query),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "numpy",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--output-format",
                "numpy",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, simple, "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }

    let nested = server.client(
        "SELECT * FROM (SELECT [[to_int32(1),to_int32(2)],[to_int32(3),to_int32(4)]] AS a UNION ALL SELECT [[to_int32(5),to_int32(6)],[to_int32(7),to_int32(8)]]) FORMAT numpy",
    );
    assert!(nested.status.success(), "{nested:?}");
    assert_eq!(
        nested.stdout,
        include_bytes!("../../coordinator/tests/golden/formats/nested.npy")
    );
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT numpy\n");
    assert!(empty.status.success(), "{empty:?}");
    assert_eq!(
        empty.stdout,
        include_bytes!("../../coordinator/tests/golden/formats/empty.npy")
    );

    let created = server.client("CREATE TABLE npy_cli(id Int32) ENGINE = MemoryStore\n");
    assert!(created.status.success(), "{created:?}");
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO npy_cli FORMAT numpy",
            "--tcp",
            &native(addr),
        ],
        simple,
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server.client("SELECT * FROM npy_cli ORDER BY id\n").stdout,
        b"1\n2\n"
    );

    for query in [
        "SELECT 1 AS one, 2 AS two FORMAT numpy",
        "SELECT [1] AS a UNION ALL SELECT [2,3] FORMAT numpy",
    ] {
        let output = server.client(&format!("{query}\n"));
        assert!(!output.status.success(), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
    }
}

#[test]
fn header_variant_output_matches_reference_golden_bytes() {
    let server = Server::new();
    let simple = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    let reordered = "SELECT * FROM (SELECT CAST('one', 'Nullable(String)') AS name, to_int32(1) AS id UNION ALL SELECT CAST(NULL, 'Nullable(String)'), to_int32(2)) ORDER BY id";
    let nested = "SELECT to_int32(1) AS id, [to_uint16(1), to_uint16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair";
    let types = "SELECT to_int32(-2) AS i32, to_uint64(18446744073709551615) AS u64, CAST('12.34', 'Decimal(8, 2)') AS d32, CAST('123.456', 'Decimal(18, 3)') AS d64, CAST('123.4567', 'Decimal(38, 4)') AS d128, CAST('123.45678', 'Decimal(76, 5)') AS d256, to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid, map('a', to_uint16(1)) AS m, hex_decode('00FF') AS bytes, [to_int16(1), CAST(NULL, 'Nullable(Int16)')] AS a";
    let scalars = "SELECT to_int8(-8) AS i8, to_int16(-16) AS i16, to_int32(-32) AS i32, to_int64(-64) AS i64, to_int128(-128) AS i128, to_int256(-256) AS i256, to_uint8(8) AS u8, to_uint16(16) AS u16, to_uint32(32) AS u32, to_uint64(64) AS u64, to_uint128(128) AS u128, to_uint256(256) AS u256, to_float32(1.5) AS f32, to_float64(2.5) AS f64, to_bfloat16(0.5) AS bf, true AS b, to_date('2024-01-05') AS date, to_date32('2024-01-05') AS date32, to_datetime('2024-01-05 10:11:12', 'UTC') AS dt, to_datetime64('2024-01-05 10:11:12', 3, 'UTC') AS dt64, to_time('10:11:12') AS time, to_time64('10:11:12', 6) AS time64, to_ipv4('127.0.0.1') AS ip4, to_ipv6('::1') AS ip6, CAST('xy', 'FixedString(2)') AS fs, CAST('low', 'LowCardinality(String)') AS lc, CAST('on', 'Enum8(\\'on\\' = 1, \\'off\\' = 2)') AS e8, CAST('down', 'Enum16(\\'up\\' = 1000, \\'down\\' = 2000)') AS e16";
    let empty = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name WHERE 0";
    for (suffix, format) in [
        ("csvwithnamesandtypes", "csv_with_column_names_and_types"),
        ("tabseparatedwithnames", "tsv_with_column_names"),
        (
            "tabseparatedwithnamesandtypes",
            "tsv_with_column_names_and_types",
        ),
        ("rowbinarywithnames", "binary_rows_with_column_names"),
        (
            "rowbinarywithnamesandtypes",
            "binary_rows_with_column_names_and_types",
        ),
    ] {
        for (case, sql) in [
            ("simple", simple),
            ("reordered", reordered),
            ("empty", empty),
            ("nested", nested),
            ("types", types),
            ("scalars", scalars),
        ] {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../coordinator/tests/golden/formats")
                .join(format!("{case}.{suffix}"));
            let expected = std::fs::read(&path).unwrap();
            let output = server.client(&format!("{sql} FORMAT {format}\n"));
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, expected, "{format}, {case}");
            assert!(output.stderr.is_empty(), "{output:?}");
        }
        let output = run(
            BINARY.as_ref(),
            &[
                "--query",
                simple,
                "--output-format",
                format,
                "--tcp",
                &native(&server.address),
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        let expected = std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../coordinator/tests/golden/formats")
                .join(format!("simple.{suffix}")),
        )
        .unwrap();
        assert_eq!(output.stdout, expected, "{format}, --output-format");
    }
}

#[cfg(unix)]
#[test]
fn non_tty_output_is_rejected_on_a_terminal_before_rendering() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for format in [
        "csv",
        "csv_with_column_names",
        "csv_with_column_names_and_types",
        "binary_rows_with_column_names",
        "binary_rows_with_column_names_and_types",
        "tsv_with_column_names",
        "tsv_with_column_names_and_types",
        "numpy",
        "message_pack",
        "protobuf",
    ] {
        terminal.type_keys(&format!("SELECT 1 AS id FORMAT {format}\r"));
        terminal.expect(&format!(
            "Format {format} cannot be written to a terminal; redirect stdout to a file or pipe"
        ));
        terminal.expect("default> ");
    }
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[test]
fn native_protocol_streams_every_header_variant_one_byte_per_frame() {
    let server = Server::new();
    let mut socket = server.socket();
    for (suffix, format) in [
        ("csvwithnamesandtypes", "csv_with_column_names_and_types"),
        ("tabseparatedwithnames", "tsv_with_column_names"),
        (
            "tabseparatedwithnamesandtypes",
            "tsv_with_column_names_and_types",
        ),
        ("rowbinarywithnames", "binary_rows_with_column_names"),
        (
            "rowbinarywithnamesandtypes",
            "binary_rows_with_column_names_and_types",
        ),
    ] {
        assert_eq!(
            query(
                &mut socket,
                "CREATE TABLE t(id Int32, name Nullable(String)) ENGINE = MemoryStore"
            )
            .0,
            0
        );
        let mut payload = vec![4, 0, 0];
        payload.extend_from_slice(&(format.len() as u16).to_be_bytes());
        payload.extend_from_slice(format.as_bytes());
        payload.extend_from_slice(b"INSERT INTO t");
        socket
            .write_all(&(payload.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&payload).unwrap();

        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../coordinator/tests/golden/formats")
            .join(format!("simple.{suffix}"));
        let data = std::fs::read(path).unwrap();
        for byte in data {
            let frame = [5, byte];
            socket.write_all(&2u32.to_be_bytes()).unwrap();
            socket.write_all(&frame).unwrap();
        }
        let (status, body) = request(&mut socket, &[&[6]]);
        assert_eq!(status, 0, "{format}: {}", String::from_utf8_lossy(&body));
        let (status, body) = query(&mut socket, "SELECT * FROM t ORDER BY id");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            result_rows(&body),
            [
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::Null],
            ],
            "{format}"
        );
        assert_eq!(query(&mut socket, "DROP TABLE t").0, 0);
    }
}

#[test]
fn unknown_output_formats_are_explicit_client_errors() {
    let server = Server::new();
    let addr = server.address.as_str();
    let error = "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: Unknown output format FutureOutputFormat\n";
    for args in [
        vec!["--query", "SELECT 1", "--format", "FutureOutputFormat"],
        vec![
            "--query",
            "SELECT 1",
            "--output-format",
            "FutureOutputFormat",
        ],
        vec!["--query", "SELECT 1 FORMAT FutureOutputFormat"],
    ] {
        let output = run(
            BINARY.as_ref(),
            &[args.as_slice(), &["--tcp", &native(addr)]].concat(),
            "",
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert_eq!(output.stdout, b"", "{output:?}");
        assert_eq!(output.stderr, error.as_bytes(), "{output:?}");
    }

    // A query-format error follows the ordinary per-statement recovery policy.
    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 1 FORMAT FutureOutputFormat; SELECT 2",
            "--ignore-error",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"2\n", "{output:?}");
    assert_eq!(output.stderr, error.as_bytes(), "{output:?}");
}

#[test]
fn completion_requests_see_the_session_of_the_client() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let setup = query(
        &mut first,
        "CREATE TABLE users(id Int64 NULL, name String NULL); CREATE TEMPORARY TABLE scratch(v Int64 NULL)",
    );
    assert_eq!(setup.0, 0, "{}", String::from_utf8_lossy(&setup.1));

    // Columns of the table named after the cursor, and keywords in the case typed.
    assert_eq!(
        completions(&mut first, "SELECT na FROM users", 9),
        (7, vec!["name".into(), "natural".into()])
    );
    // The other client shares the schema but not the first client's temp table.
    assert_eq!(
        completions(&mut first, "SELECT * FROM sc", 16),
        (14, vec!["scratch".into()])
    );
    assert_eq!(
        completions(&mut second, "SELECT * FROM sc", 16),
        (14, vec![])
    );
    assert_eq!(
        completions(&mut second, "SELECT * FROM us", 16),
        (14, vec!["users".into()])
    );

    // A malformed request gets a PROTOCOL_ERROR response, which is logged, and the
    // session goes on.
    let peer = second.local_addr().unwrap();
    let (status, body) = request(&mut second, &[&[0xff]]);
    assert_eq!(status, 1);
    let unknown = "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unknown request kind";
    assert_eq!(error_of(&body), (5001, unknown.to_owned()));
    assert_eq!(server.handler_error(), format!("{unknown} (from {peer})"));
    let (status, body) = request(&mut second, &[&[1], &99u32.to_be_bytes(), b"SELECT"]);
    assert_eq!(status, 1);
    let invalid =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: invalid completion request";
    assert_eq!(error_of(&body), (5001, invalid.to_owned()));
    assert_eq!(server.handler_error(), format!("{invalid} (from {peer})"));
    assert_eq!(query(&mut second, "SELECT 1").0, 0);
}

#[test]
fn hello_reports_the_release_and_the_database_name() {
    let server = Server::new();
    let mut socket = server.raw_socket();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let version = env!("CARGO_PKG_VERSION");
    let mut expected = PROTOCOL_VERSION.to_be_bytes().to_vec();
    expected.extend_from_slice(&(MAX_FRAME as u32).to_be_bytes());
    expected.extend_from_slice(&(version.len() as u16).to_be_bytes());
    expected.extend_from_slice(version.as_bytes());
    // Every client starts in its selected database.
    expected.extend_from_slice(b"default");
    assert_eq!(body, expected);

    // A second hello is a PROTOCOL_ERROR, which is logged, and the session goes on.
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION);
    assert_eq!(status, 1);
    let started =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: the session has already started";
    assert_eq!(error_of(&body), (5001, started.to_owned()));
    assert_eq!(server.handler_error(), format!("{started} (from {peer})"));
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

#[test]
fn server_refuses_sessions_without_a_matching_hello() {
    let server = Server::new();
    /** Assert that the server closed `socket` after its last response. */
    fn assert_closed(mut socket: TcpStream) {
        let mut rest = Vec::new();
        assert_eq!(
            socket.read_to_end(&mut rest).unwrap(),
            0,
            "the connection stayed open"
        );
    }

    // Each refusal is a PROTOCOL_ERROR response, logged with the same line.
    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = query(&mut socket, "SELECT 1");
    assert_eq!(status, 1);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: expected a hello request";
    assert_eq!(error_of(&body), (5001, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION + 1);
    assert_eq!(status, 1);
    let other = PROTOCOL_VERSION + 1;
    let expected = format!(
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: \
         unsupported protocol version {other} (the server speaks {PROTOCOL_VERSION})"
    );
    assert_eq!(error_of(&body), (5001, expected.clone()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    // A first request that does not decode is refused with its decode error.
    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = request(&mut socket, &[&[0xff]]);
    assert_eq!(status, 1);
    let expected = "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unknown request kind";
    assert_eq!(error_of(&body), (5001, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    // A frame header over the limit ends the session without a response; the server
    // logs why.
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    socket
        .write_all(&(MAX_FRAME as u32 + 1).to_be_bytes())
        .unwrap();
    assert_closed(socket);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: frame exceeds the 16 MiB limit";
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));

    // The refused sessions did not disturb the server.
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[cfg(unix)]
#[test]
fn client_prints_manual_pages_in_the_interactive_console() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    terminal.type_keys("help\r");
    terminal.expect("coordinatordb Manual");
    terminal.type_keys("help select\r");
    terminal.expect("SELECT(sql)");
    terminal.type_keys("HELP  Create;\r");
    terminal.expect("Create matches several pages:");
    terminal.type_keys("help nope\r");
    terminal.expect("no manual entry for nope");
    terminal.type_keys("SELECT 1 AS one\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn empty_interactive_lines_only_show_a_new_prompt() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for _ in 0..8 {
        terminal.type_keys("\r");
        terminal.expect("default> ");
    }
    assert!(
        !String::from_utf8_lossy(&terminal.output).contains("Empty query"),
        "{:?}",
        String::from_utf8_lossy(&terminal.output)
    );
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn terminal_supports_multiline_terminators_and_vertical_suffix() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS one\r");
    terminal.expect("...> ");
    terminal.type_keys("WHERE 1;\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("SELECT 2 AS two\\G\r");
    terminal.expect("Row 1:");
    terminal.expect("two: 2");
    terminal.type_keys("SELECT 3 FORMAT one_field_per_line \\G\r");
    terminal.expect("Cannot use FORMAT and \\G at the same time");
    terminal.type_keys("-- comment\n");
    terminal.expect("...> ");
    terminal.type_keys("\\G\r");
    terminal.expect("Empty query");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn native_output_is_rejected_before_writing_binary_to_a_terminal() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    let before = terminal.output.len();
    terminal.type_keys("SELECT 1 FORMAT binary_column_blocks\r");
    terminal.expect(
        "CoordinatorDB::Exception [code=1013 name=UNSUPPORTED_FEATURE]: Format binary_column_blocks cannot be written to a terminal; redirect stdout to a file or pipe\r\n",
    );
    let native_header = [1, 1, 1, b'1', 5, b'U', b'I', b'n', b't', b'8'];
    assert!(
        !terminal.output[before..]
            .windows(native_header.len())
            .any(|bytes| bytes == native_header),
        "binary output reached the terminal: {:?}",
        String::from_utf8_lossy(&terminal.output[before..])
    );
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn ordinary_enter_submits_incomplete_sql_instead_of_continuing_it() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    terminal.type_keys("SELECT\r");
    terminal.expect("near end of input");
    terminal.expect("default> ");
    terminal.type_keys("/* comment */\r");
    terminal.expect("Empty query");
    terminal.type_keys("SELECT 1\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[test]
fn help_inside_a_statement_is_sql() {
    let server = Server::new();
    let output = server.client("SELECT * FROM\nhelp\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table help\n"
    );
}

#[test]
fn errors_reach_the_client_and_the_log_as_the_same_line() {
    let server = Server::new();
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    let create = "CREATE TABLE t(x Int64, CONSTRAINT allowed CHECK x <> 2)";
    let insert = "INSERT INTO t VALUES (1)";
    assert_eq!(query(&mut socket, create).0, 0);
    assert_eq!(query(&mut socket, insert).0, 0);
    server.query_record(create);
    server.query_record(insert);

    // The code field matches the number in the line (checked by `error_of`), and the
    // `Error` record starts with the line the client received; it carries the id of
    // the query's `Debug` record.
    for (sql, expected_code, expected) in [
        (
            "SELECT * FROM nope",
            1002,
            "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope",
        ),
        (
            "INSERT INTO t VALUES (2)",
            4004,
            "CoordinatorDB::Exception [code=4004 name=CHECK_VIOLATION]: Check constraint is violated: t",
        ),
        (
            "SELECT 'abc",
            1026,
            "CoordinatorDB::Exception [code=1026 name=INCOMPLETE_INPUT]: unterminated string literal",
        ),
    ] {
        let (code, text) = query_error(&mut socket, sql);
        assert_eq!(code, expected_code, "{sql}: {text}");
        assert_eq!(text, expected, "{sql}");
        let started = server.query_record(sql);
        let failed = server.query_failure();
        assert_eq!(
            strip_error_elapsed(&failed.message),
            format!("{text} (from {peer}) (in query: {sql})"),
            "{sql}"
        );
        assert_eq!(
            (failed.query, failed.thread),
            (started.query, started.thread),
            "{sql}"
        );
    }

    // A client process prints the same line the server logs for it.
    let output = server.client("SELECT * FROM nope\n");
    let line = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope";
    assert_eq!(String::from_utf8_lossy(&output.stderr), format!("{line}\n"));
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{line} (from 127.0.0.1:")),
        "{logged}"
    );
    assert!(
        logged.ends_with(") (in query: SELECT * FROM nope)"),
        "{logged}"
    );
}

#[test]
fn errors_expose_the_failed_server_query_and_optional_zero_rows() {
    let server = Server::new();
    let mut socket = server.socket();
    let sql = "SELECT * FROM errors_cli_missing";
    let (code, _) = query_error(&mut socket, sql);
    assert_eq!(code, 1002);
    let started = server.query_record(sql);
    let failed = server.query_failure();
    assert_eq!(failed.query, started.query);

    let read = "SELECT error_name, error_code, occurrences, last_seen_at, last_message, \
                last_message_template, stack_addresses, is_remote_error, query_id, \
                stack_symbols, stack_locations FROM system.errors \
                WHERE error_name = 'UNKNOWN_TABLE'";
    let (status, body) = query(&mut socket, read);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row[0].as_bytes().unwrap(), b"UNKNOWN_TABLE");
    assert_eq!(row[1], Value::Int64(1002));
    assert_eq!(row[2], Value::UInt64(1));
    assert!(matches!(row[3], Value::UInt64(time) if time > 0));
    assert_eq!(
        row[4].as_bytes().unwrap(),
        b"Unknown table errors_cli_missing"
    );
    assert_eq!(row[5].as_bytes().unwrap(), b"");
    assert!(matches!(row[6], Value::Array(_)));
    assert_eq!(row[7], Value::UInt64(0));
    assert_eq!(row[8].as_bytes().unwrap(), failed.query.as_bytes());
    assert!(is_query_id(
        std::str::from_utf8(row[8].as_bytes().unwrap()).unwrap()
    ));
    assert!(matches!(row[9], Value::Array(_)));
    assert!(matches!(row[10], Value::Array(_)));

    let (status, body) = query(&mut socket, "SELECT count() FROM system.errors");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(1)]]);
    let (status, body) = query(
        &mut socket,
        "SELECT count(), countIf(is_remote_error) FROM system.errors \
         SETTINGS system_events_show_zero_values = 1",
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        result_rows(&body),
        [[
            Value::UInt64((ErrorCode::ALL.len() * 2) as u64),
            Value::UInt64(ErrorCode::ALL.len() as u64),
        ]]
    );
}

#[test]
fn every_query_is_logged_with_a_fresh_query_id() {
    let server = Server::new();
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();

    // The query-start `Debug` record names the client; the SQL follows on its own
    // lines, as sent but without its trailing whitespace. Completion carries the
    // same query id and thread, the returned row count, client address, and elapsed time.
    assert_eq!(
        query(&mut socket, "SELECT 1 AS connected FROM (SELECT 1)\n").0,
        0
    );
    let first = server.query_record("SELECT 1 AS connected FROM (SELECT 1)");
    assert_eq!(first.message, format!("(from {peer})"));
    assert!(is_query_id(&first.query), "{first:?}");
    server.query_success(&first, 1, &peer.to_string());

    // A statement over several lines keeps them and their indentation; a carriage
    // return or a terminal escape is printed escaped.
    let sql = "SELECT 1\n\tAS two, -- \x1b[2J\r\n'x'";
    assert_eq!(query(&mut socket, sql).0, 0);
    let second = server.query_record("SELECT 1\n\tAS two, -- \\u{1b}[2J\\r\n'x'");
    assert!(is_query_id(&second.query), "{second:?}");
    assert_ne!(first.query, second.query);
    server.query_success(&second, 1, &peer.to_string());

    // Completion requests are not queries.
    completions(&mut socket, "SELECT * FROM sq", 16);
    assert_eq!(query(&mut socket, "SELECT 3").0, 0);
    let third = server.query_record("SELECT 3");
    server.query_success(&third, 1, &peer.to_string());

    // The server logs returned rows with the client's singular/plural wording.
    for (sql, rows) in [("SELECT 1 WHERE 0", 0), ("SELECT 1 UNION ALL SELECT 2", 2)] {
        assert_eq!(query(&mut socket, sql).0, 0);
        let started = server.query_record(sql);
        server.query_success(&started, rows, &peer.to_string());
    }
}

#[test]
fn config_selects_the_data_directory_and_listener_without_cli_overrides() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><storage><data_dir>elsewhere</data_dir></storage>\
         <native><host>127.0.0.1</host><port>0</port><max_message_size>2K</max_message_size></native>\
         <http><port>0</port></http>\
         <background><threads>1</threads><tasks_per_thread>3</tasks_per_thread></background>\
         <cache><part_cache_size>0</part_cache_size></cache></coordinator>",
    )
    .unwrap();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let args = ["--config".as_ref(), config.as_os_str()];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);

    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1 AS one\n");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    assert_eq!(
        std::fs::canonicalize(spawned.database).unwrap(),
        std::fs::canonicalize(directory.join("elsewhere")).unwrap()
    );
    assert!(directory.join("elsewhere/system-head.cdb").is_file());
    assert!(directory.join("elsewhere/default-head.cdb").is_file());
    assert!(!directory.join("data").exists());
}

#[test]
fn cli_address_and_data_directory_override_config() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><storage><data_dir>xml-data</data_dir></storage>\
         <native><host>invalid.invalid</host><port>1</port></native>\
         <http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let database = directory.join("cli-data");
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);
    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1\n");
    assert!(output.status.success(), "{output:?}");
    assert!(database.join("system-head.cdb").is_file());
    assert!(database.join("default-head.cdb").is_file());
    assert!(!directory.join("xml-data").exists());
}

#[test]
fn http_listener_reports_actual_addresses_and_allows_anonymous_loopback_access() {
    let server = Server::new();
    assert_ne!(
        server
            .http_address
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port(),
        0
    );
    let response = http(&server.http_address, "GET", "/ping", None);
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "Ok.\n");
    assert!(!response.headers.contains_key("access-control-allow-origin"));
    let response = http(&server.http_address, "GET", "/", None);
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "Ok.\n");
    assert_cors(&response);
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20*%20FROM%20missing",
        None,
    );
    assert_eq!(response.status, 400);
    assert_cors(&response);
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn playground_can_be_disabled_without_affecting_http_sql() {
    let server = Server::with_config(
        "<coordinator><http><port>0</port><playground><enabled>false</enabled></playground></http></coordinator>",
    );
    let sql = http_with_body(&server.http_address, "POST", "/", None, b"SELECT 1");
    assert_eq!((sql.status, sql.text()), (200, "1\n"));
    for (method, path) in [
        ("GET", "/play"),
        ("GET", "/play/app.js"),
        ("POST", "/play/session"),
        ("GET", "/play/files"),
    ] {
        let response = http(&server.http_address, method, path, None);
        assert_eq!(response.status, 404, "{method} {path}: {response:?}");
    }
}

#[test]
fn startup_reports_enabled_playground_and_log_paths() {
    let server = Server::with_config(
        "<coordinator><logger><log>coordinator.log</log><errorlog>coordinator.err.log</errorlog></logger>\
         <http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    );
    let output = server
        .startup
        .iter()
        .map(|record| record.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(output.contains("Playground: http://"), "{output}");
    assert!(output.contains("/play"), "{output}");
    assert!(output.contains("Log file: "), "{output}");
    assert!(output.contains("coordinator.log"), "{output}");
    assert!(output.contains("Error log file: "), "{output}");
    assert!(output.contains("coordinator.err.log"), "{output}");
    let opening = output.find("Opening database").unwrap();
    let log = output.find("Log file: ").unwrap();
    let listener = output.find("Listening for native protocol").unwrap();
    assert!(opening < log && log < listener, "{output}");
}

#[test]
fn http_playground_serves_embedded_assets() {
    let server = Server::new();
    let response = http(&server.http_address, "GET", "/play", None);
    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        response.headers.get("cache-control").map(String::as_str),
        Some("no-store")
    );
    assert!(
        response
            .headers
            .get("content-security-policy")
            .is_some_and(|value| {
                value.contains("script-src 'self'")
                    && value.contains("connect-src 'self';")
                    && value.contains("frame-ancestors 'self'")
            })
    );
    let page = response.text();
    assert!(page.contains("<title>CoordinatorDB Playground</title>"));
    assert!(page.contains("<script defer src=\"/play/app.js\"></script>"));
    assert!(page.contains("<link rel=\"stylesheet\" href=\"/play/style.css\">"));
    assert!(!page.contains("<script>"));

    for (path, content_type) in [
        ("/play/app.js", "text/javascript; charset=utf-8"),
        ("/play/style.css", "text/css; charset=utf-8"),
    ] {
        let response = http(&server.http_address, "GET", path, None);
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(content_type)
        );
        assert!(!response.body.is_empty(), "{path}");
    }
}

#[cfg(unix)]
#[test]
fn playground_uploads_files_and_imports_through_the_real_console() {
    let server = Server::with_playground();
    let first = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=people.csv",
        None,
        b"1,Alice\n",
    );
    assert_eq!(first.status, 200, "{first:?}");
    assert_eq!(json_field(first.text(), "fileName"), "people.csv");
    let first_id = json_field(first.text(), "id");
    assert_eq!(
        json_field(first.text(), "command"),
        format!("import {first_id}")
    );

    let second = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=people.csv",
        None,
        b"2,Bob\n",
    );
    assert_eq!(second.status, 200, "{second:?}");
    assert_eq!(json_field(second.text(), "fileName"), "people-1.csv");
    let second_id = json_field(second.text(), "id");
    let downloaded = http(
        &server.http_address,
        "GET",
        "/play/files/content?name=people-1.csv",
        None,
    );
    assert_eq!(
        (downloaded.status, downloaded.body.as_slice()),
        (200, &b"2,Bob\n"[..])
    );

    let home = server.directory.join("home");
    std::fs::create_dir(&home).unwrap();
    let mut console = Terminal::start(&server.address, &home);
    console.expect("default>");
    console.type_keys(&format!("import {first_id}\r"));
    console.expect("Created table people.");
    console.type_keys(&format!("import {second_id}\r"));
    console.expect("Created table people_1.");

    let deleted = http(
        &server.http_address,
        "DELETE",
        "/play/files?name=people.csv",
        None,
    );
    assert_eq!(deleted.status, 200, "{deleted:?}");
    for (table, expected) in [("people", "Alice\n"), ("people_1", "Bob\n")] {
        let result = server.client(&format!("SELECT c2 FROM {table}"));
        assert!(result.status.success(), "{result:?}");
        assert_eq!(result.stdout, expected.as_bytes());
    }
    for name in ["../escape.csv", "notes.txt"] {
        let rejected = http_with_body(
            &server.http_address,
            "POST",
            &format!("/play/files?name={name}"),
            None,
            b"1,Alice\n",
        );
        assert_eq!(rejected.status, 400, "{rejected:?}");
    }
    let deleted = http(&server.http_address, "DELETE", "/play/files", None);
    assert_eq!(deleted.status, 200, "{deleted:?}");
    let files = http(&server.http_address, "GET", "/play/files", None);
    assert_eq!((files.status, files.text()), (200, "[]"));
}

#[cfg(unix)]
fn json_field(json: &str, name: &str) -> String {
    let marker = format!("\"{name}\":\"");
    let start = json.find(&marker).unwrap() + marker.len();
    json[start..]
        .split('"')
        .next()
        .expect("JSON string field")
        .to_owned()
}

#[cfg(unix)]
struct BrowserTerminal {
    socket: TcpStream,
    output: Vec<u8>,
    offset: usize,
}

#[cfg(unix)]
impl BrowserTerminal {
    fn connect(server: &Server, id: &str, cookie: &str) -> Self {
        let mut socket = TcpStream::connect(&server.http_address).unwrap();
        socket.set_read_timeout(Some(PROCESS_TIMEOUT)).unwrap();
        write!(
            socket,
            "GET /play/session/{id}/terminal HTTP/1.1\r\nHost: {}\r\n\
             Upgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
             Cookie: {cookie}\r\n\r\n",
            server.http_address
        )
        .unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            socket.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        assert!(
            head.starts_with(b"HTTP/1.1 101"),
            "{}",
            String::from_utf8_lossy(&head)
        );
        Self {
            socket,
            output: Vec::new(),
            offset: 0,
        }
    }

    fn send(&mut self, text: &str) {
        let bytes = text.as_bytes();
        let mask = [1, 2, 3, 4];
        self.socket.write_all(&[0x82]).unwrap();
        if bytes.len() < 126 {
            self.socket.write_all(&[0x80 | bytes.len() as u8]).unwrap();
        } else {
            self.socket.write_all(&[0x80 | 126]).unwrap();
            self.socket
                .write_all(&(bytes.len() as u16).to_be_bytes())
                .unwrap();
        }
        self.socket.write_all(&mask).unwrap();
        self.socket
            .write_all(
                &bytes
                    .iter()
                    .enumerate()
                    .map(|(i, byte)| byte ^ mask[i % 4])
                    .collect::<Vec<_>>(),
            )
            .unwrap();
    }

    fn expect(&mut self, text: &str) {
        let deadline = Instant::now() + PROCESS_TIMEOUT;
        loop {
            let unread = &self.output[self.offset..];
            if let Some(end) = find_plain_text_end(unread, text.as_bytes()) {
                self.offset += end;
                return;
            }
            let mut header = [0; 2];
            self.socket.read_exact(&mut header).unwrap_or_else(|error| {
                panic!(
                    "while waiting for {text:?}: {error}; output={:?}",
                    String::from_utf8_lossy(&self.output)
                )
            });
            assert_eq!(header[0] & 0x0f, 2, "expected binary terminal output");
            let mut length = usize::from(header[1] & 0x7f);
            if length == 126 {
                let mut bytes = [0; 2];
                self.socket.read_exact(&mut bytes).unwrap();
                length = usize::from(u16::from_be_bytes(bytes));
            } else if length == 127 {
                let mut bytes = [0; 8];
                self.socket.read_exact(&mut bytes).unwrap();
                length = usize::try_from(u64::from_be_bytes(bytes)).unwrap();
            }
            assert_eq!(header[1] & 0x80, 0, "server frames are unmasked");
            let mut payload = vec![0; length];
            self.socket.read_exact(&mut payload).unwrap();
            self.output.extend_from_slice(&payload);
            assert!(
                Instant::now() < deadline,
                "no {text:?} in {:?}",
                String::from_utf8_lossy(&self.output)
            );
        }
    }
}

/**
 * Locate `needle` inside terminal bytes while ignoring ANSI CSI escape sequences
 * (`ESC [ ... <final>`), returning the raw byte offset immediately past the match.
 */
#[cfg(unix)]
fn find_plain_text_end(bytes: &[u8], needle: &[u8]) -> Option<usize> {
    let mut plain = Vec::with_capacity(bytes.len());
    let mut ends = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == 0x1b && bytes.get(index + 1) == Some(&b'[') {
            index += 2;
            while index < bytes.len() && !(0x40..=0x7e).contains(&bytes[index]) {
                index += 1;
            }
            if index < bytes.len() {
                index += 1;
            }
            continue;
        }
        plain.push(bytes[index]);
        index += 1;
        ends.push(index);
    }
    if needle.is_empty() {
        return Some(0);
    }
    plain
        .windows(needle.len())
        .position(|window| window == needle)
        .map(|start| ends[start + needle.len() - 1])
}

#[cfg(unix)]
fn playground_session(server: &Server, authorization: Option<&str>) -> (String, String) {
    let response = http_with_body(
        server.http_address.as_str(),
        "POST",
        "/play/session",
        authorization,
        &[],
    );
    assert_eq!(response.status, 200, "{response:?}");
    let id = json_field(response.text(), "id");
    let cookie = response
        .headers
        .get("set-cookie")
        .and_then(|value| value.split(';').next())
        .expect("Playground session cookie")
        .to_owned();
    (id, cookie)
}

#[cfg(unix)]
#[test]
fn playground_websocket_executes_sql_and_replays_it_after_reconnect() {
    let server = Server::with_playground();
    let (id, cookie) = playground_session(&server, None);
    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("default>");
    terminal.send("SELECT 40 + 2 AS answer;\r");
    terminal.expect("42");
    terminal.expect("1 row in set");
    drop(terminal);

    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("SELECT 40 + 2 AS answer;");
    terminal.expect("42");
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=mixed.csv",
        None,
        b"id,name\n1,mixed\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let upload = json_field(upload.text(), "id");
    terminal.send(&format!(
        "\x1b[200~SELECT 'next' AS value;\nimport {upload}\x1b[201~\r"
    ));
    terminal.expect("next");
    terminal.expect("Created table mixed.");
    terminal.send("SELECT name FROM mixed;\r");
    terminal.expect("mixed");
    terminal.expect("1 row in set");
    assert!(!String::from_utf8_lossy(&terminal.output).contains("Empty query"));
    drop(terminal);

    let closed = http(
        &server.http_address,
        "DELETE",
        &format!("/play/session/{id}"),
        None,
    );
    assert_eq!(closed.status, 200, "{closed:?}");
}

#[cfg(unix)]
#[test]
fn playground_console_uses_only_one_existing_client_slot() {
    let server = Server::with_config(
        "<coordinator><limits><max_clients>1</max_clients></limits>\
         <http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    );
    let (id, cookie) = playground_session(&server, None);
    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("default>");
    terminal.send("SELECT 1;\r");
    terminal.expect("1 row in set");
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=one.csv",
        None,
        b"1\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let blocked = http(&server.http_address, "GET", "/", None);
    assert_eq!(
        blocked.status,
        503,
        "{blocked:?}; logs={:?}",
        server.lines().try_iter().collect::<Vec<_>>()
    );
    terminal.send("SELECT sum(number) FROM numbers(1000000000000);\r");
    drop(terminal);
    let closed = http(
        &server.http_address,
        "DELETE",
        &format!("/play/session/{id}"),
        None,
    );
    assert_eq!(closed.status, 200, "{closed:?}");
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    loop {
        let available = http(&server.http_address, "GET", "/", None);
        if available.status == 200 {
            break;
        }
        assert_eq!(available.status, 503, "{available:?}");
        assert!(
            Instant::now() < deadline,
            "the console did not release max_clients"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn http_routes_require_basic_credentials_when_users_exist() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );

    let preflight = http_preflight(&server.http_address);
    assert_eq!(preflight.status, 204, "{preflight:?}");
    assert!(preflight.body.is_empty());
    assert_cors(&preflight);
    let missing = http(&server.http_address, "GET", "/", None);
    assert_eq!(missing.status, 401);
    assert_cors(&missing);
    assert_eq!(
        missing.text(),
        "CoordinatorDB::Exception [code=5007 name=AUTHENTICATION_REQUIRED]: HTTP access requires Basic authentication\n"
    );
    assert_eq!(
        missing.headers.get("www-authenticate").map(String::as_str),
        Some("Basic realm=\"CoordinatorDB\"")
    );
    let logged = next_record(server.lines(), |record| record.source == "HTTPHandler");
    assert_eq!(
        logged.message,
        format!("{} (from {})", missing.text().trim_end(), missing.peer)
    );

    for (path, authorization, code, message) in [
        (
            "/?user=alice&password=secret",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/",
            Some("Basic YWxpY2U6d3Jvbmc="),
            5008,
            "Authentication failed",
        ),
        (
            "/",
            Some("Basic malformed"),
            5008,
            "HTTP Basic authentication failed",
        ),
        (
            "/play",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/play/app.js",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/play/style.css",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
    ] {
        let response = http(&server.http_address, "GET", path, authorization);
        assert_eq!(response.status, 401);
        assert_eq!(
            response.text(),
            format!(
                "CoordinatorDB::Exception [code={code} name={}]: {message}\n",
                if code == 5007 {
                    "AUTHENTICATION_REQUIRED"
                } else {
                    "AUTHENTICATION_FAILED"
                }
            )
        );
    }

    let authorization = Some("Basic YWxpY2U6c2VjcmV0");
    let response = http(&server.http_address, "GET", "/", authorization);
    assert_eq!((response.status, response.text()), (200, "Ok.\n"));
    assert_cors(&response);
    let response = http(&server.http_address, "GET", "/play", authorization);
    assert_eq!(response.status, 200, "{response:?}");
    assert!(response.text().contains("CoordinatorDB Playground"));
    #[cfg(unix)]
    {
        let (id, cookie) = playground_session(&server, authorization);
        let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
        terminal.expect("default>");
        assert!(!String::from_utf8_lossy(&terminal.output).contains("secret"));
        terminal.send("SELECT 7 AS authenticated;\r");
        terminal.expect("7");
        terminal.expect("1 row in set");
    }
    let response = http(&server.http_address, "GET", "/ping", None);
    assert_eq!((response.status, response.text()), (200, "Ok.\n"));
}

#[test]
fn playground_files_are_private_in_http_and_sql() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );
    let alice = Some("Basic YWxpY2U6c2VjcmV0");
    let bob = Some("Basic Ym9iOnNlY3JldA==");
    let create_bob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE USER bob WITH PASSWORD 'secret' ADMIN",
    );
    assert_eq!(create_bob.status, 200, "{create_bob:?}");
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=private.csv",
        alice,
        b"1,Alice\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let sql = "SELECT * FROM file('.playground/616c696365/private.csv')";
    let own = http_with_body(&server.http_address, "POST", "/", alice, sql.as_bytes());
    assert_eq!((own.status, own.text()), (200, "1\tAlice\n"));
    let other = http_with_body(&server.http_address, "POST", "/", bob, sql.as_bytes());
    assert_eq!(other.status, 403, "{other:?}");
    assert!(
        other
            .text()
            .contains("Access to another user's Playground files is denied")
    );
    let prefixed = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT * FROM file('./.playground/616c696365/private.csv')",
    );
    assert_eq!(prefixed.status, 403, "{prefixed:?}");
    let glob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT * FROM file('**/*.csv')",
    );
    assert_eq!(glob.status, 400, "{glob:?}");
    assert!(!glob.text().contains("Alice"));
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=bob.csv",
        bob,
        b"2,Bob\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let traversal = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT content FROM filesystem('.playground/626f62/../616c696365/private.csv')",
    );
    assert_eq!(traversal.status, 403, "{traversal:?}");
    assert!(!traversal.text().contains("Alice"));
}

#[test]
fn native_and_http_share_authenticated_identities_and_select_grants() {
    let mut server = Server::new();
    let setup = server.client(
        "CREATE TABLE public(id UInt64 UNIQUE) ENGINE = MemoryStore;\
         CREATE TABLE secret(id UInt64) ENGINE = MemoryStore;\
         CREATE VIEW public_view AS SELECT * FROM public;\
         CREATE VIEW private_view AS SELECT * FROM secret;\
         INSERT INTO public VALUES (1); INSERT INTO secret VALUES (2);\
         CREATE USER root_admin WITH PASSWORD 'root-secret' ADMIN",
    );
    assert!(setup.status.success(), "{setup:?}");
    let rbac = run(
        BINARY.as_ref(),
        &[
            "client",
            "--tcp",
            &native_credentials(&server.address, "root_admin", "root-secret", "default"),
        ],
        "CREATE ROLE reader;\
         GRANT SELECT ON default.public TO reader;\
         GRANT SELECT ON default.public_view TO reader;\
         GRANT SELECT ON DICTIONARY default.public_dictionary TO reader;\
         CREATE USER alice WITH PASSWORD 'secret';\
         GRANT reader TO alice",
    );
    assert!(rbac.status.success(), "{rbac:?}");
    server.stop();

    let config = server.directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
    )
    .unwrap();
    server.config = Some(config);
    server.start();
    assert!(server.http_address.is_empty());

    for (user, password, code) in [
        ("", "", 5007),
        ("alice", "wrong", 5008),
        ("unknown", "secret", 5008),
        ("default", "", 5008),
    ] {
        let (status, body) = hello_credentials(
            &mut server.raw_socket(),
            PROTOCOL_VERSION,
            user,
            password,
            "default",
        );
        assert_eq!(status, 1);
        assert_eq!(error_of(&body).0, code);
        assert!(!String::from_utf8_lossy(&body).contains("wrong"));
    }
    let mut native = server.raw_socket();
    let (status, body) =
        hello_credentials(&mut native, PROTOCOL_VERSION, "alice", "secret", "default");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let (status, body) = query(
        &mut native,
        "SELECT user_name, connection_protocol FROM system.client_connections",
    );
    assert_eq!(status, 0);
    assert_eq!(
        result_rows(&body),
        [[Value::string("alice"), Value::string("TCP")]]
    );
    for (sql, allowed) in [
        ("SELECT * FROM public", true),
        ("SELECT * FROM secret", false),
        ("SELECT * FROM public_view", true),
        ("SELECT * FROM private_view", false),
    ] {
        let (status, body) = query(&mut native, sql);
        if allowed {
            assert_eq!(status, 0, "{sql}: {}", String::from_utf8_lossy(&body));
        } else {
            assert_eq!(status, 1, "{sql}");
            assert_eq!(error_of(&body).0, 1106, "{sql}");
        }
    }
    drop(native);

    // Re-enable HTTP against the same SQL RBAC catalog to compare the public SQL policy.
    server.stop();
    std::fs::write(
        server.config.as_ref().unwrap(),
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    server.start();
    let authorization = Some("Basic YWxpY2U6c2VjcmV0");
    for (sql, allowed) in [
        ("SELECT * FROM public", true),
        ("SELECT * FROM secret", false),
        ("SELECT * FROM public_view", true),
        ("SELECT * FROM private_view", false),
    ] {
        let response = http_with_body(
            &server.http_address,
            "POST",
            "/",
            authorization,
            sql.as_bytes(),
        );
        if allowed {
            assert_eq!(response.status, 200, "{sql}: {response:?}");
        } else {
            assert_eq!(response.status, 403, "{sql}: {response:?}");
            assert!(response.text().contains("ACCESS_DENIED"), "{sql}");
        }
    }
}

#[cfg(unix)]
#[test]
fn ask_password_reads_a_hidden_tty_password_for_native_authentication() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );
    let home = temp_directory();
    let connection = native_credentials(&server.address, "alice", "", "default");
    let mut terminal = Terminal::start_with_connection(&connection, &home, &["--ask-password"]);
    terminal.expect("Password: ");
    terminal.type_keys("secret\r");
    terminal.expect("Connected to coordinatordb server version");
    terminal.expect("default> ");
    assert!(
        !String::from_utf8_lossy(&terminal.output).contains("secret"),
        "{}",
        String::from_utf8_lossy(&terminal.output)
    );
    terminal.type_keys("SELECT 1 AS authenticated\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn http_sql_routes_execute_one_statement_with_fresh_session_state() {
    let server = Server::new();
    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    for sql in [
        "CREATE DATABASE analytics",
        "CREATE TABLE analytics.events(id UInt64, note String)",
        "INSERT INTO analytics.events VALUES (1, 'one'), (2, 'two')",
    ] {
        let response = post(sql);
        assert_eq!((response.status, response.text()), (200, ""), "{sql}");
    }
    let response = http(
        &server.http_address,
        "GET",
        "/?database=analytics&query=SELECT%20id,note%20FROM%20events%20ORDER%20BY%20id",
        None,
    );
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "1\tone\n2\ttwo\n");
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("text/tab-separated-values; charset=UTF-8")
    );

    let response = post("CREATE TEMPORARY TABLE scratch(x UInt64)");
    assert_eq!(response.status, 200);
    let response = post("SELECT * FROM scratch");
    assert_eq!(response.status, 400);
    assert!(response.text().contains("UNKNOWN_TABLE"));
    assert_eq!(post("USE analytics").status, 200);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
    assert_eq!(post("SET max_query_time = 1").status, 200);
    assert_eq!(post("SELECT 42").text(), "42\n");

    let response = http(
        &server.http_address,
        "GET",
        "/?query=CREATE%20TABLE%20forbidden(x%20UInt64)",
        None,
    );
    assert_eq!(response.status, 403);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=1017 name=READ_ONLY]: Only read-only statements are allowed in this execution mode\n"
    );
    let response = post("CREATE TABLE partial(x UInt64); CREATE TABLE later(x UInt64)");
    assert_eq!(response.status, 400);
    assert!(response.text().contains("SYNTAX_ERROR"));
    let response = post("EXISTS TABLE partial");
    assert_eq!(response.text(), "0\n");
}

#[test]
fn http_reuses_one_worker_without_reusing_request_state() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries><query_workers>1</query_workers></limits></coordinator>",
    );
    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(post("SELECT 1 AS first").text(), "1\n");
    let first = server.query_record("SELECT 1 AS first");
    assert_eq!(post("SELECT 2 AS second").text(), "2\n");
    let second = server.query_record("SELECT 2 AS second");
    assert_eq!(first.thread, second.thread);

    assert_eq!(post("CREATE TEMPORARY TABLE scratch(x UInt64)").status, 200);
    assert_eq!(post("SELECT * FROM scratch").status, 400);
    assert_eq!(post("CREATE DATABASE analytics").status, 200);
    assert_eq!(post("USE analytics").status, 200);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
    assert_eq!(post("SET max_query_memory = 1").status, 200);
    assert_eq!(post("SELECT 42").text(), "42\n");
}

#[test]
fn http_rejects_ambiguous_or_unsupported_request_parameters() {
    let server = Server::new();
    for path in [
        "/?query=SELECT%201&query=SELECT%202",
        "/?query=SELECT%201&database=default&database=default",
        "/?query=SELECT%201&unknown_setting=1",
        "/?query=SELECT%201&max_query_time=1&max_query_time=2",
        "/?user=default&password=secret&query=SELECT%201",
        "/?session_id=bad%20id&query=SELECT%201",
        "/?session_timeout=0&session_id=one&query=SELECT%201",
        "/?session_check=1&query=SELECT%201",
    ] {
        let response = http(&server.http_address, "GET", path, None);
        assert_eq!(response.status, 400, "{path}");
        assert!(response.text().contains("INVALID_ARGUMENT"), "{path}");
    }
    let response = http_with_body(
        &server.http_address,
        "GET",
        "/?query=SELECT%201",
        None,
        b"ignored",
    );
    assert_eq!(response.status, 400);
    assert!(response.text().contains("INVALID_ARGUMENT"));
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=SELECT%201",
        None,
        b"SELECT 2",
    );
    assert_eq!(response.status, 400);
    let response = http(&server.http_address, "GET", "/replicas_status", None);
    assert_eq!(response.status, 404);
}

#[test]
fn http_streams_fragmented_formatted_insert_input() {
    let server = Server::new();
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"CREATE TABLE input_rows(id UInt64, note String)",
    );
    assert_eq!(response.status, 200);
    let response = http_chunked(
        &server.http_address,
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20csv",
        &[b"1,\"o", b"ne\"\n2,", b"\"two\"\n"],
    );
    assert_eq!((response.status, response.text()), (200, ""));
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20json_lines",
        None,
        b"{\"id\":3,\"note\":\"three\"}\n",
    );
    assert_eq!((response.status, response.text()), (200, ""));

    let mut binary = vec![2, 2, b'i', b'd', 4, b'n', b'o', b't', b'e'];
    for ty in ["UInt64", "String"] {
        binary.push(ty.len() as u8);
        binary.extend_from_slice(ty.as_bytes());
    }
    binary.extend_from_slice(&4u64.to_le_bytes());
    binary.push(6);
    binary.extend_from_slice(b"binary");
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20binary_rows_with_column_names_and_types",
        None,
        &binary,
    );
    assert_eq!((response.status, response.text()), (200, ""));
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20id,note%20FROM%20input_rows%20ORDER%20BY%20id",
        None,
    );
    assert_eq!(response.text(), "1\tone\n2\ttwo\n3\tthree\n4\tbinary\n");

    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20csv",
        None,
        b"5,\"unterminated",
    );
    assert_eq!(response.status, 400);
    assert!(response.text().contains("FORMAT_ERROR"));
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20count()%20FROM%20input_rows",
        None,
    );
    assert_eq!(response.text(), "4\n");
}

#[test]
fn http_supports_every_output_family_and_results_beyond_the_native_frame_limit() {
    let server = Server::new();
    let names = vec!["id".to_owned()];
    let types = vec![coordinator::DataType::UInt64];
    let rows = vec![vec![coordinator::Value::UInt64(7)]];
    for info in coordinator_fileformat::format::FORMATS
        .iter()
        .filter(|format| format.is_output)
    {
        let format = coordinator_output::Format::resolve(info.name).unwrap();
        let mut source = coordinator_output::CollectedSource::new(
            coordinator_output::schema(&names, &types),
            rows.clone(),
        );
        let mut expected = Vec::new();
        coordinator_output::render(
            &mut source,
            format,
            coordinator_output::Style::Plain,
            &coordinator::FormatOptions::default(),
            &mut expected,
        )
        .unwrap();
        let response = http(
            &server.http_address,
            "GET",
            &format!(
                "/?query=SELECT%20to_uint64(7)%20AS%20id%20FORMAT%20{}",
                info.name
            ),
            None,
        );
        assert_eq!(response.status, 200, "{}", info.name);
        if info.name == "xlsx" {
            // `rust_xlsxwriter` embeds the current UTC second in `docProps/core.xml`, so a
            // second boundary between rendering `expected` and serving HTTP makes raw bytes
            // differ even when the workbook content is identical. Verify the decoded schema
            // and rows through the dedicated XLSX reader instead.
            assert!(response.body.starts_with(b"PK\x03\x04"), "xlsx zip header");
            let inferred = coordinator_fileformat::xlsx::infer_schema(
                Box::new(std::io::Cursor::new(response.body.clone())),
                coordinator_fileformat::input::InputConfig::default(),
                &coordinator::FormatOptions::default(),
                &coordinator_memory::MemoryTracker::unlimited(),
            )
            .unwrap();
            assert_eq!(inferred.len(), 1, "{}", info.name);
            assert_eq!(inferred[0].name, "id", "{}", info.name);
            let input_schema = vec![coordinator_fileformat::input::InputColumn::new(
                "id",
                coordinator::DataType::UInt64,
            )];
            let mut reader = coordinator_fileformat::xlsx::XlsxReader::new(
                Box::new(std::io::Cursor::new(response.body.clone())),
                input_schema,
                None,
                16,
                coordinator::FormatOptions::default(),
                coordinator_memory::MemoryTracker::unlimited(),
            )
            .unwrap();
            let mut decoded = Vec::new();
            while let Some(row) = reader.next_row().unwrap() {
                decoded.push(row);
            }
            assert_eq!(decoded, rows, "{}", info.name);
        } else {
            assert_eq!(response.body, expected, "{}", info.name);
        }
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(info.content_type),
            "{}",
            info.name
        );
    }
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%207%20WHERE%200%20FORMAT%20json_lines",
        None,
    );
    assert_eq!((response.status, response.body.len()), (200, 0));
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("application/x-ndjson; charset=UTF-8")
    );

    let bytes = (16 << 20) + 1;
    let sql = format!("SELECT printf('%{bytes}s', 'x')");
    let response = http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(response.status, 200);
    assert_eq!(response.body.len(), bytes + 1);
    assert!(response.body[..bytes - 1].iter().all(|byte| *byte == b' '));
    assert_eq!(&response.body[bytes - 1..], b"x\n");
}

#[test]
fn http_early_and_late_errors_preserve_codes_and_abort_partial_documents() {
    let server = Server::new();
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20*%20FROM%20missing",
        None,
    );
    assert_eq!(response.status, 400);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing\n"
    );

    let sql = "SELECT printf('%64s', to_string(1 % (number - 200000))) FROM numbers(300000)";
    let response = http_raw(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(response.status, 200);
    assert_eq!(
        response
            .headers
            .get("transfer-encoding")
            .map(String::as_str),
        Some("chunked")
    );
    assert!(response.body.len() > 64 * 1024);
    assert!(
        !response.body.ends_with(b"\r\n0\r\n\r\n"),
        "a late error must not terminate the chunked document"
    );
    let logged = next_record(server.lines(), |record| {
        record.source == "executeQuery"
            && record.level == "Error"
            && record.message.contains("ILLEGAL_DIVISION")
    });
    assert_eq!(
        strip_error_elapsed(&logged.message),
        format!(
            "CoordinatorDB::Exception [code=1047 name=ILLEGAL_DIVISION]: Division by zero (from {}) (in query: {sql})",
            response.peer
        )
    );
}

/** Start a GET query and keep its connection open so the caller controls the disconnect. */
fn open_http_query(server: &Server, sql: &str) -> TcpStream {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", sql)
        .finish();
    let mut socket = TcpStream::connect(&server.http_address).unwrap();
    socket.set_read_timeout(Some(PROCESS_TIMEOUT)).unwrap();
    write!(
        socket,
        "GET /?{query} HTTP/1.1\r\nHost: {}\r\nUser-Agent: phase3-test\r\n\
         Connection: close\r\nContent-Length: 0\r\n\r\n",
        server.http_address
    )
    .unwrap();
    socket
}

#[test]
fn http_query_and_connection_report_the_same_request() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let sql = "SELECT sum(number) FROM numbers(100000000)";
    let socket = open_http_query(&server, sql);
    let peer = socket.local_addr().unwrap();

    let process_sql = format!(
        "SELECT query_id, user_name, client_interface, request_method, user_agent, peer_port, database_name \
         FROM system.running_queries WHERE query_text = '{sql}'"
    );
    let mut observer = server.socket();
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let process = loop {
        let (status, body) = query(&mut observer, &process_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        if let Some(row) = rows.into_iter().next() {
            break row;
        }
        assert!(
            Instant::now() < deadline,
            "HTTP query did not become visible"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(process[1], Value::string("default"));
    assert_eq!(process[2], Value::Int64(2));
    assert_eq!(process[3], Value::Int64(1));
    assert_eq!(process[4], Value::string("phase3-test"));
    assert_eq!(process[5], Value::UInt64(u64::from(peer.port())));
    assert_eq!(process[6], Value::string("default"));
    let (status, body) = query(
        &mut observer,
        &format!(
            "SELECT connection_protocol, query_id FROM system.client_connections WHERE peer_port = {}",
            peer.port()
        ),
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let connection = result_rows(&body).remove(0);
    assert_eq!(connection[0], Value::string("HTTP"));
    assert_eq!(connection[1], process[0].clone());
}

#[test]
fn http_disconnect_cancels_work_and_releases_admission() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries></limits></coordinator>",
    );
    let sql = "SELECT sum(number) FROM numbers(100000000)";
    let socket = open_http_query(&server, sql);
    server.query_record(sql);
    let refused = http(&server.http_address, "GET", "/?query=SELECT%201", None);
    assert_eq!(refused.status, 503);
    assert!(refused.text().contains("TOO_MANY_QUERIES"));

    let expect_release = |socket: TcpStream, sql: &str| {
        drop(socket);
        let failed = next_record(server.lines(), |record| {
            record.source == "executeQuery" && record.message.contains("QUERY_WAS_CANCELLED")
        });
        assert!(failed.message.contains(sql), "{failed:?}");

        // Cancellation is logged before the worker finishes releasing its query slot.
        let deadline = Instant::now() + PROCESS_TIMEOUT;
        loop {
            let response = http(&server.http_address, "GET", "/?query=SELECT%201", None);
            if response.status != 503 {
                assert_eq!((response.status, response.text()), (200, "1\n"));
                break;
            }
            assert!(response.text().contains("TOO_MANY_QUERIES"));
            assert!(
                Instant::now() < deadline,
                "Cancelled query still holds its slot"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };
    expect_release(socket, sql);

    let sql = "SELECT number FROM numbers(10000000)";
    let mut slow = open_http_query(&server, sql);
    let mut status = String::new();
    BufReader::new(&mut slow).read_line(&mut status).unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK\r\n");
    expect_release(slow, sql);
}

#[test]
fn http_query_deadline_uses_the_shared_error_code() {
    let server = Server::with_config(
        "<coordinator><limits><max_query_time_sec>1</max_query_time_sec></limits></coordinator>",
    );
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20sum(number)%20FROM%20numbers(100000000)",
        None,
    );
    assert_eq!(response.status, 504);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=6005 name=TIMEOUT_EXCEEDED]: Timeout exceeded: elapsed query execution time\n"
    );
}

#[test]
fn http_rejects_non_loopback_and_missing_explicit_users_before_readiness() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config = directory.join("config.xml");
    let database = directory.join("data");
    let run = |body: &str| {
        std::fs::write(&config, format!("<coordinator>{body}</coordinator>")).unwrap();
        failed_serve(&[
            "--addr",
            "127.0.0.1:0",
            "--path",
            database.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ])
    };
    let (_, fatal, _) = run("<http><host>0.0.0.0</host><port>0</port></http>");
    assert_eq!(fatal.len(), 1);
    assert!(
        fatal[0].contains("HTTP must listen on a loopback address"),
        "{fatal:?}"
    );
    assert!(fatal[0].contains("CONFIGURATION_ERROR"), "{fatal:?}");
    let (code, fatal, other) =
        run("<http><port>0</port></http><security><unknown>1</unknown></security>");
    assert_eq!(code, Some(1));
    assert!(fatal.is_empty(), "{fatal:?}");
    assert_eq!(other.len(), 1, "{other:?}");
    assert!(
        other[0].contains("unknown setting <unknown> in <security>"),
        "{other:?}"
    );
    assert!(other[0].contains("CONFIGURATION_ERROR"), "{other:?}");
}

#[test]
fn http_can_be_disabled_without_affecting_native_tcp() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
    )
    .unwrap();
    let database = directory.join("data");
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    assert_eq!(spawned.http_address, None);
    let _cleanup = Cleanup {
        child: Some(spawned.child),
        directories: vec![directory],
    };
    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1\n");
    assert!(output.status.success(), "{output:?}");
}

#[test]
fn an_http_listener_conflict_cleans_up_the_native_listener() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_port = taken.local_addr().unwrap().port();
    let native = TcpListener::bind("127.0.0.1:0").unwrap();
    let native_address = native.local_addr().unwrap();
    drop(native);
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        format!("<coordinator><http><port>{http_port}</port></http></coordinator>"),
    )
    .unwrap();
    let database = directory.join("data");
    let native_address = native_address.to_string();
    let (code, fatal, _) = failed_serve(&[
        "--addr",
        &native_address,
        "--path",
        database.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    assert_eq!(code, Some(1));
    assert_eq!(fatal.len(), 1, "{fatal:?}");
    assert!(
        fatal[0].contains("cannot listen on HTTP address"),
        "{fatal:?}"
    );
    assert!(fatal[0].contains("IO_ERROR"), "{fatal:?}");
    let rebound = TcpListener::bind(&native_address).unwrap();
    drop(rebound);
}

#[test]
fn concurrent_query_limit_refuses_new_work_and_releases_its_permit() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries><max_query_time_sec>4</max_query_time_sec></limits></coordinator>",
    );
    let mut setup = server.socket();
    assert_eq!(query(&mut setup, "CREATE TABLE n10(x UInt16)").0, 0);
    assert_eq!(
        query(
            &mut setup,
            "INSERT INTO n10 VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)"
        )
        .0,
        0
    );
    assert_eq!(query(&mut setup, "CREATE TABLE n(x UInt16)").0, 0);
    assert_eq!(
        query(
            &mut setup,
            "INSERT INTO n SELECT a.x FROM n10 AS a, n10 AS b, n10 AS c"
        )
        .0,
        0
    );

    let mut first = server.socket();
    let mut second = server.socket();
    let sql = "SELECT count() FROM n AS a, n AS b, n AS c";
    let payload = [&[0][..], sql.as_bytes()].concat();
    let frame = [&(payload.len() as u32).to_be_bytes()[..], &payload].concat();
    first.write_all(&frame).unwrap();

    // Retry briefly in case `second` reaches the server before `first` acquires its permit.
    let deadline = Instant::now() + Duration::from_secs(3);
    let (code, text) = loop {
        let (status, body) = query(&mut second, "SELECT 1");
        if status == 1 {
            break error_of(&body);
        }
        assert!(
            Instant::now() < deadline,
            "SELECT 1 kept succeeding while the blocking query was running"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(code, 6003);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: Too many simultaneous queries. Maximum: 1"
    );

    let mut header = [0; 4];
    first.read_exact(&mut header).unwrap();
    let mut response = vec![0; u32::from_be_bytes(header) as usize];
    first.read_exact(&mut response).unwrap();
    let code = u16::from_be_bytes([response[1], response[2]]);
    assert_eq!(code, 6005);
    assert_eq!(query(&mut setup, "SELECT 1").0, 0);
}

#[test]
fn connection_limit_refuses_a_second_session_until_the_first_closes() {
    let server = Server::with_config(
        "<coordinator><limits><max_clients>1</max_clients></limits></coordinator>",
    );
    let mut first = server.raw_socket();
    assert_eq!(hello(&mut first, PROTOCOL_VERSION).0, 0);

    let (status, body) = hello(&mut server.raw_socket(), PROTOCOL_VERSION);
    assert_eq!(status, 1);
    assert_eq!(
        error_of(&body),
        (
            6004,
            "CoordinatorDB::Exception [code=6004 name=TOO_MANY_CONNECTIONS]: Too many simultaneous connections. Maximum: 1".to_owned(),
        )
    );
    let first_peer = first.local_addr().unwrap();
    drop(first);
    next_record(server.lines(), |record| {
        record.message == format!("(from {first_peer}) Client disconnected.")
    });
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn server_memory_limit_is_distinct_from_the_query_limit() {
    let server = Server::with_config(
        "<coordinator><limits><max_server_memory>1</max_server_memory></limits></coordinator>",
    );
    let (code, text) = query_error(&mut server.socket(), "SELECT 'abc'");
    assert_eq!(code, 6002);
    assert!(
        text.starts_with(
            "CoordinatorDB::Exception [code=6002 name=SERVER_MEMORY_LIMIT_EXCEEDED]: memory limit (for server) exceeded: would use "
        ) && text.ends_with(" bytes, maximum: 1 bytes"),
        "{text}"
    );
}

#[test]
fn a_small_configured_frame_limit_applies_to_requests_and_responses() {
    let server = Server::with_config(
        "<coordinator><native><max_message_size>1K</max_message_size></native></coordinator>",
    );
    let sql = "SELECT printf('%2000s', 'x')";
    let (code, text) = query_error(&mut server.socket(), sql);
    assert_eq!(code, 5003);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 1 KiB response limit"
    );

    let long = format!("SELECT '{}';\nSELECT 1 AS one\n", "x".repeat(2000));
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        &long,
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=5006 name=REQUEST_TOO_LARGE]: SQL exceeds the 1 KiB request limit\n"
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    server.query_failure();

    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    socket.write_all(&1025u32.to_be_bytes()).unwrap();
    let mut rest = Vec::new();
    assert_eq!(socket.read_to_end(&mut rest).unwrap(), 0);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: frame exceeds the 1 KiB limit";
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));

    // The initial HELLO still uses the protocol default rather than the not-yet-
    // negotiated 1 KiB limit. Its large database name reaches normal session handling.
    let database = "x".repeat(2000);
    let (status, body) = hello_database(&mut server.raw_socket(), PROTOCOL_VERSION, &database);
    assert_eq!(status, 1);
    assert_eq!(error_of(&body).0, 5003);
}

#[test]
fn a_larger_configured_frame_limit_is_negotiated_by_the_client() {
    let server = Server::with_config(
        "<coordinator><native><max_message_size>32M</max_message_size></native></coordinator>",
    );
    let bytes = MAX_FRAME + 1024;
    let value = "x".repeat(bytes);

    // The SQL text itself is over the old ceiling; its small result proves it arrived.
    let output = server.client(&format!("SELECT length('{value}') AS length\n"));
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{bytes}\n")
    );

    // Read a response over the old ceiling without rendering its huge string in the test.
    let mut socket = server.socket();
    let sql = format!("SELECT printf('%{bytes}s', 'x')");
    let payload = [&[0][..], sql.as_bytes()].concat();
    socket
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(&payload).unwrap();
    let mut header = [0; 4];
    socket.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header) as usize;
    assert!(length > MAX_FRAME && length <= 2 * MAX_FRAME);
    let mut response = vec![0; length];
    socket.read_exact(&mut response).unwrap();
    assert_eq!(response[0], 0);
}

#[test]
fn oversized_responses_are_response_too_large() {
    let server = Server::new();
    let mut socket = server.socket();
    // Lexing and formatting a 16 MiB SQL identifier in an unoptimized debug build can exceed
    // the default 30s test read timeout under parallel CI load.
    socket
        .set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    let peer = socket.local_addr().unwrap();

    // A result set over the frame limit.
    let sql = format!("SELECT printf('%{MAX_FRAME}s', 'x')");
    let (code, text) = query_error(&mut socket, &sql);
    assert_eq!(code, 5003);
    let expected = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 16 MiB response limit";
    assert_eq!(text, expected);
    let logged = server.query_failure().message;
    assert_eq!(
        strip_error_elapsed(&logged),
        format!("{expected} (from {peer}) (in query: {sql})")
    );

    // An error whose line would not fit: the name of a missing table almost as long
    // as the request may be. The replacement names the original code.
    let name = "n".repeat(MAX_FRAME - 64);
    let sql = format!("SELECT * FROM \"{name}\"");
    let (code, text) = query_error(&mut socket, &sql);
    assert_eq!(code, 5003);
    let expected = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: \
                    the text of error 1002 (UNKNOWN_TABLE) exceeds the 16 MiB response limit";
    assert_eq!(text, expected);
    // `assert!`, not `assert_eq!`: a mismatch would print the 16 MiB SQL twice.
    let logged = server.query_failure().message;
    assert!(strip_error_elapsed(&logged) == format!("{expected} (from {peer}) (in query: {sql})"));

    // The session goes on.
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

#[test]
fn oversized_sql_is_request_too_large_and_not_sent() {
    let server = Server::new();
    // A `SELECT '...'` line of `length` bytes plus its newline. The client sends the
    // statement with its newline after the request kind byte, so a line of
    // `MAX_FRAME - 3` bytes including the semicolon is the longest that fits.
    let line = |length: usize| format!("SELECT '{}';\n", "x".repeat(length - "SELECT ''".len()));
    let input = format!(
        "{}{}SELECT 1 AS one\n",
        line(MAX_FRAME - 3),
        line(MAX_FRAME - 1)
    );
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        &input,
    );
    assert!(output.status.success(), "{output:?}");
    // The longest statement reached the server, whose result is too large to send
    // back; the one a byte longer never left the client.
    let response = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 16 MiB response limit";
    let request = "CoordinatorDB::Exception [code=5006 name=REQUEST_TOO_LARGE]: SQL exceeds the 16 MiB request limit";
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("{response}\n{request}\n")
    );
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{response} (from 127.0.0.1:")),
        "{}",
        &logged[..200]
    );
    // The statement after them ran.
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn control_characters_in_an_error_line_print_escaped() {
    let server = Server::new();

    // A newline inside a quoted table name: the client prints one line, and the
    // server's `Error` record is one line with the same line in it, SQL included.
    // Only the query-start `Debug` record keeps the SQL's lines.
    let output = server.client("SELECT * FROM \"a\nb\"\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let line = r"CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table a\nb";
    assert_eq!(String::from_utf8_lossy(&output.stderr), format!("{line}\n"));
    server.query_record("SELECT * FROM \"a\nb\"");
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{line} (from 127.0.0.1:")),
        "{logged}"
    );
    assert!(
        logged.ends_with(r#") (in query: SELECT * FROM "a\nb")"#),
        "{logged}"
    );

    // The wire carries the text as it is; only printing escapes it. A terminal
    // escape sequence in the log is inert.
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    let (code, text) = query_error(&mut socket, "SELECT * FROM \"\x1b[31mred\"");
    assert_eq!(code, 1002);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table \x1b[31mred"
    );
    let line =
        r"CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table \u{1b}[31mred";
    server.query_record(r#"SELECT * FROM "\u{1b}[31mred""#);
    let logged = server.query_failure().message;
    assert_eq!(
        strip_error_elapsed(&logged),
        format!(r#"{line} (from {peer}) (in query: SELECT * FROM "\u{{1b}}[31mred")"#)
    );
}

#[test]
fn a_hello_is_refused_when_the_selected_database_does_not_exist() {
    let server = Server::new();
    let expected =
        "CoordinatorDB::Exception [code=1004 name=UNKNOWN_DATABASE]: Unknown database missing_db";

    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello_database(&mut socket, PROTOCOL_VERSION, "missing_db");
    assert_eq!(status, 1);
    assert_eq!(error_of(&body), (1004, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    let mut rest = Vec::new();
    assert_eq!(
        socket.read_to_end(&mut rest).unwrap(),
        0,
        "the connection stayed open"
    );

    // A client process prints the refusal and exits with code 1.
    let connection = format!("coordinatordb://{}/missing_db", server.address);
    let output = run(
        BINARY.as_ref(),
        &["client", "--tcp", &connection],
        "SELECT 1\n",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("{expected}\n")
    );
    let logged = server.handler_error();
    assert!(
        logged.starts_with(&format!("{expected} (from 127.0.0.1:")),
        "{logged}"
    );

    // Once the database exists, the next session selecting it succeeds.
    assert_eq!(
        query(&mut server.socket(), "CREATE DATABASE missing_db").0,
        0
    );
    let mut socket = server.raw_socket();
    assert_eq!(
        hello_database(&mut socket, PROTOCOL_VERSION, "missing_db").0,
        0
    );
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

/**
 * What `coordinatordb serve <args>` printed before it exited: the exit code, the
 * messages of its `Fatal` records, and its stderr lines that are not records.
 */
fn failed_serve(args: &[&str]) -> (Option<i32>, Vec<String>, Vec<String>) {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let mut args = args.to_vec();
    if !args.contains(&"--config") {
        args.push("--config");
        args.push(config.to_str().unwrap());
    }
    let output = run(BINARY.as_ref(), &[&["serve"], args.as_slice()].concat(), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut fatal = Vec::new();
    let mut other = Vec::new();
    for line in stderr.lines() {
        match parse_record(line) {
            Some(record) if record.level == "Fatal" => {
                assert_eq!(
                    (record.source.as_str(), record.query.as_str()),
                    ("Application", ""),
                    "{record:?}"
                );
                fatal.push(record.message);
            }
            Some(_) => {}
            None => other.push(line.to_owned()),
        }
    }
    (output.status.code(), fatal, other)
}

#[test]
fn startup_failures_are_one_fatal_record_and_exit_with_code_1() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };

    // The address is taken by another listener.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let reason = TcpListener::bind(&address).unwrap_err();
    let database = directory.join("data");
    let line = format!(
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot listen on {address}: {reason}"
    );
    let args = ["--addr", &address, "--path", database.to_str().unwrap()];
    assert_eq!(failed_serve(&args), (Some(1), vec![line], vec![]));

    // The database path is a file.
    let file = directory.join("app.db");
    std::fs::write(&file, b"").unwrap();
    let path = file.to_str().unwrap();
    let line = format!(
        "CoordinatorDB::Exception [code=2000 name=FORMAT_ERROR]: cannot open {path}: Not a server data directory"
    );
    assert_eq!(
        failed_serve(&["--addr", "127.0.0.1:0", "--path", path]),
        (Some(1), vec![line], vec![])
    );

    // The database path is a directory containing a corrupt `system-head.cdb`.
    let corrupt_dir = directory.join("corrupt");
    std::fs::create_dir(&corrupt_dir).unwrap();
    std::fs::write(
        corrupt_dir.join("system-head.cdb"),
        b"not a valid coordinator db",
    )
    .unwrap();
    let path = corrupt_dir.to_str().unwrap();
    let (code, fatal, other) = failed_serve(&["--addr", "127.0.0.1:0", "--path", path]);
    assert_eq!((code, fatal.len(), other), (Some(1), 1, vec![]));
    assert!(
        fatal[0].starts_with(&format!(
            "CoordinatorDB::Exception [code=2000 name=FORMAT_ERROR]: cannot open {path}:"
        )),
        "{fatal:?}"
    );

    // The `Fatal` record also reaches the log files.
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http><logger><log>server.log</log><errorlog>errors.log</errorlog></logger></coordinator>",
    )
    .unwrap();
    let (code, fatal, _) = failed_serve(&[
        "--addr",
        &address,
        "--path",
        database.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    assert_eq!((code, fatal.len()), (Some(1), 1));
    let errors = std::fs::read_to_string(directory.join("errors.log")).unwrap();
    assert_eq!(errors.lines().count(), 1, "{errors}");
    assert!(
        errors.ends_with(&format!("<Fatal> Application: {}\n", fatal[0])),
        "{errors}"
    );
    let log = std::fs::read_to_string(directory.join("server.log")).unwrap();
    assert!(
        log.contains("<Information> Application: Starting CoordinatorDB") && log.ends_with(&errors),
        "{log}"
    );
}

#[test]
fn a_second_server_on_the_same_database_does_not_start() {
    let server = Server::new();
    let database = server.directory.join("data");
    let canonical = std::fs::canonicalize(&database).unwrap();
    let line = format!(
        "CoordinatorDB::Exception [code=3002 name=DATABASE_IN_USE]: cannot open {}: database is in use by another process: {}",
        database.display(),
        canonical.display()
    );
    let args = [
        "--addr",
        "127.0.0.1:0",
        "--path",
        database.to_str().unwrap(),
    ];
    assert_eq!(failed_serve(&args), (Some(1), vec![line], vec![]));
    // The first server holds the database even with no client connected, and still
    // serves.
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn invalid_configurations_stop_the_server_before_its_first_record() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config = directory.join("config.xml");
    let database = directory.join("data");
    let canonical = std::fs::canonicalize(&directory).unwrap();
    // Run the server with `xml` as its configuration file.
    let serve_with = |xml: &str| {
        std::fs::write(&config, xml).unwrap();
        let args = [
            "--addr",
            "127.0.0.1:0",
            "--path",
            database.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ];
        failed_serve(&args)
    };
    let line = |message: String| {
        format!("CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: {message}")
    };
    // `config` reports the file as an absolute path.
    let path = std::path::absolute(&config).unwrap();
    let path = path.display();

    let message = format!(
        "invalid {path}: <size> must be a positive byte count below 2^64 with an optional unit \
         (B, K, KB, KiB, M, MB, MiB, G, GB, GiB), not \"0\" at 1:22"
    );
    let expected = (Some(1), vec![], vec![line(message)]);
    assert_eq!(
        serve_with("<coordinator><logger><size>0</size></logger></coordinator>"),
        expected
    );

    // The position is where the wrong closing tag starts.
    let message = format!("cannot parse {path}: expected 'errorlog' tag, not 'err' at 1:37");
    let expected = (Some(1), vec![], vec![line(message)]);
    assert_eq!(
        serve_with("<coordinator><logger><errorlog>e.log</err></logger></coordinator>"),
        expected
    );

    // The two files must stay apart, archives included.
    let message = format!(
        "<log> {0}/a.log and <errorlog> {0}/a.log.2 must be different files, \
         and neither may be a numbered archive of the other",
        canonical.display()
    );
    let expected = (Some(1), vec![], vec![line(message)]);
    let clash =
        "<coordinator><logger><log>a.log</log><errorlog>a.log.2</errorlog></logger></coordinator>";
    assert_eq!(serve_with(clash), expected);
    assert!(!directory.join("a.log").exists());

    // An explicit configuration file must exist.
    let missing = directory.join("missing.xml");
    let reason = std::fs::read(&missing).unwrap_err();
    let message = format!(
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot read {}: {reason}",
        missing.display()
    );
    let args = [
        "--addr",
        "127.0.0.1:0",
        "--path",
        database.to_str().unwrap(),
        "--config",
        missing.to_str().unwrap(),
    ];
    assert_eq!(failed_serve(&args), (Some(1), vec![], vec![message]));
    assert!(
        !database.exists(),
        "a server started on an invalid configuration"
    );
}

/**
 * The record lines of a log file, each with the lines that continue it (the SQL of
 * a query), as `(header, continuation)` pairs.
 *
 * # Panics
 *
 * The file does not exist or does not start with a record.
 */
fn file_records(path: &Path) -> Vec<(Record, Vec<String>)> {
    let text =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let mut records: Vec<(Record, Vec<String>)> = Vec::new();
    for line in text.lines() {
        match (parse_record(line), records.last_mut()) {
            (Some(record), _) => records.push((record, Vec::new())),
            (None, Some((_, continuation))) => continuation.push(line.to_owned()),
            (None, None) => panic!("{} does not start with a record: {text}", path.display()),
        }
    }
    records
}

#[test]
fn log_files_take_the_records_their_level_allows() {
    let config = "<coordinator><logger>\
                  <log>logs/server.log</log><errorlog>logs/errors.log</errorlog>\
                  </logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    assert_eq!(query(&mut socket, "SELECT 1 AS connected").0, 0);
    let succeeded = server.query_record("SELECT 1 AS connected");
    let completed = server.query_success(&succeeded, 1, &peer.to_string());
    query_error(&mut socket, "SELECT * FROM nope");
    let failed = server.query_failure();

    // The default level is debug: the general log has everything, the startup
    // included, and the same records as the console. The files are written before
    // the console, so the console's record is already in them.
    let log = file_records(&server.directory.join("logs/server.log"));
    assert_eq!(
        log[0].0.message,
        format!("Starting CoordinatorDB {}", env!("CARGO_PKG_VERSION"))
    );
    let (record, sql) = log
        .iter()
        .find(|(record, _)| record.query == succeeded.query)
        .expect("the query record");
    assert_eq!(record.message, format!("(from {peer})"));
    assert_eq!(sql, &["SELECT 1 AS connected"]);
    assert!(
        log.iter().any(|(record, sql)| {
            record.query == completed.query
                && record.level == "Debug"
                && record.message == completed.message
                && sql.is_empty()
        }),
        "the general log has no successful completion: {log:?}"
    );
    let (last, _) = log.last().unwrap();
    assert_eq!(
        (&last.query, last.level.as_str(), &last.message),
        (&failed.query, "Error", &failed.message)
    );
    // The error log has the `Error` record only.
    let errors = file_records(&server.directory.join("logs/errors.log"));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        (errors[0].0.level.as_str(), errors[0].0.message.as_str()),
        ("Error", failed.message.as_str())
    );
    drop(server);

    // `error`: the general log has only the errors; the console still has everything.
    let config =
        "<coordinator><logger><level>error</level><log>server.log</log></logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
    server.query_record("SELECT 1");
    query_error(&mut socket, "SELECT * FROM nope");
    let failed = server.query_failure();
    let log = file_records(&server.directory.join("server.log"));
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(log[0].0.message, failed.message);
    drop(server);

    // `none`: no file is even created.
    let config =
        "<coordinator><logger><level>none</level><log>server.log</log></logger></coordinator>";
    let server = Server::with_config(config);
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
    server.query_record("SELECT 1");
    assert!(!server.directory.join("server.log").exists());
}

#[test]
fn log_files_rotate_by_size_into_count_archives() {
    let config = "<coordinator><logger><log>server.log</log><size>1K</size><count>2</count></logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    let path = |suffix: &str| server.directory.join(format!("server.log{suffix}"));
    // The numbers `N` of the `SELECT N` query starts in the log file with `suffix`;
    // successful completions have no SQL continuation and are not query starts.
    let numbers = |suffix: &str| -> Vec<u32> {
        file_records(&path(suffix))
            .iter()
            .filter(|(record, sql)| record.source == "executeQuery" && !sql.is_empty())
            .map(|(_, sql)| sql[0].strip_prefix("SELECT ").unwrap().parse().unwrap())
            .collect()
    };
    // Every query writes a start and a completion record: enough for several rotations.
    for number in 1..=40 {
        assert_eq!(query(&mut socket, &format!("SELECT {number}")).0, 0);
    }

    // Each file stays within 1 KiB and starts with a whole record; `.1` is newer
    // than `.2`, the current file newer still, and no record is lost between them.
    for suffix in ["", ".1", ".2"] {
        let size = std::fs::metadata(path(suffix)).unwrap().len();
        assert!(size <= 1024, "server.log{suffix} has {size} bytes");
    }
    assert!(!path(".3").exists(), "more than 2 archives");
    let (older, newer, current) = (numbers(".2"), numbers(".1"), numbers(""));
    let all: Vec<u32> = [older.clone(), newer.clone(), current.clone()].concat();
    let first = all[0];
    assert_eq!(
        all,
        (first..=40).collect::<Vec<_>>(),
        "{older:?} {newer:?} {current:?}"
    );
    assert!(first > 1, "the oldest records were not dropped");

    // A query-start record over the limit is never split: its completion rotates it
    // into a file of its own and starts the current file without SQL continuation.
    let long = format!("SELECT '{}'", "x".repeat(2000));
    assert_eq!(query(&mut socket, &long).0, 0);
    let oversized = file_records(&path(".1"));
    assert_eq!(oversized.len(), 1, "{oversized:?}");
    assert_eq!(oversized[0].1, [long]);
    assert!(std::fs::metadata(path(".1")).unwrap().len() > 1024);
    let completion = file_records(&path(""));
    assert_eq!(completion.len(), 1, "{completion:?}");
    assert!(completion[0].0.message.starts_with("Query finished:"));
    assert!(completion[0].1.is_empty());
    // The next query leaves the archived oversized start intact.
    assert_eq!(query(&mut socket, "SELECT 41").0, 0);
    assert_eq!(numbers(""), [41]);
    assert_eq!(file_records(&path(".1")).len(), 1);
}

#[test]
fn a_parser_limit_stops_the_batch_with_an_error() {
    // A run of open brackets that trips the parser's nesting limit exactly at the end
    // of the line. That is SQL_LIMIT_EXCEEDED, not unfinished input: more lines cannot
    // help, so the client sends the line at once instead of waiting.
    let line = (1..400)
        .map(|n| format!("SELECT {}", "(".repeat(n)))
        .find(|sql| {
            coordinator_sql::parse(sql)
                .is_err_and(|error| error.error_code() == ErrorCode::SqlLimitExceeded)
        })
        .expect("some open-bracket run trips the nesting limit");
    // One bracket fewer is unfinished input, so the limit trips at the end of the line.
    let shorter = coordinator_sql::parse(&line[..line.len() - 1]).unwrap_err();
    assert_eq!(
        shorter.error_code(),
        ErrorCode::IncompleteInput,
        "{shorter}"
    );
    let server = Server::new();
    let output = server.client(&format!("{line}\nSELECT 1 AS one\n"));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let expected = format!(
        "CoordinatorDB::Exception [code=1032 name=SQL_LIMIT_EXCEEDED]: parser stack overflow: statement or expression nests too deeply, near 'SELECT' (byte offset {})\n",
        line.len() + 1
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), expected);
    assert!(output.stdout.is_empty(), "{output:?}");
}

/**
 * A one-connection fake server on a free port: it accepts one client, reads its
 * hello, answers with `response` (or closes the connection at once for `None`),
 * and then closes.
 *
 * # Returns
 *
 * The address to connect to.
 */
fn fake_server(response: Option<Vec<u8>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut header = [0; 4];
        socket.read_exact(&mut header).unwrap();
        let mut hello = vec![0; u32::from_be_bytes(header) as usize];
        socket.read_exact(&mut hello).unwrap();
        if let Some(response) = response {
            socket
                .write_all(&(response.len() as u32).to_be_bytes())
                .unwrap();
            socket.write_all(&response).unwrap();
        }
    });
    address
}

#[test]
fn client_reports_what_a_server_answers_to_its_hello() {
    /** Run `coordinatordb --query "SELECT 1"` against `address`; return the exit code and stderr. */
    fn query_against(address: &str) -> (Option<i32>, String) {
        let output = run(
            BINARY.as_ref(),
            &["--query", "SELECT 1", "--tcp", &native(address)],
            "",
        );
        assert!(output.stdout.is_empty(), "{output:?}");
        (
            output.status.code(),
            String::from_utf8(output.stderr).unwrap(),
        )
    }

    // A refusal prints the server's line exactly, whatever its code.
    let refusal =
        "CoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: a refusal from a later release";
    let address = fake_server(Some([&[1, 0x27, 0x0F][..], refusal.as_bytes()].concat()));
    assert_eq!(query_against(&address), (Some(1), format!("{refusal}\n")));

    // A server that speaks another protocol version.
    let mut other = vec![0];
    other.extend_from_slice(&99u32.to_be_bytes());
    other.extend_from_slice(&(MAX_FRAME as u32).to_be_bytes());
    other.extend_from_slice(&[0, 5]);
    other.extend_from_slice(b"9.9.9data");
    let address = fake_server(Some(other));
    let expected = format!(
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: \
         the server speaks protocol version 99, this client speaks {PROTOCOL_VERSION}\n"
    );
    assert_eq!(query_against(&address), (Some(1), expected));

    // A response that breaks the protocol: an unknown status byte.
    let address = fake_server(Some(vec![7]));
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: invalid server response\n";
    assert_eq!(query_against(&address), (Some(1), expected.to_owned()));

    // A server that closes the connection instead of answering.
    let address = fake_server(None);
    let expected =
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: server closed the connection\n";
    assert_eq!(query_against(&address), (Some(1), expected.to_owned()));
}

#[cfg(unix)]
#[test]
fn terminal_sessions_keep_their_history_in_system_client_history() {
    let mut server = Server::new();
    let home = temp_directory();

    // A statement typed on two lines is one entry, and a help command is an entry;
    // `exit` is not. No local `cdb-client-history` file is created on disk.
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS a,\r");
    terminal.expect("...> ");
    terminal.type_keys("  2 AS b;\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("help exit\r");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!home.join("cdb-client-history").exists());
    assert!(!server.directory.join("cdb-client-history").exists());

    // Restart the server and verify history persisted inside `system-head.cdb` / `system-data-N.cdb` (`system.client_history`).
    server.stop();
    server.start();

    // The next session recalls them: Up brings back the help command, Up again the
    // whole statement, and Enter runs it again.
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("\x1b[A");
    terminal.expect("help exit");
    terminal.type_keys("\x1b[A");
    terminal.expect("2 AS b");
    terminal.type_keys(";\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();

    // Piped input neither reads nor writes `system.client_history`.
    let output = run_command(
        Command::new(BINARY)
            .args(["client", "--tcp", &native(&server.address)])
            .env("HOME", &home),
        "SELECT 3\n",
    );
    assert!(output.status.success(), "{output:?}");

    let output = run_command(
        Command::new(BINARY).args([
            "--tcp",
            &native(&server.address),
            "--query",
            "SELECT user_name, database_name, command FROM system.client_history ORDER BY entry_id",
        ]),
        "",
    );
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout,
        "default\tdefault\tSELECT 1 AS a,\\n  2 AS b;\n\
         default\tdefault\thelp exit\n\
         default\tdefault\tSELECT 1 AS a,\\n  2 AS b;;\n"
    );
    assert!(!home.join("cdb-client-history").exists());
    assert!(!server.directory.join("cdb-client-history").exists());
    drop(server);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[test]
fn terminal_history_works_without_a_writable_home_directory() {
    let server = Server::new();
    let home = temp_directory();
    let missing = home.join("missing");

    // Even when HOME does not exist, interactive history persists inside `system.client_history`
    // without touching the local filesystem.
    let mut terminal = Terminal::start(&server.address, &missing);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS a\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!missing.exists());

    let mut terminal = Terminal::start(&server.address, &missing);
    terminal.expect("default> ");
    terminal.type_keys("\x1b[A");
    terminal.expect("SELECT 1 AS a");
    terminal.type_keys("\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!missing.exists());
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn selected_databases_and_session_use_survive_the_server_restart() {
    let mut server = Server::new();
    let setup = server.client("CREATE DATABASE first_db; CREATE DATABASE second_db; CREATE TABLE first_db.t(k Int64, v String); CREATE TABLE second_db.t(k Int64, v String); INSERT INTO first_db.t VALUES (1, 'first'); INSERT INTO second_db.t VALUES (2, 'second');");
    assert!(setup.status.success(), "{setup:?}");
    assert!(setup.stderr.is_empty(), "{setup:?}");

    let mut first = server.raw_socket();
    let mut second = server.raw_socket();
    assert_eq!(
        hello_database(&mut first, PROTOCOL_VERSION, "first_db").0,
        0
    );
    assert_eq!(
        hello_database(&mut second, PROTOCOL_VERSION, "second_db").0,
        0
    );
    assert_eq!(
        result_rows(&query(&mut first, "SELECT current_database(), k, v FROM t").1),
        [[
            Value::string("first_db"),
            Value::Int64(1),
            Value::string("first")
        ]]
    );
    assert_eq!(
        result_rows(&query(&mut second, "SELECT current_database(), k, v FROM t").1),
        [[
            Value::string("second_db"),
            Value::Int64(2),
            Value::string("second")
        ]]
    );
    assert_eq!(query(&mut first, "USE second_db").0, 0);
    assert_eq!(
        result_rows(&query(&mut first, "SELECT current_database(), k FROM t").1),
        [[Value::string("second_db"), Value::Int64(2)]]
    );
    assert_eq!(
        result_rows(&query(&mut second, "SELECT current_database(), k FROM t").1),
        [[Value::string("second_db"), Value::Int64(2)]]
    );
    drop((first, second));
    server.stop();
    server.start();

    for (database, row) in [("first_db", "1\tfirst"), ("second_db", "2\tsecond")] {
        let output = run(
            BINARY.as_ref(),
            &[
                "--tcp",
                &native_credentials(&server.address, "default", "", database),
                "--query",
                "SELECT k, v FROM t",
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!("{row}\n")
        );
    }
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--tcp",
            &native_credentials(&server.address, "default", "", "first_db"),
        ],
        "SELECT current_database();\nUSE second_db;\nSELECT k, v FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "first_db\n2\tsecond\n"
    );
}

#[test]
fn hello_preserves_backslashes_and_backticks_in_the_selected_database() {
    let server = Server::new();
    let mut setup = server.socket();
    let database = r"odd\name`tick";
    assert_eq!(query(&mut setup, r"CREATE DATABASE `odd\\name\`tick`").0, 0);
    let mut selected = server.raw_socket();
    let (status, body) = hello_database(&mut selected, PROTOCOL_VERSION, database);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert!(body.ends_with(database.as_bytes()), "{body:?}");
    let (status, body) = query(&mut selected, "SELECT current_database()");
    assert_eq!(status, 0);
    assert_eq!(result_rows(&body), [[Value::string(database)]]);
    assert_eq!(
        query(
            &mut selected,
            "CREATE TABLE t(k Int64); INSERT INTO t VALUES (7)"
        )
        .0,
        0
    );
    assert_eq!(
        result_rows(&query(&mut selected, "SELECT k FROM t").1),
        [[Value::Int64(7)]]
    );
    assert_eq!(
        result_rows(&query(&mut setup, "SELECT current_database()").1),
        [[Value::string("default")]]
    );
}

#[test]
fn system_processes_show_live_native_insert_metadata() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let mut observer = server.socket();
    assert_eq!(
        query(
            &mut observer,
            "CREATE TABLE t(x Int64) ENGINE = MemoryStore"
        )
        .0,
        0
    );
    let mut inserting = server.socket();
    let inserting_port = inserting.local_addr().unwrap().port();
    let prefix = "INSERT INTO t";
    let mut payload = vec![4, 0, 0, 0, 3];
    payload.extend_from_slice(b"csv");
    payload.extend_from_slice(prefix.as_bytes());
    inserting
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    inserting.write_all(&payload).unwrap();

    let observe_sql = format!(
        "SELECT user_name, query_id, peer_ip, peer_port, initial_query_id, client_interface, client_os_user, \
         peer_hostname, client_application, invoking_agent, client_protocol_revision, client_major_version, \
         client_minor_version, client_patch_version, statement_kind, query_text, database_name, \
         is_root_query, is_internal_query, response_sent FROM system.running_queries \
         WHERE peer_port = {inserting_port}"
    );
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let row = loop {
        let (status, body) = query(&mut observer, &observe_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        if let Some(row) = rows.into_iter().next() {
            break row;
        }
        assert!(
            Instant::now() < deadline,
            "INSERT did not enter system.running_queries"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(row[0], Value::string("default"));
    let Value::String(query_id) = &row[1] else {
        panic!("not a query id: {:?}", row[1]);
    };
    assert!(is_query_id(std::str::from_utf8(query_id).unwrap()));
    assert_eq!(row[2].as_u128(), Some(0xffff_7f00_0001));
    assert_eq!(row[3], Value::UInt64(u64::from(inserting_port)));
    assert_eq!(row[4], row[1]);
    assert_eq!(row[5], Value::Int64(1));
    assert_eq!(row[6], Value::string("raw-os"));
    assert_eq!(row[7], Value::string("raw-host"));
    assert_eq!(row[8], Value::string("raw-test-client"));
    assert_eq!(row[9], Value::string("raw-agent"));
    assert_eq!(row[10], Value::UInt64(u64::from(PROTOCOL_VERSION)));
    assert_eq!(row[11], Value::UInt64(0));
    assert_eq!(row[12], Value::UInt64(0));
    assert_eq!(row[13], Value::UInt64(1));
    assert_eq!(row[14], Value::string("Insert"));
    assert_eq!(row[15], Value::string("INSERT INTO t FORMAT csv"));
    assert_eq!(row[16], Value::string("default"));
    assert_eq!(row[17], Value::UInt64(1));
    assert_eq!(row[18], Value::UInt64(0));
    assert_eq!(row[19], Value::UInt64(0));

    let (status, body) = query(
        &mut observer,
        &format!(
            "SELECT query_id FROM system.client_connections WHERE peer_port = {inserting_port}"
        ),
    );
    assert_eq!(status, 0);
    assert_eq!(result_rows(&body)[0][0], row[1]);

    let (status, body) = request(&mut inserting, &[&[6]]);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let (status, body) = query(&mut observer, &observe_sql);
    assert_eq!(status, 0);
    assert!(result_rows(&body).is_empty());
}

#[test]
fn messagepack_output_matches_independent_reference_goldens() {
    let server = Server::new();
    let simple = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')";
    let expected =
        include_bytes!("../../coordinator/tests/golden/formats/reference_simple.msgpack");
    for format in ["message_pack", "mEsSaGe_PaCk"] {
        for output in [
            server.client(&format!("{simple} FORMAT {format}\n")),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    simple,
                    "--format",
                    format,
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    simple,
                    "--output-format",
                    format,
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, expected, "{format}");
            assert!(output.stderr.is_empty(), "{output:?}");
        }
    }
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT message_pack\n");
    assert!(empty.status.success(), "{empty:?}");
    assert!(empty.stdout.is_empty(), "{empty:?}");

    let uuid = server.client(
        "SELECT to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid SETTINGS messagepack_uuid_format = 'STRING' FORMAT message_pack\n",
    );
    assert!(uuid.status.success(), "{uuid:?}");
    assert_eq!(
        uuid.stdout,
        include_bytes!("../../coordinator/tests/golden/formats/reference_uuid_string.msgpack")
    );
}

#[test]
fn messagepack_binary_stdin_inserts_through_real_clients_case_insensitively() {
    let server = Server::new();
    let golden = include_bytes!("../../coordinator/tests/golden/formats/reference_simple.msgpack");
    for (index, format) in ["message_pack", "mEsSaGe_PaCk"].into_iter().enumerate() {
        let table = format!("messagepack_stdin_{index}");
        let created = server.client(&format!(
            "CREATE TABLE {table}(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
        ));
        assert!(created.status.success(), "{created:?}");
        let insert = format!("INSERT INTO {table} FORMAT {format}");
        let inserted = run_bytes(
            BINARY.as_ref(),
            &["--query", &insert, "--tcp", &native(&server.address)],
            golden,
        );
        assert!(inserted.status.success(), "{format}: {inserted:?}");
        assert!(inserted.stderr.is_empty(), "{format}: {inserted:?}");
        let selected = server.client(&format!(
            "SELECT * FROM {table} ORDER BY id FORMAT message_pack\n"
        ));
        assert!(selected.status.success(), "{format}: {selected:?}");
        assert_eq!(selected.stdout, golden, "{format}");
        assert!(selected.stderr.is_empty(), "{format}: {selected:?}");
    }
}

#[test]
fn native_protocol_streams_messagepack_one_byte_per_frame_case_insensitively() {
    let server = Server::new();
    let mut socket = server.socket();
    for format in ["message_pack", "mEsSaGe_PaCk"] {
        assert_eq!(
            query(
                &mut socket,
                "CREATE TABLE t(id Int32, name Nullable(String)) ENGINE = MemoryStore"
            )
            .0,
            0
        );
        let mut payload = vec![4, 0, 0];
        payload.extend_from_slice(&(format.len() as u16).to_be_bytes());
        payload.extend_from_slice(format.as_bytes());
        payload.extend_from_slice(b"INSERT INTO t");
        socket
            .write_all(&(payload.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&payload).unwrap();

        for byte in
            include_bytes!("../../coordinator/tests/golden/formats/reference_simple.msgpack")
        {
            socket.write_all(&2u32.to_be_bytes()).unwrap();
            socket.write_all(&[5, *byte]).unwrap();
        }
        let (status, body) = request(&mut socket, &[&[6]]);
        assert_eq!(status, 0, "{format}: {}", String::from_utf8_lossy(&body));
        let (status, body) = query(&mut socket, "SELECT * FROM t ORDER BY id");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            result_rows(&body),
            [
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::Null],
            ],
            "{format}"
        );
        assert_eq!(query(&mut socket, "DROP TABLE t").0, 0);
    }
}

#[test]
fn regexp_insert_through_real_client_prints_exact_tsv() {
    let server = Server::new();
    assert!(
        server
            .client("CREATE TABLE regexp_cli(id UInt8, text String) ENGINE = MemoryStore\n")
            .status
            .success()
    );
    let inserted = run(
        BINARY.as_ref(),
        &[
            "--regexp_pattern",
            "id: (.*), text: (.*)",
            "--regexp_value_format",
            "Escaped",
            "--tcp",
            &native(&server.address),
        ],
        "INSERT INTO regexp_cli FORMAT regexp\nid: 7, text: a\\tb\nid: 8, text: last",
    );
    assert!(inserted.status.success(), "{inserted:?}");
    let selected = server.client("SELECT * FROM regexp_cli ORDER BY id\n");
    assert!(selected.status.success(), "{selected:?}");
    assert_eq!(selected.stdout, b"7\ta\\tb\n8\tlast\n");
    assert!(selected.stderr.is_empty(), "{selected:?}");
}

#[test]
fn text_and_native_outputs_pass_independent_ecosystem_readers() {
    let server = Server::new();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for format in [
        "csv",
        "csv_with_column_names",
        "csv_with_column_names_and_types",
        "json_lines",
        "tsv",
        "tsv_with_column_names",
        "tsv_with_column_names_and_types",
        "binary_rows_with_column_names",
        "binary_rows_with_column_names_and_types",
        "binary_column_blocks",
        "table",
        "one_field_per_line",
    ] {
        let output = server.client(&format!("{query} FORMAT {format}\n"));
        assert!(output.status.success(), "{format}: {output:?}");
        assert!(output.stderr.is_empty(), "{format}: {output:?}");
        verify_output_with_python(format, &output.stdout, "simple");
    }
}

#[test]
fn npy_and_messagepack_outputs_pass_independent_ecosystem_readers() {
    let server = Server::new();
    for (format, query) in [
        (
            "numpy",
            "SELECT * FROM (SELECT to_int32(1) AS id UNION ALL SELECT to_int32(2)) ORDER BY id",
        ),
        (
            "message_pack",
            "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')",
        ),
    ] {
        let output = server.client(&format!("{query} FORMAT {format}\n"));
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        verify_output_with_python(format, &output.stdout, "simple");
    }
}

#[test]
fn protobuf_output_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, 'one' AS name UNION ALL SELECT to_int32(2), '' AS name) ORDER BY id";
    let schema_directory = server.directory.join("data/user_files");
    std::fs::create_dir_all(&schema_directory).unwrap();
    std::fs::write(
        schema_directory.join("simple.proto"),
        include_bytes!("../../coordinator/tests/golden/formats/simple.proto"),
    )
    .unwrap();
    for external in [false, true] {
        let settings = external.then(|| {
            format!(
                " SETTINGS protobuf_schema = 'simple.proto:Event', protobuf_schema_directory = '{}'",
                schema_directory.display()
            )
        });
        let query = format!("{query}{}", settings.as_deref().unwrap_or_default());
        for output in [
            server.client(&format!("{query} FORMAT protobuf\n")),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &query,
                    "--format",
                    "protobuf",
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &query,
                    "--output-format",
                    "protobuf",
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{external}: {output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            assert_eq!(
                output.stdout,
                include_bytes!("../../coordinator/tests/golden/formats/simple.protobuf"),
                "{external}"
            );
            verify_output_with_python("protobuf", &output.stdout, "simple");
        }
    }

    assert!(
        server
            .client("CREATE TABLE protobuf_cli(id Int32, name String) ENGINE = MemoryStore\n")
            .status
            .success()
    );
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO protobuf_cli FORMAT protobuf",
            "--tcp",
            &native(&server.address),
        ],
        include_bytes!("../../coordinator/tests/golden/formats/simple.protobuf"),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM protobuf_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\t\n"
    );
}

fn verify_output_with_python(format: &str, bytes: &[u8], mode: &str) {
    let arrow = matches!(format, "arrow_file" | "arrow_stream" | "parquet");
    let directory = temp_directory();
    let path = directory.join(if arrow { "output.ipc" } else { "output.bin" });
    std::fs::write(&path, bytes).unwrap();
    let result = Command::new("python3")
        .arg(format!(
            "{}/tests/{}",
            env!("CARGO_MANIFEST_DIR"),
            if arrow {
                "arrow_reader.py"
            } else {
                "format_reader.py"
            }
        ))
        .arg(format)
        .arg(&path)
        .arg(mode)
        .output()
        .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn arrow_output_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for (format, is_stream) in [("arrow_stream", true), ("arrow_file", false)] {
        for output in [
            server.client(&format!("{query} FORMAT {format}\n")),
            run(
                BINARY.as_ref(),
                &["--query", query, "--format", format, "--tcp", &native(addr)],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--output-format",
                    format,
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            verify_output_with_python(format, &output.stdout, "simple");
            let decoded = if is_stream {
                coordinator_arrow::StreamReader::new(
                    std::io::Cursor::new(output.stdout),
                    None,
                    None,
                    1,
                )
                .unwrap()
                .map(|batch| batch.map(|batch| batch.rows))
                .collect::<coordinator_types::Result<Vec<_>>>()
                .unwrap()
            } else {
                coordinator_arrow::FileReader::new(
                    std::io::Cursor::new(output.stdout),
                    None,
                    None,
                    1,
                )
                .unwrap()
                .map(|batch| batch.map(|batch| batch.rows))
                .collect::<coordinator_types::Result<Vec<_>>>()
                .unwrap()
            };
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null],
                ]
            );
        }

        let created = server.client(&format!(
            "CREATE TABLE arrow_cli_{format}(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
        ));
        assert!(created.status.success(), "{created:?}");
        let fixture = if is_stream {
            include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream").as_slice()
        } else {
            include_bytes!("../../coordinator/tests/golden/formats/simple.arrow").as_slice()
        };
        let inserted = run_bytes(
            BINARY.as_ref(),
            &[
                "--query",
                &format!("INSERT INTO arrow_cli_{format} FORMAT {format}"),
                "--tcp",
                &native(addr),
            ],
            fixture,
        );
        assert!(inserted.status.success(), "{inserted:?}");
        assert_eq!(
            server
                .client(&format!("SELECT * FROM arrow_cli_{format} ORDER BY id\n"))
                .stdout,
            b"1\tone\n2\tNULL\n"
        );
    }
}

#[test]
fn parquet_output_row_groups_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for compression in ["none", "gzip", "zstd"] {
        for output in [
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &format!(
                        "{query} SETTINGS parquet_compression = '{compression}', parquet_rows_per_group = 1"
                    ),
                    "--format",
                    "parquet",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--format",
                    "parquet",
                    "--parquet_compression",
                    compression,
                    "--parquet_rows_per_group",
                    "1",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--output-format",
                    "parquet",
                    "--parquet_compression",
                    compression,
                    "--parquet_rows_per_group",
                    "1",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            verify_output_with_python("parquet", &output.stdout, "simple");
            let metadata = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::from(output.stdout.clone()),
            )
            .unwrap();
            assert_eq!(metadata.metadata().num_row_groups(), 2);
            let decoded = coordinator_arrow::ParquetReader::new(
                std::io::Cursor::new(output.stdout),
                None,
                None,
                1,
            )
            .unwrap()
            .map(|batch| batch.map(|batch| batch.rows))
            .collect::<coordinator_types::Result<Vec<_>>>()
            .unwrap();
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null]
                ],
            );
        }
    }

    for (query, mode) in [
        (
            "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name LIMIT 0",
            "empty",
        ),
        (
            "SELECT to_int32(1) AS id, [to_int16(1), to_int16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair, map('a', to_uint16(1)) AS attrs, CAST('12.34', 'Decimal(8, 2)') AS d32, to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid, hex_decode('00FF') AS bytes, to_date32('2024-01-05') AS date, to_datetime64('2024-01-05 10:11:12', 3, 'UTC') AS dt64",
            "complex",
        ),
        (
            "SELECT CAST('12.34', 'Decimal(8, 2)') AS d32, CAST('123.456', 'Decimal(18, 3)') AS d64, CAST('123.4567', 'Decimal(38, 4)') AS d128, CAST('123.45678', 'Decimal(76, 5)') AS d256",
            "decimals",
        ),
        (
            "SELECT to_int128(-128) AS i128, to_int256(-256) AS i256, to_uint128(128) AS u128, to_uint256(256) AS u256, to_ipv4('127.0.0.1') AS ip4, to_ipv6('::1') AS ip6, CAST('xy', 'FixedString(2)') AS fs, CAST('low', 'LowCardinality(String)') AS lc, CAST('on' AS Enum8('on' = 1, 'off' = 2)) AS e8, CAST('down' AS Enum16('up' = 1000, 'down' = 2000)) AS e16",
            "special",
        ),
    ] {
        let output = run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "parquet",
                "--tcp",
                &native(addr),
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        verify_output_with_python("parquet", &output.stdout, mode);
        if mode == "special" {
            let schema = [
                ("i128", "Int128"),
                ("i256", "Int256"),
                ("u128", "UInt128"),
                ("u256", "UInt256"),
                ("ip4", "IPv4"),
                ("ip6", "IPv6"),
                ("fs", "FixedString(2)"),
                ("lc", "LowCardinality(String)"),
                ("e8", "Enum8('on' = 1, 'off' = 2)"),
                ("e16", "Enum16('up' = 1000, 'down' = 2000)"),
            ]
            .into_iter()
            .map(|(name, ty)| {
                coordinator_fileformat::input::InputColumn::new(
                    name,
                    coordinator::DataType::from_name(ty).unwrap(),
                )
            })
            .collect::<Vec<_>>();
            let decoded = coordinator_arrow::ParquetReader::new(
                std::io::Cursor::new(output.stdout.clone()),
                Some(schema),
                None,
                1,
            )
            .unwrap()
            .map(|batch| batch.map(|batch| batch.rows))
            .collect::<coordinator_types::Result<Vec<_>>>()
            .unwrap();
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![vec![
                    Value::from_i128(-128),
                    Value::Int256(Box::new(coordinator_types::I256::from_i64(-256))),
                    Value::from_u128(128),
                    Value::UInt256(Box::new(coordinator_types::U256::from_u64(256))),
                    Value::UInt64(2_130_706_433),
                    Value::from_u128(1),
                    Value::string("xy"),
                    Value::string("low"),
                    Value::Int64(1),
                    Value::Int64(2_000),
                ]],
            );
        }
    }

    assert!(
        server
            .client(
                "CREATE TABLE parquet_cli(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
            )
            .status
            .success()
    );
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO parquet_cli FORMAT parquet",
            "--tcp",
            &native(addr),
        ],
        include_bytes!("../../coordinator/tests/golden/formats/simple.parquet"),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM parquet_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\tNULL\n"
    );
}

#[cfg(unix)]
#[test]
fn arrow_output_is_rejected_on_a_terminal_before_rendering() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for format in ["arrow_stream", "arrow_file", "parquet"] {
        terminal.type_keys(&format!("SELECT 1 AS id FORMAT {format}\r"));
        terminal.expect(&format!(
            "Format {format} cannot be written to a terminal; redirect stdout to a file or pipe"
        ));
        terminal.expect("default> ");
    }
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn seekable_arrow_stdout_does_not_need_a_temporary_file() {
    let server = Server::new();
    let directory = temp_directory();
    let output_path = directory.join("direct.arrow");
    let output = std::fs::File::create(&output_path).unwrap();
    let result = Command::new(BINARY)
        .args([
            "--query",
            "SELECT to_int32(1) AS id, 'one' AS name",
            "--format",
            "arrow_file",
            "--tcp",
            &native(&server.address),
        ])
        .env("TMPDIR", directory.join("missing"))
        .stdout(Stdio::from(output))
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(result.stderr.is_empty(), "{result:?}");
    let mut reader = coordinator_arrow::FileReader::new(
        std::io::Cursor::new(std::fs::read(&output_path).unwrap()),
        None,
        None,
        1,
    )
    .unwrap();
    let batch = reader.next_batch().unwrap().unwrap();
    assert_eq!(
        batch.rows,
        vec![vec![Value::Int64(1), Value::string("one")]]
    );
    assert!(reader.next_batch().unwrap().is_none());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn http_persistent_pool_executes_parallel_requests_without_cross_request_state() {
    let server = Server::new();
    let http_address = server.http_address.clone();
    std::thread::scope(|scope| {
        for worker in 0..8u64 {
            let http_address = http_address.clone();
            scope.spawn(move || {
                for _ in 0..5 {
                    let sql = format!("SELECT {worker} + number FROM numbers(5) ORDER BY number");
                    let response = http_with_body(&http_address, "POST", "/", None, sql.as_bytes());
                    assert_eq!(response.status, 200, "{sql}");
                    let expected = (worker..worker + 5)
                        .map(|value| format!("{value}\n"))
                        .collect::<String>();
                    assert_eq!(response.text(), expected, "{sql}");
                }
            });
        }
    });

    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(
        post("CREATE TEMPORARY TABLE pooled_scratch(x UInt64)").status,
        200
    );
    assert_eq!(post("SELECT * FROM pooled_scratch").status, 400);
    assert_eq!(post("USE analytics").status, 400);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
}

#[test]
fn init_writes_embedded_templates_and_respects_force_and_path() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let expected_config = include_str!("../templates/config.xml");

    let output = Command::new(BINARY)
        .arg("init")
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "Wrote config.xml\n"
    );
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        expected_config
    );

    // Re-running without --force fails with INVALID_ARGUMENT and keeps custom edits intact.
    std::fs::write(directory.join("config.xml"), "<coordinator/>").unwrap();
    let failed = Command::new(BINARY)
        .arg("init")
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(!failed.status.success(), "{failed:?}");
    let stderr = String::from_utf8(failed.stderr).unwrap();
    assert!(
        stderr.starts_with("CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: "),
        "{stderr}"
    );
    assert!(stderr.contains("config.xml already exists"), "{stderr}");
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        "<coordinator/>"
    );

    // --force overwrites existing templates.
    let forced = Command::new(BINARY)
        .args(["init", "--force"])
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(forced.status.success(), "{forced:?}");
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        expected_config
    );

    // --path creates missing directories and writes config.xml there.
    let nested = directory.join("deploy").join("etc");
    let targeted = Command::new(BINARY)
        .args(["init", "--path"])
        .arg(&nested)
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(targeted.status.success(), "{targeted:?}");
    let expected_stdout = format!("Wrote {}\n", nested.join("config.xml").display());
    assert_eq!(String::from_utf8(targeted.stdout).unwrap(), expected_stdout);
    assert_eq!(
        std::fs::read_to_string(nested.join("config.xml")).unwrap(),
        expected_config
    );
}

#[test]
fn serve_without_config_logs_init_hint_and_omits_it_once_config_exists() {
    let executable_directory = temp_directory();
    let working_directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![executable_directory.clone(), working_directory.clone()],
    };
    let binary = executable_directory.join("coordinatordb");
    copy_binary(&binary);
    let database = working_directory.join("data");

    // No config.xml in working_directory or executable_directory: server starts on defaults
    // and emits a single startup hint pointing to `coordinatordb init`.
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
    ];
    let expected_hint = "No config.xml found; using built-in defaults. Run 'coordinatordb init' to generate config.xml.";
    if let Ok(probe) = TcpListener::bind("127.0.0.1:24702") {
        drop(probe);
        let spawned = spawn_server(&binary, &args, &working_directory);
        cleanup.child = Some(spawned.child);
        let hints: Vec<_> = spawned
            .startup
            .iter()
            .filter(|record| record.message == expected_hint)
            .collect();
        assert_eq!(hints.len(), 1, "{:#?}", spawned.startup);
        assert_eq!(
            (hints[0].level.as_str(), hints[0].source.as_str()),
            ("Information", "Application")
        );
        let output = run_client(&binary, &spawned.address, "SELECT 1;\n");
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), "1\n");

        let mut child = cleanup.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    } else {
        // Default HTTP port 24702 is already occupied on this host; the hint is still logged
        // before binding fails.
        let output = Command::new(&binary)
            .arg("serve")
            .args(args)
            .current_dir(&working_directory)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let records: Vec<_> = stderr.lines().filter_map(parse_record).collect();
        let hints: Vec<_> = records
            .iter()
            .filter(|record| record.message == expected_hint)
            .collect();
        assert_eq!(hints.len(), 1, "{stderr}");
        assert_eq!(
            (hints[0].level.as_str(), hints[0].source.as_str()),
            ("Information", "Application")
        );
    }

    // Generate starter files with `init`, switch HTTP to an ephemeral port, and verify
    // `serve` picks up `config.xml` without logging the missing-config hint.
    let init_output = Command::new(&binary)
        .arg("init")
        .current_dir(&working_directory)
        .output()
        .unwrap();
    assert!(init_output.status.success(), "{init_output:?}");
    let config_path = working_directory.join("config.xml");
    let generated = std::fs::read_to_string(&config_path).unwrap();
    std::fs::write(
        &config_path,
        generated.replace("<port>24702</port>", "<port>0</port>"),
    )
    .unwrap();

    let spawned_with_config = spawn_server(&binary, &args, &working_directory);
    cleanup.child = Some(spawned_with_config.child);
    assert!(
        spawned_with_config
            .startup
            .iter()
            .all(|record| !record.message.contains("No config.xml found")),
        "{:#?}",
        spawned_with_config.startup
    );
    assert!(
        spawned_with_config.startup.iter().any(|record| {
            record.level == "Information"
                && record.message.starts_with("Config file: ")
                && record.message.ends_with("config.xml")
        }),
        "{:#?}",
        spawned_with_config.startup
    );
    assert!(
        working_directory
            .join("logs/coordinator-server.log")
            .is_file(),
        "generated config.xml log file was not created"
    );
}

#[test]
fn http_query_parameters_and_tcp_v16_prepared_statements() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };
    let created = post(
        "/",
        "CREATE TABLE items (id Int64, name String) ENGINE = MemoryStore",
    );
    assert_eq!((created.status, created.text()), (200, ""));

    // HTTP POST with `param_*` binds typed and untyped named parameters safely.
    let inserted = post(
        "/?param_id=10&param_name=alpha",
        "INSERT INTO items VALUES ({id:Int64}, :name)",
    );
    assert_eq!((inserted.status, inserted.text()), (200, ""));

    // HTTP GET with `param_*` binds typed parameters and returns TSV rows.
    let selected = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20id,name%20FROM%20items%20WHERE%20id=%7Bid:Int64%7D&param_id=10",
        None,
    );
    assert_eq!(selected.status, 200);
    assert_eq!(selected.text(), "10\talpha\n");

    // Stateless HTTP rejects PREPARE / EXECUTE / DEALLOCATE with UNSUPPORTED_FEATURE (1013).
    for sql in ["PREPARE q AS SELECT 1", "EXECUTE q", "DEALLOCATE q"] {
        let resp = post("/", sql);
        assert_eq!(resp.status, 400, "{sql}: {}", resp.text());
        assert!(
            resp.text().contains("code=1013 name=UNSUPPORTED_FEATURE"),
            "{sql}: {}",
            resp.text()
        );
    }

    // Native TCP v16: REQUEST_PREPARE (21), REQUEST_EXECUTE (22), REQUEST_DEALLOCATE (23),
    // and REQUEST_QUERY_PARAMS (20).
    let mut socket = server.socket();

    // REQUEST_PREPARE: [21] [name_len:u16] [name] [type_count:u16] [type_len:u16][type] [sql]
    let mut prep_body = Vec::new();
    let name = b"by_id";
    prep_body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    prep_body.extend_from_slice(name);
    prep_body.extend_from_slice(&1u16.to_be_bytes());
    let ty = b"Int64";
    prep_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    prep_body.extend_from_slice(ty);
    prep_body.extend_from_slice(b"SELECT name FROM items WHERE id = $1");
    let (status, body) = request(&mut socket, &[&[21], &prep_body]);
    assert_eq!(
        status,
        0,
        "prepare failed: {}",
        String::from_utf8_lossy(&body)
    );

    // REQUEST_EXECUTE: [22] [name_len:u16][name] [pos_count:u32][tag=1][ty_len:u16][ty][val_len:u32][i64_le] [named_count:u32=0]
    let mut exec_body = Vec::new();
    exec_body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    exec_body.extend_from_slice(name);
    exec_body.extend_from_slice(&1u32.to_be_bytes());
    exec_body.push(1); // typed RowBinary value
    exec_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    exec_body.extend_from_slice(ty);
    exec_body.extend_from_slice(&8u32.to_be_bytes());
    exec_body.extend_from_slice(&10i64.to_le_bytes());
    exec_body.extend_from_slice(&0u32.to_be_bytes());
    let (status, body) = request(&mut socket, &[&[22], &exec_body]);
    assert_eq!(
        status,
        0,
        "execute failed: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        body.windows(b"alpha".len()).any(|w| w == b"alpha"),
        "expected 'alpha' in RowBinary response: {body:?}"
    );

    // REQUEST_DEALLOCATE: [23] [flag=0] [name]
    let mut dealloc_body = vec![0u8];
    dealloc_body.extend_from_slice(name);
    let (status, body) = request(&mut socket, &[&[23], &dealloc_body]);
    assert_eq!(
        status,
        0,
        "deallocate failed: {}",
        String::from_utf8_lossy(&body)
    );

    // Executing after DEALLOCATE fails with UNKNOWN_PREPARED_STATEMENT (1115).
    let (status, body) = request(&mut socket, &[&[22], &exec_body]);
    assert_eq!(status, 1);
    let code = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(code, 1115);

    // REQUEST_QUERY_PARAMS: [20] [settings_count:u16=0] [pos_count=1][10i64] [named_count=0] [sql_len:u32][sql]
    let mut qp_body = Vec::new();
    qp_body.extend_from_slice(&0u16.to_be_bytes()); // 0 settings
    qp_body.extend_from_slice(&1u32.to_be_bytes()); // 1 positional
    qp_body.push(1);
    qp_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    qp_body.extend_from_slice(ty);
    qp_body.extend_from_slice(&8u32.to_be_bytes());
    qp_body.extend_from_slice(&10i64.to_le_bytes());
    qp_body.extend_from_slice(&0u32.to_be_bytes()); // 0 named
    let sql = b"SELECT name FROM items WHERE id = ?";
    qp_body.extend_from_slice(&(sql.len() as u32).to_be_bytes());
    qp_body.extend_from_slice(sql);
    let (status, body) = request(&mut socket, &[&[20], &qp_body]);
    assert_eq!(
        status,
        0,
        "query_params failed: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(body.windows(b"alpha".len()).any(|w| w == b"alpha"));
}

#[cfg(unix)]
struct DaemonCleanup {
    dir: PathBuf,
    data_dir: PathBuf,
    config_path: PathBuf,
}

#[cfg(unix)]
impl Drop for DaemonCleanup {
    fn drop(&mut self) {
        let _ = Command::new(BINARY)
            .args(["stop", "--force", "--path"])
            .arg(&self.data_dir)
            .arg("--config")
            .arg(&self.config_path)
            .output();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(unix)]
fn extract_labeled_field<'a>(stdout: &'a str, label: &str) -> &'a str {
    stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix(label))
        .map(str::trim)
        .unwrap_or_else(|| panic!("missing `{label}` in output:\n{stdout}"))
}

#[cfg(unix)]
#[test]
fn daemon_start_status_query_stop_and_restart() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>true</enabled><host>127.0.0.1</host><port>0</port></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    // Before start, status and stop report not running with exit code 1.
    let status_before = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!status_before.status.success());
    assert!(
        String::from_utf8_lossy(&status_before.stdout).contains("is not running"),
        "stdout: {}",
        String::from_utf8_lossy(&status_before.stdout)
    );

    let stop_before = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stop_before.status.success());
    assert!(
        String::from_utf8_lossy(&stop_before.stdout).contains("is not running"),
        "stdout: {}",
        String::from_utf8_lossy(&stop_before.stdout)
    );

    // Start in background on ephemeral TCP and HTTP ports.
    let started = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "start failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&started.stdout),
        String::from_utf8_lossy(&started.stderr)
    );
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(start_out.contains("Started CoordinatorDB (pid "));
    let tcp_addr = extract_labeled_field(&start_out, "Native TCP:").to_owned();
    let http_url = extract_labeled_field(&start_out, "HTTP:").to_owned();
    let log_path = PathBuf::from(extract_labeled_field(&start_out, "Log file:"));
    assert!(http_url.starts_with("http://127.0.0.1:"));
    assert!(log_path.exists());

    // `status` reports running with matching endpoints.
    let running = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(running.status.success());
    let status_out = String::from_utf8_lossy(&running.stdout);
    assert!(status_out.contains("CoordinatorDB is running (pid "));
    assert_eq!(extract_labeled_field(&status_out, "Native TCP:"), tcp_addr);
    assert_eq!(extract_labeled_field(&status_out, "HTTP:"), http_url);

    // Second `start` on the same data directory is refused with DATABASE_IN_USE.
    let duplicate = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(
        String::from_utf8_lossy(&duplicate.stderr).contains("code=3002 name=DATABASE_IN_USE"),
        "stderr: {}",
        String::from_utf8_lossy(&duplicate.stderr)
    );

    // Execute real SQL against the detached background server.
    let uri = format!("coordinatordb://default@{tcp_addr}/default");
    let query = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &uri,
            "--query",
            "CREATE TABLE bg_items (id UInt64, label String) ORDER BY id; INSERT INTO bg_items VALUES (1, 'alive'), (2, 'durable'); SELECT count() FROM bg_items;",
        ])
        .output()
        .unwrap();
    assert!(
        query.status.success(),
        "query failed: {}",
        String::from_utf8_lossy(&query.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&query.stdout).trim(), "2");

    // Graceful `stop` sends SIGTERM, flushes storage, and removes coordinatordb.pid.
    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        stopped.status.success(),
        "stop failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&stopped.stdout),
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(String::from_utf8_lossy(&stopped.stdout).contains("Stopped CoordinatorDB (pid "));
    assert!(!data_dir.join("coordinatordb.pid").exists());

    let log_text = std::fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("Received SIGTERM; shutting down."));
    assert!(log_text.contains("Shutdown complete."));

    // Restart immediately on the same data directory and confirm data persisted.
    let restarted = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        restarted.status.success(),
        "restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    let restart_out = String::from_utf8_lossy(&restarted.stdout);
    let restart_tcp = extract_labeled_field(&restart_out, "Native TCP:");
    let check = Command::new(BINARY)
        .args([
            "--tcp",
            &format!("coordinatordb://default@{restart_tcp}/default"),
            "--query",
            "SELECT label FROM bg_items ORDER BY id",
        ])
        .output()
        .unwrap();
    assert!(check.status.success());
    assert_eq!(
        String::from_utf8_lossy(&check.stdout).trim(),
        "alive\ndurable"
    );

    let final_stop = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(final_stop.status.success());
}

#[cfg(unix)]
#[test]
fn daemon_stop_force_terminates_server_and_cleans_pid_file() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(started.status.success());

    let forced = Command::new(BINARY)
        .args(["stop", "--force", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        forced.status.success(),
        "force stop failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&forced.stdout),
        String::from_utf8_lossy(&forced.stderr)
    );
    assert!(String::from_utf8_lossy(&forced.stdout).contains("Force-stopped CoordinatorDB (pid "));
    assert!(!data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());

    let status_after = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!status_after.status.success());

    // A fresh start recovers cleanly after SIGKILL.
    let restarted = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        restarted.status.success(),
        "restart after force stop failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
}

#[cfg(unix)]
#[test]
fn daemon_start_forwards_startup_errors_and_handles_stale_pid_files() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    // Occupy a port so the background server cannot bind native TCP.
    let blocker = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied = blocker.local_addr().unwrap();

    let failed = Command::new(BINARY)
        .args(["start", "--addr", &occupied.to_string(), "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("code=3000 name=IO_ERROR"),
        "stderr: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
    drop(blocker);

    // Plant an unlocked stale PID file and verify `status` and `stop` handle it safely.
    std::fs::create_dir_all(&data_dir).unwrap();
    let pid_path = data_dir.join("coordinatordb.pid");
    std::fs::write(
        &pid_path,
        format!(
            "{{\"pid\":999999,\"data_dir\":\"{}\",\"native_addr\":\"127.0.0.1:24700\",\"playground\":false}}\n",
            data_dir.display()
        ),
    )
    .unwrap();

    let stale_status = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stale_status.status.success());
    assert!(String::from_utf8_lossy(&stale_status.stdout).contains("stale PID file"));

    let stale_stop = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stale_stop.status.success());
    assert!(String::from_utf8_lossy(&stale_stop.stdout).contains("removed stale PID file"));
    assert!(!pid_path.exists());
}

#[cfg(unix)]
fn extract_running_pid(stdout: &str) -> Option<u32> {
    let first = stdout.lines().next()?;
    let rest = first
        .strip_prefix("CoordinatorDB is running (pid ")
        .or_else(|| first.strip_prefix("Started CoordinatorDB (pid "))?;
    rest.strip_suffix(')')?.parse::<u32>().ok()
}

#[cfg(unix)]
fn wait_for_restarted_pid(
    data_dir: &Path,
    config_path: &Path,
    previous_pid: u32,
    expected_restarts: &str,
    timeout: Duration,
) -> (u32, String, String) {
    let deadline = Instant::now() + timeout;
    loop {
        let output = Command::new(BINARY)
            .args(["status", "--path"])
            .arg(data_dir)
            .arg("--config")
            .arg(config_path)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        if output.status.success()
            && let Some(pid) = extract_running_pid(&stdout)
            && pid != previous_pid
            && stdout.contains(expected_restarts)
        {
            let tcp = extract_labeled_field(&stdout, "Native TCP:").to_owned();
            return (pid, tcp, stdout);
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for supervisor recovery past pid {previous_pid}; last status:\n{stdout}"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(unix)]
#[test]
fn daemon_watchdog_recovers_from_crash_and_hang() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args([
            "start",
            "--addr",
            "127.0.0.1:0",
            "--watchdog-interval",
            "1",
            "--watchdog-failures",
            "2",
            "--path",
        ])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "start failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&started.stdout),
        String::from_utf8_lossy(&started.stderr)
    );
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(start_out.contains("Supervisor: pid "));
    let pid1 = extract_running_pid(&start_out).expect("initial server pid");
    let tcp1 = extract_labeled_field(&start_out, "Native TCP:").to_owned();

    // Persist a row before simulating failures.
    let write = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp1}/default"),
            "--query",
            "CREATE TABLE watchdog_items (id UInt64, tag String) ORDER BY id; INSERT INTO watchdog_items VALUES (1, 'resilient');",
        ])
        .output()
        .unwrap();
    assert!(
        write.status.success(),
        "write failed: {}",
        String::from_utf8_lossy(&write.stderr)
    );

    // 1. Simulate a sudden crash with SIGKILL directly on the server process.
    let kill_crash = Command::new("kill")
        .args(["-KILL", &pid1.to_string()])
        .status()
        .unwrap();
    assert!(kill_crash.success());

    let (pid2, tcp2, status2) = wait_for_restarted_pid(
        &data_dir,
        &config_path,
        pid1,
        "restarts: 1",
        Duration::from_secs(20),
    );
    assert!(status2.contains("signal 9"), "status2:\n{status2}");
    let read_after_crash = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp2}/default"),
            "--query",
            "SELECT tag FROM watchdog_items",
        ])
        .output()
        .unwrap();
    assert!(read_after_crash.status.success());
    assert_eq!(
        String::from_utf8_lossy(&read_after_crash.stdout).trim(),
        "resilient"
    );

    // 2. Simulate a hung/frozen server process with SIGSTOP.
    let freeze = Command::new("kill")
        .args(["-STOP", &pid2.to_string()])
        .status()
        .unwrap();
    assert!(freeze.success());

    let (_pid3, tcp3, status3) = wait_for_restarted_pid(
        &data_dir,
        &config_path,
        pid2,
        "restarts: 2",
        Duration::from_secs(25),
    );
    assert!(status3.contains("missed heartbeat"), "status3:\n{status3}");
    let read_after_hang = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp3}/default"),
            "--query",
            "SELECT tag FROM watchdog_items",
        ])
        .output()
        .unwrap();
    assert!(read_after_hang.status.success());
    assert_eq!(
        String::from_utf8_lossy(&read_after_hang.stdout).trim(),
        "resilient"
    );

    // 3. Clean stop shuts down both the server and supervisor and removes both PID files.
    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(stopped.status.success());
    assert!(!data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());
}

#[cfg(unix)]
#[test]
fn daemon_no_watchdog_runs_without_supervisor() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args(["start", "--no-watchdog", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(started.status.success());
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(!start_out.contains("Supervisor:"));
    assert!(data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());

    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(stopped.status.success());
    assert!(!data_dir.join("coordinatordb.pid").exists());
}

#[test]
fn server_introspection_functions_work_over_http_and_native_tcp() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );
    let alice = Some("Basic YWxpY2U6c2VjcmV0");
    let bob = Some("Basic Ym9iOnNlY3JldA==");
    let create_bob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE USER bob WITH PASSWORD 'secret' ADMIN",
    );
    assert_eq!(create_bob.status, 200, "{create_bob:?}");

    let response = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT version(), current_user(), host_name()",
    );
    assert_eq!(response.status, 200, "{response:?}");
    let expected_host = coordinator::hostname();
    assert_eq!(
        response.text(),
        format!("{}\talice\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    let bob_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT CURRENT_USER(), VERSION(), HOST_NAME()",
    );
    assert_eq!(bob_resp.status, 200, "{bob_resp:?}");
    assert_eq!(
        bob_resp.text(),
        format!("bob\t{}\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    let up1: u64 = http_with_body(&server.http_address, "POST", "/", alice, b"SELECT uptime()")
        .text()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let up2: u64 = http_with_body(&server.http_address, "POST", "/", bob, b"SELECT uptime()")
        .text()
        .trim()
        .parse()
        .unwrap();
    assert!(
        up2 > up1,
        "expected shared server uptime to advance: before={up1}, after={up2}"
    );

    let tcp = Command::new(BINARY)
        .args([
            &format!("coordinatordb://alice:secret@{}/default", server.address),
            "--format",
            "tsv",
            "--query",
            "SELECT version(), current_user(), host_name()",
        ])
        .output()
        .unwrap();
    assert!(
        tcp.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&tcp.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&tcp.stdout),
        format!("{}\talice\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    // Database aliases + connection_id() matching system.client_connections over HTTP.
    let create_db = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE DATABASE analytics",
    );
    assert_eq!(create_db.status, 200, "{create_db:?}");
    let db_resp = http_with_body(
        &server.http_address,
        "POST",
        "/?database=analytics",
        alice,
        b"SELECT current_database(), CURRENT_DATABASE(), current_schema(), database()",
    );
    assert_eq!(db_resp.status, 200, "{db_resp:?}");
    assert_eq!(
        db_resp.text(),
        "analytics\tanalytics\tanalytics\tanalytics\n"
    );

    let http_cid = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT count() FROM system.client_connections WHERE connection_id = connection_id()",
    );
    assert_eq!(http_cid.status, 200, "{http_cid:?}");
    assert_eq!(http_cid.text(), "1\n");

    // Native TCP: connection_id() stays identical across queries on one session and matches system.client_connections.
    let tcp_cid = Command::new(BINARY)
        .args([
            &format!("coordinatordb://alice:secret@{}/analytics", server.address),
            "--format",
            "tsv",
            "--query",
            "SELECT connection_id(), current_schema(), database(), (SELECT count() FROM system.client_connections WHERE connection_id = connection_id())",
            "--query",
            "SELECT connection_id()",
        ])
        .output()
        .unwrap();
    assert!(
        tcp_cid.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&tcp_cid.stderr)
    );
    let tcp_out = String::from_utf8_lossy(&tcp_cid.stdout);
    let lines: Vec<&str> = tcp_out.lines().collect();
    assert_eq!(lines.len(), 2, "unexpected tcp output: {tcp_out}");
    let first_cols: Vec<&str> = lines[0].split('\t').collect();
    assert_eq!(first_cols.len(), 4);
    assert_eq!(first_cols[1], "analytics");
    assert_eq!(first_cols[2], "analytics");
    assert_eq!(first_cols[3], "1");
    assert_eq!(first_cols[0], lines[1]);

    // UPDATE and ALTER TABLE ... UPDATE preserve authenticated current_user() and connection_id().
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"CREATE TABLE audit_introspection (id UInt64, u String, cid UUID) ORDER BY id",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"INSERT INTO audit_introspection VALUES (1, 'init', to_uuid('00000000-0000-0000-0000-000000000000')), (2, 'init', to_uuid('00000000-0000-0000-0000-000000000000'))",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"ALTER TABLE audit_introspection UPDATE u = current_user(), cid = connection_id() WHERE id = 1",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            bob,
            b"UPDATE audit_introspection SET u = current_user(), cid = connection_id() WHERE id = 2",
        )
        .status,
        200
    );
    let updated = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT id, u, cid != to_uuid('00000000-0000-0000-0000-000000000000') FROM audit_introspection ORDER BY id",
    );
    assert_eq!(updated.status, 200, "{updated:?}");
    assert_eq!(updated.text(), "1\talice\t1\n2\tbob\t1\n");
}

#[test]
fn http_session_transactions_commit_rollback_and_snapshot_isolation() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };

    assert_eq!(
        post(
            "/",
            "CREATE TABLE ledger (id UInt64, amount Int64) ORDER BY id"
        )
        .status,
        200
    );
    assert_eq!(post("/", "INSERT INTO ledger VALUES (1, 100)").status, 200);

    // Begin transaction on session s1.
    let begin = post("/?session_id=s1&session_timeout=60", "BEGIN");
    assert_eq!(begin.status, 200, "{begin:?}");
    assert_eq!(
        begin
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    // Insert inside s1: visible inside s1, invisible to stateless readers and s2.
    let ins = post(
        "/?session_id=s1&session_check=1",
        "INSERT INTO ledger VALUES (2, 200)",
    );
    assert_eq!(ins.status, 200, "{ins:?}");
    assert_eq!(
        ins.headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    let s1_read = post(
        "/?session_id=s1&session_check=1",
        "SELECT count(), sum(amount) FROM ledger",
    );
    assert_eq!(s1_read.status, 200);
    assert_eq!(s1_read.text(), "2\t300\n");

    let outside_read = post("/", "SELECT count(), sum(amount) FROM ledger");
    assert_eq!(outside_read.status, 200);
    assert_eq!(outside_read.text(), "1\t100\n");

    // Rollback discards s1's uncommitted row.
    let rb = post("/?session_id=s1&session_check=1", "ROLLBACK");
    assert_eq!(rb.status, 200, "{rb:?}");
    assert_eq!(
        rb.headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        post("/", "SELECT count(), sum(amount) FROM ledger").text(),
        "1\t100\n"
    );

    // Second transaction on the same session: DDL + DML committed atomically.
    assert_eq!(post("/?session_id=s1&session_check=1", "BEGIN").status, 200);
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "CREATE TABLE tx_ddl (k UInt64) ORDER BY k"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "INSERT INTO tx_ddl VALUES (42)"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "INSERT INTO ledger VALUES (3, 300)"
        )
        .status,
        200
    );
    let commit = post("/?session_id=s1&session_check=1", "COMMIT");
    assert_eq!(commit.status, 200, "{commit:?}");
    assert_eq!(
        commit
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("0")
    );

    assert_eq!(post("/", "SELECT k FROM tx_ddl").text(), "42\n");
    assert_eq!(
        post("/", "SELECT count(), sum(amount) FROM ledger").text(),
        "2\t400\n"
    );

    // Close session explicitly.
    let close = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=s1&session_close=1",
        None,
        b"",
    );
    assert_eq!(close.status, 200, "{close:?}");

    // session_check=1 must fail after explicit close rather than recreating a session.
    let after_close = post("/?session_id=s1&session_check=1", "SELECT 1");
    assert_eq!(after_close.status, 400);
    assert!(after_close.text().contains("INVALID_TRANSACTION_STATE"));
}

#[test]
fn http_session_savepoints_aborted_recovery_and_read_only() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };
    assert_eq!(
        post(
            "/",
            "CREATE TABLE items (id UInt64, name String) ORDER BY id"
        )
        .status,
        200
    );

    assert_eq!(post("/?session_id=sp1", "BEGIN").status, 200);
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (1, 'keep')"
        )
        .status,
        200
    );
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "SAVEPOINT before_bad").status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (2, 'discard')"
        )
        .status,
        200
    );

    // Failing statement aborts transaction; header still reports in_transaction=1.
    let failed = post(
        "/?session_id=sp1&session_check=1",
        "SELECT * FROM no_such_table",
    );
    assert_eq!(failed.status, 400);
    assert_eq!(
        failed
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    // Commands are rejected while aborted until ROLLBACK TO SAVEPOINT.
    let blocked = post("/?session_id=sp1&session_check=1", "SELECT 1");
    assert_eq!(blocked.status, 400);
    assert!(blocked.text().contains("INVALID_TRANSACTION_STATE"));

    // Recover via ROLLBACK TO SAVEPOINT, release savepoint, insert, and commit.
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "ROLLBACK TO SAVEPOINT before_bad"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "RELEASE SAVEPOINT before_bad"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (3, 'after')"
        )
        .status,
        200
    );
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "COMMIT").status,
        200
    );
    assert_eq!(
        post("/", "SELECT id, name FROM items ORDER BY id").text(),
        "1\tkeep\n3\tafter\n"
    );

    // READ ONLY transaction blocks writes with 403 READ_ONLY.
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "BEGIN READ ONLY").status,
        200
    );
    let ro_write = post(
        "/?session_id=sp1&session_check=1",
        "INSERT INTO items VALUES (4, 'nope')",
    );
    assert_eq!(ro_write.status, 403);
    assert!(ro_write.text().contains("READ_ONLY"));
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "ROLLBACK").status,
        200
    );
}

#[test]
fn http_session_close_expiry_ownership_and_state_persistence() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port><sessions><default_timeout>10</default_timeout><max_timeout>60</max_timeout><max_sessions>16</max_sessions></sessions></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );
    let alice = Some("Basic YWxpY2U6c2VjcmV0");
    let bob = Some("Basic Ym9iOnNlY3JldA==");
    let create_bob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE USER bob WITH PASSWORD 'secret' ADMIN",
    );
    assert_eq!(create_bob.status, 200, "{create_bob:?}");

    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"CREATE DATABASE sdb"
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"CREATE TABLE t (id UInt64) ORDER BY id",
        )
        .status,
        200
    );

    // State persistence: temp table, USE, and PREPARE/EXECUTE survive across requests in one session.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1",
            alice,
            b"USE sdb",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"CREATE TEMPORARY TABLE scratch (x UInt64)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"INSERT INTO scratch VALUES (77)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"SELECT current_database(), x FROM scratch",
        )
        .text(),
        "sdb\t77\n"
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"PREPARE p1 (Int64) AS SELECT $1 + 1",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"EXECUTE p1(41)",
        )
        .text(),
        "42\n"
    );

    // Ownership enforcement: bob cannot touch or close alice's session.
    let hijack = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=alice_s1&session_check=1",
        bob,
        b"SELECT 1",
    );
    assert_eq!(hijack.status, 403);
    assert!(hijack.text().contains("ACCESS_DENIED"));

    let hijack_close = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=alice_s1&session_close=1",
        bob,
        b"",
    );
    assert_eq!(hijack_close.status, 403);
    assert!(hijack_close.text().contains("ACCESS_DENIED"));

    // Closing a session with an uncommitted transaction rolls it back immediately.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"BEGIN",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"INSERT INTO t VALUES (10)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_close=1",
            alice,
            b"",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"SELECT count() FROM t",
        )
        .text(),
        "0\n"
    );

    // Session timeout expiry rolls back uncommitted writes and fails session_check=1.
    // Use a 3s timeout so the follow-up INSERT cannot race expiry under loaded CI runners.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb&session_id=short_lived&session_timeout=3",
            alice,
            b"BEGIN",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=short_lived&session_check=1",
            alice,
            b"INSERT INTO t VALUES (20)",
        )
        .status,
        200
    );
    std::thread::sleep(std::time::Duration::from_millis(3300));
    let expired = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=short_lived&session_check=1",
        alice,
        b"COMMIT",
    );
    assert_eq!(expired.status, 400);
    assert!(expired.text().contains("INVALID_TRANSACTION_STATE"));
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"SELECT count() FROM t",
        )
        .text(),
        "0\n"
    );
}

#[test]
fn chart_piped_cli_renders_svg_by_default_and_supports_text_and_heatmap_settings() {
    let server = Server::new();
    let base_query = "SELECT number AS x, number * 10 AS y FROM numbers(5)";

    // Piped stdout with default chart_render = 'auto' emits standalone SVG.
    for output in [
        server.client(&format!("{base_query} FORMAT chart\n")),
        server.client(&format!("{base_query} FORMAT cHaRt\n")),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                base_query,
                "--format",
                "chart",
                "--tcp",
                &native(&server.address),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                base_query,
                "--output-format",
                "chart",
                "--tcp",
                &native(&server.address),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        let svg = String::from_utf8(output.stdout).expect("chart SVG is valid UTF-8");
        assert!(
            svg.starts_with("<svg xmlns=\"http://www.w3.org/2000/svg\""),
            "{svg}"
        );
        assert!(svg.trim_end().ends_with("</svg>"), "{svg}");
    }

    // Explicit text mode with color off, fixed dimensions, and heading.
    let text_out = server.client(
        "SELECT number AS x, number * 10 AS y FROM numbers(5) \
         SETTINGS chart_render = 'text', chart_color = 'off', \
         chart_text_cols = 60, chart_text_rows = 12, chart_heading = 'Demo' FORMAT chart\n",
    );
    assert!(text_out.status.success(), "{text_out:?}");
    assert!(text_out.stderr.is_empty(), "{text_out:?}");
    let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
    assert!(!text.starts_with("<svg"), "{text}");
    assert!(!text.is_empty(), "expected non-empty text chart");
    assert!(text.contains("Demo"), "missing heading in:\n{text}");
    assert!(!text.contains("\x1b["), "unexpected ANSI escape:\n{text}");

    // End-to-end heatmap with explicit X, Y, value columns, bins, SVG dimensions, and row limit.
    let heatmap_out = server.client(
        "SELECT number AS x, number % 5 AS y, number + 1 AS v FROM numbers(25) \
         SETTINGS chart_kind = 'heatmap', chart_x_column = 'x', chart_y_columns = 'y', \
         chart_value_columns = 'v', chart_bins = 20, chart_svg_width = 600, \
         chart_svg_height = 300, max_chart_rows = 100 FORMAT chart\n",
    );
    assert!(heatmap_out.status.success(), "{heatmap_out:?}");
    assert!(heatmap_out.stderr.is_empty(), "{heatmap_out:?}");
    let heatmap_svg = String::from_utf8(heatmap_out.stdout).expect("heatmap SVG is valid UTF-8");
    assert!(heatmap_svg.starts_with("<svg "), "{heatmap_svg}");
    assert!(
        heatmap_svg.contains("width=\"600\"") && heatmap_svg.contains("height=\"300\""),
        "{heatmap_svg}"
    );
    assert!(heatmap_svg.trim_end().ends_with("</svg>"), "{heatmap_svg}");
}

#[test]
fn chart_http_sets_svg_and_text_content_types() {
    let server = Server::new();

    // Default chart_render = 'auto' returns image/svg+xml and an SVG body.
    let svg_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) FORMAT chart",
    );
    assert_eq!(svg_resp.status, 200);
    assert_eq!(
        svg_resp.headers.get("content-type").map(String::as_str),
        Some("image/svg+xml; charset=UTF-8")
    );
    let svg_body = svg_resp.text();
    assert!(svg_body.starts_with("<svg "), "{svg_body}");
    assert!(svg_body.trim_end().ends_with("</svg>"), "{svg_body}");

    // SQL SETTINGS chart_render = 'text' switches Content-Type to text/plain and returns text.
    let text_sql_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) SETTINGS chart_render = 'text', chart_color = 'off', chart_heading = 'HTTP Text' FORMAT chart",
    );
    assert_eq!(text_sql_resp.status, 200);
    assert_eq!(
        text_sql_resp
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("text/plain; charset=UTF-8")
    );
    let text_sql_body = text_sql_resp.text();
    assert!(!text_sql_body.starts_with("<svg"), "{text_sql_body}");
    assert!(!text_sql_body.is_empty(), "{text_sql_body}");
    assert!(text_sql_body.contains("HTTP Text"), "{text_sql_body}");
    assert!(!text_sql_body.contains("\x1b["), "{text_sql_body}");

    // URL query parameter ?chart_render=text also selects text/plain and renders text.
    let text_param_resp = http_with_body(
        &server.http_address,
        "POST",
        "/?chart_render=text&chart_color=off",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) FORMAT chart",
    );
    assert_eq!(text_param_resp.status, 200);
    assert_eq!(
        text_param_resp
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("text/plain; charset=UTF-8")
    );
    let text_param_body = text_param_resp.text();
    assert!(!text_param_body.starts_with("<svg"), "{text_param_body}");
    assert!(!text_param_body.is_empty(), "{text_param_body}");
    assert!(!text_param_body.contains("\x1b["), "{text_param_body}");
}

#[test]
fn chart_cli_flags_configure_rendering_and_enforce_row_limit() {
    let server = Server::new();
    let addr = native(&server.address);

    // CLI flags for text chart rendering.
    let text_out = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number * 2 AS y FROM numbers(5)",
            "--format",
            "chart",
            "--chart_kind",
            "line",
            "--chart_render",
            "text",
            "--chart_color",
            "off",
            "--chart_text_cols",
            "60",
            "--chart_text_rows",
            "12",
            "--chart_heading",
            "FlagChart",
            "--chart_x_column",
            "x",
            "--chart_y_columns",
            "y",
            "--max_chart_rows",
            "100",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(text_out.status.success(), "{text_out:?}");
    assert!(text_out.stderr.is_empty(), "{text_out:?}");
    let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
    assert!(!text.starts_with("<svg"), "{text}");
    assert!(!text.is_empty(), "{text}");
    assert!(text.contains("FlagChart"), "{text}");
    assert!(!text.contains("\x1b["), "{text}");

    // CLI flags for heatmap SVG rendering.
    let heatmap_out = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number % 4 AS y, number + 1 AS v FROM numbers(12)",
            "--format",
            "chart",
            "--chart_kind",
            "heatmap",
            "--chart_render",
            "svg",
            "--chart_x_column",
            "x",
            "--chart_y_columns",
            "y",
            "--chart_value_columns",
            "v",
            "--chart_bins",
            "10",
            "--chart_svg_width",
            "500",
            "--chart_svg_height",
            "250",
            "--max_chart_rows",
            "100",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(heatmap_out.status.success(), "{heatmap_out:?}");
    assert!(heatmap_out.stderr.is_empty(), "{heatmap_out:?}");
    let svg = String::from_utf8(heatmap_out.stdout).expect("heatmap SVG is valid UTF-8");
    assert!(svg.starts_with("<svg "), "{svg}");
    assert!(
        svg.contains("width=\"500\"") && svg.contains("height=\"250\""),
        "{svg}"
    );

    // Exceeding --max_chart_rows reports SQL_LIMIT_EXCEEDED and exits non-zero.
    let limited = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number AS y FROM numbers(10)",
            "--format",
            "chart",
            "--max_chart_rows",
            "2",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(!limited.status.success(), "{limited:?}");
    let stderr = String::from_utf8_lossy(&limited.stderr);
    assert!(stderr.contains("SQL_LIMIT_EXCEEDED"), "{stderr}");
}

#[test]
fn chart_cli_supports_all_new_chart_kinds_in_svg_and_text() {
    let server = Server::new();
    let addr = native(&server.address);

    type FlagPair<'a> = (&'a str, &'a str);
    type ChartKindCase<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a str,
        &'a [FlagPair<'a>],
        &'a str,
        &'a str,
    );
    let cases: &[ChartKindCase<'_>] = &[
        (
            "area",
            "SELECT number AS x, number * 10 AS y FROM numbers(6)",
            "AreaDemo",
            "<polygon class=\"m0\"",
            &[],
            "AreaDemo",
            "\u{28FF}",
        ),
        (
            "stacked_bar",
            "SELECT * FROM (SELECT 'North' AS region, 60 AS web, 40 AS app UNION ALL SELECT 'South' AS region, 20 AS web, 30 AS app)",
            "StackedBarDemo",
            "<rect class=\"m1\"",
            &[],
            "North",
            "South",
        ),
        (
            "stacked_area",
            "SELECT number + 1 AS day, (number + 1) * 10 AS free, (number + 1) * 5 AS pro FROM numbers(4)",
            "StackedAreaDemo",
            "<polygon class=\"m1\"",
            &[],
            "free",
            "pro",
        ),
        (
            "step",
            "SELECT number AS t, (number % 3 + 1) * 10 AS rate FROM numbers(5)",
            "StepDemo",
            "<polyline class=\"m0\"",
            &[],
            "StepDemo",
            "─",
        ),
        (
            "histogram",
            "SELECT number + 1 AS ms FROM numbers(25)",
            "HistogramDemo",
            "<rect class=\"m0\"",
            &[("--chart_bins", "5")],
            "HistogramDemo",
            "count",
        ),
        (
            "boxplot",
            "SELECT CASE WHEN number < 5 THEN 'auth' ELSE 'api' END AS service, (number + 1) * 10 AS ms FROM numbers(10)",
            "BoxplotDemo",
            "box-median",
            &[],
            "auth",
            "api",
        ),
        (
            "candlestick",
            "SELECT * FROM (SELECT 1 AS day, 100 AS open, 130 AS high, 90 AS low, 120 AS close UNION ALL SELECT 2 AS day, 120 AS open, 125 AS high, 85 AS low, 95 AS close UNION ALL SELECT 3 AS day, 105 AS open, 115 AS high, 95 AS low, 105 AS close)",
            "CandleDemo",
            "candle-bull",
            &[],
            "CandleDemo",
            "│",
        ),
        (
            "bubble",
            "SELECT * FROM (SELECT 1 AS growth, 10 AS margin, 20 AS rev, 'core' AS segment UNION ALL SELECT 5 AS growth, 50 AS margin, 50 AS rev, 'core' AS segment UNION ALL SELECT 10 AS growth, 90 AS margin, 100 AS rev, 'edge' AS segment)",
            "BubbleDemo",
            "<circle class=\"m0\"",
            &[("--chart_value_columns", "rev")],
            "core",
            "edge",
        ),
        (
            "pie",
            "SELECT * FROM (SELECT 'Linux' AS os, 60 AS users UNION ALL SELECT 'macOS' AS os, 40 AS users)",
            "PieDemo",
            "<path class=\"m0\"",
            &[],
            "Linux",
            "60.0%",
        ),
        (
            "donut",
            "SELECT * FROM (SELECT 'Linux' AS os, 60 AS users UNION ALL SELECT 'macOS' AS os, 40 AS users)",
            "DonutDemo",
            "donut-total",
            &[],
            "Total: 100",
            "macOS",
        ),
        (
            "sparkline",
            "SELECT (number + 1) * 10 AS cpu, 7 AS flat FROM numbers(5)",
            "SparklineDemo",
            "<polyline class=\"m0\"",
            &[],
            "cpu",
            "last",
        ),
    ];

    for &(kind, query, heading, svg_marker, extra_flags, text_marker_a, text_marker_b) in cases {
        let mut svg_args = vec![
            "--query",
            query,
            "--format",
            "chart",
            "--chart_kind",
            kind,
            "--chart_render",
            "svg",
            "--chart_heading",
            heading,
            "--tcp",
            &addr,
        ];
        for &(flag, val) in extra_flags {
            svg_args.push(flag);
            svg_args.push(val);
        }
        let svg_out = run(BINARY.as_ref(), &svg_args, "");
        assert!(svg_out.status.success(), "{kind} svg failed: {svg_out:?}");
        assert!(svg_out.stderr.is_empty(), "{kind} svg stderr: {svg_out:?}");
        let svg = String::from_utf8(svg_out.stdout).expect("chart SVG is valid UTF-8");
        assert!(svg.starts_with("<svg "), "{kind} svg:\n{svg}");
        assert!(svg.trim_end().ends_with("</svg>"), "{kind} svg:\n{svg}");
        assert!(svg.contains(heading), "{kind} svg missing heading:\n{svg}");
        assert!(
            svg.contains(svg_marker),
            "{kind} svg missing marker `{svg_marker}`:\n{svg}"
        );

        let mut text_args = vec![
            "--query",
            query,
            "--format",
            "chart",
            "--chart_kind",
            kind,
            "--chart_render",
            "text",
            "--chart_color",
            "off",
            "--chart_text_cols",
            "80",
            "--chart_text_rows",
            "16",
            "--chart_heading",
            heading,
            "--tcp",
            &addr,
        ];
        for &(flag, val) in extra_flags {
            text_args.push(flag);
            text_args.push(val);
        }
        let text_out = run(BINARY.as_ref(), &text_args, "");
        assert!(
            text_out.status.success(),
            "{kind} text failed: {text_out:?}"
        );
        assert!(
            text_out.stderr.is_empty(),
            "{kind} text stderr: {text_out:?}"
        );
        let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
        assert!(!text.starts_with("<svg"), "{kind} text:\n{text}");
        assert!(!text.contains("\x1b["), "{kind} text ANSI:\n{text}");
        assert!(
            text.contains(text_marker_a) && text.contains(text_marker_b),
            "{kind} text missing `{text_marker_a}` / `{text_marker_b}`:\n{text}"
        );
    }
}

#[test]
fn live_http_and_native_tcp_rbac_without_restart() {
    use base64::Engine as _;

    let basic = |user: &str, pass: &str| -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
        )
    };

    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();

    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "root_admin"),
            ("COORDINATORDB_ADMIN_PASSWORD", "admin-boot-pw"),
        ],
    );
    let admin_auth = basic("root_admin", "admin-boot-pw");
    let ops_auth = basic("ops_user", "ops-sql-pw");

    // Seed table and delegated ops role/user via HTTP as bootstrapped admin.
    for sql in [
        "CREATE TABLE items (id Int64, name String) ENGINE = MemoryStore",
        "INSERT INTO items VALUES (1, 'a'), (2, 'b')",
        "CREATE ROLE ops_role",
        "GRANT SELECT, ALTER ON default.* TO ops_role",
        "GRANT ACCESS ON *.* TO ops_role",
        "CREATE USER ops_user WITH PASSWORD 'ops-sql-pw'",
        "GRANT ops_role TO ops_user",
    ] {
        let setup = http_with_body(
            &server.http_address,
            "POST",
            "/",
            Some(&admin_auth),
            sql.as_bytes(),
        );
        assert_eq!(setup.status, 200, "setup failed for `{sql}`: {setup:?}");
    }

    // Delegated user with ALTER and ACCESS can ALTER TABLE and manage SQL roles/users live.
    let ops_alter = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&ops_auth),
        b"ALTER TABLE items ADD COLUMN note String DEFAULT ''",
    );
    assert_eq!(ops_alter.status, 200, "ops ALTER failed: {ops_alter:?}");

    for sql in [
        "CREATE ROLE reader",
        "GRANT SELECT ON default.items TO reader",
        "CREATE USER alice WITH PASSWORD 'initial-pw'",
        "GRANT reader TO alice",
    ] {
        let ops_rbac = http_with_body(
            &server.http_address,
            "POST",
            "/",
            Some(&ops_auth),
            sql.as_bytes(),
        );
        assert_eq!(
            ops_rbac.status, 200,
            "ops ACCESS failed for `{sql}`: {ops_rbac:?}"
        );
    }

    // 1. Immediately authenticate as SQL-created `alice` over BOTH HTTP and Native TCP without restart.
    let alice_initial = basic("alice", "initial-pw");
    let http_select = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT count() FROM default.items",
    );
    assert_eq!((http_select.status, http_select.text()), (200, "2\n"));

    let http_denied = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"INSERT INTO default.items(id, name) VALUES (3, 'c')",
    );
    assert_eq!(http_denied.status, 403, "{http_denied:?}");
    assert!(
        http_denied.text().contains("ACCESS_DENIED"),
        "{}",
        http_denied.text()
    );

    let tcp_alice_initial = native_credentials(&server.address, "alice", "initial-pw", "default");
    let tcp_ok = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "SELECT count() FROM default.items\n",
    );
    assert!(
        tcp_ok.status.success(),
        "native tcp auth failed: {tcp_ok:?}"
    );
    assert_eq!(String::from_utf8_lossy(&tcp_ok.stdout).trim(), "2");

    let tcp_denied = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "INSERT INTO default.items(id, name) VALUES (3, 'c')\n",
    );
    assert!(!tcp_denied.status.success());
    assert!(
        String::from_utf8_lossy(&tcp_denied.stderr).contains("ACCESS_DENIED"),
        "{tcp_denied:?}"
    );

    // 2. Live password rotation via ALTER USER takes effect immediately on HTTP and Native TCP.
    let rotate = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice WITH PASSWORD 'rotated-pw'",
    );
    assert_eq!(rotate.status, 200, "{rotate:?}");

    let old_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT 1",
    );
    assert_eq!(old_http.status, 401, "{old_http:?}");
    assert!(old_http.text().contains("AUTHENTICATION_FAILED"));

    let alice_rotated = basic("alice", "rotated-pw");
    let new_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT current_user()",
    );
    assert_eq!((new_http.status, new_http.text()), (200, "alice\n"));

    let old_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "SELECT 1\n",
    );
    assert!(!old_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&old_tcp.stderr).contains("AUTHENTICATION_FAILED"),
        "{old_tcp:?}"
    );

    let tcp_alice_rotated = native_credentials(&server.address, "alice", "rotated-pw", "default");
    let new_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT current_user()\n",
    );
    assert!(new_tcp.status.success(), "{new_tcp:?}");
    assert_eq!(String::from_utf8_lossy(&new_tcp.stdout).trim(), "alice");

    // 3. Live DISABLE blocks valid credentials with ACCOUNT_DISABLED while wrong passwords
    //    still return AUTHENTICATION_FAILED (no enumeration oracle); ENABLE restores access.
    let disable = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice DISABLE",
    );
    assert_eq!(disable.status, 200, "{disable:?}");

    let disabled_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!(disabled_http.status, 403, "{disabled_http:?}");
    assert!(disabled_http.text().contains("ACCOUNT_DISABLED"));

    let disabled_wrong_pw = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT 1",
    );
    assert_eq!(disabled_wrong_pw.status, 401, "{disabled_wrong_pw:?}");
    assert!(disabled_wrong_pw.text().contains("AUTHENTICATION_FAILED"));

    let disabled_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT 1\n",
    );
    assert!(!disabled_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&disabled_tcp.stderr).contains("ACCOUNT_DISABLED"),
        "{disabled_tcp:?}"
    );

    let enable = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice ENABLE",
    );
    assert_eq!(enable.status, 200, "{enable:?}");
    let reenabled = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!((reenabled.status, reenabled.text()), (200, "1\n"));

    // 4. Live DROP USER revokes authentication immediately on both HTTP and Native TCP.
    let drop_u = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"DROP USER alice",
    );
    assert_eq!(drop_u.status, 200, "{drop_u:?}");

    let dropped_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!(dropped_http.status, 401, "{dropped_http:?}");
    assert!(dropped_http.text().contains("AUTHENTICATION_FAILED"));

    let dropped_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT 1\n",
    );
    assert!(!dropped_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&dropped_tcp.stderr).contains("AUTHENTICATION_FAILED"),
        "{dropped_tcp:?}"
    );
}

#[test]
fn admin_bootstrap_from_password_file_runs_once_and_is_ignored_on_restart() {
    use base64::Engine as _;

    let basic = |user: &str, pass: &str| -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
        )
    };

    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let secret = "file-bootstrap-secret-991";
    let secret_file = directory.join("admin.password");
    std::fs::write(&secret_file, format!("{secret}\r\n")).unwrap();
    let secret_file_str = secret_file.to_str().unwrap().to_owned();

    // 1. Conflicting password env vars fail startup with CONFIGURATION_ERROR and never leak secrets.
    let conflict = Command::new(BINARY)
        .args([
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--path",
            directory.join("data").to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ])
        .env("COORDINATORDB_ADMIN_PASSWORD", "inline-secret-000")
        .env("COORDINATORDB_ADMIN_PASSWORD_FILE", &secret_file_str)
        .output()
        .unwrap();
    assert!(!conflict.status.success());
    let conflict_stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        conflict_stderr.contains("CONFIGURATION_ERROR"),
        "{conflict_stderr}"
    );
    assert!(
        !conflict_stderr.contains("inline-secret-000"),
        "password leaked in stderr: {conflict_stderr}"
    );
    assert!(
        !conflict_stderr.contains(secret),
        "file password leaked in stderr: {conflict_stderr}"
    );

    // 2. First boot with COORDINATORDB_ADMIN_PASSWORD_FILE bootstraps the initial SQL admin.
    let mut server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "boot_admin"),
            ("COORDINATORDB_ADMIN_PASSWORD_FILE", &secret_file_str),
        ],
    );
    assert!(
        server.startup.iter().any(|r| {
            r.message
                == "Authentication: bootstrapped initial SQL admin 'boot_admin' from environment"
        }),
        "missing bootstrap log in {:#?}",
        server.startup
    );
    assert!(
        server
            .startup
            .iter()
            .any(|r| r.message == "Authentication: 1 SQL user(s) loaded"),
        "missing user count log in {:#?}",
        server.startup
    );
    for record in &server.startup {
        assert!(
            !record.message.contains(secret),
            "password leaked in startup log: {record:?}"
        );
    }

    let boot_auth = basic("boot_admin", secret);
    let http_ok = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&boot_auth),
        b"SELECT current_user()",
    );
    assert_eq!((http_ok.status, http_ok.text()), (200, "boot_admin\n"));

    let tcp_boot = native_credentials(&server.address, "boot_admin", secret, "default");
    let tcp_ok = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_boot],
        "SELECT current_user()\n",
    );
    assert!(tcp_ok.status.success(), "{tcp_ok:?}");
    assert_eq!(String::from_utf8_lossy(&tcp_ok.stdout).trim(), "boot_admin");

    // 3. Restart on the same data directory with different bootstrap env vars: ignored safely.
    server.stop();
    server.env = vec![
        (
            "COORDINATORDB_ADMIN_USER".to_owned(),
            "other_admin".to_owned(),
        ),
        (
            "COORDINATORDB_ADMIN_PASSWORD".to_owned(),
            "other-secret".to_owned(),
        ),
    ];
    server.start();
    assert!(
        server.startup.iter().any(|r| {
            r.message
                == "Authentication: ignoring COORDINATORDB_ADMIN_* bootstrap variables because users already exist"
        }),
        "missing ignore log on restart in {:#?}",
        server.startup
    );

    let still_ok = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&boot_auth),
        b"SELECT current_user()",
    );
    assert_eq!((still_ok.status, still_ok.text()), (200, "boot_admin\n"));

    let other_auth = basic("other_admin", "other-secret");
    let other_denied = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&other_auth),
        b"SELECT 1",
    );
    assert_eq!(other_denied.status, 401, "{other_denied:?}");
    assert!(other_denied.text().contains("AUTHENTICATION_FAILED"));
}

#[test]
fn host_and_port_flags_work_across_serve_client_query_and_ping() {
    for help_flag in ["-?", "--help"] {
        let output = run(BINARY.as_ref(), &[help_flag], "");
        assert!(output.status.success(), "{help_flag}: {output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("-h, --host HOST"), "{stdout}");
        assert!(stdout.contains("-p, --port PORT"), "{stdout}");
        assert!(stdout.contains("-?, --help"), "{stdout}");
    }

    let bare_h = run(BINARY.as_ref(), &["-h"], "");
    assert_eq!(bare_h.status.code(), Some(1), "{bare_h:?}");
    assert_eq!(
        String::from_utf8_lossy(&bare_h.stderr),
        "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: --host requires HOST\n"
    );

    let dir = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![dir.clone()],
    };
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let data_dir = dir.join("data");
    let args = [
        OsStr::new("-h"),
        OsStr::new("127.0.0.1"),
        OsStr::new("-p"),
        OsStr::new("0"),
        OsStr::new("--path"),
        data_dir.as_os_str(),
        OsStr::new("--config"),
        config_path.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &dir);
    let native_addr = spawned.address.clone();
    let http_addr = spawned.http_address.clone().expect("HTTP listener enabled");
    cleanup.child = Some(spawned.child);

    let (native_host, native_port) = native_addr.rsplit_once(':').unwrap();
    let (http_host, http_port) = http_addr.rsplit_once(':').unwrap();

    let query_out = run(
        BINARY.as_ref(),
        &["-h", native_host, "-p", native_port, "-q", "SELECT 40 + 2"],
        "",
    );
    assert!(query_out.status.success(), "{query_out:?}");
    assert_eq!(String::from_utf8_lossy(&query_out.stdout).trim(), "42");

    let client_out = run(
        BINARY.as_ref(),
        &["client", "--host", native_host, "--port", native_port],
        "SELECT 7\n",
    );
    assert!(client_out.status.success(), "{client_out:?}");
    assert_eq!(String::from_utf8_lossy(&client_out.stdout).trim(), "7");

    let tcp_ping = run(
        BINARY.as_ref(),
        &["ping", "--tcp", "-h", native_host, "-p", native_port],
        "",
    );
    assert!(tcp_ping.status.success(), "{tcp_ping:?}");
    assert_eq!(String::from_utf8_lossy(&tcp_ping.stdout).trim(), "Ok.");

    let http_ping = run(
        BINARY.as_ref(),
        &["ping", "-h", http_host, "-p", http_port],
        "",
    );
    assert!(http_ping.status.success(), "{http_ping:?}");
    assert_eq!(String::from_utf8_lossy(&http_ping.stdout).trim(), "Ok.");
}
