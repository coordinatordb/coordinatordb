/*!
 * Shared process, native wire protocol, HTTP, PTY terminal, and Playground browser harnesses
 * for `coordinatordb` CLI end-to-end tests.
 */

use coordinator_fileformat::leb128::read_var_uint;
use coordinator_fileformat::value_codec::read_value;
use coordinator_types::{DataType, Value};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/** The executable under test, built by cargo for this test target. */
pub(super) const BINARY: &str = env!("CARGO_BIN_EXE_coordinatordb");

/** The protocol version the executable speaks (`protocol::PROTOCOL_VERSION`). */
pub(super) const PROTOCOL_VERSION: u32 = 23;

/** The largest payload a frame may carry (`protocol::MAX_FRAME`). */
pub(super) const MAX_FRAME: usize = 16 * 1024 * 1024;

/** How long a client may take to finish. */
pub(super) const PROCESS_TIMEOUT: Duration = Duration::from_secs(60);

/** How long the server may take to report its listening address under build load. */
pub(super) const SERVER_STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

/** Create a fresh, empty directory under the system temporary directory. */
pub(super) fn temp_directory() -> PathBuf {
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
pub(super) struct Record {
    /** `YYYY.MM.DD HH:MM:SS.ffffff`, in the server's local time. */
    pub(super) time: String,
    /** The id of the thread that wrote the record. */
    pub(super) thread: u64,
    /** The query id between the braces; empty outside a query. */
    pub(super) query: String,
    /** `Information`, `Debug`, `Error`, `Fatal`. */
    pub(super) level: String,
    /** The part of the server that wrote the record: `Application`, `TCPServer`, ... */
    pub(super) source: String,
    /** The first message line; a query start's SQL follows as [`Line::Text`]. */
    pub(super) message: String,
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
pub(super) fn parse_record(line: &str) -> Option<Record> {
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
pub(super) fn is_query_id(id: &str) -> bool {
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
pub(super) enum Line {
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
pub(super) fn next_record(
    lines: &mpsc::Receiver<Line>,
    matches: impl Fn(&Record) -> bool,
) -> Record {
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
pub(super) fn next_query(lines: &mpsc::Receiver<Line>, sql: &str) -> Record {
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
pub(super) fn assert_elapsed(elapsed: &str) {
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
pub(super) fn strip_error_elapsed(message: &str) -> &str {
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
pub(super) struct Spawned {
    pub(super) child: Child,
    /** The bound address from `Listening for native protocol (tcp): <address>`. */
    pub(super) address: String,
    /** The actual HTTP address, or `None` when HTTP is disabled. */
    pub(super) http_address: Option<String>,
    /** The database path from `Opening database <path>`. */
    pub(super) database: PathBuf,
    /** The startup records, from `Starting ...` to `Ready for connections.` */
    pub(super) startup: Vec<Record>,
    /** The stderr lines written after startup, in order. */
    pub(super) lines: mpsc::Receiver<Line>,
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
pub(super) fn copy_binary(dest: &Path) {
    if std::fs::hard_link(BINARY, dest).is_err() {
        std::fs::copy(BINARY, dest).unwrap();
    }
}

pub(super) fn spawn_server(binary: &Path, args: &[&OsStr], cwd: &Path) -> Spawned {
    spawn_server_with_env(binary, args, cwd, &[])
}

pub(super) fn spawn_server_with_env(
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
pub(super) fn native(address: &str) -> String {
    native_credentials(address, "default", "", "default")
}

pub(super) fn native_credentials(
    address: &str,
    user: &str,
    password: &str,
    database: &str,
) -> String {
    let credentials = if password.is_empty() {
        user.to_owned()
    } else {
        format!("{user}:{password}")
    };
    format!("coordinatordb://{credentials}@{address}/{database}")
}

pub(super) fn run_client(binary: &Path, address: &str, input: &str) -> Output {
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
pub(super) fn run(binary: &Path, args: &[&str], input: &str) -> Output {
    run_command(Command::new(binary).args(args), input)
}

/** [`run`] for binary INSERT payloads that are not UTF-8. */
pub(super) fn run_bytes(binary: &Path, args: &[&str], input: &[u8]) -> Output {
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
pub(super) fn run_command(command: &mut Command, input: impl AsRef<[u8]>) -> Output {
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
pub(super) struct Server {
    pub(super) child: Option<Child>,
    pub(super) directory: PathBuf,
    pub(super) address: String,
    pub(super) http_address: String,
    /** `<dir>/config.xml` when the server was started with a configuration file. */
    pub(super) config: Option<PathBuf>,
    /** Extra environment variables passed to `coordinatordb serve`. */
    pub(super) env: Vec<(String, String)>,
    /** The startup records captured before `Ready for connections.`. */
    pub(super) startup: Vec<Record>,
    /** The stderr lines of the running server process after its startup. */
    pub(super) lines: Option<mpsc::Receiver<Line>>,
}

impl Server {
    /** Create a fresh temporary directory and start a server on `<dir>/data`. */
    pub(super) fn new() -> Self {
        Self::with_config("<coordinator><http><port>0</port></http></coordinator>")
    }

    pub(super) fn with_playground() -> Self {
        Self::with_config(
            "<coordinator><http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
        )
    }

    /**
     * Create a fresh temporary directory, write `xml` to `<dir>/config.xml`, and start
     * a server on `<dir>/data` with `--config <dir>/config.xml`, so relative log
     * paths in `xml` land in the directory.
     */
    pub(super) fn with_config(xml: &str) -> Self {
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
    pub(super) fn start_in(directory: PathBuf, config: Option<PathBuf>) -> Self {
        Self::start_in_with_env(directory, config, &[])
    }

    /** Start a server in `directory` with the given configuration file and environment variables. */
    pub(super) fn start_in_with_env(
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
    pub(super) fn start(&mut self) {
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
    pub(super) fn lines(&self) -> &mpsc::Receiver<Line> {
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
    pub(super) fn handler_error(&self) -> String {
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
    pub(super) fn query_failure(&self) -> Record {
        let record = next_record(self.lines(), |record| record.level == "Error");
        assert_eq!(record.source, "executeQuery", "{record:?}");
        assert!(is_query_id(&record.query), "{record:?}");
        record
    }

    /** The next `Debug` record of `executeQuery`, with `sql` as its logged SQL (see [`next_query`]). */
    pub(super) fn query_record(&self, sql: &str) -> Record {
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
    pub(super) fn query_success(&self, started: &Record, rows: usize, peer: &str) -> Record {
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
    pub(super) fn stop(&mut self) {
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
    pub(super) fn client(&self, input: &str) -> Output {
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
    pub(super) fn socket(&self) -> TcpStream {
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
    pub(super) fn raw_socket(&self) -> TcpStream {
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
pub(super) struct HttpResponse {
    pub(super) status: u16,
    pub(super) headers: BTreeMap<String, String>,
    pub(super) body: Vec<u8>,
    pub(super) peer: String,
}

impl HttpResponse {
    pub(super) fn text(&self) -> &str {
        std::str::from_utf8(&self.body).expect("text HTTP response")
    }
}

/** Send one HTTP/1.1 request and decode its complete chunked or fixed-length body. */
pub(super) fn http(
    address: &str,
    method: &str,
    path: &str,
    authorization: Option<&str>,
) -> HttpResponse {
    http_with_body(address, method, path, authorization, &[])
}

/** Send a binary-safe fixed-length request and decode a complete response. */
pub(super) fn http_with_body(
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
pub(super) fn http_raw(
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

pub(super) fn http_preflight(address: &str) -> HttpResponse {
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

pub(super) fn assert_cors(response: &HttpResponse) {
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
pub(super) fn http_chunked(address: &str, path: &str, chunks: &[&[u8]]) -> HttpResponse {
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
pub(super) fn read_http(socket: &mut TcpStream, peer: String) -> HttpResponse {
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
pub(super) fn decode_chunked(bytes: &[u8]) -> Vec<u8> {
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
pub(super) struct Terminal {
    pub(super) child: Child,
    /** The controlling side of the pseudo-terminal: bytes written to it are typed. */
    pub(super) master: std::fs::File,
    /** What the client prints, read by a thread so the client never blocks on output. */
    pub(super) chunks: mpsc::Receiver<Vec<u8>>,
    /** Everything the client printed so far. */
    pub(super) output: Vec<u8>,
    /** Where the next [`Terminal::expect`] starts to search `output`. */
    pub(super) offset: usize,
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
    pub(super) fn start(address: &str, home: &Path) -> Self {
        Self::start_with_args(address, home, &[])
    }

    pub(super) fn start_with_args(address: &str, home: &Path, args: &[&str]) -> Self {
        Self::start_with_connection(&native(address), home, args)
    }

    pub(super) fn start_with_connection(connection: &str, home: &Path, args: &[&str]) -> Self {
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
            let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
            assert_ne!(rc, -1);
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
        // SAFETY: The closure only calls async-signal-safe syscalls (`setsid` and `ioctl`) in the
        // forked child before `exec`.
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
    pub(super) fn type_keys(&mut self, keys: &str) {
        self.master.write_all(keys.as_bytes()).unwrap();
    }

    /**
     * Wait until the client prints `text` after the previous match, and move past it.
     *
     * # Panics
     *
     * `text` does not come within [`PROCESS_TIMEOUT`], or the client exits first.
     */
    pub(super) fn expect(&mut self, text: &str) {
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
    pub(super) fn wait(&mut self) {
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
pub(super) fn request(socket: &mut TcpStream, parts: &[&[u8]]) -> (u8, Vec<u8>) {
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
pub(super) fn hello(socket: &mut TcpStream, protocol: u32) -> (u8, Vec<u8>) {
    hello_database(socket, protocol, "default")
}

/** Start a session in the requested database using the versioned hello frame. */
pub(super) fn hello_database(
    socket: &mut TcpStream,
    protocol: u32,
    database: &str,
) -> (u8, Vec<u8>) {
    hello_credentials(socket, protocol, "default", "", database)
}

pub(super) fn hello_credentials(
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
pub(super) fn query(socket: &mut TcpStream, sql: &str) -> (u8, Vec<u8>) {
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
pub(super) fn error_of(body: &[u8]) -> (u16, String) {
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
pub(super) fn query_error(socket: &mut TcpStream, sql: &str) -> (u16, String) {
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
pub(super) fn result_rows(body: &[u8]) -> Vec<Vec<Value>> {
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
pub(super) fn count_rows(socket: &mut TcpStream) -> u64 {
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
pub(super) fn completions(
    socket: &mut TcpStream,
    text: &str,
    cursor: usize,
) -> (usize, Vec<String>) {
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

/**
 * Kills a server and deletes temporary directories when a test ends, including
 * when an assertion panics.
 */
pub(super) struct Cleanup {
    pub(super) child: Option<Child>,
    pub(super) directories: Vec<PathBuf>,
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

#[cfg(unix)]
pub(super) fn json_field(json: &str, name: &str) -> String {
    let marker = format!("\"{name}\":\"");
    let start = json.find(&marker).unwrap() + marker.len();
    json[start..]
        .split('"')
        .next()
        .expect("JSON string field")
        .to_owned()
}

#[cfg(unix)]
pub(super) struct BrowserTerminal {
    pub(super) socket: TcpStream,
    pub(super) output: Vec<u8>,
    pub(super) offset: usize,
}

#[cfg(unix)]
impl BrowserTerminal {
    pub(super) fn connect(server: &Server, id: &str, cookie: &str) -> Self {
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

    pub(super) fn send(&mut self, text: &str) {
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

    pub(super) fn expect(&mut self, text: &str) {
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
pub(super) fn find_plain_text_end(bytes: &[u8], needle: &[u8]) -> Option<usize> {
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
pub(super) fn playground_session(server: &Server, authorization: Option<&str>) -> (String, String) {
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

/**
 * What `coordinatordb serve <args>` printed before it exited: the exit code, the
 * messages of its `Fatal` records, and its stderr lines that are not records.
 */
pub(super) fn failed_serve(args: &[&str]) -> (Option<i32>, Vec<String>, Vec<String>) {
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
