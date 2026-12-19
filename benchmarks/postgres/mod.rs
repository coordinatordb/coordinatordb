/*! Dockerized PostgreSQL lifecycle, streaming COPY loader, and persistent `psql` adapter. */

use crate::cleanup;
use crate::dataset::{Dataset, EVENTS_CHUNK_ROWS, USERS, WIDE_EVENTS_CHUNK_ROWS};
use crate::http::parse_json_lines;
use crate::json::JsonValue;
use crate::model::{Database, Execution, Scenario, io, protocol};
use coordinator_sql::TokenKind;
use coordinator_types::Result;
use std::borrow::Cow;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const IMAGE: &str = "postgres:17-alpine";
const SENTINEL: &str = "__COORDINATOR_BENCH_POSTGRES_DONE__";

const WIDE_EVENT_POSTGRES_COLUMNS: &str = "id BIGINT, v01 DOUBLE PRECISION, \
     v02 DOUBLE PRECISION, v03 DOUBLE PRECISION, v04 DOUBLE PRECISION, \
     v05 DOUBLE PRECISION, v06 DOUBLE PRECISION, v07 DOUBLE PRECISION, \
     v08 DOUBLE PRECISION, v09 DOUBLE PRECISION, v10 DOUBLE PRECISION, \
     v11 DOUBLE PRECISION, v12 DOUBLE PRECISION, v13 DOUBLE PRECISION, \
     v14 DOUBLE PRECISION, v15 DOUBLE PRECISION, v16 DOUBLE PRECISION, \
     v17 DOUBLE PRECISION, v18 DOUBLE PRECISION, v19 DOUBLE PRECISION";

struct Session {
    stdin: BufWriter<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    _child: Child,
}

#[derive(Clone)]
enum Transport {
    LocalPsql { port: u16 },
    DockerExec { container: String },
}

impl Transport {
    fn command(&self) -> Command {
        match self {
            Self::LocalPsql { port } => {
                let mut command = Command::new("psql");
                command.env("PGPASSWORD", "benchmark").args([
                    "-h",
                    "127.0.0.1",
                    "-p",
                    &port.to_string(),
                    "-U",
                    "benchmark",
                    "-d",
                    "benchmark",
                    "-X",
                    "-q",
                    "-A",
                    "-t",
                ]);
                command
            }
            Self::DockerExec { container } => {
                let mut command = Command::new("docker");
                command.args([
                    "exec",
                    "-i",
                    container,
                    "psql",
                    "-U",
                    "benchmark",
                    "-d",
                    "benchmark",
                    "-X",
                    "-q",
                    "-A",
                    "-t",
                ]);
                command
            }
        }
    }
}

/**
 * Isolated Dockerized PostgreSQL benchmark adapter backed by one persistent `psql` session.
 *
 * Uses streaming `COPY ... FROM STDIN` for bulk CSV loading and wraps measured queries in
 * `SELECT row_to_json(t) FROM (...) AS t` over a persistent session so query timing excludes
 * client startup and connection handshake overhead.
 */
pub struct Postgres {
    container: String,
    transport: Transport,
    version: String,
    session: Mutex<Session>,
    errors: Arc<Mutex<Vec<String>>>,
}

impl Postgres {
    /**
     * Start an isolated `postgres:17-alpine` container, wait until ready, and open a persistent
     * `psql` session.
     *
     * # Errors
     *
     * Returns an I/O error if Docker fails to launch the container, PostgreSQL does not become
     * ready within 60 seconds, or the `psql` client session cannot start.
     */
    pub fn start(temporary: &Path, port: u16) -> Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| io(error.to_string()))?
            .as_nanos();
        let container = format!("coordinator-benchmark-pg-{}-{nonce}", std::process::id());
        let volume = format!("{container}-data");
        let docker = Command::new("docker")
            .args([
                "run",
                "--detach",
                "--rm",
                "--name",
                &container,
                "--publish",
                &format!("127.0.0.1:{port}:5432"),
                "--volume",
                &format!("{volume}:/var/lib/postgresql/data"),
                "--env",
                "POSTGRES_USER=benchmark",
                "--env",
                "POSTGRES_PASSWORD=benchmark",
                "--env",
                "POSTGRES_DB=benchmark",
                IMAGE,
                "postgres",
                "-c",
                "shared_buffers=1GB",
                "-c",
                "work_mem=128MB",
                "-c",
                "maintenance_work_mem=256MB",
                "-c",
                "effective_cache_size=3GB",
                "-c",
                "max_parallel_workers=6",
                "-c",
                "max_parallel_workers_per_gather=4",
                "-c",
                "max_worker_processes=12",
                "-c",
                "synchronous_commit=off",
                "-c",
                "max_wal_size=4GB",
                "-c",
                "checkpoint_timeout=30min",
            ])
            .current_dir(temporary)
            .output()
            .map_err(|error| io(format!("Cannot run Docker: {error}")))?;
        if !docker.status.success() {
            return Err(io(format!(
                "Cannot start PostgreSQL container: {}",
                String::from_utf8_lossy(&docker.stderr).trim()
            )));
        }
        cleanup::docker(container.clone(), volume);

        let transport = if host_psql_available() {
            Transport::LocalPsql { port }
        } else {
            Transport::DockerExec {
                container: container.clone(),
            }
        };
        wait_ready(&transport)?;

        let mut child = transport
            .command()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| io(format!("Cannot start psql session: {error}")))?;
        cleanup::child(child.id());

        let stdin = BufWriter::new(
            child
                .stdin
                .take()
                .ok_or_else(|| io("psql stdin pipe is unavailable"))?,
        );
        let stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| io("psql stdout pipe is unavailable"))?,
        );
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io("psql stderr pipe is unavailable"))?;
        let errors = Arc::new(Mutex::new(Vec::new()));
        let error_sink = Arc::clone(&errors);
        thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(std::result::Result::ok) {
                let trimmed = line.trim();
                if !trimmed.is_empty() && !trimmed.starts_with("NOTICE:") {
                    error_sink
                        .lock()
                        .expect("postgres stderr")
                        .push(trimmed.to_owned());
                }
            }
        });

        let mut adapter = Self {
            container,
            transport,
            version: String::new(),
            session: Mutex::new(Session {
                stdin,
                stdout,
                _child: child,
            }),
            errors,
        };
        adapter.send_raw("\\set ON_ERROR_STOP off\n\\pset pager off\n")?;
        let (version_bytes, _) = adapter.run_sql("SHOW server_version")?;
        adapter.version = String::from_utf8_lossy(&version_bytes).trim().to_owned();
        if adapter.version.is_empty() {
            return Err(protocol("PostgreSQL returned no version"));
        }
        Ok(adapter)
    }

    fn send_raw(&self, commands: &str) -> Result<(Vec<u8>, f64)> {
        let mut session = self.session.lock().expect("postgres session");
        self.errors.lock().expect("postgres stderr").clear();
        let started = Instant::now();
        session.stdin.write_all(commands.as_bytes())?;
        if !commands.ends_with('\n') {
            session.stdin.write_all(b"\n")?;
        }
        writeln!(session.stdin, "\\echo {SENTINEL}")?;
        session.stdin.flush()?;

        let mut output = Vec::new();
        let mut line = String::new();
        loop {
            line.clear();
            let read = session.stdout.read_line(&mut line)?;
            if read == 0 {
                return Err(io("PostgreSQL psql session exited unexpectedly"));
            }
            if line.trim_end_matches(['\r', '\n']) == SENTINEL {
                break;
            }
            output.extend_from_slice(line.as_bytes());
        }
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        if output.is_empty() && self.errors.lock().expect("postgres stderr").is_empty() {
            thread::sleep(Duration::from_millis(1));
        }
        let errors = {
            let mut guard = self.errors.lock().expect("postgres stderr");
            std::mem::take(&mut *guard)
        };
        if !errors.is_empty() {
            return Err(protocol(format!("PostgreSQL error: {}", errors.join(" "))));
        }
        Ok((output, elapsed_ms))
    }

    fn run_sql(&self, sql: &str) -> Result<(Vec<u8>, f64)> {
        let trimmed = sql.trim().trim_end_matches(';');
        self.send_raw(&format!("{trimmed};\n"))
    }

    fn verify_row_count(&self, table: &str, expected: u64) -> Result<()> {
        let (bytes, _) = self.run_sql(&format!(
            "SELECT row_to_json(t) FROM (SELECT count(*) AS row_count FROM {table}) AS t"
        ))?;
        let rows = parse_json_lines(&bytes)?;
        let loaded = rows
            .first()
            .and_then(|row| row.get("row_count"))
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| protocol("PostgreSQL returned no loaded row count"))?;
        if loaded != expected {
            return Err(protocol(format!(
                "PostgreSQL loaded {loaded} rows into {table}, expected {expected}"
            )));
        }
        Ok(())
    }

    fn spawn_copy(&self, table: &str) -> Result<(Child, BufWriter<ChildStdin>)> {
        let mut child = self
            .transport
            .command()
            .args([
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                &format!("COPY {table} FROM STDIN WITH (FORMAT csv)"),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| io(format!("Cannot start PostgreSQL COPY for {table}: {error}")))?;
        let stdin = BufWriter::new(
            child
                .stdin
                .take()
                .ok_or_else(|| io("PostgreSQL COPY stdin pipe is unavailable"))?,
        );
        Ok((child, stdin))
    }
}

impl Database for Postgres {
    fn id(&self) -> &'static str {
        "postgres"
    }

    fn label(&self) -> &'static str {
        "PostgreSQL"
    }

    fn version(&self) -> Result<String> {
        Ok(self.version.clone())
    }

    fn prepare(&self, dataset: &Dataset) -> Result<()> {
        self.run_sql("DROP VIEW IF EXISTS events_view")?;
        for table in ["events", "users", "wide_events"] {
            self.run_sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        self.run_sql("CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT, region TEXT)")?;
        self.run_sql(
            "CREATE TABLE events(id BIGINT, ts TIMESTAMP, user_id BIGINT, event_type TEXT, value DOUBLE PRECISION)",
        )?;
        self.run_sql(&format!(
            "CREATE TABLE wide_events({WIDE_EVENT_POSTGRES_COLUMNS})"
        ))?;
        self.run_sql("CREATE VIEW events_view AS SELECT id, user_id, value FROM events")?;

        // Define PARALLEL SAFE SQL helpers so shared scenarios run with PostgreSQL parallel plans.
        for helper in [
            "CREATE OR REPLACE FUNCTION to_date(x TIMESTAMP) RETURNS DATE LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::date $$",
            "CREATE OR REPLACE FUNCTION todate(x TIMESTAMP) RETURNS DATE LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::date $$",
            "CREATE OR REPLACE FUNCTION to_datetime(x TEXT) RETURNS TIMESTAMP LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::timestamp $$",
            "CREATE OR REPLACE FUNCTION todatetime(x TEXT) RETURNS TIMESTAMP LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::timestamp $$",
            "CREATE OR REPLACE FUNCTION to_hour(x TIMESTAMP) RETURNS INTEGER LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT EXTRACT(HOUR FROM x)::integer $$",
            "CREATE OR REPLACE FUNCTION tohour(x TIMESTAMP) RETURNS INTEGER LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT EXTRACT(HOUR FROM x)::integer $$",
            "CREATE OR REPLACE FUNCTION add_days(d DATE, n INTEGER) RETURNS DATE LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT d + n $$",
            "CREATE OR REPLACE FUNCTION adddays(d DATE, n INTEGER) RETURNS DATE LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT d + n $$",
            "CREATE OR REPLACE FUNCTION to_uint16(x DOUBLE PRECISION) RETURNS INTEGER LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::integer $$",
            "CREATE OR REPLACE FUNCTION to_uint32(x DOUBLE PRECISION) RETURNS BIGINT LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::bigint $$",
            "CREATE OR REPLACE FUNCTION to_uint64(x DOUBLE PRECISION) RETURNS BIGINT LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::bigint $$",
            "CREATE OR REPLACE FUNCTION to_int64(x DOUBLE PRECISION) RETURNS BIGINT LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x::bigint $$",
            "CREATE OR REPLACE FUNCTION to_float64(x DOUBLE PRECISION) RETURNS DOUBLE PRECISION LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT x $$",
            "CREATE OR REPLACE FUNCTION base64_encode(x TEXT) RETURNS TEXT LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS $$ SELECT replace(encode(convert_to(x, 'UTF8'), 'base64'), E'\\n', '') $$",
        ] {
            self.run_sql(helper)?;
        }

        let mut active: Option<(String, Child, BufWriter<ChildStdin>)> = None;
        let mut events_chunks = 0u64;
        let mut wide_chunks = 0u64;
        let load_result = dataset.for_each_csv_chunk(|table, bytes, loaded, total| {
            let need_switch = active
                .as_ref()
                .is_none_or(|(current, _, _)| current != table);
            if need_switch {
                if let Some((previous, child, stdin)) = active.take() {
                    finish_copy(&previous, child, stdin)?;
                }
                let (child, stdin) = self.spawn_copy(table)?;
                active = Some((table.to_owned(), child, stdin));
            }
            if let Some((_, _, stdin)) = active.as_mut() {
                stdin.write_all(bytes)?;
            }
            if table == "events" && total > EVENTS_CHUNK_ROWS {
                events_chunks += 1;
                if events_chunks.is_multiple_of(10) || loaded == total {
                    println!("  Loaded {loaded}/{total} events rows into PostgreSQL...");
                }
            } else if table == "wide_events" && total > WIDE_EVENTS_CHUNK_ROWS {
                wide_chunks += 1;
                if wide_chunks.is_multiple_of(40) || loaded == total {
                    println!("  Loaded {loaded}/{total} wide_events rows into PostgreSQL...");
                }
            }
            Ok(())
        });
        if let Some((previous, child, stdin)) = active.take() {
            let finish = finish_copy(&previous, child, stdin);
            load_result?;
            finish?;
        } else {
            load_result?;
        }

        // Index primary sort key after bulk load to match ordered primary-key pruning on other engines.
        if dataset.load_events {
            println!("  Building PostgreSQL primary-key index and planner stats on events...");
            self.run_sql("CREATE INDEX events_id_idx ON events (id)")?;
            self.run_sql("ANALYZE events")?;
        }
        if dataset.load_wide_events {
            println!("  Building PostgreSQL primary-key index and planner stats on wide_events...");
            self.run_sql("CREATE INDEX wide_events_id_idx ON wide_events (id)")?;
            self.run_sql("ANALYZE wide_events")?;
        }
        self.run_sql("ANALYZE users")?;

        self.verify_row_count("users", USERS)?;
        if dataset.load_events {
            self.verify_row_count("events", dataset.rows)?;
        }
        if dataset.load_wide_events {
            self.verify_row_count("wide_events", dataset.rows)?;
        }
        let _ = &self.container;
        Ok(())
    }

    fn scenario_sql<'a>(&self, scenario: &'a Scenario) -> Cow<'a, str> {
        Cow::Owned(translate_sql(&scenario.sql))
    }

    fn execute(&self, sql: &str, _monitor_memory: bool) -> Result<Execution> {
        let trimmed = sql.trim().trim_end_matches(';');
        let wrapped = format!("SELECT row_to_json(t) FROM ({trimmed}) AS t");
        let (bytes, elapsed_ms) = self.run_sql(&wrapped)?;
        let mut rows = parse_json_lines(&bytes)?;
        for row in &mut rows {
            normalize_timestamps(row);
        }
        Ok(Execution {
            rows,
            elapsed_ms,
            memory_bytes: None,
            peak_thread_count: None,
        })
    }
}

fn host_psql_available() -> bool {
    Command::new("psql")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn wait_ready(transport: &Transport) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        // Probe over TCP so we never connect to postgres:alpine's temporary initdb Unix socket.
        let mut command = transport.command();
        if matches!(transport, Transport::DockerExec { .. }) {
            command.args(["-h", "127.0.0.1", "-p", "5432"]);
        }
        let ready = command
            .args(["-c", "SELECT 1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if ready {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(150));
    }
    Err(io("PostgreSQL did not become ready within 60 seconds"))
}

fn finish_copy(table: &str, child: Child, mut stdin: BufWriter<ChildStdin>) -> Result<()> {
    stdin.flush()?;
    drop(stdin);
    let output = child
        .wait_with_output()
        .map_err(|error| io(format!("PostgreSQL COPY wait failed for {table}: {error}")))?;
    if !output.status.success() {
        return Err(protocol(format!(
            "PostgreSQL COPY failed for {table}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

/** Translate zero-argument `count()` calls to ANSI `count(*)` for PostgreSQL. */
fn translate_sql(sql: &str) -> String {
    let Ok(tokens) = coordinator_sql::tokenize(sql) else {
        return sql.to_owned();
    };
    let mut output = String::with_capacity(sql.len() + 16);
    let mut cursor = 0;
    for window in tokens.windows(3) {
        if window[1].kind == TokenKind::LParen
            && window[2].kind == TokenKind::RParen
            && matches!(window[0].kind, TokenKind::Ident | TokenKind::Keyword(_))
            && window[0].text(sql).eq_ignore_ascii_case("count")
        {
            output.push_str(&sql[cursor..window[1].end]);
            output.push('*');
            cursor = window[1].end;
        }
    }
    output.push_str(&sql[cursor..]);
    output
}

/** Normalize PostgreSQL `row_to_json` ISO-8601 timestamps (`YYYY-MM-DDTHH:MM:SS`) to space-separated form. */
fn normalize_timestamps(value: &mut JsonValue) {
    match value {
        JsonValue::Object(map) => {
            for field in map.values_mut() {
                normalize_timestamps(field);
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                normalize_timestamps(item);
            }
        }
        JsonValue::String(text) if is_iso_timestamp(text) => {
            // SAFETY: index 10 is verified to be ASCII 'T'.
            let bytes = unsafe { text.as_bytes_mut() };
            bytes[10] = b' ';
        }
        _ => {}
    }
}

fn is_iso_timestamp(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 19
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[4] == b'-'
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[7] == b'-'
        && bytes[8..10].iter().all(u8::is_ascii_digit)
        && bytes[10] == b'T'
        && bytes[11..13].iter().all(u8::is_ascii_digit)
        && bytes[13] == b':'
        && bytes[14..16].iter().all(u8::is_ascii_digit)
        && bytes[16] == b':'
        && bytes[17..19].iter().all(u8::is_ascii_digit)
}
