/*! Persistent on-disk DuckDB CLI lifecycle, table DDL, and chunked CSV loader. */

use crate::cleanup;
use crate::dataset::{Dataset, EVENTS_CHUNK_ROWS, USERS, WIDE_EVENTS_CHUNK_ROWS};
use crate::execution::sql_literal;
use crate::http::parse_json_lines;
use crate::json::JsonValue;
use crate::model::{Database, Execution, io, protocol};
use coordinator_types::Result;
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const SENTINEL: &str = "__COORDINATOR_BENCH_DUCKDB_DONE__";

const WIDE_EVENT_DUCKDB_COLUMNS: &str = "id BIGINT, v01 DOUBLE, v02 DOUBLE, v03 DOUBLE, \
     v04 DOUBLE, v05 DOUBLE, v06 DOUBLE, v07 DOUBLE, v08 DOUBLE, v09 DOUBLE, \
     v10 DOUBLE, v11 DOUBLE, v12 DOUBLE, v13 DOUBLE, v14 DOUBLE, v15 DOUBLE, \
     v16 DOUBLE, v17 DOUBLE, v18 DOUBLE, v19 DOUBLE";

struct Session {
    stdin: BufWriter<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    _child: Child,
}

/**
 * Isolated on-disk DuckDB benchmark adapter driven through one persistent `duckdb` CLI session.
 *
 * Keeping one process open avoids per-query startup cost while storing tables on disk in the
 * benchmark temporary directory, matching the on-disk storage layout of the other adapters.
 */
pub struct DuckDb {
    version: String,
    temporary: PathBuf,
    session: Mutex<Session>,
    errors: Arc<Mutex<Vec<String>>>,
}

impl DuckDb {
    /**
     * Launch an isolated persistent DuckDB CLI process backed by `<temporary>/duckdb.db`.
     *
     * # Errors
     *
     * Returns an I/O error if `duckdb` is not installed on `PATH` or fails to initialize.
     */
    pub fn start(temporary: &Path) -> Result<Self> {
        let version_output = Command::new("duckdb")
            .arg("--version")
            .output()
            .map_err(|error| {
                io(format!(
                    "Cannot run `duckdb --version` (install DuckDB CLI to use --duckdb): {error}"
                ))
            })?;
        if !version_output.status.success() {
            return Err(io("`duckdb --version` exited with a nonzero status"));
        }
        let version = String::from_utf8_lossy(&version_output.stdout)
            .trim()
            .to_owned();
        let database_path = temporary.join("duckdb.db");
        let mut child = Command::new("duckdb")
            .arg(&database_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| io(format!("Cannot start DuckDB CLI: {error}")))?;
        cleanup::duckdb(child.id());
        let stdin = BufWriter::new(
            child
                .stdin
                .take()
                .ok_or_else(|| io("DuckDB stdin pipe is unavailable"))?,
        );
        let stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| io("DuckDB stdout pipe is unavailable"))?,
        );
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io("DuckDB stderr pipe is unavailable"))?;
        let errors = Arc::new(Mutex::new(Vec::new()));
        let error_sink = Arc::clone(&errors);
        thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(std::result::Result::ok) {
                if !line.trim().is_empty() {
                    error_sink.lock().expect("duckdb stderr").push(line);
                }
            }
        });
        let adapter = Self {
            version,
            temporary: temporary.to_path_buf(),
            session: Mutex::new(Session {
                stdin,
                stdout,
                _child: child,
            }),
            errors,
        };
        adapter.send_raw(".mode jsonlines\n.bail off\n")?;
        Ok(adapter)
    }

    fn send_raw(&self, commands: &str) -> Result<(Vec<u8>, f64)> {
        let mut session = self.session.lock().expect("duckdb session");
        self.errors.lock().expect("duckdb stderr").clear();
        let started = Instant::now();
        session.stdin.write_all(commands.as_bytes())?;
        if !commands.ends_with('\n') {
            session.stdin.write_all(b"\n")?;
        }
        writeln!(session.stdin, ".print {SENTINEL}")?;
        session.stdin.flush()?;

        let mut output = Vec::new();
        let mut line = String::new();
        loop {
            line.clear();
            let read = session.stdout.read_line(&mut line)?;
            if read == 0 {
                return Err(io("DuckDB CLI exited unexpectedly"));
            }
            if line.trim_end_matches(['\r', '\n']) == SENTINEL {
                break;
            }
            output.extend_from_slice(line.as_bytes());
        }
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        // If DuckDB emitted an error to stderr, allow the stderr reader thread a brief turn
        // when stdout was empty so error messages are never missed.
        if output.is_empty() && self.errors.lock().expect("duckdb stderr").is_empty() {
            thread::sleep(Duration::from_millis(1));
        }
        let errors = {
            let mut guard = self.errors.lock().expect("duckdb stderr");
            std::mem::take(&mut *guard)
        };
        if !errors.is_empty() {
            return Err(protocol(format!("DuckDB error: {}", errors.join(" "))));
        }
        Ok((output, elapsed_ms))
    }

    fn run_sql(&self, sql: &str) -> Result<(Vec<u8>, f64)> {
        let trimmed = sql.trim().trim_end_matches(';');
        self.send_raw(&format!("{trimmed};\n"))
    }

    fn verify_row_count(&self, table: &str, expected: u64) -> Result<()> {
        let (bytes, _) = self.run_sql(&format!("SELECT count() AS row_count FROM {table}"))?;
        let rows = parse_json_lines(&bytes)?;
        let loaded = rows
            .first()
            .and_then(|row| row.get("row_count"))
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| protocol("DuckDB returned no loaded row count"))?;
        if loaded != expected {
            return Err(protocol(format!(
                "DuckDB loaded {loaded} rows into {table}, expected {expected}"
            )));
        }
        Ok(())
    }
}

impl Database for DuckDb {
    fn id(&self) -> &'static str {
        "duckdb"
    }

    fn label(&self) -> &'static str {
        "DuckDB"
    }

    fn version(&self) -> Result<String> {
        Ok(self.version.clone())
    }

    fn prepare(&self, dataset: &Dataset) -> Result<()> {
        self.run_sql("DROP VIEW IF EXISTS events_view")?;
        for table in ["events", "users", "wide_events"] {
            self.run_sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        // Use signed BIGINT so DuckDB JSONLines emits unquoted JSON numbers matching the
        // other adapters (UBIGINT is serialized as a quoted string by DuckDB JSONLines).
        self.run_sql("CREATE TABLE users(id BIGINT, name VARCHAR, region VARCHAR)")?;
        self.run_sql(
            "CREATE TABLE events(id BIGINT, ts TIMESTAMP, user_id BIGINT, event_type VARCHAR, value DOUBLE)",
        )?;
        self.run_sql(&format!(
            "CREATE TABLE wide_events({WIDE_EVENT_DUCKDB_COLUMNS})"
        ))?;
        self.run_sql("CREATE VIEW events_view AS SELECT id, user_id, value FROM events")?;
        // Define lightweight SQL macros so shared scenario SQL runs unchanged on DuckDB.
        for macro_sql in [
            "CREATE OR REPLACE MACRO to_date(x) AS CAST(x AS DATE)",
            "CREATE OR REPLACE MACRO toDate(x) AS CAST(x AS DATE)",
            "CREATE OR REPLACE MACRO to_datetime(x) AS CAST(x AS TIMESTAMP)",
            "CREATE OR REPLACE MACRO toDateTime(x) AS CAST(x AS TIMESTAMP)",
            "CREATE OR REPLACE MACRO to_hour(x) AS EXTRACT(HOUR FROM x)",
            "CREATE OR REPLACE MACRO toHour(x) AS EXTRACT(HOUR FROM x)",
            "CREATE OR REPLACE MACRO add_days(d, n) AS (CAST(d AS DATE) + CAST(n AS INTEGER))",
            "CREATE OR REPLACE MACRO addDays(d, n) AS (CAST(d AS DATE) + CAST(n AS INTEGER))",
            "CREATE OR REPLACE MACRO to_uint16(x) AS CAST(x AS USMALLINT)",
            "CREATE OR REPLACE MACRO to_uint32(x) AS CAST(x AS UINTEGER)",
            "CREATE OR REPLACE MACRO to_uint64(x) AS CAST(x AS BIGINT)",
            "CREATE OR REPLACE MACRO to_int64(x) AS CAST(x AS BIGINT)",
            "CREATE OR REPLACE MACRO to_float64(x) AS CAST(x AS DOUBLE)",
            "CREATE OR REPLACE MACRO base64_encode(x) AS base64(CAST(x AS BLOB))",
        ] {
            self.run_sql(macro_sql)?;
        }

        let chunk_path = self.temporary.join("duckdb-chunk.csv");
        let chunk_literal = sql_literal(&chunk_path.to_string_lossy());
        let mut events_chunks = 0u64;
        let mut wide_chunks = 0u64;
        let load_result = dataset.for_each_csv_chunk(|table, bytes, loaded, total| {
            fs::write(&chunk_path, bytes)?;
            self.run_sql(&format!(
                "COPY {table} FROM '{chunk_literal}' (FORMAT CSV, HEADER false)"
            ))?;
            if table == "events" && total > EVENTS_CHUNK_ROWS {
                events_chunks += 1;
                if events_chunks.is_multiple_of(10) || loaded == total {
                    println!("  Loaded {loaded}/{total} events rows into DuckDB...");
                }
            } else if table == "wide_events" && total > WIDE_EVENTS_CHUNK_ROWS {
                wide_chunks += 1;
                if wide_chunks.is_multiple_of(40) || loaded == total {
                    println!("  Loaded {loaded}/{total} wide_events rows into DuckDB...");
                }
            }
            Ok(())
        });
        let _ = fs::remove_file(&chunk_path);
        load_result?;
        self.run_sql("CHECKPOINT")?;
        self.verify_row_count("users", USERS)?;
        if dataset.load_events {
            self.verify_row_count("events", dataset.rows)?;
        }
        if dataset.load_wide_events {
            self.verify_row_count("wide_events", dataset.rows)?;
        }
        Ok(())
    }

    fn execute(&self, sql: &str, _monitor_memory: bool) -> Result<Execution> {
        let (bytes, elapsed_ms) = self.run_sql(sql)?;
        let rows = parse_json_lines(&bytes)?;
        Ok(Execution {
            rows,
            elapsed_ms,
            memory_bytes: None,
            peak_thread_count: None,
        })
    }
}
