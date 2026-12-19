/*! Dockerized QuestDB lifecycle, HTTP multipart CSV importer, and `/exec` SQL adapter. */

use crate::cleanup;
use crate::dataset::{Dataset, EVENTS_CHUNK_ROWS, USERS, WIDE_EVENTS_CHUNK_ROWS};
use crate::json::{JsonValue, parse_value};
use crate::model::{Database, Execution, Scenario, io, protocol};
use coordinator_sql::TokenKind;
use coordinator_types::Result;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const IMAGE: &str = "questdb/questdb:8.2.3";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(1800);
const BOUNDARY: &str = "----CoordinatorBenchmarkQuestDbBoundary";

const USERS_SCHEMA: &str = r#"[{"name":"id","type":"LONG"},{"name":"name","type":"VARCHAR"},{"name":"region","type":"SYMBOL"}]"#;
const EVENTS_SCHEMA: &str = r#"[{"name":"id","type":"LONG"},{"name":"ts","type":"TIMESTAMP","pattern":"yyyy-MM-dd HH:mm:ss"},{"name":"user_id","type":"LONG"},{"name":"event_type","type":"SYMBOL"},{"name":"value","type":"DOUBLE"}]"#;

const WIDE_EVENT_QUESTDB_COLUMNS: &str = "id LONG, v01 DOUBLE, v02 DOUBLE, v03 DOUBLE, \
     v04 DOUBLE, v05 DOUBLE, v06 DOUBLE, v07 DOUBLE, v08 DOUBLE, v09 DOUBLE, \
     v10 DOUBLE, v11 DOUBLE, v12 DOUBLE, v13 DOUBLE, v14 DOUBLE, v15 DOUBLE, \
     v16 DOUBLE, v17 DOUBLE, v18 DOUBLE, v19 DOUBLE";

/**
 * Isolated Dockerized QuestDB benchmark adapter using its persistent HTTP `/exec` and `/imp` APIs.
 */
pub struct QuestDb {
    agent: ureq::Agent,
    base_url: String,
    version: String,
}

impl QuestDb {
    /**
     * Launch an isolated `questdb/questdb:8.2.3` container and wait until `/exec` responds.
     *
     * # Errors
     *
     * Returns an I/O error if Docker fails to launch the container or QuestDB does not become
     * ready within 60 seconds.
     */
    pub fn start(temporary: &Path, http_port: u16) -> Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| io(error.to_string()))?
            .as_nanos();
        let container = format!("coordinator-benchmark-qdb-{}-{nonce}", std::process::id());
        let volume = format!("{container}-data");
        let docker = Command::new("docker")
            .args([
                "run",
                "--detach",
                "--rm",
                "--name",
                &container,
                "--publish",
                &format!("127.0.0.1:{http_port}:9000"),
                "--volume",
                &format!("{volume}:/var/lib/questdb"),
                "--env",
                "QDB_TELEMETRY_ENABLED=false",
                "--env",
                "QDB_SHARED_WORKER_COUNT=6",
                "--env",
                "QDB_PG_ENABLED=false",
                "--env",
                "QDB_LINE_TCP_ENABLED=false",
                "--env",
                "QDB_LINE_UDP_ENABLED=false",
                IMAGE,
            ])
            .current_dir(temporary)
            .output()
            .map_err(|error| io(format!("Cannot run Docker: {error}")))?;
        if !docker.status.success() {
            return Err(io(format!(
                "Cannot start QuestDB container: {}",
                String::from_utf8_lossy(&docker.stderr).trim()
            )));
        }
        cleanup::docker(container, volume);

        let config = ureq::Agent::config_builder()
            .proxy(None)
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_connect(Some(Duration::from_secs(5)))
            .timeout_recv_response(Some(REQUEST_TIMEOUT))
            .timeout_per_read(Some(REQUEST_TIMEOUT))
            .build();
        let agent = ureq::Agent::new_with_config(config);
        let base_url = format!("http://127.0.0.1:{http_port}");
        wait_ready(&agent, &base_url)?;

        let mut adapter = Self {
            agent,
            base_url,
            version: String::new(),
        };
        let (rows, _) = adapter.exec_sql("SELECT build() AS build")?;
        let raw_version = rows
            .first()
            .and_then(|row| row.get("build"))
            .and_then(JsonValue::as_str)
            .ok_or_else(|| protocol("QuestDB returned no build version"))?;
        adapter.version = parse_version(raw_version);
        Ok(adapter)
    }

    fn exec_sql(&self, sql: &str) -> Result<(Vec<JsonValue>, f64)> {
        let encoded = percent_encode(sql.trim().trim_end_matches(';'));
        let url = format!("{}/exec?query={encoded}&timings=false", self.base_url);
        let started = Instant::now();
        let mut response = self
            .agent
            .get(&url)
            .call()
            .map_err(|error| io(format!("QuestDB HTTP request failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read QuestDB response: {error}")))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        let body = parse_value(&bytes).map_err(|error| {
            protocol(format!(
                "QuestDB returned invalid JSON (HTTP {status}): {error}: {}",
                String::from_utf8_lossy(&bytes).trim()
            ))
        })?;
        if !status.is_success() || body.get("error").is_some() {
            let message = body
                .get("error")
                .and_then(JsonValue::as_str)
                .unwrap_or("unknown QuestDB error");
            return Err(protocol(format!(
                "QuestDB error (HTTP {status}): {message}"
            )));
        }
        let rows = decode_dataset(&body)?;
        Ok((rows, elapsed_ms))
    }

    fn import_csv(&self, table: &str, schema: &str, csv: &[u8]) -> Result<()> {
        let encoded_schema = percent_encode(schema);
        let url = format!(
            "{}/imp?name={table}&forceHeader=false&overwrite=false&fmt=json&durable=false&schema={encoded_schema}",
            self.base_url
        );
        let prefix = format!(
            "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"data\"; filename=\"{table}.csv\"\r\nContent-Type: text/csv\r\n\r\n"
        );
        let suffix = format!("\r\n--{BOUNDARY}--\r\n");
        let mut body = Vec::with_capacity(prefix.len() + csv.len() + suffix.len());
        body.extend_from_slice(prefix.as_bytes());
        body.extend_from_slice(csv);
        body.extend_from_slice(suffix.as_bytes());

        let mut response = self
            .agent
            .post(&url)
            .header(
                "Content-Type",
                &format!("multipart/form-data; boundary={BOUNDARY}"),
            )
            .send(&body)
            .map_err(|error| io(format!("QuestDB /imp request failed for {table}: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read QuestDB /imp response: {error}")))?;
        if !status.is_success() {
            return Err(protocol(format!(
                "QuestDB /imp returned HTTP {status} for {table}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        let report = parse_value(&bytes).map_err(|error| {
            protocol(format!(
                "QuestDB /imp returned invalid JSON for {table}: {error}"
            ))
        })?;
        let import_status = report
            .get("status")
            .and_then(JsonValue::as_str)
            .unwrap_or("UNKNOWN");
        let rejected = report
            .get("rowsRejected")
            .and_then(JsonValue::as_u64)
            .unwrap_or(0);
        if import_status != "OK" || rejected > 0 {
            return Err(protocol(format!(
                "QuestDB /imp failed for {table} (status={import_status}, rejected={rejected}): {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        Ok(())
    }

    fn verify_row_count(&self, table: &str, expected: u64) -> Result<()> {
        let (rows, _) = self.exec_sql(&format!("SELECT count() AS row_count FROM {table}"))?;
        let loaded = rows
            .first()
            .and_then(|row| row.get("row_count"))
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| protocol("QuestDB returned no loaded row count"))?;
        if loaded != expected {
            return Err(protocol(format!(
                "QuestDB loaded {loaded} rows into {table}, expected {expected}"
            )));
        }
        Ok(())
    }
}

impl Database for QuestDb {
    fn id(&self) -> &'static str {
        "questdb"
    }

    fn label(&self) -> &'static str {
        "QuestDB"
    }

    fn version(&self) -> Result<String> {
        Ok(self.version.clone())
    }

    fn prepare(&self, dataset: &Dataset) -> Result<()> {
        for table in ["events", "users", "wide_events"] {
            self.exec_sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        self.exec_sql("CREATE TABLE users(id LONG, name VARCHAR, region SYMBOL)")?;
        self.exec_sql(
            "CREATE TABLE events(id LONG, ts TIMESTAMP, user_id LONG, event_type SYMBOL, value DOUBLE)",
        )?;
        self.exec_sql(&format!(
            "CREATE TABLE wide_events({WIDE_EVENT_QUESTDB_COLUMNS})"
        ))?;

        let wide_schema = wide_events_schema();
        let mut events_chunks = 0u64;
        let mut wide_chunks = 0u64;
        dataset.for_each_csv_chunk(|table, bytes, loaded, total| {
            let schema = match table {
                "users" => USERS_SCHEMA,
                "events" => EVENTS_SCHEMA,
                "wide_events" => &wide_schema,
                other => return Err(protocol(format!("Unexpected QuestDB table {other}"))),
            };
            self.import_csv(table, schema, bytes)?;
            if table == "events" && total > EVENTS_CHUNK_ROWS {
                events_chunks += 1;
                if events_chunks.is_multiple_of(10) || loaded == total {
                    println!("  Loaded {loaded}/{total} events rows into QuestDB...");
                }
            } else if table == "wide_events" && total > WIDE_EVENTS_CHUNK_ROWS {
                wide_chunks += 1;
                if wide_chunks.is_multiple_of(40) || loaded == total {
                    println!("  Loaded {loaded}/{total} wide_events rows into QuestDB...");
                }
            }
            Ok(())
        })?;

        self.verify_row_count("users", USERS)?;
        if dataset.load_events {
            self.verify_row_count("events", dataset.rows)?;
        }
        if dataset.load_wide_events {
            self.verify_row_count("wide_events", dataset.rows)?;
        }
        Ok(())
    }

    fn scenario_sql<'a>(&self, scenario: &'a Scenario) -> Cow<'a, str> {
        Cow::Owned(translate_sql(&scenario.sql))
    }

    fn execute(&self, sql: &str, _monitor_memory: bool) -> Result<Execution> {
        let (rows, elapsed_ms) = self.exec_sql(sql)?;
        Ok(Execution {
            rows,
            elapsed_ms,
            memory_bytes: None,
            peak_thread_count: None,
        })
    }
}

fn wait_ready(agent: &ureq::Agent, base_url: &str) -> Result<()> {
    let url = format!("{base_url}/exec?query=SELECT%201");
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if agent
            .get(&url)
            .call()
            .is_ok_and(|response| response.status().is_success())
        {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    Err(io("QuestDB did not become ready within 60 seconds"))
}

fn parse_version(raw: &str) -> String {
    if let Some(after) = raw.strip_prefix("Build Information: ") {
        after.split(',').next().unwrap_or(after).trim().to_owned()
    } else {
        raw.trim().to_owned()
    }
}

fn wide_events_schema() -> String {
    let mut parts = vec![r#"{"name":"id","type":"LONG"}"#.to_owned()];
    for column in 1..=19 {
        parts.push(format!(r#"{{"name":"v{column:02}","type":"DOUBLE"}}"#));
    }
    format!("[{}]", parts.join(","))
}

fn decode_dataset(body: &JsonValue) -> Result<Vec<JsonValue>> {
    let Some(columns) = body.get("columns").and_then(JsonValue::as_array) else {
        return Ok(Vec::new());
    };
    let Some(dataset) = body.get("dataset").and_then(JsonValue::as_array) else {
        return Ok(Vec::new());
    };
    let mut column_specs = Vec::with_capacity(columns.len());
    for column in columns {
        let name = column
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| protocol("QuestDB column definition missing name"))?;
        let col_type = column
            .get("type")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        column_specs.push((name, col_type));
    }
    let mut rows = Vec::with_capacity(dataset.len());
    for record in dataset {
        let values = record
            .as_array()
            .ok_or_else(|| protocol("QuestDB dataset row is not a JSON array"))?;
        let mut object = BTreeMap::new();
        for ((name, col_type), value) in column_specs.iter().zip(values.iter()) {
            let normalized = if *col_type == "TIMESTAMP" {
                normalize_questdb_timestamp(value)
            } else {
                value.clone()
            };
            object.insert((*name).to_owned(), normalized);
        }
        rows.push(JsonValue::Object(object));
    }
    Ok(rows)
}

fn normalize_questdb_timestamp(value: &JsonValue) -> JsonValue {
    let Some(text) = value.as_str() else {
        return value.clone();
    };
    // QuestDB emits microsecond UTC ISO-8601 strings such as `2024-01-02T12:34:56.000000Z`.
    if let Some(trimmed) = text.strip_suffix(".000000Z")
        && trimmed.len() == 19
        && trimmed.as_bytes()[10] == b'T'
    {
        let mut normalized = trimmed.to_owned();
        let bytes = unsafe { normalized.as_bytes_mut() };
        bytes[10] = b' ';
        return JsonValue::String(normalized);
    }
    value.clone()
}

/**
 * Adapt shared SQL calls to QuestDB built-in functions while preserving SQL layout and literals.
 */
fn translate_sql(sql: &str) -> String {
    let Ok(tokens) = coordinator_sql::tokenize(sql) else {
        return sql.to_owned();
    };
    let mut output = String::with_capacity(sql.len() + 32);
    let mut cursor = 0usize;
    let mut index = 0usize;
    while index < tokens.len() {
        let token = &tokens[index];
        if index + 1 < tokens.len()
            && tokens[index + 1].kind == TokenKind::LParen
            && matches!(token.kind, TokenKind::Ident | TokenKind::Keyword(_))
        {
            let name = token.text(sql);
            if (name.eq_ignore_ascii_case("to_date") || name.eq_ignore_ascii_case("toDate"))
                && let Some(close) = find_matching_rparen(&tokens, index + 1)
            {
                let inner = sql[tokens[index + 1].end..tokens[close].start].trim();
                output.push_str(&sql[cursor..token.start]);
                output.push_str("to_str(");
                output.push_str(inner);
                output.push_str(", 'yyyy-MM-dd')");
                cursor = tokens[close].end;
                index = close + 1;
                continue;
            }
            if name.eq_ignore_ascii_case("to_hour") || name.eq_ignore_ascii_case("toHour") {
                output.push_str(&sql[cursor..token.start]);
                output.push_str("hour");
                cursor = token.end;
                index += 1;
                continue;
            }
        }
        index += 1;
    }
    output.push_str(&sql[cursor..]);
    output
}

fn find_matching_rparen(tokens: &[coordinator_sql::Token], open_index: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(open_index) {
        match token.kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }
    None
}

fn percent_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len() + 32);
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push(hex_digit(byte >> 4));
            encoded.push(hex_digit(byte & 0x0f));
        }
    }
    encoded
}

fn hex_digit(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + (nibble - 10)) as char,
    }
}
