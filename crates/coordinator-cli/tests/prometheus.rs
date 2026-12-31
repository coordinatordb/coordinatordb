/*!
 * End-to-end integration tests for the dedicated Prometheus `/metrics` HTTP exporter:
 * disabled-by-default behavior, independence from `<http>`, custom `<path>`, HTTP method
 * and 404/405 handling, Basic Auth with `ADMIN` and `SYSTEM` privileges, live query
 * / error / histogram / transaction / cache / disk / async_insert / spill metrics (with
 * `query_log` disabled and enabled), and `<include_tables>` toggling.
 */

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BINARY: &str = env!("CARGO_BIN_EXE_coordinatordb");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

fn temp_directory(tag: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "coordinator_prom_cli_{tag}_{}_{}_{}",
        std::process::id(),
        nonce,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct PromServerInstance {
    child: Child,
    tcp_addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    prom_addr: Option<SocketAddr>,
    prom_path: Option<String>,
    startup_logs: Vec<String>,
    dir: PathBuf,
    _stderr_drain: thread::JoinHandle<()>,
}

impl PromServerInstance {
    fn start(tag: &str, http_enabled: bool, extra_xml: &str, env: &[(&str, &str)]) -> Self {
        let dir = temp_directory(tag);
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let http_section = if http_enabled {
            "<http><enabled>true</enabled><host>127.0.0.1</host><port>0</port></http>"
        } else {
            "<http><enabled>false</enabled></http>"
        };
        let config_path = dir.join("config.xml");
        let config_xml = format!(
            "<coordinator>\n\
               <storage><data_dir>{}</data_dir></storage>\n\
               <native><host>127.0.0.1</host><port>0</port></native>\n\
               {http_section}\n\
               {extra_xml}\n\
             </coordinator>\n",
            data_dir.display()
        );
        std::fs::write(&config_path, config_xml).unwrap();

        let mut command = Command::new(BINARY);
        command
            .arg("serve")
            .arg("--config")
            .arg(&config_path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("spawn coordinatordb serve");

        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::channel::<String>();
        let drain = thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });

        let deadline = Instant::now() + STARTUP_TIMEOUT;
        let mut tcp_addr: Option<SocketAddr> = None;
        let mut http_addr: Option<SocketAddr> = None;
        let mut prom_addr: Option<SocketAddr> = None;
        let mut prom_path: Option<String> = None;
        let mut logs = Vec::new();
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(rem.min(Duration::from_millis(200))) {
                Ok(line) => {
                    if let Some((_, rest)) =
                        line.split_once("Listening for native protocol (tcp): ")
                    {
                        tcp_addr = rest.trim().parse().ok();
                    }
                    if let Some((_, rest)) = line.split_once("Listening for HTTP protocol (http): ")
                    {
                        http_addr = rest.trim().parse().ok();
                    }
                    if let Some((_, rest)) =
                        line.split_once("Listening for Prometheus metrics on http://")
                    {
                        let trimmed = rest.trim();
                        if let Some(slash) = trimmed.find('/') {
                            prom_addr = trimmed[..slash].parse().ok();
                            prom_path = Some(trimmed[slash..].to_owned());
                        }
                    }
                    let ready = line.contains("Ready for connections.");
                    logs.push(line);
                    if ready {
                        break;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }

        let Some(tcp_addr) = tcp_addr else {
            let _ = child.kill();
            let _ = child.wait();
            panic!("server failed to start:\n{}", logs.join("\n"));
        };

        Self {
            child,
            tcp_addr,
            http_addr,
            prom_addr,
            prom_path,
            startup_logs: logs,
            dir,
            _stderr_drain: drain,
        }
    }

    fn tcp_url(&self) -> String {
        format!("coordinatordb://{}/default", self.tcp_addr)
    }

    fn query_tcp(&self, sql: &str) -> std::process::Output {
        Command::new(BINARY)
            .arg("--tcp")
            .arg(self.tcp_url())
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinatordb --query")
    }

    fn query_tcp_ok(&self, sql: &str) -> String {
        let out = self.query_tcp(sql);
        assert!(
            out.status.success(),
            "TCP query failed: `{sql}`\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn query_tcp_as_ok(&self, user: &str, password: &str, sql: &str) -> String {
        let url = format!(
            "coordinatordb://{user}:{password}@{}/default",
            self.tcp_addr
        );
        let out = Command::new(BINARY)
            .arg("--tcp")
            .arg(url)
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinatordb --query");
        assert!(
            out.status.success(),
            "TCP query as {user} failed: `{sql}`\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }
}

impl Drop for PromServerInstance {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct HttpResponse {
    status: u16,
    headers: HashMap<String, String>,
    body: String,
}

fn raw_http_request(
    addr: SocketAddr,
    method: &str,
    target: &str,
    auth: Option<(&str, &str)>,
    body: Option<&str>,
) -> HttpResponse {
    let mut stream = TcpStream::connect(addr).expect("connect to HTTP listener");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let payload = body.unwrap_or("");
    let mut req = format!(
        "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if let Some((user, pass)) = auth {
        let encoded = BASE64.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Authorization: Basic {encoded}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(payload);
    stream.write_all(req.as_bytes()).unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (head, body_str) = text.split_once("\r\n\r\n").unwrap_or((text.as_ref(), ""));
    let mut lines = head.lines();
    let status_line = lines.next().expect("HTTP status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("HTTP status code")
        .parse()
        .expect("numeric status code");
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let decoded_body = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.eq_ignore_ascii_case("chunked"))
    {
        decode_chunked(body_str)
    } else {
        body_str.to_owned()
    };
    HttpResponse {
        status,
        headers,
        body: decoded_body,
    }
}

fn decode_chunked(mut input: &str) -> String {
    let mut out = String::new();
    while let Some((size_hex, rest)) = input.split_once("\r\n") {
        let Ok(size) = usize::from_str_radix(size_hex.trim(), 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        if rest.len() < size {
            out.push_str(rest);
            break;
        }
        out.push_str(&rest[..size]);
        input = rest[size..].strip_prefix("\r\n").unwrap_or("");
    }
    out
}

fn parse_metric_samples(body: &str) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    let mut seen_help = HashSet::new();
    let mut seen_type = HashSet::new();
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                seen_help.insert(name.clone()),
                "duplicate # HELP for {name}"
            );
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                seen_type.insert(name.clone()),
                "duplicate # TYPE for {name}"
            );
        } else if !line.is_empty() {
            let (metric, val_str) = line.rsplit_once(' ').expect("sample line format");
            let value: f64 = val_str.parse().expect("parse sample value");
            out.insert(metric.to_owned(), value);
        }
    }
    assert_eq!(
        seen_help, seen_type,
        "mismatched # HELP and # TYPE families"
    );
    out
}

#[test]
fn prometheus_is_disabled_by_default() {
    let srv = PromServerInstance::start("disabled", false, "", &[]);
    assert!(srv.prom_addr.is_none());
    assert!(
        !srv.startup_logs
            .iter()
            .any(|line| line.contains("Listening for Prometheus metrics"))
    );
}

#[test]
fn prometheus_runs_independently_of_http_and_enforces_path_and_methods() {
    let srv = PromServerInstance::start(
        "independent",
        false,
        "<metrics>\n\
           <prometheus>\n\
             <enabled>true</enabled>\n\
             <host>127.0.0.1</host>\n\
             <port>0</port>\n\
             <path>/custom/prom</path>\n\
           </prometheus>\n\
         </metrics>",
        &[],
    );
    assert!(srv.http_addr.is_none(), "HTTP should be disabled");
    let prom_addr = srv.prom_addr.expect("Prometheus listener should bind");
    assert_eq!(srv.prom_path.as_deref(), Some("/custom/prom"));

    let get_ok = raw_http_request(prom_addr, "GET", "/custom/prom", None, None);
    assert_eq!(get_ok.status, 200);
    assert_eq!(
        get_ok.headers.get("content-type").map(String::as_str),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert_eq!(
        get_ok.headers.get("cache-control").map(String::as_str),
        Some("no-store")
    );
    let samples = parse_metric_samples(&get_ok.body);
    assert!(samples.contains_key("coordinatordb_uptime_seconds"));
    assert_eq!(samples.get("coordinatordb_server_ready"), Some(&1.0));
    assert!(samples.contains_key("coordinatordb_memory_tracked_bytes"));

    let head_ok = raw_http_request(prom_addr, "HEAD", "/custom/prom", None, None);
    assert_eq!(head_ok.status, 200);
    assert_eq!(
        head_ok.headers.get("content-type").map(String::as_str),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert!(head_ok.body.is_empty());

    let post_405 = raw_http_request(prom_addr, "POST", "/custom/prom", None, None);
    assert_eq!(post_405.status, 405);
    assert_eq!(
        post_405.headers.get("allow").map(String::as_str),
        Some("GET, HEAD")
    );

    let wrong_path = raw_http_request(prom_addr, "GET", "/metrics", None, None);
    assert_eq!(wrong_path.status, 404);
}

#[test]
fn prometheus_require_auth_enforces_basic_auth_and_system_or_admin_privilege() {
    let srv = PromServerInstance::start(
        "auth",
        false,
        "<metrics>\n\
           <prometheus>\n\
             <enabled>true</enabled>\n\
             <host>127.0.0.1</host>\n\
             <port>0</port>\n\
             <require_auth>true</require_auth>\n\
           </prometheus>\n\
         </metrics>",
        &[
            ("COORDINATORDB_ADMIN_USER", "admin"),
            ("COORDINATORDB_ADMIN_PASSWORD", "admin-pass"),
        ],
    );
    srv.query_tcp_as_ok(
        "admin",
        "admin-pass",
        "CREATE ROLE sys_ops; \
         GRANT SYSTEM ON *.* TO sys_ops; \
         CREATE USER ops WITH PASSWORD 'ops-pass'; \
         GRANT sys_ops TO ops; \
         CREATE ROLE reader_role; \
         GRANT SELECT ON default.* TO reader_role; \
         CREATE USER reader WITH PASSWORD 'reader-pass'; \
         GRANT reader_role TO reader",
    );
    let prom_addr = srv.prom_addr.expect("Prometheus listener should bind");

    // 1. Missing credentials -> 401 with Basic challenge.
    let no_creds = raw_http_request(prom_addr, "GET", "/metrics", None, None);
    assert_eq!(no_creds.status, 401);
    assert_eq!(
        no_creds.headers.get("www-authenticate").map(String::as_str),
        Some("Basic realm=\"CoordinatorDB\"")
    );

    // 2. Wrong password -> 401.
    let bad_pass = raw_http_request(prom_addr, "GET", "/metrics", Some(("admin", "wrong")), None);
    assert_eq!(bad_pass.status, 401);

    // 3. Regular user without SYSTEM privilege -> 403.
    let forbidden = raw_http_request(
        prom_addr,
        "GET",
        "/metrics",
        Some(("reader", "reader-pass")),
        None,
    );
    assert_eq!(forbidden.status, 403);

    // 4. User with SYSTEM privilege -> 200.
    let ops_ok = raw_http_request(
        prom_addr,
        "GET",
        "/metrics",
        Some(("ops", "ops-pass")),
        None,
    );
    assert_eq!(ops_ok.status, 200);

    // 5. Admin user -> 200, and verify all 3 prior auth/authz failures were recorded.
    let admin_ok = raw_http_request(
        prom_addr,
        "GET",
        "/metrics",
        Some(("admin", "admin-pass")),
        None,
    );
    assert_eq!(admin_ok.status, 200);
    let samples = parse_metric_samples(&admin_ok.body);
    assert_eq!(
        samples.get("coordinatordb_auth_failures_total{interface=\"prometheus\"}"),
        Some(&3.0)
    );
}

#[test]
fn prometheus_tracks_queries_errors_transactions_async_insert_spill_and_include_tables() {
    for (tag, query_log_enabled, include_tables) in [
        ("metrics_no_qlog", false, false),
        ("metrics_with_qlog_and_tables", true, true),
    ] {
        let extra = format!(
            "<query_log><enabled>{query_log_enabled}</enabled></query_log>\n\
             <async_insert>\n\
               <enabled>true</enabled>\n\
               <wait_for_async_insert>true</wait_for_async_insert>\n\
               <busy_timeout_ms>50</busy_timeout_ms>\n\
             </async_insert>\n\
             <metrics>\n\
               <prometheus>\n\
                 <enabled>true</enabled>\n\
                 <host>127.0.0.1</host>\n\
                 <port>0</port>\n\
                 <include_tables>{include_tables}</include_tables>\n\
               </prometheus>\n\
             </metrics>"
        );
        let srv = PromServerInstance::start(tag, true, &extra, &[]);
        let prom_addr = srv.prom_addr.expect("Prometheus listener should bind");
        let http_addr = srv.http_addr.expect("HTTP listener should bind");

        // Create table and insert rows via Native TCP (async_insert enabled -> exercises async insert flush).
        srv.query_tcp_ok("CREATE TABLE events (id Int64, payload String) ORDER BY id");
        srv.query_tcp_ok("INSERT INTO events VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");
        // Run a SELECT via HTTP and verify exact count.
        let http_sel = raw_http_request(
            http_addr,
            "GET",
            "/?query=SELECT+count()+FROM+events",
            None,
            None,
        );
        assert_eq!(http_sel.status, 200);
        assert_eq!(http_sel.body.trim(), "3");

        // Trigger a SQL error via HTTP (`UnknownTable` -> ErrorCategory::Sql).
        let http_err = raw_http_request(
            http_addr,
            "GET",
            "/?query=SELECT+*+FROM+no_such_table",
            None,
            None,
        );
        assert_eq!(http_err.status, 400);

        // Force an external sort spill (no LIMIT, so SortBuffer cannot stay in a tiny Top-N heap).
        let spill_out = srv.query_tcp_ok(
            "SELECT number, repeat('x', 256) AS pad FROM numbers(500) ORDER BY pad DESC, number DESC SETTINGS max_sort_memory = 4096",
        );
        assert_eq!(spill_out.lines().count(), 500);

        // Open a stateful HTTP transaction so active_sessions and active_local tx are > 0 during scrape.
        let begin_res = raw_http_request(
            http_addr,
            "POST",
            "/?session_id=prom-tx-1",
            None,
            Some("BEGIN"),
        );
        assert_eq!(begin_res.status, 200);
        let tx_insert = raw_http_request(
            http_addr,
            "POST",
            "/?session_id=prom-tx-1",
            None,
            Some("INSERT INTO events VALUES (4, 'delta')"),
        );
        assert_eq!(tx_insert.status, 200);

        // Scrape /metrics while the stateful session & transaction are open.
        let scrape = raw_http_request(prom_addr, "GET", "/metrics", None, None);
        assert_eq!(scrape.status, 200);
        let samples = parse_metric_samples(&scrape.body);

        // Query counters & no double-counting regardless of query_log_enabled.
        assert_eq!(
            samples.get(
                "coordinatordb_queries_total{status=\"ok\",kind=\"select\",interface=\"http\"}"
            ),
            Some(&1.0),
            "HTTP SELECT should be counted exactly once (query_log={query_log_enabled})\n{}",
            scrape.body
        );
        assert_eq!(
            samples.get(
                "coordinatordb_queries_total{status=\"error\",kind=\"select\",interface=\"http\"}"
            ),
            Some(&1.0),
            "HTTP SELECT error should be counted exactly once"
        );
        assert!(
            samples
                .get("coordinatordb_query_errors_total{category=\"sql\"}")
                .copied()
                .unwrap_or(0.0)
                >= 1.0
        );
        // Histogram count and +Inf bucket match exact total HTTP SELECT count (1 ok + 1 error = 2).
        let hist_count = samples
            .get("coordinatordb_query_duration_seconds_count{kind=\"select\",interface=\"http\"}")
            .copied()
            .expect("HTTP select histogram count");
        let hist_inf = samples
            .get("coordinatordb_query_duration_seconds_bucket{kind=\"select\",interface=\"http\",le=\"+Inf\"}")
            .copied()
            .expect("HTTP select histogram +Inf");
        assert_eq!(hist_count, 2.0);
        assert_eq!(hist_inf, hist_count);

        // Rows read/written, caches, disks, async insert, sessions, transactions, spill.
        assert!(
            samples
                .get("coordinatordb_query_rows_read_total")
                .copied()
                .unwrap_or(0.0)
                >= 3.0
        );
        assert!(
            samples
                .get("coordinatordb_query_rows_written_total")
                .copied()
                .unwrap_or(0.0)
                >= 3.0
        );
        assert!(samples.contains_key("coordinatordb_cache_capacity_bytes{cache=\"part_cache\"}"));
        assert!(
            samples
                .contains_key("coordinatordb_cache_capacity_bytes{cache=\"uncompressed_cache\"}")
        );
        assert!(
            samples
                .get("coordinatordb_disk_total_bytes{disk=\"default\",type=\"local\"}")
                .copied()
                .unwrap_or(0.0)
                > 0.0
        );
        assert_eq!(
            samples.get("coordinatordb_async_insert_enabled"),
            Some(&1.0)
        );
        assert!(
            samples
                .get("coordinatordb_async_insert_flushed_rows_total")
                .copied()
                .unwrap_or(0.0)
                >= 3.0
        );
        assert_eq!(
            samples.get("coordinatordb_http_sessions_active"),
            Some(&1.0)
        );
        assert_eq!(samples.get("coordinatordb_transactions_active"), Some(&1.0));
        assert!(
            samples
                .get("coordinatordb_spill_bytes_total{operator=\"sort\"}")
                .copied()
                .unwrap_or(0.0)
                > 0.0
        );
        assert!(
            samples
                .get("coordinatordb_spill_files_total")
                .copied()
                .unwrap_or(0.0)
                >= 1.0
        );

        // Storage summary and include_tables toggle.
        assert_eq!(samples.get("coordinatordb_tables"), Some(&1.0));
        if include_tables {
            assert_eq!(
                samples.get("coordinatordb_table_rows{database=\"default\",table=\"events\"}"),
                Some(&3.0)
            );
            assert!(
                samples
                    .get("coordinatordb_table_parts_active{database=\"default\",table=\"events\"}")
                    .copied()
                    .unwrap_or(0.0)
                    >= 1.0
            );
            assert!(
                samples
                    .get("coordinatordb_table_bytes{database=\"default\",table=\"events\"}")
                    .copied()
                    .unwrap_or(0.0)
                    > 0.0
            );
        } else {
            assert!(
                !samples
                    .keys()
                    .any(|key| key.starts_with("coordinatordb_table_")),
                "per-table metrics must be omitted when include_tables=false"
            );
        }

        // Clean up stateful session.
        let close_res = raw_http_request(
            http_addr,
            "POST",
            "/?session_id=prom-tx-1",
            None,
            Some("ROLLBACK"),
        );
        assert_eq!(close_res.status, 200);
    }
}
