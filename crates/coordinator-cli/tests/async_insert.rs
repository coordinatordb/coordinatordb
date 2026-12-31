/*!
 * End-to-end tests for asynchronous insert buffering (`async_insert`) over HTTP, Native TCP,
 * `config.xml` `<async_insert>`, graceful `SIGTERM` shutdown, and multi-shard cluster mode.
 */

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, mpsc};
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
        "coordinator_async_cli_{tag}_{}_{}_{}",
        std::process::id(),
        nonce,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn pick_free_port() -> u16 {
    // Allocate strictly below both Linux (32768..60999) and macOS (49152..65535) ephemeral ranges
    // so concurrent test clients or port-0 listeners cannot steal a port before the server binds it.
    const RANGE_START: u16 = 20_000;
    const RANGE_LEN: u16 = 12_000;
    static NEXT: OnceLock<AtomicU16> = OnceLock::new();
    static USED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let next = NEXT.get_or_init(|| {
        let seed = ((std::process::id() as u32).wrapping_mul(389) % u32::from(RANGE_LEN)) as u16;
        AtomicU16::new(seed)
    });
    let used = USED.get_or_init(|| Mutex::new(HashSet::new()));
    for _ in 0..RANGE_LEN {
        let offset = next.fetch_add(1, Ordering::Relaxed) % RANGE_LEN;
        let port = RANGE_START + offset;
        let mut guard = used.lock().unwrap();
        if !guard.insert(port) {
            continue;
        }
        drop(guard);
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!(
        "exhausted free test ports in {RANGE_START}..{}",
        RANGE_START + RANGE_LEN
    );
}

struct ServerInstance {
    child: Child,
    tcp_addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    dir: PathBuf,
    cleanup_dir: bool,
    _stderr_drain: thread::JoinHandle<()>,
}

impl ServerInstance {
    fn start(
        dir: PathBuf,
        tcp_port: u16,
        http_enabled: bool,
        extra_xml: &str,
        cleanup_dir: bool,
    ) -> Self {
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let config_path = dir.join("config.xml");
        let http_section = if http_enabled {
            "<http><enabled>true</enabled><host>127.0.0.1</host><port>0</port></http>"
        } else {
            "<http><enabled>false</enabled></http>"
        };
        let config_xml = format!(
            "<coordinator>\n\
               <storage><data_dir>{}</data_dir></storage>\n\
               <native><host>127.0.0.1</host><port>{tcp_port}</port></native>\n\
               {http_section}\n\
               {extra_xml}\n\
             </coordinator>\n",
            data_dir.display()
        );
        std::fs::write(&config_path, config_xml).unwrap();

        let mut child = Command::new(BINARY)
            .arg("serve")
            .arg("--config")
            .arg(&config_path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn coordinatordb serve");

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
            dir,
            cleanup_dir,
            _stderr_drain: drain,
        }
    }

    fn url(&self) -> String {
        format!("coordinatordb://{}/default", self.tcp_addr)
    }

    fn query_with_args(&self, extra_args: &[&str], sql: &str) -> Output {
        Command::new(BINARY)
            .arg("--tcp")
            .arg(self.url())
            .args(extra_args)
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinatordb --query")
    }

    fn query_ok(&self, sql: &str) -> String {
        let out = self.query_with_args(&[], sql);
        assert!(
            out.status.success(),
            "query failed: `{sql}`\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn query_args_ok(&self, extra_args: &[&str], sql: &str) -> String {
        let out = self.query_with_args(extra_args, sql);
        assert!(
            out.status.success(),
            "query with args {extra_args:?} failed: `{sql}`\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn query_stdin_ok(&self, sql: &str, stdin_bytes: &[u8]) -> String {
        let mut child = Command::new(BINARY)
            .arg("--tcp")
            .arg(self.url())
            .arg("--query")
            .arg(sql)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn coordinatordb --query with stdin");
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(stdin_bytes).unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "stdin query failed: `{sql}`\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn client_session_ok(&self, script: &str) -> String {
        let mut child = Command::new(BINARY)
            .arg("client")
            .arg("--tcp")
            .arg(self.url())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn coordinatordb client");
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(script.as_bytes()).unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "client session failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }
}

impl Drop for ServerInstance {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if self.cleanup_dir {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    body: &[u8],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let req = format!(
        "{method} {path_and_query} HTTP/1.1\r\n\
         Host: 127.0.0.1\r\n\
         Connection: close\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    if !body.is_empty() {
        stream.write_all(body).unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, payload) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, payload.trim().to_owned())
}

#[test]
fn http_async_insert_url_settings_and_status_codes() {
    let dir = temp_directory("http");
    let server = ServerInstance::start(
        dir,
        pick_free_port(),
        true,
        "<async_insert>\
           <max_data_size>2048</max_data_size>\
           <max_queue_memory>2048</max_queue_memory>\
           <busy_timeout_ms>60000</busy_timeout_ms>\
         </async_insert>",
        true,
    );
    let http = server.http_addr.expect("HTTP enabled");

    server.query_ok(
        "CREATE TABLE http_events (id UInt64, msg String) ENGINE = ColumnStore ORDER BY id",
    );

    // 1. Streaming json_lines INSERT with URL async_insert=1&wait_for_async_insert=0.
    let (status, body) = http_request(
        http,
        "POST",
        "/?query=INSERT+INTO+http_events+FORMAT+json_lines&async_insert=1&wait_for_async_insert=0",
        b"{\"id\":1,\"msg\":\"a\"}\n{\"id\":2,\"msg\":\"b\"}\n",
    );
    assert_eq!(status, 200, "unexpected HTTP response: {body}");

    // 2. Plain SQL POST / with URL async_insert=1&wait_for_async_insert=0 coalesces in same bucket.
    let (status, body) = http_request(
        http,
        "POST",
        "/?async_insert=1&wait_for_async_insert=0",
        b"INSERT INTO http_events VALUES (3, 'c')",
    );
    assert_eq!(status, 200, "POST / SQL async insert failed: {body}");

    // 3. Explicit SYSTEM FLUSH ASYNC INSERT QUEUE makes buffered rows visible.
    let (status, body) = http_request(
        http,
        "POST",
        "/?query=SYSTEM+FLUSH+ASYNC+INSERT+QUEUE+http_events",
        b"",
    );
    assert_eq!(status, 200, "flush failed: {body}");

    let (status, count) = http_request(http, "GET", "/?query=SELECT+count()+FROM+http_events", b"");
    assert_eq!(status, 200);
    assert_eq!(count, "3");

    // 4. Waiting POST / with short busy_timeout_ms commits before returning 200.
    let (status, body) = http_request(
        http,
        "POST",
        "/?async_insert=1&wait_for_async_insert=1&async_insert_busy_timeout_ms=40",
        b"INSERT INTO http_events VALUES (4, 'd')",
    );
    assert_eq!(status, 200, "waiting POST / failed: {body}");
    let (status, count) = http_request(http, "GET", "/?query=SELECT+count()+FROM+http_events", b"");
    assert_eq!(status, 200);
    assert_eq!(count, "4");

    // 5. Oversized fire-and-forget payload exceeding max_queue_memory returns HTTP 503.
    let big = format!("INSERT INTO http_events VALUES (5, '{}')", "z".repeat(4096));
    let (status, body) = http_request(
        http,
        "POST",
        "/?async_insert=1&wait_for_async_insert=0",
        big.as_bytes(),
    );
    assert_eq!(
        status, 503,
        "expected 503 Service Unavailable, got {status}: {body}"
    );
    assert!(body.contains("ASYNC_INSERT_QUEUE_FULL"), "{body}");

    // 6. Waiting request whose wait_for_async_insert_timeout expires returns HTTP 504.
    let (status, body) = http_request(
        http,
        "POST",
        "/?async_insert=1&wait_for_async_insert=1&wait_for_async_insert_timeout=1&async_insert_busy_timeout_ms=60000&async_insert_stale_timeout_ms=0",
        b"INSERT INTO http_events VALUES (6, 'slow')",
    );
    assert_eq!(
        status, 504,
        "expected 504 Gateway Timeout, got {status}: {body}"
    );
    assert!(body.contains("ASYNC_INSERT_TIMEOUT"), "{body}");
    // Timed-out entry remains queued and becomes visible after manual flush.
    let (status, body) = http_request(
        http,
        "POST",
        "/?query=SYSTEM+FLUSH+ASYNC+INSERT+QUEUE+http_events",
        b"",
    );
    assert_eq!(status, 200, "flush after timeout failed: {body}");
    let (status, count) = http_request(http, "GET", "/?query=SELECT+count()+FROM+http_events", b"");
    assert_eq!(status, 200);
    assert_eq!(count, "5");

    // 7. Unknown URL parameter returns HTTP 400 InvalidArgument; bad setting value returns 400.
    let (status, body) = http_request(http, "GET", "/?query=SELECT+1&bogus_param=1", b"");
    assert_eq!(status, 400, "expected 400, got {status}: {body}");
    assert!(body.contains("INVALID_ARGUMENT"), "{body}");

    let (status, body) = http_request(http, "GET", "/?query=SELECT+1&async_insert=maybe", b"");
    assert_eq!(status, 400, "expected 400, got {status}: {body}");
    assert!(body.contains("INVALID_SETTING_VALUE"), "{body}");
}

#[test]
fn native_tcp_settings_streaming_stateful_and_graceful_shutdown_flush() {
    let dir = temp_directory("shutdown_flush");
    let extra_xml = "<async_insert>\
                       <enabled>true</enabled>\
                       <wait_for_async_insert>false</wait_for_async_insert>\
                       <busy_timeout_ms>60000</busy_timeout_ms>\
                     </async_insert>";

    {
        let mut server =
            ServerInstance::start(dir.clone(), pick_free_port(), false, extra_xml, false);
        server.query_ok("CREATE TABLE persist_t (id UInt64) ENGINE = ColumnStore ORDER BY id");

        // 1. Inherits <async_insert><enabled>true</enabled><wait_for_async_insert>false</wait_for_async_insert>.
        server.query_ok("INSERT INTO persist_t VALUES (1), (2)");

        // 2. Explicit statement SETTINGS over Native TCP.
        server.query_ok(
            "INSERT INTO persist_t SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (3)",
        );

        // 3. REQUEST_QUERY_SETTINGS via CLI setting flags over Native TCP.
        server.query_args_ok(
            &[
                "--async_insert",
                "1",
                "--wait_for_async_insert",
                "0",
                "--async_insert_busy_timeout_ms",
                "60000",
            ],
            "INSERT INTO persist_t VALUES (4)",
        );

        // 4. REQUEST_INSERT streaming json_lines over Native TCP with async_insert SETTINGS.
        server.query_stdin_ok(
            "INSERT INTO persist_t SETTINGS async_insert = 1, wait_for_async_insert = 0 FORMAT json_lines",
            b"{\"id\":5}\n{\"id\":6}\n",
        );

        // 5. Stateful Native TCP session using SET async_insert = 1.
        server.client_session_ok(
            "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000;\n\
             INSERT INTO persist_t VALUES (7);\n",
        );

        #[cfg(unix)]
        {
            let pid = server.child.id().to_string();
            let status = Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .expect("send SIGTERM");
            assert!(status.success());
            let exited = server.child.wait().expect("wait for graceful shutdown");
            assert!(exited.success(), "server did not exit cleanly on SIGTERM");
        }
        #[cfg(not(unix))]
        {
            server.query_ok("SYSTEM FLUSH ASYNC INSERT QUEUE persist_t");
        }
    }

    // Restart server on same data directory and confirm shutdown flushed all 7 buffered rows durably.
    let restarted = ServerInstance::start(dir, pick_free_port(), false, extra_xml, true);
    assert_eq!(restarted.query_ok("SELECT count() FROM persist_t"), "7");
}

#[test]
fn cluster_async_insert_propagates_session_settings_and_flushes_all_shards() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let addr2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();

    let n2_xml = "<cluster>\
                    <self><id>shard-2</id><secret>sec-2</secret></self>\
                  </cluster>\
                  <async_insert><busy_timeout_ms>60000</busy_timeout_ms></async_insert>";
    let _n2 = ServerInstance::start(temp_directory("cluster_n2"), p2, false, n2_xml, true);

    let n1_xml = format!(
        "<cluster>\
           <self><id>shard-1</id><secret>sec-1</secret><max_disk_usage_percent>1</max_disk_usage_percent></self>\
           <defaults><max_disk_usage_percent>99</max_disk_usage_percent><placement>most_free</placement><on_node_error>fail</on_node_error><timeout_ms>3000</timeout_ms><health_interval_ms>500</health_interval_ms></defaults>\
           <nodes>\
             <node><id>shard-2</id><address>{addr2}</address><secret>sec-2</secret></node>\
           </nodes>\
         </cluster>\
         <async_insert><busy_timeout_ms>60000</busy_timeout_ms></async_insert>"
    );
    let n1 = ServerInstance::start(temp_directory("cluster_n1"), p1, false, &n1_xml, true);

    thread::sleep(Duration::from_millis(600));

    n1.query_ok(
        "CREATE TABLE dist_events (id UInt64, src String) ENGINE = ColumnStore ORDER BY id",
    );

    // Session SET async_insert = 1, wait_for_async_insert = 0 propagates to remote shard on routed INSERT ... VALUES.
    n1.query_ok(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000; \
         INSERT INTO dist_events VALUES (1, 'values'), (2, 'values')",
    );

    // Streaming INSERT ... FORMAT json_lines with SETTINGS also routes and buffers on remote shard.
    n1.query_stdin_ok(
        "INSERT INTO dist_events SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000 FORMAT json_lines",
        b"{\"id\":3,\"src\":\"json\"}\n{\"id\":4,\"src\":\"json\"}\n",
    );

    // Table-scoped SYSTEM FLUSH ASYNC INSERT QUEUE broadcasts to all shards so distributed SELECT sees all rows.
    n1.query_ok("SYSTEM FLUSH ASYNC INSERT QUEUE dist_events");
    assert_eq!(n1.query_ok("SELECT count() FROM dist_events"), "4");

    // Global SYSTEM FLUSH ASYNC INSERT QUEUE (without table name) also flushes all shards.
    n1.query_ok(
        "INSERT INTO dist_events SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000 VALUES (5, 'global')",
    );
    n1.query_ok("SYSTEM FLUSH ASYNC INSERT QUEUE");
    assert_eq!(n1.query_ok("SELECT count() FROM dist_events"), "5");
}
