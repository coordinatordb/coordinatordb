/*!
 * End-to-end multi-node tests for `coordinator-db serve`.
 *
 * Launches real `coordinator-db serve` processes wired together via `<cluster>` in
 * `config.xml` (with personal per-server `<self><secret>` keys and optional `<replicas>`)
 * and verifies disk-aware `INSERT` placement (`most_free`), distributed `SELECT` / `bm25`
 * full-text search / aggregates, `UPDATE ... WHERE` and `DELETE ... WHERE` broadcast, loop
 * prevention in bidirectional meshes, fault tolerance (`skip` vs `fail`), automatic read
 * fallback to replicas, per-node secret authentication, live `system.nodes` introspection,
 * lazy schema catch-up, streaming formatted `INSERT`, HTTP SQL, and disk-threshold limits.
 */

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BINARY: &str = env!("CARGO_BIN_EXE_coordinator-db");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

fn temp_directory(tag: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "coordinator_nodes_{tag}_{}_{}_{}",
        std::process::id(),
        nonce,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct NodeProcess {
    child: Child,
    tcp_addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    _dir: PathBuf,
    _stderr_drain: thread::JoinHandle<()>,
}

impl NodeProcess {
    fn start(dir: PathBuf, tcp_port: u16, http_enabled: bool, nodes_xml: &str) -> Self {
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
               <storage>\n\
                 <data_dir>{}</data_dir>\n\
               </storage>\n\
               <native>\n\
                 <host>127.0.0.1</host>\n\
                 <port>{tcp_port}</port>\n\
               </native>\n\
               {http_section}\n\
               {nodes_xml}\n\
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
            .expect("spawn coordinator-db serve");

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
        let mut log_lines = Vec::new();
        while Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(remaining.min(Duration::from_millis(200))) {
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
                    log_lines.push(line);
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
            panic!(
                "coordinator-db serve did not report listening port.\nLogs:\n{}",
                log_lines.join("\n")
            );
        };

        Self {
            child,
            tcp_addr,
            http_addr,
            _dir: dir,
            _stderr_drain: drain,
        }
    }

    fn url(&self) -> String {
        format!("coordinatordb://{}/default", self.tcp_addr)
    }

    fn query(&self, sql: &str) -> Output {
        Command::new(BINARY)
            .arg("--tcp")
            .arg(self.url())
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinator-db --query")
    }

    fn query_ok(&self, sql: &str) -> String {
        let out = self.query(sql);
        assert!(
            out.status.success(),
            "query failed on {}: `{sql}`\nstdout: {}\nstderr: {}",
            self.tcp_addr,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self._dir);
    }
}

struct RemoteSpec<'a> {
    id: &'a str,
    addr: SocketAddr,
    secret: Option<&'a str>,
    replicas: &'a [(&'a str, SocketAddr, Option<&'a str>)],
}

fn self_only_nodes_block(id: &str, secret: &str) -> String {
    format!(
        "<cluster>\n\
           <self>\n\
             <id>{id}</id>\n\
             <secret>{secret}</secret>\n\
           </self>\n\
         </cluster>"
    )
}

fn cluster_nodes_block(
    self_id: &str,
    self_secret: Option<&str>,
    placement: &str,
    on_node_error: &str,
    max_pct: u8,
    remotes: &[RemoteSpec<'_>],
) -> String {
    let mut xml = String::from("<cluster>\n  <self>\n");
    xml.push_str(&format!("    <id>{self_id}</id>\n"));
    if let Some(secret) = self_secret {
        xml.push_str(&format!("    <secret>{secret}</secret>\n"));
    }
    xml.push_str("  </self>\n");
    xml.push_str(&format!(
        "  <defaults>\n\
             <max_disk_usage_percent>{max_pct}</max_disk_usage_percent>\n\
             <placement>{placement}</placement>\n\
             <on_node_error>{on_node_error}</on_node_error>\n\
             <timeout_ms>1500</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
           </defaults>\n"
    ));
    if !remotes.is_empty() {
        xml.push_str("  <nodes>\n");
        for remote in remotes {
            xml.push_str("    <node>\n");
            xml.push_str(&format!("      <id>{}</id>\n", remote.id));
            xml.push_str(&format!("      <address>{}</address>\n", remote.addr));
            if let Some(secret) = remote.secret {
                xml.push_str(&format!("      <secret>{secret}</secret>\n"));
            }
            if !remote.replicas.is_empty() {
                xml.push_str("      <replicas>\n");
                for (rep_id, rep_addr, rep_secret) in remote.replicas {
                    xml.push_str("        <replica>\n");
                    xml.push_str(&format!("          <id>{rep_id}</id>\n"));
                    xml.push_str(&format!("          <address>{rep_addr}</address>\n"));
                    if let Some(secret) = rep_secret {
                        xml.push_str(&format!("          <secret>{secret}</secret>\n"));
                    }
                    xml.push_str("        </replica>\n");
                }
                xml.push_str("      </replicas>\n");
            }
            xml.push_str("    </node>\n");
        }
        xml.push_str("  </nodes>\n");
    }
    xml.push_str("</cluster>");
    xml
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path_and_query: &str,
    body: &[u8],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let req = format!(
        "{method} {path_and_query} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    if !body.is_empty() {
        stream.write_all(body).unwrap();
    }
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (headers, resp_body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status: u16 = headers
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, resp_body.trim().to_owned())
}

#[test]
fn three_node_cluster_distributes_inserts_and_merges_aggregates() {
    let node2 = NodeProcess::start(
        temp_directory("agg_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "secret-node-2"),
    );
    let node3 = NodeProcess::start(
        temp_directory("agg_n3"),
        0,
        false,
        &self_only_nodes_block("node-3", "secret-node-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("agg_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("secret-node-1"),
            "most_free",
            "skip",
            99,
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("secret-node-2"),
                    replicas: &[],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("secret-node-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    node1.query_ok("CREATE DATABASE analytics");
    node1.query_ok(
        "CREATE TABLE analytics.metrics (id UInt64, grp String, val Int64) ENGINE = MergeColumns ORDER BY id",
    );

    let rows = [
        (1, "a", 10),
        (2, "b", 20),
        (3, "a", 30),
        (4, "c", 40),
        (5, "b", 50),
        (6, "a", 60),
        (7, "c", 70),
        (8, "b", 80),
        (9, "a", 90),
    ];
    for (id, grp, val) in rows {
        node1.query_ok(&format!(
            "INSERT INTO analytics.metrics VALUES ({id}, '{grp}', {val})"
        ));
    }

    // Check individual nodes: remote shards must actually store rows locally.
    let c2: u64 = node2
        .query_ok("SELECT count() FROM analytics.metrics")
        .parse()
        .unwrap();
    let c3: u64 = node3
        .query_ok("SELECT count() FROM analytics.metrics")
        .parse()
        .unwrap();
    assert!(c2 > 0, "node2 should have received at least one shard");
    assert!(c3 > 0, "node3 should have received at least one shard");
    assert!(
        c2 + c3 < 9,
        "node1 should also have kept local shards (c2={c2}, c3={c3})"
    );

    // Global ungrouped aggregates through node1.
    let agg = node1
        .query_ok("SELECT count(), sum(val), min(val), max(val), avg(val) FROM analytics.metrics");
    assert_eq!(agg, "9\t450\t10\t90\t50");

    // Global GROUP BY + ORDER BY + LIMIT through node1.
    let grouped = node1.query_ok(
        "SELECT grp, count() AS c, sum(val), avg(val) FROM analytics.metrics GROUP BY grp ORDER BY c DESC, grp ASC LIMIT 2",
    );
    assert_eq!(grouped, "a\t4\t190\t47.5\nb\t3\t150\t50");

    // Unsupported cross-node JOIN must fail explicitly with UNSUPPORTED_FEATURE.
    let join_out = node1.query(
        "SELECT a.id FROM analytics.metrics AS a JOIN analytics.metrics AS b ON a.id = b.id",
    );
    assert!(!join_out.status.success());
    let stderr = String::from_utf8_lossy(&join_out.stderr);
    assert!(stderr.contains("UNSUPPORTED_FEATURE"), "{stderr}");
}

#[test]
fn full_text_bm25_search_and_limit_offset_across_three_nodes() {
    let node2 = NodeProcess::start(
        temp_directory("fts_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "fts-sec-2"),
    );
    let node3 = NodeProcess::start(
        temp_directory("fts_n3"),
        0,
        false,
        &self_only_nodes_block("node-3", "fts-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("fts_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("fts-sec-1"),
            "most_free",
            "skip",
            99,
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("fts-sec-2"),
                    replicas: &[],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("fts-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    node1.query_ok(
        "CREATE TABLE docs (\
           id UInt64, \
           title String, \
           body String, \
           INDEX idx_body body TYPE full_text('simple') GRANULARITY 1\
         ) ENGINE = MergeColumns ORDER BY id",
    );

    let docs = [
        (1, "intro", "rust is fast"),
        (2, "python", "python scripting guide"),
        (3, "deep", "rust rust rust database storage engine in rust"),
        (4, "mid", "building rust database systems with rust"),
        (5, "other", "javascript web browser"),
        (6, "short", "rust systems"),
    ];
    for (id, title, body) in docs {
        node1.query_ok(&format!(
            "INSERT INTO docs VALUES ({id}, '{title}', '{body}')"
        ));
    }

    // Verify docs actually live across nodes.
    let c2: u64 = node2.query_ok("SELECT count() FROM docs").parse().unwrap();
    let c3: u64 = node3.query_ok("SELECT count() FROM docs").parse().unwrap();
    assert!(
        c2 > 0 && c3 > 0,
        "expected docs distributed across nodes (c2={c2}, c3={c3})"
    );

    // Global BM25 ranking with bm25() NOT in the SELECT list (exercises hidden __cdb_sort_0).
    let top_all =
        node1.query_ok("SELECT id, title FROM docs ORDER BY bm25(body, 'rust') DESC LIMIT 4");
    let lines: Vec<&str> = top_all.lines().collect();
    assert_eq!(lines.len(), 4, "expected 4 rust docs, got:\n{top_all}");
    // Doc 3 has highest term frequency of 'rust'.
    assert_eq!(lines[0], "3\tdeep");

    // LIMIT + OFFSET must return exact slice [1..3] of the globally ranked order.
    let sliced = node1
        .query_ok("SELECT id, title FROM docs ORDER BY bm25(body, 'rust') DESC LIMIT 2 OFFSET 1");
    let expected_slice = format!("{}\n{}", lines[1], lines[2]);
    assert_eq!(sliced, expected_slice);
}

#[test]
fn update_and_delete_where_broadcast_across_nodes() {
    let node2 = NodeProcess::start(
        temp_directory("dml_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "dml-sec-2"),
    );
    let node3 = NodeProcess::start(
        temp_directory("dml_n3"),
        0,
        false,
        &self_only_nodes_block("node-3", "dml-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("dml_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("dml-sec-1"),
            "most_free",
            "skip",
            99,
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("dml-sec-2"),
                    replicas: &[],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("dml-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    node1.query_ok(
        "CREATE TABLE items (id UInt64, tag String, score Int64) ENGINE = MergeColumns ORDER BY id",
    );
    for (id, tag, score) in [
        (1, "hot", 10),
        (2, "cold", 20),
        (3, "hot", 30),
        (4, "cold", 40),
        (5, "hot", 50),
        (6, "cold", 60),
    ] {
        node1.query_ok(&format!(
            "INSERT INTO items VALUES ({id}, '{tag}', {score})"
        ));
    }

    // Broadcast UPDATE ... WHERE across all 3 nodes.
    node1.query_ok("UPDATE items SET score = 999 WHERE tag = 'hot'");
    let hot_scores = node1.query_ok("SELECT id, score FROM items WHERE tag = 'hot' ORDER BY id");
    assert_eq!(hot_scores, "1\t999\n3\t999\n5\t999");

    // Broadcast DELETE ... WHERE across all 3 nodes.
    node1.query_ok("DELETE FROM items WHERE id IN (2, 5)");
    let remaining = node1.query_ok("SELECT id, score FROM items ORDER BY id");
    assert_eq!(remaining, "1\t999\n3\t999\n4\t40\n6\t60");
}

#[test]
fn bidirectional_mesh_avoids_loops_and_skips_offline_node() {
    let port1 = pick_free_port();
    let port2 = pick_free_port();
    let addr1: SocketAddr = format!("127.0.0.1:{port1}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{port2}").parse().unwrap();

    // Full mesh with distinct per-server secrets: node-1 <-> node-2.
    let node1 = NodeProcess::start(
        temp_directory("mesh_n1"),
        port1,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("mesh-secret-1"),
            "most_free",
            "skip",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: addr2,
                secret: Some("mesh-secret-2"),
                replicas: &[],
            }],
        ),
    );
    let mut node2 = NodeProcess::start(
        temp_directory("mesh_n2"),
        port2,
        false,
        &cluster_nodes_block(
            "node-2",
            Some("mesh-secret-2"),
            "most_free",
            "skip",
            99,
            &[RemoteSpec {
                id: "node-1",
                addr: addr1,
                secret: Some("mesh-secret-1"),
                replicas: &[],
            }],
        ),
    );

    // Wait briefly so both health pollers see each other as alive.
    thread::sleep(Duration::from_millis(750));

    node1.query_ok("CREATE TABLE events (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id");
    for i in 1..=6 {
        node1.query_ok(&format!("INSERT INTO events VALUES ({i}, {})", i * 10));
    }

    // Both nodes must return the exact same 6 rows with no infinite forwarding loop.
    assert_eq!(node1.query_ok("SELECT count() FROM events"), "6");
    assert_eq!(node2.query_ok("SELECT count() FROM events"), "6");

    // Kill node2 and verify node1 gracefully skips it for SELECT, UPDATE, and INSERT.
    node2.stop();
    let partial_before: u64 = node1
        .query_ok("SELECT count() FROM events")
        .parse()
        .unwrap();
    assert!(
        partial_before > 0 && partial_before < 6,
        "expected partial rows from node1 after node2 stopped, got {partial_before}"
    );

    node1.query_ok("UPDATE events SET v = 777 WHERE id > 0");
    node1.query_ok("INSERT INTO events VALUES (100, 1000)");
    let partial_after: u64 = node1
        .query_ok("SELECT count() FROM events")
        .parse()
        .unwrap();
    assert_eq!(partial_after, partial_before + 1);
}

#[test]
fn lazy_schema_catchup_heals_node_started_after_create_table() {
    let port2 = pick_free_port();
    let addr2: SocketAddr = format!("127.0.0.1:{port2}").parse().unwrap();

    // Start node1 while node2 is completely offline.
    let node1 = NodeProcess::start(
        temp_directory("lazy_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("lazy-sec-1"),
            "most_free",
            "skip",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: addr2,
                secret: Some("lazy-sec-2"),
                replicas: &[],
            }],
        ),
    );

    node1.query_ok("CREATE DATABASE shop");
    node1.query_ok(
        "CREATE TABLE shop.orders (id UInt64, amount Int64) ENGINE = MergeColumns ORDER BY id",
    );

    // Now bring node2 online AFTER the DDL already happened.
    let node2 = NodeProcess::start(
        temp_directory("lazy_n2"),
        port2,
        false,
        &self_only_nodes_block("node-2", "lazy-sec-2"),
    );
    // Give node1's health poller a moment to detect node2 is alive.
    thread::sleep(Duration::from_millis(750));

    for i in 1..=6 {
        node1.query_ok(&format!(
            "INSERT INTO shop.orders VALUES ({i}, {})",
            i * 100
        ));
    }

    // node2 must have caught up via lazy CREATE DATABASE/TABLE IF NOT EXISTS and stored rows!
    let c2: u64 = node2
        .query_ok("SELECT count() FROM shop.orders")
        .parse()
        .unwrap();
    assert!(
        c2 > 0,
        "node2 should have lazily created shop.orders and stored rows"
    );
    assert_eq!(
        node1.query_ok("SELECT count(), sum(amount) FROM shop.orders"),
        "6\t2100"
    );
}

#[test]
fn http_and_streaming_insert_and_disk_threshold_enforcement() {
    let node2 = NodeProcess::start(
        temp_directory("http_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "http-sec-2"),
    );
    let node1 = NodeProcess::start(
        temp_directory("http_n1"),
        0,
        true,
        &cluster_nodes_block(
            "node-1",
            Some("http-sec-1"),
            "most_free",
            "skip",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: node2.tcp_addr,
                secret: Some("http-sec-2"),
                replicas: &[],
            }],
        ),
    );
    let http_addr = node1.http_addr.expect("HTTP listener enabled");

    let (status, _) = http_request(
        http_addr,
        "POST",
        "/",
        b"CREATE TABLE logs (id UInt64, msg String) ENGINE = MergeColumns ORDER BY id",
    );
    assert_eq!(status, 200);

    // Stream multiple TSV inserts over HTTP so both node1 and node2 get batches.
    for i in 1..=4 {
        let body = format!("{i}\thello_{i}\n");
        let (status, resp) = http_request(
            http_addr,
            "POST",
            "/?query=INSERT%20INTO%20logs%20FORMAT%20TSV",
            body.as_bytes(),
        );
        assert_eq!(status, 200, "HTTP INSERT failed: {resp}");
    }

    // Also verify INSERT INTO ... SELECT ... copies rows across distributed tables.
    node1.query_ok(
        "CREATE TABLE logs_copy (id UInt64, msg String) ENGINE = MergeColumns ORDER BY id",
    );
    node1.query_ok("INSERT INTO logs_copy SELECT id, msg FROM logs");
    assert_eq!(node1.query_ok("SELECT count() FROM logs_copy"), "4");

    let c2: u64 = node2.query_ok("SELECT count() FROM logs").parse().unwrap();
    assert!(
        c2 > 0,
        "HTTP streaming INSERT should route batches to remote node2"
    );

    let (status, body) = http_request(
        http_addr,
        "GET",
        "/?query=SELECT%20count()%20FROM%20logs",
        b"",
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "4");

    // Verify max_disk_usage_percent = 1 refuses INSERT when all nodes exceed 1% disk usage.
    let full_node = NodeProcess::start(
        temp_directory("full_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-full",
            None,
            "most_free",
            "skip",
            1,
            &[RemoteSpec {
                id: "node-2",
                addr: node2.tcp_addr,
                secret: Some("http-sec-2"),
                replicas: &[],
            }],
        ),
    );
    full_node.query_ok("CREATE TABLE t (id UInt64) ENGINE = MergeColumns ORDER BY id");
    let out = full_node.query("INSERT INTO t VALUES (1)");
    assert!(
        !out.status.success(),
        "INSERT should fail when disk usage >= 1%"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("max_disk_usage_percent"), "{stderr}");
}

#[test]
fn wrong_node_secret_is_rejected_with_access_denied() {
    let node2 = NodeProcess::start(
        temp_directory("auth_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "correct-secret-for-node-2"),
    );
    let node1 = NodeProcess::start(
        temp_directory("auth_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("secret-node-1"),
            "most_free",
            "fail",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: node2.tcp_addr,
                secret: Some("wrong-secret"),
                replicas: &[],
            }],
        ),
    );

    // Give the background health probe a moment to run and record the auth failure.
    thread::sleep(Duration::from_millis(750));

    // system.nodes must report node-2 as offline with the Invalid node secret error.
    let status = node1.query_ok(
        "SELECT node_id, is_alive, last_error FROM system.nodes WHERE node_id = 'node-2'",
    );
    assert!(
        status.starts_with("node-2\t0\t"),
        "expected node-2 offline in system.nodes, got: {status}"
    );
    assert!(
        status.contains("Invalid node secret"),
        "expected Invalid node secret in last_error, got: {status}"
    );

    // With on_node_error = fail, a distributed DDL must fail reporting the auth error.
    let out = node1.query("CREATE TABLE auth_check (id UInt64) ENGINE = MergeColumns ORDER BY id");
    assert!(
        !out.status.success(),
        "expected CREATE TABLE to fail on wrong secret"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("ACCESS_DENIED") || stderr.contains("Invalid node secret"),
        "{stderr}"
    );
}

#[test]
fn system_nodes_exposes_live_cluster_topology_and_replicas() {
    let node2 = NodeProcess::start(
        temp_directory("sys_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "sys-sec-2"),
    );
    let node2_r1 = NodeProcess::start(
        temp_directory("sys_n2r1"),
        0,
        false,
        &self_only_nodes_block("node-2-r1", "sys-sec-2-r1"),
    );
    let node1 = NodeProcess::start(
        temp_directory("sys_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("sys-sec-1"),
            "most_free",
            "skip",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: node2.tcp_addr,
                secret: Some("sys-sec-2"),
                replicas: &[("node-2-r1", node2_r1.tcp_addr, Some("sys-sec-2-r1"))],
            }],
        ),
    );

    thread::sleep(Duration::from_millis(750));

    let rows = node1.query_ok(
        "SELECT shard_id, node_id, role, is_local, is_alive FROM system.nodes ORDER BY node_id",
    );
    assert_eq!(
        rows,
        "node-1\tnode-1\tlocal\t1\t1\n\
         node-2\tnode-2\tprimary\t0\t1\n\
         node-2\tnode-2-r1\treplica\t0\t1"
    );
}

#[test]
fn select_falls_back_to_replica_and_on_node_error_fail_works() {
    let mut node2 = NodeProcess::start(
        temp_directory("rep_n2"),
        0,
        false,
        &self_only_nodes_block("node-2", "rep-sec-2"),
    );
    let node2_r1 = NodeProcess::start(
        temp_directory("rep_n2r1"),
        0,
        false,
        &self_only_nodes_block("node-2-r1", "rep-sec-2-r1"),
    );
    let mut node3 = NodeProcess::start(
        temp_directory("rep_n3"),
        0,
        false,
        &self_only_nodes_block("node-3", "rep-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("rep_n1"),
        0,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("rep-sec-1"),
            "fill_local_first",
            "fail",
            99,
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("rep-sec-2"),
                    replicas: &[("node-2-r1", node2_r1.tcp_addr, Some("rep-sec-2-r1"))],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("rep-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    thread::sleep(Duration::from_millis(750));

    // Create the table on node1 (broadcast to node-2 and node-3) and seed matching data on
    // node-2-r1 to simulate a replicated shard copy.
    node1.query_ok(
        "CREATE TABLE catalog_items (id UInt64, val Int64) ENGINE = MergeColumns ORDER BY id",
    );
    node1.query_ok("INSERT INTO catalog_items VALUES (1, 10)");
    node2.query_ok("INSERT INTO catalog_items VALUES (200, 2000)");
    node2_r1.query_ok(
        "CREATE TABLE catalog_items (id UInt64, val Int64) ENGINE = MergeColumns ORDER BY id",
    );
    node2_r1.query_ok("INSERT INTO catalog_items VALUES (200, 2000)");
    node3.query_ok("INSERT INTO catalog_items VALUES (300, 3000)");

    // While all primaries are online, SELECT sees rows from node-1, node-2, and node-3.
    let before = node1.query_ok("SELECT sum(val) FROM catalog_items");
    assert_eq!(before, "5010");

    // Stop node-2 primary: even with on_node_error=fail, SELECT must succeed via node-2-r1!
    node2.stop();
    let after_primary_down = node1.query_ok("SELECT sum(val) FROM catalog_items");
    assert_eq!(after_primary_down, "5010");

    // Stop node-3 (which has NO replica): on_node_error=fail must now reject the SELECT!
    node3.stop();
    let fail_out = node1.query("SELECT sum(val) FROM catalog_items");
    assert!(
        !fail_out.status.success(),
        "expected SELECT to fail when shard node-3 has no live primary or replica"
    );
}
