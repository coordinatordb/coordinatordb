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
    use std::collections::HashSet;
    use std::sync::atomic::AtomicU16;
    use std::sync::{Mutex, OnceLock};
    // Allocate from a non-ephemeral range so concurrent test clients' OS-assigned outbound ports
    // (macOS 49152..65535) cannot momentarily steal a port before the child server binds it.
    const RANGE_START: u16 = 22_000;
    const RANGE_LEN: u16 = 24_000;
    static NEXT: OnceLock<AtomicU16> = OnceLock::new();
    static USED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let next = NEXT.get_or_init(|| {
        let seed = ((std::process::id() as u32).wrapping_mul(257) % u32::from(RANGE_LEN)) as u16;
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

    // Cross-node self-JOIN now executes across all 3 shards via Level-2 distributed scans.
    let join_rows = node1.query_ok(
        "SELECT a.id FROM analytics.metrics AS a JOIN analytics.metrics AS b ON a.id = b.id ORDER BY a.id",
    );
    assert_eq!(join_rows, "1\n2\n3\n4\n5\n6\n7\n8\n9");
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
    // Verify the hidden sort order matches explicit bm25() scores across shards (per-shard IDF
    // depends on `most_free` row placement, so compare directly against scored global order).
    let scored = node1.query_ok(
        "SELECT id, title, bm25(body, 'rust') AS s FROM docs ORDER BY bm25(body, 'rust') DESC LIMIT 4",
    );
    let scored_lines: Vec<(&str, f64)> = scored
        .lines()
        .map(|line| {
            let mut parts = line.rsplitn(2, '\t');
            let score: f64 = parts.next().unwrap().parse().unwrap();
            let prefix = parts.next().unwrap();
            (prefix, score)
        })
        .collect();
    let expected_order: Vec<&str> = scored_lines.iter().map(|(prefix, _)| *prefix).collect();
    assert_eq!(lines, expected_order);
    assert!(
        scored_lines.iter().all(|(_, s)| *s > 0.0),
        "all 4 matching docs must have positive BM25 scores:\n{scored}"
    );
    assert!(
        scored_lines.windows(2).all(|w| w[0].1 >= w[1].1),
        "BM25 scores must be globally sorted descending:\n{scored}"
    );
    for expected_doc in ["1\tintro", "3\tdeep", "4\tmid", "6\tshort"] {
        assert!(
            lines.contains(&expected_doc),
            "missing rust doc {expected_doc} in:\n{top_all}"
        );
    }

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
    // Use an isolated peer so this check bootstraps its own Raft metastore instead of
    // colliding with node1's cluster on node-2.
    let full_peer = NodeProcess::start(
        temp_directory("full_n2"),
        0,
        false,
        &self_only_nodes_block("full-peer", "full-sec-2"),
    );
    let full_node = NodeProcess::start(
        temp_directory("full_n1"),
        0,
        false,
        &cluster_nodes_block(
            "full-node",
            None,
            "most_free",
            "skip",
            1,
            &[RemoteSpec {
                id: "full-peer",
                addr: full_peer.tcp_addr,
                secret: Some("full-sec-2"),
                replicas: &[],
            }],
        ),
    );
    wait_for_metastore_leader(&full_node);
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

    // Create table via node-1's Raft metastore, then verify distributed SELECT with
    // on_node_error = fail rejects the auth failure on node-2.
    node1.query_ok("CREATE TABLE auth_check (id UInt64) ENGINE = MergeColumns ORDER BY id");
    let out = node1.query("SELECT count() FROM auth_check");
    assert!(
        !out.status.success(),
        "expected distributed SELECT to fail on wrong secret"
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
    wait_for_object(&node2, "catalog_items");
    wait_for_object(&node3, "catalog_items");
    node1.query_ok("INSERT INTO catalog_items VALUES (1, 10)");
    node2.query_ok("INSERT INTO catalog_items VALUES (200, 2000)");
    node2_r1.query_ok(
        "CREATE TABLE IF NOT EXISTS catalog_items (id UInt64, val Int64) ENGINE = MergeColumns ORDER BY id",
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

fn replica_node_block(id: &str, secret: &str, replica_of: &str) -> String {
    format!(
        "<cluster>\n\
           <self>\n\
             <id>{id}</id>\n\
             <secret>{secret}</secret>\n\
             <role>replica</role>\n\
             <replica_of>{replica_of}</replica_of>\n\
           </self>\n\
         </cluster>"
    )
}

fn primary_with_replicas_block(
    id: &str,
    secret: &str,
    replicas: &[(&str, SocketAddr, &str)],
    replication_xml: &str,
) -> String {
    let mut xml = format!(
        "<cluster>\n\
           <self>\n\
             <id>{id}</id>\n\
             <secret>{secret}</secret>\n\
             <role>primary</role>\n\
             <replicas>\n"
    );
    for (rep_id, rep_addr, rep_secret) in replicas {
        xml.push_str(&format!(
            "      <replica>\n\
               <id>{rep_id}</id>\n\
               <address>{rep_addr}</address>\n\
               <secret>{rep_secret}</secret>\n\
             </replica>\n"
        ));
    }
    xml.push_str("    </replicas>\n  </self>\n");
    xml.push_str(&format!(
        "  <defaults>\n\
             <timeout_ms>2000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
             <replication>\n\
               {replication_xml}\n\
             </replication>\n\
           </defaults>\n\
         </cluster>"
    ));
    xml
}

fn primary_with_replicas_and_peers_block(
    id: &str,
    secret: &str,
    replicas: &[(&str, SocketAddr, &str)],
    peers: &[(&str, SocketAddr, &str)],
    replication_xml: &str,
) -> String {
    let mut xml = format!(
        "<cluster>\n\
           <self>\n\
             <id>{id}</id>\n\
             <secret>{secret}</secret>\n\
             <role>primary</role>\n\
             <replicas>\n"
    );
    for (rep_id, rep_addr, rep_secret) in replicas {
        xml.push_str(&format!(
            "      <replica>\n\
               <id>{rep_id}</id>\n\
               <address>{rep_addr}</address>\n\
               <secret>{rep_secret}</secret>\n\
             </replica>\n"
        ));
    }
    xml.push_str("    </replicas>\n  </self>\n");
    if !peers.is_empty() {
        xml.push_str("  <nodes>\n");
        for (peer_id, peer_addr, peer_secret) in peers {
            xml.push_str(&format!(
                "    <node>\n\
                   <id>{peer_id}</id>\n\
                   <address>{peer_addr}</address>\n\
                   <secret>{peer_secret}</secret>\n\
                 </node>\n"
            ));
        }
        xml.push_str("  </nodes>\n");
    }
    xml.push_str(&format!(
        "  <defaults>\n\
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <placement>fill_local_first</placement>\n\
             <on_node_error>skip</on_node_error>\n\
             <timeout_ms>2000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
             <replication>\n\
               {replication_xml}\n\
             </replication>\n\
           </defaults>\n\
         </cluster>"
    ));
    xml
}

fn wait_until_synced(primary: &NodeProcess) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let out = primary.query("SYSTEM SYNC REPLICA");
        if out.status.success() {
            return;
        }
        if std::time::Instant::now() >= deadline {
            let mut status = primary.query_ok("SELECT * FROM system.replication_status");
            if status.contains("\tbootstrapping\t") {
                thread::sleep(Duration::from_millis(250));
                status = primary.query_ok("SELECT * FROM system.replication_status");
            }
            panic!(
                "SYSTEM SYNC REPLICA did not succeed in time: {}\nreplication_status:\n{status}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn wait_for_metastore_leader(node: &NodeProcess) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let out = node.query("SELECT leader_id FROM system.metastore");
        if out.status.success() {
            let leader = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if !leader.is_empty() {
                return;
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "metastore leader not elected on {} within timeout: {:?}",
        node.tcp_addr,
        node.query("SELECT * FROM system.metastore")
    );
}

fn wait_for_object(node: &NodeProcess, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let sql = format!("EXISTS TABLE {name}");
    while Instant::now() < deadline {
        let out = node.query(&sql);
        if out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "1" {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("object `{name}` did not appear on {}", node.tcp_addr);
}

#[test]
fn primary_replicates_mergecolumns_ddl_inserts_updates_deletes_and_fallback_select() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();
    let addr1: SocketAddr = format!("127.0.0.1:{p1}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{p3}").parse().unwrap();

    let node2_r1 = NodeProcess::start(
        temp_directory("e2e_repl_n2r1"),
        p3,
        false,
        &replica_node_block("node-2-r1", "e2e-sec-2-r1", "node-2"),
    );
    let mut node2 = NodeProcess::start(
        temp_directory("e2e_repl_n2"),
        p2,
        true,
        &primary_with_replicas_and_peers_block(
            "node-2",
            "e2e-sec-2",
            &[("node-2-r1", addr3, "e2e-sec-2-r1")],
            &[("node-1", addr1, "e2e-sec-1")],
            "<mode>async</mode>",
        ),
    );
    let node1 = NodeProcess::start(
        temp_directory("e2e_repl_n1"),
        p1,
        false,
        &cluster_nodes_block(
            "node-1",
            Some("e2e-sec-1"),
            "fill_local_first",
            "fail",
            99,
            &[RemoteSpec {
                id: "node-2",
                addr: addr2,
                secret: Some("e2e-sec-2"),
                replicas: &[("node-2-r1", addr3, Some("e2e-sec-2-r1"))],
            }],
        ),
    );

    wait_for_metastore_leader(&node1);

    // Replica must reject direct user DDL and INSERT with READ_ONLY.
    let ro_ddl =
        node2_r1.query("CREATE TABLE should_fail (id UInt64) ENGINE = MergeColumns ORDER BY id");
    assert!(!ro_ddl.status.success());
    assert!(
        String::from_utf8_lossy(&ro_ddl.stderr).contains("READ_ONLY"),
        "expected READ_ONLY on replica DDL, got: {}",
        String::from_utf8_lossy(&ro_ddl.stderr)
    );

    // Create table via node1 (broadcasts to node-2, which replicates automatically to node-2-r1!).
    node1.query_ok(
        "CREATE TABLE events (id UInt64, title String, score Int64) ENGINE = MergeColumns ORDER BY id",
    );
    wait_for_object(&node2, "events");
    node1.query_ok("INSERT INTO events VALUES (1, 'from-node-1', 100)");
    // Write directly to node-2 (MergeColumns INSERT + streaming HTTP JSONEachRow + UPDATE + DELETE + ALTER).
    node2.query_ok("INSERT INTO events VALUES (2, 'from-node-2', 200), (3, 'to-delete', 300)");
    let (status, body) = http_request(
        node2.http_addr.unwrap(),
        "POST",
        "/?query=INSERT%20INTO%20events%20FORMAT%20TSV",
        b"4\tstreamed\t400\n",
    );
    assert_eq!(status, 200, "streaming HTTP insert failed: {body}");
    node2.query_ok("UPDATE events SET score = 250 WHERE id = 2");
    node2.query_ok("DELETE FROM events WHERE id = 3");
    node2.query_ok("CREATE VIEW events_v AS SELECT id, score FROM events WHERE score >= 200");

    // Wait for replica to catch up — ZERO manual seeding on node-2-r1!
    wait_until_synced(&node2);

    // Verify system.replication_status on both primary and replica.
    let primary_status = node2
        .query_ok("SELECT shard_id, peer_id, role, state, lag_lsn FROM system.replication_status");
    assert_eq!(primary_status, "node-2\tnode-2-r1\tprimary\tstreaming\t0");

    let replica_status =
        node2_r1.query_ok("SELECT shard_id, role, state, epoch FROM system.replication_status");
    assert_eq!(replica_status, "node-2\treplica\tstreaming\t1");

    // Verify replica has exact replicated rows & view directly.
    wait_for_object(&node2_r1, "events_v");
    let rep_rows = node2_r1.query_ok("SELECT id, title, score FROM events ORDER BY id");
    assert_eq!(rep_rows, "2\tfrom-node-2\t250\n4\tstreamed\t400");
    let rep_view = node2_r1.query_ok("SELECT id, score FROM events_v ORDER BY id");
    assert_eq!(rep_view, "2\t250\n4\t400");

    // Now kill primary node-2: node-1 SELECT with on_node_error=fail must automatically
    // serve node-2's shard from node-2-r1 with 100% accurate merged results!
    node2.stop();
    let merged = node1.query_ok("SELECT sum(score), count() FROM events");
    assert_eq!(merged, "750\t3");
}

#[test]
fn primary_replicates_memory_engine_with_unique_and_foreign_key_cascades() {
    let replica = NodeProcess::start(
        temp_directory("mem_repl_r1"),
        0,
        false,
        &replica_node_block("m-r1", "mem-sec-r1", "m-primary"),
    );
    let primary = NodeProcess::start(
        temp_directory("mem_repl_p"),
        0,
        false,
        &primary_with_replicas_block(
            "m-primary",
            "mem-sec-p",
            &[("m-r1", replica.tcp_addr, "mem-sec-r1")],
            "<mode>async</mode>",
        ),
    );

    thread::sleep(Duration::from_millis(400));

    primary.query_ok("CREATE TABLE parents (id UInt64 UNIQUE, name String) ENGINE = Memory");
    primary.query_ok(
        "CREATE TABLE children (cid UInt64, pid UInt64, FOREIGN KEY (pid) REFERENCES parents(id) ON DELETE CASCADE) ENGINE = Memory",
    );
    primary.query_ok("INSERT INTO parents VALUES (1, 'alpha'), (2, 'beta')");
    primary.query_ok("INSERT INTO children VALUES (10, 1), (11, 1), (20, 2)");
    primary.query_ok("UPDATE parents SET name = 'alpha-v2' WHERE id = 1");
    primary.query_ok("DELETE FROM parents WHERE id = 2");

    wait_until_synced(&primary);

    assert_eq!(
        replica.query_ok("SELECT id, name FROM parents ORDER BY id"),
        "1\talpha-v2"
    );
    assert_eq!(
        replica.query_ok("SELECT cid, pid FROM children ORDER BY cid"),
        "10\t1\n11\t1"
    );
}

#[test]
fn fresh_replica_bootstraps_preexisting_data_online_without_stopping_primary() {
    // Pick a free port for the future replica BEFORE starting it!
    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let replica_port = reserved.local_addr().unwrap().port();
    let replica_addr = reserved.local_addr().unwrap();
    drop(reserved);

    // Start primary FIRST and populate both MergeColumns and Memory tables while replica is offline.
    let primary = NodeProcess::start(
        temp_directory("bs_primary"),
        0,
        false,
        &primary_with_replicas_block(
            "bs-p",
            "bs-sec-p",
            &[("bs-r1", replica_addr, "bs-sec-r1")],
            "<mode>async</mode><max_bootstrap_bytes_per_sec>0</max_bootstrap_bytes_per_sec>",
        ),
    );

    primary.query_ok("CREATE DATABASE analytics");
    primary.query_ok(
        "CREATE TABLE analytics.metrics (id UInt64, rnd UInt64) ENGINE = MergeColumns ORDER BY id",
    );
    primary
        .query_ok("INSERT INTO analytics.metrics SELECT number, random_uint64() FROM numbers(50)");
    primary.query_ok("CREATE TABLE analytics.kv (k String, v Int64) ENGINE = Memory");
    primary.query_ok("INSERT INTO analytics.kv VALUES ('a', 1), ('b', 2)");

    let expected_metrics = primary.query_ok("SELECT id, rnd FROM analytics.metrics ORDER BY id");

    // Now start a brand-new empty replica on the reserved port.
    let replica = NodeProcess::start(
        temp_directory("bs_replica"),
        replica_port,
        false,
        &replica_node_block("bs-r1", "bs-sec-r1", "bs-p"),
    );

    // Also insert additional rows AFTER replica boots to test seamless bootstrap -> tailing transition.
    primary.query_ok("INSERT INTO analytics.kv VALUES ('c', 3)");
    wait_until_synced(&primary);

    // Exact deterministic match including `random_uint64()` values from MergeColumns + Memory snapshot + tailing!
    assert_eq!(
        replica.query_ok("SELECT id, rnd FROM analytics.metrics ORDER BY id"),
        expected_metrics
    );
    assert_eq!(
        replica.query_ok("SELECT k, v FROM analytics.kv ORDER BY k"),
        "a\t1\nb\t2\nc\t3"
    );
}

#[test]
fn semi_sync_mode_guarantees_rpo_zero_and_enforces_sync_timeout() {
    let mut replica = NodeProcess::start(
        temp_directory("ss_r1"),
        0,
        false,
        &replica_node_block("ss-r1", "ss-sec-r1", "ss-p"),
    );
    let primary = NodeProcess::start(
        temp_directory("ss_p"),
        0,
        false,
        &primary_with_replicas_block(
            "ss-p",
            "ss-sec-p",
            &[("ss-r1", replica.tcp_addr, "ss-sec-r1")],
            "<mode>semi_sync</mode><min_sync_replicas>1</min_sync_replicas><ack_level>durable</ack_level><sync_timeout_ms>600</sync_timeout_ms><on_sync_timeout>fail</on_sync_timeout>",
        ),
    );

    thread::sleep(Duration::from_millis(500));

    // In semi_sync mode, every statement waits for replica ACK before returning OK!
    primary.query_ok(
        "CREATE TABLE ledger (id UInt64, amount Int64) ENGINE = MergeColumns ORDER BY id",
    );
    primary.query_ok("INSERT INTO ledger VALUES (1, 500), (2, 750)");

    // Query replica IMMEDIATELY without any sleep or SYSTEM SYNC REPLICA -> must already be visible!
    assert_eq!(replica.query_ok("SELECT sum(amount) FROM ledger"), "1250");

    // Stop the only replica: next INSERT must fail with TIMEOUT_EXCEEDED!
    replica.stop();
    let failed = primary.query("INSERT INTO ledger VALUES (3, 999)");
    assert!(!failed.status.success(), "expected semi_sync timeout error");
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("TIMEOUT_EXCEEDED"),
        "expected TIMEOUT_EXCEEDED, got: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
}

#[test]
fn controlled_promotion_and_epoch_fencing_prevent_split_brain() {
    let replica = NodeProcess::start(
        temp_directory("prom_r1"),
        0,
        false,
        &replica_node_block("prom-r1", "prom-sec-r1", "prom-p"),
    );
    let primary_dir = temp_directory("prom_p");
    let primary_xml = primary_with_replicas_block(
        "prom-p",
        "prom-sec-p",
        &[("prom-r1", replica.tcp_addr, "prom-sec-r1")],
        "<mode>async</mode>",
    );
    let mut primary = NodeProcess::start(primary_dir.clone(), 0, false, &primary_xml);

    thread::sleep(Duration::from_millis(400));

    primary
        .query_ok("CREATE TABLE items (id UInt64, name String) ENGINE = MergeColumns ORDER BY id");
    primary.query_ok("INSERT INTO items VALUES (1, 'before-failover')");
    wait_until_synced(&primary);

    // Simulate primary loss and promote replica to primary (epoch bumps 1 -> 2).
    primary.stop();
    replica.query_ok("SYSTEM PROMOTE REPLICA");

    // Promoted replica now accepts writes!
    replica.query_ok("INSERT INTO items VALUES (2, 'after-promotion')");
    assert_eq!(
        replica.query_ok("SELECT id, name FROM items ORDER BY id"),
        "1\tbefore-failover\n2\tafter-promotion"
    );

    // Restart old primary on its original data dir (still at stale epoch=1):
    // When it connects to promoted replica (epoch=2), it must automatically fence itself!
    let stale_primary = NodeProcess::start(primary_dir, 0, false, &primary_xml);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut fenced = false;
    while std::time::Instant::now() < deadline {
        let out = stale_primary.query("INSERT INTO items VALUES (999, 'split-brain')");
        if !out.status.success() && String::from_utf8_lossy(&out.stderr).contains("READ_ONLY") {
            fenced = true;
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        fenced,
        "stale primary was not fenced after contacting promoted replica with higher epoch"
    );
}

#[test]
fn pause_resume_replication_and_merge_coalescing_catch_up() {
    let replica = NodeProcess::start(
        temp_directory("coal_r1"),
        0,
        false,
        &replica_node_block("coal-r1", "coal-sec-r1", "coal-p"),
    );
    let primary = NodeProcess::start(
        temp_directory("coal_p"),
        0,
        false,
        &primary_with_replicas_block(
            "coal-p",
            "coal-sec-p",
            &[("coal-r1", replica.tcp_addr, "coal-sec-r1")],
            "<mode>async</mode>",
        ),
    );

    thread::sleep(Duration::from_millis(400));

    primary.query_ok("CREATE TABLE logs (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id");
    primary.query_ok("INSERT INTO logs VALUES (1, 10)");
    wait_until_synced(&primary);

    // Pause replication, write several parts, and force a merge on primary!
    primary.query_ok("SYSTEM PAUSE REPLICATION");
    primary.query_ok("INSERT INTO logs VALUES (2, 20)");
    primary.query_ok("INSERT INTO logs VALUES (3, 30)");
    primary.query_ok("INSERT INTO logs VALUES (4, 40)");
    primary.query_ok("OPTIMIZE TABLE logs FINAL");

    // Resume replication and sync: replica catches up cleanly and matches primary 100%!
    primary.query_ok("SYSTEM RESUME REPLICATION");
    wait_until_synced(&primary);

    assert_eq!(
        replica.query_ok("SELECT count(), sum(v) FROM logs"),
        "4\t100"
    );
}

#[test]
fn prefer_replica_reads_readonly_guard_and_restart_resume() {
    let r_dir = temp_directory("pr_r1");
    let p_dir = temp_directory("pr_p2");
    let c_dir = temp_directory("pr_c1");

    let c_port = pick_free_port();
    let p_port = pick_free_port();
    let r_port = pick_free_port();
    let c_addr: SocketAddr = format!("127.0.0.1:{c_port}").parse().unwrap();
    let p_addr: SocketAddr = format!("127.0.0.1:{p_port}").parse().unwrap();
    let r_addr: SocketAddr = format!("127.0.0.1:{r_port}").parse().unwrap();

    let r_xml = replica_node_block("pr-r1", "pr-sec-r1", "pr-p2");
    let mut replica = NodeProcess::start(r_dir.clone(), r_port, false, &r_xml);

    let p_xml = primary_with_replicas_and_peers_block(
        "pr-p2",
        "pr-sec-p2",
        &[("pr-r1", r_addr, "pr-sec-r1")],
        &[("pr-c1", c_addr, "pr-sec-c1")],
        "<mode>async</mode>",
    );
    let mut primary = NodeProcess::start(p_dir.clone(), p_port, false, &p_xml);

    let c_xml = format!(
        "<cluster>\n\
           <self><id>pr-c1</id><secret>pr-sec-c1</secret></self>\n\
           <nodes>\n\
             <node>\n\
               <id>pr-p2</id>\n\
               <address>{p_addr}</address>\n\
               <secret>pr-sec-p2</secret>\n\
               <replicas>\n\
                 <replica>\n\
                   <id>pr-r1</id>\n\
                   <address>{r_addr}</address>\n\
                   <secret>pr-sec-r1</secret>\n\
                 </replica>\n\
               </replicas>\n\
             </node>\n\
           </nodes>\n\
           <defaults>\n\
             <timeout_ms>2000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <on_node_error>fail</on_node_error>\n\
             <replication>\n\
               <read_preference>prefer_replica</read_preference>\n\
               <max_replication_lag_ms>5000</max_replication_lag_ms>\n\
               <allow_stale_fallback>true</allow_stale_fallback>\n\
             </replication>\n\
           </defaults>\n\
         </cluster>"
    );
    let coord = NodeProcess::start(c_dir, c_port, false, &c_xml);

    wait_for_metastore_leader(&coord);

    // Replica must reject direct DML and DDL writes with READ_ONLY.
    for bad_sql in [
        "CREATE TABLE forbidden (x UInt64) ENGINE = MergeColumns ORDER BY x",
        "CREATE DATABASE forbidden_db",
    ] {
        let out = replica.query(bad_sql);
        assert!(!out.status.success(), "replica accepted write: {bad_sql}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("READ_ONLY"),
            "expected READ_ONLY for {bad_sql}, got: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Populate both coordinator (shard 1) and primary (shard 2).
    coord.query_ok("CREATE TABLE t (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id");
    wait_for_object(&primary, "t");
    coord.query_ok("INSERT INTO t VALUES (1, 10)");
    primary.query_ok("INSERT INTO t VALUES (2, 20), (3, 30)");
    wait_until_synced(&primary);

    // Wait for coordinator health probe to observe replica epoch/applied_lsn/streaming state.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_replica_metrics = false;
    while Instant::now() < deadline {
        let rows = coord.query_ok(
            "SELECT node_id, role, epoch, applied_lsn, replication_state FROM system.nodes WHERE node_id = 'pr-r1'",
        );
        if rows.contains("pr-r1\treplica\t1\t") && rows.contains("\tstreaming") {
            saw_replica_metrics = true;
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        saw_replica_metrics,
        "system.nodes did not report replica metrics: {}",
        coord.query_ok(
            "SELECT node_id, role, epoch, applied_lsn, lag_ms, replication_state FROM system.nodes"
        )
    );

    // Distributed SELECT with read_preference=prefer_replica returns exact merged totals.
    assert_eq!(coord.query_ok("SELECT count(), sum(v) FROM t"), "3\t60");

    // Verify restart durability: stop BOTH primary and replica, restart on same data dirs & ports,
    // write new data, and confirm seamless cursor resume without bootstrap!
    primary.stop();
    replica.stop();

    let replica2 = NodeProcess::start(r_dir, r_port, false, &r_xml);
    let primary2 = NodeProcess::start(p_dir, p_port, false, &p_xml);
    thread::sleep(Duration::from_millis(400));

    primary2.query_ok("INSERT INTO t VALUES (4, 40)");
    wait_until_synced(&primary2);
    assert_eq!(replica2.query_ok("SELECT count(), sum(v) FROM t"), "3\t90");
    let r2_status = replica2.query_ok("SELECT role, state, epoch FROM system.replication_status");
    assert_eq!(r2_status, "replica\tstreaming\t1");
}

#[test]
fn distributed_joins_ctes_subqueries_having_windows_setops_views_and_ctas() {
    // 3-shard cluster: node1 (coordinator + shard 1) + node2 (shard 2) + node3 (shard 3).
    // Data is inserted directly onto individual shards so every table is genuinely split
    // across all three nodes.
    let node2 = NodeProcess::start(
        temp_directory("dist_full_n2"),
        0,
        false,
        &self_only_nodes_block("dist-n2", "dist-sec-2"),
    );
    let node3 = NodeProcess::start(
        temp_directory("dist_full_n3"),
        0,
        false,
        &self_only_nodes_block("dist-n3", "dist-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("dist_full_n1"),
        0,
        true,
        &cluster_nodes_block(
            "dist-n1",
            Some("dist-sec-1"),
            "most_free",
            "fail",
            99,
            &[
                RemoteSpec {
                    id: "dist-n2",
                    addr: node2.tcp_addr,
                    secret: Some("dist-sec-2"),
                    replicas: &[],
                },
                RemoteSpec {
                    id: "dist-n3",
                    addr: node3.tcp_addr,
                    secret: Some("dist-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    node1.query_ok("CREATE DATABASE shop");
    node1.query_ok(
        "CREATE TABLE shop.users (id UInt64, name String, region String) ENGINE = MergeColumns ORDER BY id",
    );
    node1.query_ok(
        "CREATE TABLE shop.orders (order_id UInt64, user_id UInt64, amount Int64, tag String) ENGINE = MergeColumns ORDER BY (user_id, order_id)",
    );
    node1.query_ok(
        "CREATE TABLE shop.categories (id UInt64, parent_id UInt64, label String) ENGINE = MergeColumns ORDER BY id",
    );
    for peer in [&node2, &node3] {
        wait_for_object(peer, "shop.users");
        wait_for_object(peer, "shop.orders");
        wait_for_object(peer, "shop.categories");
    }

    // Split users across shards: id=1,2 on node1; id=3,4 on node2; id=5 on node3.
    // Note: id=5 has no orders (tests LEFT/RIGHT/FULL JOIN); order_id=106 references user_id=99 (orphan).
    node1.query_ok("INSERT INTO shop.users VALUES (1, 'Alice', 'US'), (2, 'Bob', 'EU')");
    node2.query_ok("INSERT INTO shop.users VALUES (3, 'Carol', 'US'), (4, 'Dave', 'EU')");
    node3.query_ok("INSERT INTO shop.users VALUES (5, 'Eve', 'APAC')");

    // Split orders across shards so every user's orders span different nodes!
    node1.query_ok("INSERT INTO shop.orders VALUES (101, 1, 100, 'book'), (102, 2, 50, 'pen')");
    node2.query_ok("INSERT INTO shop.orders VALUES (103, 1, 200, 'book'), (104, 3, 300, 'laptop')");
    node3.query_ok("INSERT INTO shop.orders VALUES (105, 4, 80, 'pen'), (106, 99, 999, 'orphan')");

    // Split hierarchy across shards for WITH RECURSIVE: 1 -> 2 -> 3 -> 4.
    node1.query_ok("INSERT INTO shop.categories VALUES (1, 0, 'root'), (4, 3, 'leaf')");
    node2.query_ok("INSERT INTO shop.categories VALUES (2, 1, 'electronics')");
    node3.query_ok("INSERT INTO shop.categories VALUES (3, 2, 'phones')");

    // 1. INNER JOIN + WHERE pushdown + GROUP BY + HAVING + ORDER BY across 3 shards.
    assert_eq!(
        node1.query_ok(
            "SELECT u.name, sum(o.amount) AS total \
             FROM shop.users u \
             INNER JOIN shop.orders o ON u.id = o.user_id \
             WHERE u.region = 'US' \
             GROUP BY u.name \
             HAVING sum(o.amount) >= 300 \
             ORDER BY u.name",
        ),
        "Alice\t300\nCarol\t300"
    );

    // 2. LEFT JOIN, RIGHT JOIN, FULL OUTER JOIN.
    assert_eq!(
        node1.query_ok(
            "SELECT u.name, coalesce(sum(o.amount), 0) AS total \
             FROM shop.users u \
             LEFT JOIN shop.orders o ON u.id = o.user_id \
             GROUP BY u.name \
             ORDER BY u.name",
        ),
        "Alice\t300\nBob\t50\nCarol\t300\nDave\t80\nEve\t0"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT o.order_id, coalesce(u.name, 'NONE') \
             FROM shop.users u \
             RIGHT JOIN shop.orders o ON u.id = o.user_id \
             WHERE o.order_id = 106",
        ),
        "106\tNONE"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT count() FROM shop.users u FULL OUTER JOIN shop.orders o ON u.id = o.user_id",
        ),
        "7"
    );

    // 3. Level-1 fast-path algebraic HAVING (hidden count() in HAVING + ORDER BY + LIMIT).
    assert_eq!(
        node1.query_ok(
            "SELECT user_id, sum(amount) AS s \
             FROM shop.orders \
             GROUP BY user_id \
             HAVING count() >= 2 AND sum(amount) > 250 \
             ORDER BY s DESC",
        ),
        "1\t300"
    );

    // 4. Level-2 non-algebraic aggregates + HAVING (uniqExact, count(DISTINCT), FILTER).
    assert_eq!(
        node1.query_ok(
            "SELECT tag, uniqExact(user_id) AS ucnt \
             FROM shop.orders \
             GROUP BY tag \
             HAVING uniqExact(user_id) >= 2 \
             ORDER BY tag",
        ),
        "pen\t2"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT count(DISTINCT user_id), sum(amount) FILTER (WHERE amount >= 100) FROM shop.orders",
        ),
        "5\t1599"
    );

    // 5. CTE (multi-referenced) and WITH RECURSIVE across 3 shards.
    // Totals: (1,300), (2,50), (3,300), (4,80), (99,999) -> avg = 345.8 -> only 99 passes.
    assert_eq!(
        node1.query_ok(
            "WITH totals AS ( \
                 SELECT user_id, sum(amount) AS s FROM shop.orders GROUP BY user_id \
             ) \
             SELECT t.user_id, t.s \
             FROM totals t \
             WHERE t.s >= (SELECT avg(s) FROM totals) \
             ORDER BY t.user_id",
        ),
        "99\t999"
    );
    assert_eq!(
        node1.query_ok(
            "WITH RECURSIVE tree AS ( \
                 SELECT id, label, 0 AS depth FROM shop.categories WHERE parent_id = 0 \
                 UNION ALL \
                 SELECT c.id, c.label, t.depth + 1 \
                 FROM shop.categories c \
                 INNER JOIN tree t ON c.parent_id = t.id \
             ) \
             SELECT id, label, depth FROM tree ORDER BY depth",
        ),
        "1\troot\t0\n2\telectronics\t1\n3\tphones\t2\n4\tleaf\t3"
    );

    // 6. Subqueries: FROM derived, IN (SELECT), EXISTS, and correlated scalar subquery.
    assert_eq!(
        node1.query_ok(
            "SELECT name FROM shop.users \
             WHERE id IN (SELECT user_id FROM shop.orders WHERE amount >= 200) \
             ORDER BY name",
        ),
        "Alice\nCarol"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT u.name, \
                    (SELECT coalesce(sum(o.amount), 0) FROM shop.orders o WHERE o.user_id = u.id) AS spent \
             FROM shop.users u \
             ORDER BY u.id",
        ),
        "Alice\t300\nBob\t50\nCarol\t300\nDave\t80\nEve\t0"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT u.name FROM shop.users u \
             WHERE NOT EXISTS (SELECT 1 FROM shop.orders o WHERE o.user_id = u.id)",
        ),
        "Eve"
    );

    // 7. Window functions across all shards (row_number, running sum, named WINDOW).
    assert_eq!(
        node1.query_ok(
            "SELECT u.region, u.name, sum(o.amount) AS total, \
                    row_number() OVER w AS rn \
             FROM shop.users u \
             INNER JOIN shop.orders o ON u.id = o.user_id \
             GROUP BY u.region, u.name \
             WINDOW w AS (PARTITION BY u.region ORDER BY sum(o.amount) DESC, u.name ASC) \
             ORDER BY u.region, rn",
        ),
        "EU\tDave\t80\t1\nEU\tBob\t50\t2\nUS\tAlice\t300\t1\nUS\tCarol\t300\t2"
    );

    // 8. Compound SELECT: UNION ALL, UNION DISTINCT, INTERSECT, EXCEPT.
    assert_eq!(
        node1.query_ok(
            "SELECT * FROM ( \
                 SELECT user_id FROM shop.orders WHERE amount >= 200 \
                 UNION DISTINCT \
                 SELECT id FROM shop.users WHERE region = 'APAC' \
             ) ORDER BY 1",
        ),
        "1\n3\n5\n99"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT * FROM ( \
                 SELECT id FROM shop.users \
                 INTERSECT DISTINCT \
                 SELECT user_id FROM shop.orders \
             ) ORDER BY 1",
        ),
        "1\n2\n3\n4"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT * FROM ( \
                 SELECT id FROM shop.users \
                 EXCEPT DISTINCT \
                 SELECT user_id FROM shop.orders \
             ) ORDER BY 1",
        ),
        "5"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT count() FROM ( \
                 SELECT id FROM shop.users WHERE region = 'US' \
                 UNION ALL \
                 SELECT id FROM shop.users WHERE region = 'EU' \
             ) s",
        ),
        "4"
    );

    // 9. Persistent VIEW over sharded tables (must aggregate globally, not per-shard!).
    node1.query_ok(
        "CREATE VIEW shop.user_spend AS \
         SELECT u.id, u.name, sum(o.amount) AS total \
         FROM shop.users u \
         INNER JOIN shop.orders o ON u.id = o.user_id \
         GROUP BY u.id, u.name",
    );
    assert_eq!(
        node1.query_ok("SELECT id, name, total FROM shop.user_spend ORDER BY id"),
        "1\tAlice\t300\n2\tBob\t50\n3\tCarol\t300\n4\tDave\t80"
    );

    // 10. CREATE TABLE ... AS SELECT (CTAS) over distributed JOIN + IF NOT EXISTS idempotency.
    node1.query_ok(
        "CREATE TABLE shop.user_summary ENGINE = MergeColumns ORDER BY id AS \
         SELECT u.id AS id, u.name AS name, sum(o.amount) AS total \
         FROM shop.users u \
         INNER JOIN shop.orders o ON u.id = o.user_id \
         GROUP BY u.id, u.name",
    );
    assert_eq!(
        node1.query_ok("SELECT id, name, total FROM shop.user_summary ORDER BY id"),
        "1\tAlice\t300\n2\tBob\t50\n3\tCarol\t300\n4\tDave\t80"
    );
    // IF NOT EXISTS on existing table must be a no-op (no duplicate rows).
    node1.query_ok(
        "CREATE TABLE IF NOT EXISTS shop.user_summary ENGINE = MergeColumns ORDER BY id AS \
         SELECT id, name, total FROM shop.user_summary",
    );
    assert_eq!(node1.query_ok("SELECT count() FROM shop.user_summary"), "4");

    // 11. Mixed local TEMPORARY + system.* JOIN with distributed sharded table.
    assert_eq!(
        node1.query_ok(
            "CREATE TEMPORARY TABLE tmp_pick (id UInt64); \
             INSERT INTO tmp_pick VALUES (1), (3), (5); \
             SELECT u.name FROM shop.users u INNER JOIN tmp_pick p ON u.id = p.id ORDER BY u.name",
        ),
        "Alice\nCarol\nEve"
    );
    assert_eq!(
        node1.query_ok(
            "SELECT count() FROM shop.users u CROSS JOIN system.database_catalog d WHERE d.database_name = 'shop'",
        ),
        "5"
    );

    // 12. HTTP streaming execution for Level-2 distributed JOIN.
    let http_addr = node1.http_addr.expect("http enabled");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/",
        b"SELECT u.name, sum(o.amount) AS total \
          FROM shop.users u \
          INNER JOIN shop.orders o ON u.id = o.user_id \
          GROUP BY u.name \
          ORDER BY u.name",
    );
    assert_eq!(status, 200, "HTTP distributed JOIN failed: {body}");
    assert_eq!(body.trim(), "Alice\t300\nBob\t50\nCarol\t300\nDave\t80");
}

#[test]
fn distributed_streaming_exceeds_single_frame_limit_and_handles_replica_fallback() {
    // Verify REQUEST_QUERY_STREAM transfers >16 MiB across shards without ResponseTooLarge,
    // and verify automatic replica fallback during a distributed JOIN when a shard primary stops.
    let rep_dir = temp_directory("dist_stream_rep");
    let mut primary = NodeProcess::start(
        temp_directory("dist_stream_p2"),
        0,
        false,
        &self_only_nodes_block("ds-p2", "ds-sec-p2"),
    );
    let replica = NodeProcess::start(
        rep_dir,
        0,
        false,
        &self_only_nodes_block("ds-r2", "ds-sec-r2"),
    );

    let coord_xml = format!(
        "<cluster>\n\
           <self><id>ds-c1</id><secret>ds-sec-c1</secret></self>\n\
           <nodes>\n\
             <node>\n\
               <id>ds-p2</id>\n\
               <address>{}</address>\n\
               <secret>ds-sec-p2</secret>\n\
               <replicas>\n\
                 <replica>\n\
                   <id>ds-r2</id>\n\
                   <address>{}</address>\n\
                   <secret>ds-sec-r2</secret>\n\
                 </replica>\n\
               </replicas>\n\
             </node>\n\
           </nodes>\n\
           <defaults>\n\
             <timeout_ms>10000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <on_node_error>fail</on_node_error>\n\
           </defaults>\n\
         </cluster>",
        primary.tcp_addr, replica.tcp_addr
    );
    let coord = NodeProcess::start(temp_directory("dist_stream_c1"), 0, false, &coord_xml);

    coord.query_ok(
        "CREATE TABLE big_payload (id UInt64, pad String) ENGINE = MergeColumns ORDER BY id",
    );
    coord.query_ok("CREATE TABLE lookup (id UInt64, tag String) ENGINE = MergeColumns ORDER BY id");
    wait_for_object(&primary, "big_payload");
    wait_for_object(&primary, "lookup");
    // Also create tables on standalone replica if Raft DDL has not reached it yet so fallback test
    // can serve rows when primary dies.
    replica.query_ok(
        "CREATE TABLE IF NOT EXISTS big_payload (id UInt64, pad String) ENGINE = MergeColumns ORDER BY id",
    );
    replica.query_ok(
        "CREATE TABLE IF NOT EXISTS lookup (id UInt64, tag String) ENGINE = MergeColumns ORDER BY id",
    );

    // Put 20,000 rows x 1 KiB (~20 MiB > 16 MiB MAX_FRAME!) on primary shard 2.
    primary
        .query_ok("INSERT INTO big_payload SELECT number, repeat('a', 1024) FROM numbers(20000)");
    coord.query_ok("INSERT INTO lookup VALUES (0, 'first'), (19999, 'last')");
    primary.query_ok("INSERT INTO lookup VALUES (10000, 'mid')");

    // Stream all ~20 MiB across shards into a distributed JOIN + length check.
    assert_eq!(
        coord.query_ok(
            "SELECT count(), sum(length(b.pad)) \
             FROM big_payload b \
             INNER JOIN lookup l ON b.id = l.id",
        ),
        "3\t3072"
    );
    // Also force full unfiltered 20 MiB stream across shards via window function!
    assert_eq!(
        coord.query_ok(
            "SELECT count(), max(rn) FROM ( \
                 SELECT id, pad, row_number() OVER (ORDER BY id) AS rn FROM big_payload \
             ) s WHERE length(pad) = 1024",
        ),
        "20000\t20000"
    );

    // Now seed replica with shard 2 rows, stop primary, and verify JOIN falls back to replica!
    replica.query_ok("INSERT INTO big_payload VALUES (42, 'from_replica')");
    replica.query_ok("INSERT INTO lookup VALUES (42, 'rep_tag')");
    primary.stop();

    assert_eq!(
        coord.query_ok(
            "SELECT b.id, b.pad, l.tag \
             FROM big_payload b \
             INNER JOIN lookup l ON b.id = l.id \
             ORDER BY b.id",
        ),
        "42\tfrom_replica\trep_tag"
    );
}

fn symmetric_cluster_xml(
    self_id: &str,
    self_secret: &str,
    peers: &[(&str, u16, &str)],
    compression: &str,
    shuffle_buffer_bytes: u64,
) -> String {
    let mut nodes = String::new();
    for (id, port, secret) in peers {
        nodes.push_str(&format!(
            "<node><id>{id}</id><address>127.0.0.1:{port}</address><secret>{secret}</secret></node>\n"
        ));
    }
    format!(
        "<cluster>\n\
           <self><id>{self_id}</id><secret>{self_secret}</secret></self>\n\
           <nodes>\n{nodes}</nodes>\n\
           <defaults>\n\
             <timeout_ms>10000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <on_node_error>fail</on_node_error>\n\
             <compression>{compression}</compression>\n\
             <shuffle_buffer_bytes>{shuffle_buffer_bytes}</shuffle_buffer_bytes>\n\
             <shuffle_timeout_ms>15000</shuffle_timeout_ms>\n\
           </defaults>\n\
         </cluster>"
    )
}

#[test]
fn distributed_shuffle_join_and_group_by_match_coordinator_across_3_shards() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();

    let n1 = NodeProcess::start(
        temp_directory("shf_s1"),
        p1,
        false,
        &symmetric_cluster_xml(
            "shf-1",
            "sec-1",
            &[("shf-2", p2, "sec-2"), ("shf-3", p3, "sec-3")],
            "lz4",
            65_536,
        ),
    );
    let n2 = NodeProcess::start(
        temp_directory("shf_s2"),
        p2,
        false,
        &symmetric_cluster_xml(
            "shf-2",
            "sec-2",
            &[("shf-1", p1, "sec-1"), ("shf-3", p3, "sec-3")],
            "lz4",
            65_536,
        ),
    );
    let n3 = NodeProcess::start(
        temp_directory("shf_s3"),
        p3,
        false,
        &symmetric_cluster_xml(
            "shf-3",
            "sec-3",
            &[("shf-1", p1, "sec-1"), ("shf-2", p2, "sec-2")],
            "lz4",
            65_536,
        ),
    );

    // Wait briefly for initial health probes to settle across the 3-node mesh.
    thread::sleep(Duration::from_millis(600));

    // Mixed key widths (Nullable(UInt32) vs Nullable(UInt64)) + NULL keys across all 3 shards.
    n1.query_ok(
        "CREATE TABLE orders (order_id UInt64, user_id Nullable(UInt32), amount Int64) ENGINE = MergeColumns ORDER BY order_id",
    );
    n1.query_ok(
        "CREATE TABLE users (id Nullable(UInt64), country String) ENGINE = MergeColumns ORDER BY country",
    );
    for peer in [&n2, &n3] {
        wait_for_object(peer, "orders");
        wait_for_object(peer, "users");
    }

    // Seed rows directly across all 3 shards so matching keys live on different nodes.
    n1.query_ok("INSERT INTO orders VALUES (1, 10, 100), (2, 20, 200), (3, NULL, 50)");
    n2.query_ok("INSERT INTO orders VALUES (4, 10, 150), (5, 30, 300), (6, 99, 75)");
    n3.query_ok("INSERT INTO orders VALUES (7, 20, 250), (8, 40, 400), (9, NULL, 25)");

    n1.query_ok("INSERT INTO users VALUES (20, 'DE'), (NULL, 'NONE')");
    n2.query_ok("INSERT INTO users VALUES (10, 'US'), (40, 'JP')");
    n3.query_ok("INSERT INTO users VALUES (30, 'FR'), (50, 'BR')");

    let join_queries = [
        "SELECT o.order_id, u.country, o.amount FROM orders o INNER JOIN users u ON o.user_id = u.id ORDER BY o.order_id",
        "SELECT o.order_id, u.country, o.amount FROM orders o LEFT JOIN users u ON o.user_id = u.id WHERE o.amount >= 50 ORDER BY o.order_id",
        "SELECT o.order_id, u.country FROM orders o RIGHT JOIN users u ON o.user_id = u.id ORDER BY u.country, o.order_id",
        "SELECT o.order_id, u.country FROM orders o FULL OUTER JOIN users u ON o.user_id = u.id ORDER BY o.order_id, u.country",
        "SELECT o.order_id FROM orders o SEMI JOIN users u ON o.user_id = u.id ORDER BY o.order_id",
        "SELECT o.order_id FROM orders o ANTI JOIN users u ON o.user_id = u.id ORDER BY o.order_id",
        "SELECT u.id, count(DISTINCT o.order_id), sum(o.amount) FROM orders o INNER JOIN users u ON o.user_id = u.id GROUP BY u.id ORDER BY u.id",
    ];

    for sql in join_queries {
        let baseline = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_join_mode = 'coordinator'"
        ));
        let shuffled = n1.query_ok(&format!("{sql} SETTINGS distributed_join_mode = 'shuffle'"));
        assert_eq!(shuffled, baseline, "shuffle mismatch for: {sql}");

        let broadcast = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_join_mode = 'broadcast', cluster_compression = 'zstd'"
        ));
        assert_eq!(broadcast, baseline, "broadcast mismatch for: {sql}");
    }

    // Complex GROUP BY, HAVING, COUNT(DISTINCT), DISTINCT, and DISTINCT ON via Shuffle GROUP BY.
    n1.query_ok(
        "CREATE TABLE events (user_id Nullable(UInt64), item_id UInt64, v Int64) ENGINE = MergeColumns ORDER BY item_id",
    );
    wait_for_object(&n2, "events");
    wait_for_object(&n3, "events");
    n1.query_ok("INSERT INTO events VALUES (1, 100, 10), (1, 101, 20), (2, 200, 5), (NULL, 1, 7)");
    n2.query_ok("INSERT INTO events VALUES (1, 101, 30), (2, 201, 15), (3, 300, 40), (NULL, 2, 8)");
    n3.query_ok("INSERT INTO events VALUES (2, 202, 25), (3, 300, 60), (4, 400, 90), (NULL, 1, 9)");

    let group_queries = [
        "SELECT user_id, count(DISTINCT item_id) AS uniq, sum(v) AS total FROM events GROUP BY user_id HAVING count(DISTINCT item_id) >= 2 ORDER BY user_id",
        "SELECT user_id, count(DISTINCT item_id) AS uniq FROM events GROUP BY user_id ORDER BY uniq DESC, user_id ASC LIMIT 3 OFFSET 1",
        "SELECT DISTINCT user_id FROM events ORDER BY user_id",
        "SELECT DISTINCT ON (user_id) user_id, item_id FROM events ORDER BY user_id, item_id DESC",
    ];

    for sql in group_queries {
        let baseline = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_group_by_mode = 'coordinator'"
        ));
        let shuffled = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_group_by_mode = 'shuffle'"
        ));
        assert_eq!(shuffled, baseline, "shuffle group by mismatch for: {sql}");
    }

    // Phase 4 MPP Shuffle operators: WINDOW + QUALIFY, LIMIT BY, GROUPING SETS, and
    // compound set operations (UNION DISTINCT, INTERSECT, EXCEPT) verified against coordinator baseline.
    let phase4_queries = [
        "SELECT user_id, item_id, row_number() OVER (PARTITION BY user_id ORDER BY v DESC, item_id ASC) AS rn \
         FROM events QUALIFY rn <= 2 ORDER BY user_id, rn",
        "SELECT user_id, item_id, sum(v) OVER (PARTITION BY user_id) AS user_sum \
         FROM events ORDER BY user_id, item_id, user_sum",
        "SELECT user_id, item_id, v FROM events ORDER BY user_id, v DESC, item_id ASC LIMIT 2 BY user_id",
        "SELECT user_id, item_id, count() AS c, grouping(user_id, item_id) AS g \
         FROM events GROUP BY GROUPING SETS ((user_id, item_id), (user_id)) ORDER BY user_id, item_id, g",
        "SELECT user_id, item_id, sum(v) AS s FROM events GROUP BY user_id, ROLLUP(item_id) ORDER BY user_id, item_id",
    ];
    for sql in phase4_queries {
        let baseline = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_group_by_mode = 'coordinator'"
        ));
        let shuffled = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_group_by_mode = 'shuffle'"
        ));
        assert_eq!(shuffled, baseline, "phase 4 shuffle mismatch for: {sql}");
    }

    // Two-table set operations via ShuffleSetOpPlan (mixed integer widths + NULLs).
    n1.query_ok(
        "CREATE TABLE set_left (id Nullable(UInt32), tag String) ENGINE = MergeColumns ORDER BY tag",
    );
    n1.query_ok(
        "CREATE TABLE set_right (id Nullable(UInt64), tag String) ENGINE = MergeColumns ORDER BY tag",
    );
    for peer in [&n2, &n3] {
        wait_for_object(peer, "set_left");
        wait_for_object(peer, "set_right");
    }
    n1.query_ok("INSERT INTO set_left VALUES (1, 'a'), (2, 'b'), (2, 'b'), (NULL, 'n')");
    n2.query_ok("INSERT INTO set_left VALUES (3, 'c'), (4, 'd')");
    n2.query_ok("INSERT INTO set_right VALUES (2, 'b'), (NULL, 'n')");
    n3.query_ok("INSERT INTO set_right VALUES (4, 'd'), (5, 'e')");

    for op in [
        "UNION DISTINCT",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ] {
        let inner = format!("SELECT id, tag FROM set_left {op} SELECT id, tag FROM set_right");
        let baseline = n1.query_ok(&format!(
            "{inner} SETTINGS distributed_group_by_mode = 'coordinator'"
        ));
        let shuffled = n1.query_ok(&format!(
            "{inner} SETTINGS distributed_group_by_mode = 'shuffle'"
        ));
        let mut base_lines: Vec<&str> = baseline.lines().collect();
        let mut shuf_lines: Vec<&str> = shuffled.lines().collect();
        base_lines.sort_unstable();
        shuf_lines.sort_unstable();
        assert_eq!(shuf_lines, base_lines, "shuffle set-op mismatch for {op}");
    }

    // Streaming INSERT ... SELECT and CTAS without coordinator full-result buffering.
    n1.query_ok(
        "CREATE TABLE events_copy (user_id Nullable(UInt64), item_id UInt64, v Int64) ENGINE = MergeColumns ORDER BY item_id",
    );
    n1.query_ok("INSERT INTO events_copy SELECT user_id, item_id, v FROM events");
    assert_eq!(
        n1.query_ok("SELECT count(), sum(v) FROM events_copy"),
        n1.query_ok("SELECT count(), sum(v) FROM events")
    );
    // Empty streaming INSERT ... SELECT must succeed cleanly with zero rows added.
    n1.query_ok("INSERT INTO events_copy SELECT user_id, item_id, v FROM events WHERE 1 = 0");
    assert_eq!(
        n1.query_ok("SELECT count() FROM events_copy"),
        n1.query_ok("SELECT count() FROM events")
    );

    n1.query_ok("CREATE TABLE events_ctas ENGINE = MergeColumns ORDER BY item_id AS SELECT user_id, item_id, v FROM events");
    assert_eq!(
        n1.query_ok("SELECT count(), sum(v) FROM events_ctas"),
        n1.query_ok("SELECT count(), sum(v) FROM events")
    );
}

#[test]
fn distributed_multi_stage_dag_complex_queries_match_coordinator_across_3_shards() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();

    // Small 64 KiB shuffle buffer (minimum valid config value) exercises spill-to-disk across DAG exchanges.
    let n1 = NodeProcess::start(
        temp_directory("dag_s1"),
        p1,
        false,
        &symmetric_cluster_xml(
            "dag-1",
            "dsec-1",
            &[("dag-2", p2, "dsec-2"), ("dag-3", p3, "dsec-3")],
            "lz4",
            65_536,
        ),
    );
    let n2 = NodeProcess::start(
        temp_directory("dag_s2"),
        p2,
        false,
        &symmetric_cluster_xml(
            "dag-2",
            "dsec-2",
            &[("dag-1", p1, "dsec-1"), ("dag-3", p3, "dsec-3")],
            "lz4",
            65_536,
        ),
    );
    let n3 = NodeProcess::start(
        temp_directory("dag_s3"),
        p3,
        false,
        &symmetric_cluster_xml(
            "dag-3",
            "dsec-3",
            &[("dag-1", p1, "dsec-1"), ("dag-2", p2, "dsec-2")],
            "lz4",
            65_536,
        ),
    );

    thread::sleep(Duration::from_millis(600));

    n1.query_ok(
        "CREATE TABLE dag_orders (order_id UInt64, user_id UInt64, prod_id UInt64, amount Int64) ENGINE = MergeColumns ORDER BY order_id",
    );
    n1.query_ok(
        "CREATE TABLE dag_users (id UInt64, country String, tier UInt8) ENGINE = MergeColumns ORDER BY id",
    );
    n1.query_ok(
        "CREATE TABLE dag_products (id UInt64, category String) ENGINE = MergeColumns ORDER BY id",
    );
    n1.query_ok(
        "CREATE VIEW dag_order_view AS \
         SELECT o.order_id, u.country, p.category, o.amount \
         FROM dag_orders o \
         INNER JOIN dag_users u ON o.user_id = u.id \
         INNER JOIN dag_products p ON o.prod_id = p.id",
    );
    for peer in [&n2, &n3] {
        wait_for_object(peer, "dag_orders");
        wait_for_object(peer, "dag_users");
        wait_for_object(peer, "dag_products");
    }

    n1.query_ok(
        "INSERT INTO dag_orders VALUES (1, 10, 100, 50), (2, 20, 101, 120), (3, 30, 100, 80)",
    );
    n2.query_ok(
        "INSERT INTO dag_orders VALUES (4, 10, 101, 200), (5, 20, 102, 70), (6, 40, 100, 30)",
    );
    n3.query_ok(
        "INSERT INTO dag_orders VALUES (7, 30, 102, 150), (8, 10, 100, 90), (9, 40, 101, 60)",
    );

    n1.query_ok("INSERT INTO dag_users VALUES (10, 'US', 1), (40, 'DE', 2)");
    n2.query_ok("INSERT INTO dag_users VALUES (20, 'US', 1)");
    n3.query_ok("INSERT INTO dag_users VALUES (30, 'JP', 2)");

    n1.query_ok("INSERT INTO dag_products VALUES (100, 'books')");
    n2.query_ok("INSERT INTO dag_products VALUES (101, 'games')");
    n3.query_ok("INSERT INTO dag_products VALUES (102, 'music')");

    // Verify distributed EXPLAIN shows the real multi-stage DAG rather than a single-node plan.
    let explain = n1.query_ok(
        "EXPLAIN SELECT u.country, p.category, count(), sum(o.amount) \
         FROM dag_orders o \
         INNER JOIN dag_users u ON o.user_id = u.id \
         INNER JOIN dag_products p ON o.prod_id = p.id \
         GROUP BY u.country, p.category",
    );
    assert!(
        explain.contains("Distributed DAG"),
        "expected distributed DAG EXPLAIN, got:\n{explain}"
    );

    let dag_queries = [
        // 3-way JOIN + two-phase Partial/Final GROUP BY + HAVING + ORDER BY + LIMIT.
        "SELECT u.country, p.category, count() AS c, sum(o.amount) AS total, avg(o.amount) AS avg_amt \
         FROM dag_orders o \
         INNER JOIN dag_users u ON o.user_id = u.id \
         INNER JOIN dag_products p ON o.prod_id = p.id \
         GROUP BY u.country, p.category \
         HAVING sum(o.amount) >= 100 \
         ORDER BY total DESC, u.country ASC, p.category ASC LIMIT 4",
        // VIEW over 3-way JOIN.
        "SELECT country, count(), sum(amount) FROM dag_order_view GROUP BY country ORDER BY country",
        // Multi-ref materialized CTE (fan-out from a single upstream DAG stage).
        "WITH user_totals AS (SELECT user_id, sum(amount) AS total FROM dag_orders GROUP BY user_id) \
         SELECT a.user_id, a.total, b.total FROM user_totals a INNER JOIN user_totals b ON a.user_id = b.user_id ORDER BY a.user_id",
        // Multi-window chain with DIFFERENT PARTITION BY keys + QUALIFY.
        "SELECT o.order_id, o.user_id, u.country, \
                row_number() OVER (PARTITION BY o.user_id ORDER BY o.amount DESC, o.order_id ASC) AS user_rn, \
                sum(o.amount) OVER (PARTITION BY u.country) AS country_sum \
         FROM dag_orders o INNER JOIN dag_users u ON o.user_id = u.id \
         QUALIFY user_rn <= 2 \
         ORDER BY o.order_id",
        // Uncorrelated IN subquery over sharded table (broadcast to all shards).
        "SELECT order_id, amount FROM dag_orders WHERE user_id IN (SELECT id FROM dag_users WHERE tier = 1) ORDER BY order_id",
        // Ungrouped two-phase Partial -> Final aggregate across all shards.
        "SELECT count(), sum(amount), min(amount), max(amount), uniq(user_id) FROM dag_orders",
    ];

    for sql in dag_queries {
        let baseline = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_execution_mode = 'coordinator'"
        ));
        let dag_auto = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_execution_mode = 'dag'"
        ));
        assert_eq!(dag_auto, baseline, "multi-stage DAG mismatch for: {sql}");

        let dag_shuffle = n1.query_ok(&format!(
            "{sql} SETTINGS distributed_execution_mode = 'dag', distributed_join_mode = 'shuffle'"
        ));
        assert_eq!(
            dag_shuffle, baseline,
            "multi-stage DAG (forced hash shuffle) mismatch for: {sql}"
        );
    }
}
