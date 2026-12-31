/*!
 * End-to-end multi-node cluster integration tests for Distributed Hybrid Search
 * (Vector Top-K, Full-Text BM25 with cluster-wide global IDF, multi-branch Hybrid RRF,
 * Two-Phase late payload materialization, replica failover, EXPLAIN / EXPLAIN ANALYZE
 * telemetry, and edge cases).
 *
 * Spawns real `coordinatordb serve` processes wired as 3-shard clusters (and a single-node
 * reference server holding the exact union of rows) to prove strict equivalence with
 * single-node ground truth across `VectorStore` and `ColumnStore` tables.
 */

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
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
        "coordinator_dhs_{tag}_{}_{}_{}",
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
    // Allocate strictly below both Linux (32768..60999) and macOS (49152..65535) ephemeral ranges
    // so concurrent test clients or port-0 listeners cannot steal a port before the server binds it.
    const RANGE_START: u16 = 20_000;
    const RANGE_LEN: u16 = 12_000;
    static NEXT: OnceLock<AtomicU16> = OnceLock::new();
    static USED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let next = NEXT.get_or_init(|| {
        let seed = ((std::process::id() as u32).wrapping_mul(311) % u32::from(RANGE_LEN)) as u16;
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
    panic!("exhausted free test ports");
}

struct NodeProcess {
    child: Child,
    tcp_addr: SocketAddr,
    _dir: PathBuf,
    _stderr_drain: thread::JoinHandle<()>,
}

impl NodeProcess {
    fn start(dir: PathBuf, tcp_port: u16, nodes_xml: &str) -> Self {
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let config_path = dir.join("config.xml");
        let config_xml = format!(
            "<coordinator>\n\
               <storage>\n\
                 <data_dir>{}</data_dir>\n\
               </storage>\n\
               <native>\n\
                 <host>127.0.0.1</host>\n\
                 <port>{tcp_port}</port>\n\
               </native>\n\
               <http><enabled>false</enabled></http>\n\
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
                "coordinatordb serve did not report listening port.\nLogs:\n{}",
                log_lines.join("\n")
            );
        };

        Self {
            child,
            tcp_addr,
            _dir: dir,
            _stderr_drain: drain,
        }
    }

    fn url(&self) -> String {
        format!("coordinatordb://{}/default", self.tcp_addr)
    }

    fn query(&self, sql: &str) -> Output {
        // Pipe SQL through stdin to `coordinatordb client` so large INSERT statements
        // never hit Linux's 128 KiB single-argument `MAX_ARG_STRLEN` (`E2BIG`) limit.
        let mut child = Command::new(BINARY)
            .arg("client")
            .arg("--tcp")
            .arg(self.url())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn coordinatordb client");
        let mut stdin = child.stdin.take().expect("client stdin");
        let payload = if sql.ends_with('\n') {
            sql.to_owned()
        } else {
            format!("{sql}\n")
        };
        let writer = thread::spawn(move || {
            let _ = stdin.write_all(payload.as_bytes());
        });
        let output = child
            .wait_with_output()
            .expect("wait for coordinatordb client");
        let _ = writer.join();
        output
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
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <placement>{placement}</placement>\n\
             <on_node_error>{on_node_error}</on_node_error>\n\
             <timeout_ms>5000</timeout_ms>\n\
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

/** Deterministic corpus row used to seed both the 3-shard cluster and the single-node reference. */
struct DocRow {
    shard: usize, // 0 -> node1, 1 -> node2, 2 -> node3
    id: u64,
    category: &'static str,
    body: String,
    payload: String,
    tags: String,
    emb: [f32; 4],
    emb2: [f32; 4],
}

fn make_payload(id: u64) -> String {
    let prefix = format!("doc_{id:03}_");
    let repeated = format!("p{id:03}_abcdefghij").repeat(220); // ~3.5 KiB heavy payload
    format!("{prefix}{repeated}")
}

/**
 * Build a 44-row dataset distributed across 3 shards with deliberately skewed term frequencies:
 * - Shard 0 (12 docs): 10 docs with `alpha`, 2 docs with `beta` (ids 101, 102).
 * - Shard 1 (20 docs): 1 doc with `alpha` (id 201), 19 neutral filler docs.
 *   Locally on Shard 1, `alpha` has df=1/20 (IDF ~2.64), which exceeds Shard 0's local
 *   `beta` df=2/12 (IDF ~1.65), causing local BM25 (`bm25_global_idf = 0`) to misrank 201
 *   above 101 & 102. Globally (`df(alpha)=12, df(beta)=3, N=44`), `beta` has higher IDF
 *   (~2.55 vs ~1.28), so `bm25_global_idf = 1` restores exact single-node ranking!
 * - Shard 2 (12 docs): 1 doc with both `alpha` and `beta` (id 301), 11 neutral filler docs.
 *
 * Every document has exactly 4 tokens in `body` so length normalization is identical across engines.
 */
fn build_skewed_dataset() -> Vec<DocRow> {
    let mut rows = Vec::with_capacity(44);

    let unit_vec = |angle: f32, z: f32, w: f32| -> [f32; 4] {
        let x = angle.cos();
        let y = angle.sin();
        let norm = (x * x + y * y + z * z + w * w).sqrt();
        [x / norm, y / norm, z / norm, w / norm]
    };

    // Shard 0: ids 101..=112
    rows.push(DocRow {
        shard: 0,
        id: 101,
        category: "tech",
        body: "beta beta star river".to_owned(), // tf(beta)=2, 4 tokens -> strictly #2 globally
        payload: make_payload(101),
        tags: "['beta','s0']".to_owned(),
        emb: unit_vec(0.10, 0.05, 0.02),
        emb2: unit_vec(0.35, 0.10, 0.05),
    });
    rows.push(DocRow {
        shard: 0,
        id: 102,
        category: "science",
        body: "beta cloud wind stone".to_owned(), // tf(beta)=1, 4 tokens -> strictly #3 globally
        payload: make_payload(102),
        tags: "['beta','s0']".to_owned(),
        emb: unit_vec(0.28, 0.08, 0.04),
        emb2: unit_vec(0.08, 0.04, 0.02),
    });
    for i in 0..10u64 {
        let id = 103 + i;
        let body = if i == 0 {
            "alpha alpha river cloud" // tf(alpha)=2, 4 tokens -> strictly #4 globally
        } else {
            "alpha stone river cloud"
        };
        rows.push(DocRow {
            shard: 0,
            id,
            category: if i % 2 == 0 { "tech" } else { "news" },
            body: body.to_owned(),
            payload: make_payload(id),
            tags: format!("['alpha','s0','n{i}']"),
            emb: unit_vec(0.60 + (i as f32) * 0.07, 0.12, 0.05),
            emb2: unit_vec(0.55 + (i as f32) * 0.06, 0.10, 0.04),
        });
    }

    // Shard 1: ids 201..=220
    rows.push(DocRow {
        shard: 1,
        id: 201,
        category: "tech",
        body: "alpha ocean peak valley".to_owned(),
        payload: make_payload(201),
        tags: "['alpha','s1']".to_owned(),
        emb: unit_vec(0.04, 0.02, 0.01), // Closest vector to [1, 0, 0, 0]!
        emb2: unit_vec(0.22, 0.06, 0.03),
    });
    for i in 0..19u64 {
        let id = 202 + i;
        rows.push(DocRow {
            shard: 1,
            id,
            category: if i % 3 == 0 { "tech" } else { "science" },
            body: "neutral pebble forest stream".to_owned(),
            payload: make_payload(id),
            tags: format!("['filler','s1','n{i}']"),
            emb: unit_vec(1.30 + (i as f32) * 0.06, 0.25, 0.15),
            emb2: unit_vec(1.20 + (i as f32) * 0.05, 0.20, 0.12),
        });
    }

    // Shard 2: ids 301..=312
    rows.push(DocRow {
        shard: 2,
        id: 301,
        category: "tech",
        body: "alpha beta peak stream".to_owned(),
        payload: make_payload(301),
        tags: "['alpha','beta','s2']".to_owned(),
        emb: unit_vec(0.18, 0.06, 0.03),
        emb2: unit_vec(0.03, 0.01, 0.01), // Closest emb2 to [1, 0, 0, 0]!
    });
    for i in 0..11u64 {
        let id = 302 + i;
        rows.push(DocRow {
            shard: 2,
            id,
            category: if i % 2 == 0 { "science" } else { "news" },
            body: "neutral valley ocean meadow".to_owned(),
            payload: make_payload(id),
            tags: format!("['filler','s2','n{i}']"),
            emb: unit_vec(2.10 + (i as f32) * 0.05, 0.30, 0.20),
            emb2: unit_vec(2.05 + (i as f32) * 0.05, 0.28, 0.18),
        });
    }

    rows
}

fn insert_rows_sql(table: &str, rows: &[&DocRow]) -> String {
    let mut sql =
        format!("INSERT INTO {table} (id, category, body, payload, tags, emb, emb2) VALUES ");
    for (idx, r) in rows.iter().enumerate() {
        if idx > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!(
            "({}, '{}', '{}', '{}', {}, [{:.6}, {:.6}, {:.6}, {:.6}], [{:.6}, {:.6}, {:.6}, {:.6}])",
            r.id,
            r.category,
            r.body,
            r.payload,
            r.tags,
            r.emb[0],
            r.emb[1],
            r.emb[2],
            r.emb[3],
            r.emb2[0],
            r.emb2[1],
            r.emb2[2],
            r.emb2[3],
        ));
    }
    sql
}

fn parse_id_score_rows(tsv: &str) -> Vec<(u64, f64)> {
    if tsv.is_empty() {
        return Vec::new();
    }
    tsv.lines()
        .map(|line| {
            let mut parts = line.split('\t');
            let id: u64 = parts
                .next()
                .expect("id col")
                .parse()
                .unwrap_or_else(|e| panic!("bad id in `{line}`: {e}"));
            let score: f64 = parts
                .next()
                .expect("score col")
                .parse()
                .unwrap_or_else(|e| panic!("bad score in `{line}`: {e}"));
            (id, score)
        })
        .collect()
}

fn assert_id_score_close(actual: &[(u64, f64)], expected: &[(u64, f64)], eps: f64, label: &str) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: row count mismatch: actual={actual:?}, expected={expected:?}"
    );
    for (idx, (&(aid, ascore), &(eid, escore))) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            aid, eid,
            "{label}: row #{idx} id mismatch: actual={actual:?}, expected={expected:?}"
        );
        assert!(
            (ascore - escore).abs() <= eps,
            "{label}: row #{idx} (id={aid}) score mismatch: actual={ascore}, expected={escore} (eps={eps})"
        );
    }
}

/**
 * Extract the stage-level `exchange_bytes` (sum of remote `wire_bytes`) reported for the stage
 * whose `description` contains `stage_needle` from an `EXPLAIN ANALYZE (FORMAT JSON)` response.
 */
fn extract_stage_exchange_bytes(json: &str, stage_needle: &str) -> u64 {
    let pos = json
        .find(stage_needle)
        .unwrap_or_else(|| panic!("stage `{stage_needle}` not found in JSON:\n{json}"));
    let tail = &json[pos..];
    let key = "\"exchange_bytes\":";
    let key_pos = tail.find(key).unwrap_or_else(|| {
        panic!("`exchange_bytes` not found after `{stage_needle}` in JSON:\n{json}")
    });
    let num_start = &tail[key_pos + key.len()..];
    let digits: String = num_start
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits
        .parse()
        .unwrap_or_else(|e| panic!("failed to parse exchange_bytes `{digits}`: {e}"))
}

#[test]
fn multi_shard_vector_bm25_hybrid_two_phase_explain_and_edge_cases() {
    // 1. Spin up 3-shard cluster (node1 coordinator + node2 + node3) and 1-node reference server.
    let node2 = NodeProcess::start(
        temp_directory("eq_n2"),
        pick_free_port(),
        &self_only_nodes_block("node-2", "dhs-sec-2"),
    );
    let node3 = NodeProcess::start(
        temp_directory("eq_n3"),
        pick_free_port(),
        &self_only_nodes_block("node-3", "dhs-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("eq_n1"),
        pick_free_port(),
        &cluster_nodes_block(
            "node-1",
            Some("dhs-sec-1"),
            "fill_local_first",
            "fail",
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("dhs-sec-2"),
                    replicas: &[],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("dhs-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );
    let ref_node = NodeProcess::start(
        temp_directory("eq_ref"),
        pick_free_port(),
        &self_only_nodes_block("ref-single", "dhs-sec-ref"),
    );

    thread::sleep(Duration::from_millis(600));

    let dataset = build_skewed_dataset();
    let shard0_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 0).collect();
    let shard1_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 1).collect();
    let shard2_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 2).collect();
    let all_rows: Vec<&DocRow> = dataset.iter().collect();

    // Test BOTH VectorStore and ColumnStore engines against single-node ground truth.
    let engine_specs: &[(&str, &str, f64)] = &[
        (
            "docs_vs",
            "CREATE TABLE docs_vs ( \
                id UInt64, \
                category String, \
                body String, \
                payload String, \
                tags Array(String), \
                emb Array(Float32), \
                emb2 Array(Float32), \
                INDEX idx_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 4), \
                INDEX idx_vec2 emb2 TYPE vector_similarity('hnsw', 'cosine_distance', 4), \
                INDEX idx_txt body TYPE full_text('simple') \
            ) ENGINE = VectorStore SETTINGS prefilter_threshold = 64",
            1e-4, // Tantivy scores in f32
        ),
        (
            "docs_mc",
            "CREATE TABLE docs_mc ( \
                id UInt64, \
                category String, \
                body String, \
                payload String, \
                tags Array(String), \
                emb Array(Float32), \
                emb2 Array(Float32), \
                INDEX idx_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 4) GRANULARITY 4, \
                INDEX idx_vec2 emb2 TYPE vector_similarity('hnsw', 'cosine_distance', 4) GRANULARITY 4, \
                INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4 \
            ) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4",
            1e-9,
        ),
    ];

    for &(table, ddl, score_eps) in engine_specs {
        node1.query_ok(ddl);
        wait_for_object(&node2, table);
        wait_for_object(&node3, table);
        ref_node.query_ok(ddl);

        // Seed each shard directly so shard placement is 100% deterministic.
        node1.query_ok(&insert_rows_sql(table, &shard0_rows));
        node2.query_ok(&insert_rows_sql(table, &shard1_rows));
        node3.query_ok(&insert_rows_sql(table, &shard2_rows));
        ref_node.query_ok(&insert_rows_sql(table, &all_rows));

        assert_eq!(
            node1.query_ok(&format!("SELECT count() FROM {table}")),
            "44"
        );

        // --- 1. Distributed Vector Top-K with WHERE filter, LIMIT, OFFSET ---
        let vec_sql = format!(
            "SELECT id, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist \
             FROM {table} \
             WHERE category = 'tech' \
             ORDER BY dist ASC, id ASC \
             LIMIT 4 OFFSET 1 \
             SETTINGS hnsw_candidate_list_size_for_search = 64"
        );
        let got_vec = parse_id_score_rows(&node1.query_ok(&vec_sql));
        let exp_vec = parse_id_score_rows(&ref_node.query_ok(&vec_sql));
        assert_eq!(got_vec.len(), 4, "{table} vector top-k");
        assert_id_score_close(&got_vec, &exp_vec, 1e-5, &format!("{table} vector top-k"));

        // --- 2. Distributed BM25 over skewed shards: global IDF = 1 vs 0 ---
        let bm25_ref_sql = format!(
            "SELECT id, bm25(body, 'alpha beta') AS score \
             FROM {table} \
             ORDER BY score DESC \
             LIMIT 4"
        );
        let exp_bm25 = parse_id_score_rows(&ref_node.query_ok(&bm25_ref_sql));
        assert_eq!(
            exp_bm25.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![301, 101, 102, 103],
            "{table} single-node ground truth must rank beta docs (101, 102) above alpha-only (201)"
        );

        // Local IDF (`bm25_global_idf = 0`) is skewed: Shard 1's doc 201 falsely beats 101 & 102!
        let bm25_local_sql = format!(
            "SELECT id, bm25(body, 'alpha beta') AS score \
             FROM {table} \
             ORDER BY score DESC \
             LIMIT 4 \
             SETTINGS bm25_global_idf = 0"
        );
        let local_bm25 = parse_id_score_rows(&node1.query_ok(&bm25_local_sql));
        assert_eq!(
            local_bm25[1].0, 201,
            "{table} skewed local IDF should misrank shard-1 doc 201 at rank 2 (got {local_bm25:?})"
        );

        // Global IDF (`bm25_global_idf = 1`) fixes skew and matches single-node scores!
        let bm25_global_sql = format!(
            "SELECT id, bm25(body, 'alpha beta') AS score \
             FROM {table} \
             ORDER BY score DESC \
             LIMIT 4 \
             SETTINGS bm25_global_idf = 1"
        );
        let got_bm25 = parse_id_score_rows(&node1.query_ok(&bm25_global_sql));
        assert_id_score_close(
            &got_bm25,
            &exp_bm25,
            score_eps,
            &format!("{table} bm25 global_idf=1"),
        );

        // --- 3. Distributed Hybrid RRF (Vector + BM25, AND 3-branch Multi-Vector + BM25) ---
        let rrf_2branch_ref = format!(
            "WITH \
               text_hits AS (SELECT id, bm25(body, 'alpha beta') AS rel FROM {table} ORDER BY rel DESC LIMIT 4), \
               text_ranked AS (SELECT id, row_number() OVER (ORDER BY rel DESC) AS rank FROM text_hits), \
               vec_hits AS (SELECT id, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist FROM {table} ORDER BY dist ASC LIMIT 8), \
               vec_ranked AS (SELECT id, row_number() OVER (ORDER BY dist ASC) AS rank FROM vec_hits), \
               ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vec_ranked) \
             SELECT id, sum(rrf_score(rank, 60)) AS score \
             FROM ranked \
             GROUP BY id \
             ORDER BY score DESC, id ASC \
             LIMIT 5 \
             SETTINGS hnsw_candidate_list_size_for_search = 64"
        );
        let rrf_2branch_cluster =
            format!("{rrf_2branch_ref}, bm25_global_idf = 1, distributed_search_oversample = 3");
        let got_rrf2 = parse_id_score_rows(&node1.query_ok(&rrf_2branch_cluster));
        let exp_rrf2 = parse_id_score_rows(&ref_node.query_ok(&rrf_2branch_ref));
        assert_id_score_close(
            &got_rrf2,
            &exp_rrf2,
            1e-12,
            &format!("{table} hybrid RRF 2-branch"),
        );

        let rrf_3branch_ref = format!(
            "WITH \
               t_hits AS (SELECT id, bm25(body, 'alpha beta') AS rel FROM {table} ORDER BY rel DESC LIMIT 4), \
               t_ranked AS (SELECT id, row_number() OVER (ORDER BY rel DESC) AS rank FROM t_hits), \
               v1_hits AS (SELECT id, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS d1 FROM {table} ORDER BY d1 ASC LIMIT 8), \
               v1_ranked AS (SELECT id, row_number() OVER (ORDER BY d1 ASC) AS rank FROM v1_hits), \
               v2_hits AS (SELECT id, cosine_distance(emb2, [1.0, 0.0, 0.0, 0.0]) AS d2 FROM {table} ORDER BY d2 ASC LIMIT 8), \
               v2_ranked AS (SELECT id, row_number() OVER (ORDER BY d2 ASC) AS rank FROM v2_hits), \
               ranked AS ( \
                   SELECT id, rank FROM t_ranked \
                   UNION ALL SELECT id, rank FROM v1_ranked \
                   UNION ALL SELECT id, rank FROM v2_ranked \
               ) \
             SELECT id, sum(rrf_score(rank, 20)) AS score \
             FROM ranked \
             GROUP BY id \
             ORDER BY score DESC, id ASC \
             LIMIT 4 OFFSET 1 \
             SETTINGS hnsw_candidate_list_size_for_search = 64"
        );
        let rrf_3branch_cluster =
            format!("{rrf_3branch_ref}, bm25_global_idf = 1, distributed_search_oversample = 3");
        let got_rrf3 = parse_id_score_rows(&node1.query_ok(&rrf_3branch_cluster));
        let exp_rrf3 = parse_id_score_rows(&ref_node.query_ok(&rrf_3branch_ref));
        assert_id_score_close(
            &got_rrf3,
            &exp_rrf3,
            1e-12,
            &format!("{table} multi-vector + BM25 RRF 3-branch"),
        );

        // --- 4. Two-Phase Late Payload Materialization (two_phase=1 vs 0) ---
        let payload_sql_tp1 = format!(
            "SELECT id, payload, tags, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist \
             FROM {table} \
             ORDER BY dist ASC, id ASC \
             LIMIT 3 \
             SETTINGS distributed_search_two_phase = 1, distributed_search_oversample = 4, hnsw_candidate_list_size_for_search = 64"
        );
        let payload_sql_tp0 = format!(
            "SELECT id, payload, tags, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist \
             FROM {table} \
             ORDER BY dist ASC, id ASC \
             LIMIT 3 \
             SETTINGS distributed_search_two_phase = 0, distributed_search_oversample = 4, hnsw_candidate_list_size_for_search = 64"
        );
        let res_tp1 = node1.query_ok(&payload_sql_tp1);
        let res_tp0 = node1.query_ok(&payload_sql_tp0);
        let res_ref = ref_node.query_ok(&payload_sql_tp0);
        assert_eq!(
            res_tp1, res_tp0,
            "{table} two_phase=1 vs 0 payload equality"
        );
        assert_eq!(
            res_tp1, res_ref,
            "{table} two_phase=1 vs single-node payload equality"
        );

        let analyze_tp1 =
            node1.query_ok(&format!("EXPLAIN ANALYZE (FORMAT JSON) {payload_sql_tp1}"));
        let analyze_tp0 =
            node1.query_ok(&format!("EXPLAIN ANALYZE (FORMAT JSON) {payload_sql_tp0}"));
        assert!(
            analyze_tp1.contains("\"two_phase_fetch\":true"),
            "{table} expected two_phase_fetch=true:\n{analyze_tp1}"
        );
        assert!(
            analyze_tp0.contains("\"two_phase_fetch\":false"),
            "{table} expected two_phase_fetch=false:\n{analyze_tp0}"
        );
        let scatter_bytes_tp1 = extract_stage_exchange_bytes(&analyze_tp1, "ScatterTopK");
        let scatter_bytes_tp0 = extract_stage_exchange_bytes(&analyze_tp0, "ScatterTopK");
        assert!(
            scatter_bytes_tp1 < scatter_bytes_tp0,
            "{table} Phase-1 ScatterTopK should transfer fewer bytes with two_phase=1 ({scatter_bytes_tp1}) than two_phase=0 ({scatter_bytes_tp0})"
        );

        // --- 5. EXPLAIN and EXPLAIN ANALYZE (TREE, TEXT, JSON) ---
        for (fmt, must_contain) in [
            (
                "",
                &[
                    "Distributed Search Plan",
                    "CollectBm25TermStats",
                    "ScatterTopK",
                    "FetchByLocator",
                ][..],
            ),
            (
                "(FORMAT TEXT) ",
                &["Distributed Search Plan", "ScatterTopK", "FetchByLocator"][..],
            ),
            (
                "(FORMAT JSON) ",
                &[
                    "\"execution_mode\":\"distributed_search\"",
                    "\"bm25_global_idf\":true",
                    "\"two_phase_fetch\":true",
                ][..],
            ),
        ] {
            let ex = node1.query_ok(&format!(
                "EXPLAIN {fmt}SELECT id, payload, bm25(body, 'alpha beta') AS score FROM {table} ORDER BY score DESC LIMIT 3 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1"
            ));
            for needle in must_contain {
                assert!(
                    ex.contains(needle),
                    "{table} EXPLAIN {fmt} missing `{needle}`:\n{ex}"
                );
            }
        }

        for (fmt, must_contain) in [
            (
                "",
                &[
                    "Search:",
                    "candidates=",
                    "bm25_global_idf=on",
                    "two_phase_fetch=on",
                    "stages(ms):",
                ][..],
            ),
            (
                "(FORMAT TEXT) ",
                &["Search:", "candidates=", "stages(ms):"][..],
            ),
            (
                "(FORMAT JSON) ",
                &[
                    "\"execution_mode\":\"distributed_search\"",
                    "\"search_candidates\":",
                    "\"search_stage_ms\":",
                    "\"stats_ms\":",
                    "\"scatter_ms\":",
                    "\"merge_ms\":",
                    "\"fetch_ms\":",
                ][..],
            ),
        ] {
            let exa = node1.query_ok(&format!(
                "EXPLAIN ANALYZE {fmt}SELECT id, payload, bm25(body, 'alpha beta') AS score FROM {table} ORDER BY score DESC LIMIT 3 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1"
            ));
            for needle in must_contain {
                assert!(
                    exa.contains(needle),
                    "{table} EXPLAIN ANALYZE {fmt} missing `{needle}`:\n{exa}"
                );
            }
        }

        // --- 6. Edge cases: LIMIT 0, OFFSET > total matches, score_threshold returning 0 rows ---
        let lim0 = node1.query_ok(&format!(
            "SELECT id, payload, bm25(body, 'alpha beta') AS score FROM {table} ORDER BY score DESC LIMIT 0 SETTINGS bm25_global_idf = 1"
        ));
        assert!(
            lim0.is_empty(),
            "{table} LIMIT 0 should return empty output, got: {lim0}"
        );

        // OFFSET 60 > 44 total rows AND exercises oversample*65=130 > default max_limit(100)!
        let big_off = node1.query_ok(&format!(
            "SELECT id, payload, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS d FROM {table} ORDER BY d ASC LIMIT 5 OFFSET 60"
        ));
        assert!(
            big_off.is_empty(),
            "{table} OFFSET > total should return empty output"
        );

        let zero_vec_thresh = node1.query_ok(&format!(
            "SELECT id, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS d FROM {table} WHERE cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) < 0.000001 ORDER BY d ASC LIMIT 5"
        ));
        assert!(
            zero_vec_thresh.is_empty(),
            "{table} vector threshold returning 0 rows failed: {zero_vec_thresh}"
        );

        let zero_bm25_filter = node1.query_ok(&format!(
            "SELECT id, bm25(body, 'alpha beta') AS s FROM {table} WHERE category = 'nonexistent' ORDER BY s DESC LIMIT 5 SETTINGS bm25_global_idf = 1"
        ));
        assert!(
            zero_bm25_filter.is_empty(),
            "{table} bm25 metadata filter returning 0 rows failed: {zero_bm25_filter}"
        );

        let zero_bm25_term = node1.query_ok(&format!(
            "SELECT id, bm25(body, 'zzz_no_match_term') AS s FROM {table} ORDER BY s DESC LIMIT 5 SETTINGS bm25_global_idf = 1"
        ));
        assert!(
            zero_bm25_term.is_empty(),
            "{table} bm25 unmatched term returning 0 rows failed: {zero_bm25_term}"
        );
    }

    // --- 7. Edge case: empty shard (shard 2 has 0 rows) ---
    let empty_shard_ddl = "CREATE TABLE docs_sparse ( \
        id UInt64, \
        body String, \
        payload String, \
        emb Array(Float32), \
        INDEX idx_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 4) GRANULARITY 4, \
        INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4 \
    ) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4";
    node1.query_ok(empty_shard_ddl);
    wait_for_object(&node2, "docs_sparse");
    wait_for_object(&node3, "docs_sparse");
    ref_node.query_ok(empty_shard_ddl);

    // Seed ONLY node1 and node2; leave node3 completely empty!
    node1.query_ok(
        "INSERT INTO docs_sparse VALUES (1, 'rust vector search', 'payload_one', [1.0, 0.0, 0.0, 0.0])",
    );
    node2.query_ok(
        "INSERT INTO docs_sparse VALUES (2, 'rust hybrid database', 'payload_two', [0.8, 0.6, 0.0, 0.0])",
    );
    ref_node.query_ok(
        "INSERT INTO docs_sparse VALUES (1, 'rust vector search', 'payload_one', [1.0, 0.0, 0.0, 0.0]), (2, 'rust hybrid database', 'payload_two', [0.8, 0.6, 0.0, 0.0])",
    );

    let sparse_bm25 = "SELECT id, payload, bm25(body, 'rust database') AS s FROM docs_sparse ORDER BY s DESC LIMIT 5 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1";
    assert_eq!(node1.query_ok(sparse_bm25), ref_node.query_ok(sparse_bm25));

    let sparse_vec = "SELECT id, payload, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS d FROM docs_sparse ORDER BY d ASC LIMIT 5 SETTINGS distributed_search_two_phase = 1";
    assert_eq!(node1.query_ok(sparse_vec), ref_node.query_ok(sparse_vec));
}

#[test]
fn distributed_search_replica_failover_term_stats_scatter_and_payload_fetch() {
    // 3-shard cluster with on_node_error=fail where shard 2 has a standby replica (node-2-r1).
    let mut node2 = NodeProcess::start(
        temp_directory("fail_n2"),
        pick_free_port(),
        &self_only_nodes_block("node-2", "fail-sec-2"),
    );
    let node2_r1 = NodeProcess::start(
        temp_directory("fail_n2r1"),
        pick_free_port(),
        &self_only_nodes_block("node-2-r1", "fail-sec-2-r1"),
    );
    let node3 = NodeProcess::start(
        temp_directory("fail_n3"),
        pick_free_port(),
        &self_only_nodes_block("node-3", "fail-sec-3"),
    );
    let node1 = NodeProcess::start(
        temp_directory("fail_n1"),
        pick_free_port(),
        &cluster_nodes_block(
            "node-1",
            Some("fail-sec-1"),
            "fill_local_first",
            "fail",
            &[
                RemoteSpec {
                    id: "node-2",
                    addr: node2.tcp_addr,
                    secret: Some("fail-sec-2"),
                    replicas: &[("node-2-r1", node2_r1.tcp_addr, Some("fail-sec-2-r1"))],
                },
                RemoteSpec {
                    id: "node-3",
                    addr: node3.tcp_addr,
                    secret: Some("fail-sec-3"),
                    replicas: &[],
                },
            ],
        ),
    );

    thread::sleep(Duration::from_millis(600));

    let ddl = "CREATE TABLE IF NOT EXISTS failover_docs ( \
        id UInt64, \
        category String, \
        body String, \
        payload String, \
        tags Array(String), \
        emb Array(Float32), \
        emb2 Array(Float32), \
        INDEX idx_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 4) GRANULARITY 4, \
        INDEX idx_txt body TYPE full_text('simple') GRANULARITY 4 \
    ) ENGINE = ColumnStore ORDER BY id SETTINGS index_step = 4";

    node1.query_ok(ddl);
    wait_for_object(&node2, "failover_docs");
    wait_for_object(&node3, "failover_docs");
    node2_r1.query_ok(ddl);

    let dataset = build_skewed_dataset();
    let shard0_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 0).collect();
    let shard1_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 1).collect();
    let shard2_rows: Vec<&DocRow> = dataset.iter().filter(|r| r.shard == 2).collect();

    node1.query_ok(&insert_rows_sql("failover_docs", &shard0_rows));
    node2.query_ok(&insert_rows_sql("failover_docs", &shard1_rows));
    node2_r1.query_ok(&insert_rows_sql("failover_docs", &shard1_rows));
    node3.query_ok(&insert_rows_sql("failover_docs", &shard2_rows));

    // Queries designed so Shard 1 (node-2 / node-2-r1) holds the #1 vector winner (id=201)
    // AND contributes essential corpus stats for BM25 global IDF + Phase-2 payload fetch!
    let vec_sql = "SELECT id, payload, tags, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist \
        FROM failover_docs \
        ORDER BY dist ASC \
        LIMIT 3 \
        SETTINGS distributed_search_two_phase = 1, hnsw_candidate_list_size_for_search = 64";

    let bm25_sql = "SELECT id, payload, bm25(body, 'alpha beta') AS score \
        FROM failover_docs \
        ORDER BY score DESC \
        LIMIT 4 \
        SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1";

    let rrf_sql = "WITH \
        text_hits AS (SELECT id, bm25(body, 'alpha beta') AS rel FROM failover_docs ORDER BY rel DESC LIMIT 4), \
        text_ranked AS (SELECT id, row_number() OVER (ORDER BY rel DESC) AS rank FROM text_hits), \
        vec_hits AS (SELECT id, cosine_distance(emb, [1.0, 0.0, 0.0, 0.0]) AS dist FROM failover_docs ORDER BY dist ASC LIMIT 8), \
        vec_ranked AS (SELECT id, row_number() OVER (ORDER BY dist ASC) AS rank FROM vec_hits), \
        ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vec_ranked) \
        SELECT id, sum(rrf_score(rank, 60)) AS score \
        FROM ranked \
        GROUP BY id \
        ORDER BY score DESC, id ASC \
        LIMIT 5 \
        SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1, distributed_search_oversample = 3, hnsw_candidate_list_size_for_search = 64";

    let vec_before = node1.query_ok(vec_sql);
    let bm25_before = node1.query_ok(bm25_sql);
    let rrf_before = node1.query_ok(rrf_sql);
    // Sanity check: doc 201 from shard 2 is the #1 vector hit!
    assert!(
        vec_before.starts_with("201\t"),
        "expected shard-2 doc 201 to be top vector hit, got: {vec_before}"
    );

    // Kill primary of shard 2 (node-2). Even with on_node_error = fail, all three distributed
    // search phases (term_stats, scatter Top-K, and Phase-2 payload fetch) must transparently
    // fail over to node-2-r1 and produce identical results!
    node2.stop();

    let vec_after = node1.query_ok(vec_sql);
    let bm25_after = node1.query_ok(bm25_sql);
    let rrf_after = node1.query_ok(rrf_sql);

    assert_eq!(
        vec_after, vec_before,
        "vector + two-phase fetch failover mismatch"
    );
    assert_eq!(
        bm25_after, bm25_before,
        "BM25 global IDF + two-phase fetch failover mismatch"
    );
    assert_eq!(rrf_after, rrf_before, "Hybrid RRF failover mismatch");
}
