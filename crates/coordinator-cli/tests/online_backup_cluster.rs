/*!
 * End-to-end distributed cluster integration test for Online SQL Backups & Restores
 * (`BACKUP`, `RESTORE`, `cluster_backup.json`, incremental cluster backups, and
 * full + cross-topology cluster restores over native TCP protocol v21).
 */

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BINARY: &str = env!("CARGO_BIN_EXE_coordinatordb");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "coordinator_cluster_backup_{tag}_{}_{nonce}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn pick_free_port() -> u16 {
    // Allocate strictly below both Linux (32768..60999) and macOS (49152..65535) ephemeral ranges
    // so concurrent test clients or port-0 listeners cannot steal a port before the server binds it.
    const RANGE_START: u16 = 20_000;
    const RANGE_LEN: u16 = 12_000;
    static NEXT: OnceLock<AtomicU16> = OnceLock::new();
    static USED: OnceLock<Mutex<std::collections::HashSet<u16>>> = OnceLock::new();
    let next = NEXT.get_or_init(|| {
        let seed = ((std::process::id() as u32).wrapping_mul(313) % u32::from(RANGE_LEN)) as u16;
        AtomicU16::new(seed)
    });
    let used = USED.get_or_init(|| Mutex::new(std::collections::HashSet::new()));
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

struct ShardNode {
    child: Child,
    tcp_addr: SocketAddr,
    _stderr_drain: thread::JoinHandle<()>,
}

impl ShardNode {
    fn start(node_dir: &Path, tcp_port: u16, backup_root: &Path, cluster_xml: &str) -> Self {
        let data_dir = node_dir.join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let config_path = node_dir.join("config.xml");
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
               <backups>\n\
                 <allowed_path>{}</allowed_path>\n\
               </backups>\n\
               {cluster_xml}\n\
             </coordinator>\n",
            data_dir.display(),
            backup_root.display(),
        );
        fs::write(&config_path, config_xml).unwrap();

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
        let mut logs = Vec::new();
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
            panic!("server failed to start.\nLogs:\n{}", logs.join("\n"));
        };
        Self {
            child,
            tcp_addr,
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
            .expect("run coordinatordb --query")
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

    /** Poll `system.nodes` until all `expected` cluster nodes report `is_alive = true`. */
    fn wait_all_nodes_alive(&self, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            let out = self.query("SELECT count() FROM system.nodes WHERE is_alive FORMAT TSV");
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout);
                if text.trim().parse::<usize>().ok() == Some(expected) {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(100));
        }
        let snapshot = self.query_ok("SELECT node_id, is_alive, last_error FROM system.nodes");
        panic!(
            "cluster on {} did not reach {expected} live nodes within 15s:\n{snapshot}",
            self.tcp_addr
        );
    }
}

impl Drop for ShardNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn two_shard_cluster_xml(
    self_id: &str,
    self_secret: &str,
    peer_id: &str,
    peer_addr: SocketAddr,
    peer_secret: &str,
) -> String {
    format!(
        "<cluster>\n\
           <self>\n\
             <id>{self_id}</id>\n\
             <secret>{self_secret}</secret>\n\
           </self>\n\
           <defaults>\n\
             <max_disk_usage_percent>99</max_disk_usage_percent>\n\
             <placement>fill_local_first</placement>\n\
             <on_node_error>fail</on_node_error>\n\
             <timeout_ms>5000</timeout_ms>\n\
             <health_interval_ms>500</health_interval_ms>\n\
           </defaults>\n\
           <nodes>\n\
             <node>\n\
               <id>{peer_id}</id>\n\
               <address>{peer_addr}</address>\n\
               <secret>{peer_secret}</secret>\n\
             </node>\n\
           </nodes>\n\
         </cluster>"
    )
}

#[test]
fn distributed_cluster_full_incremental_backup_and_restore() {
    let tmp = TempDir::new("2shard_e2e");
    let backup_root = tmp.path().join("shared_backups");
    fs::create_dir_all(&backup_root).unwrap();

    // Start source 2-shard cluster (`shard-a` and `shard-b`).
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let addr1: SocketAddr = format!("127.0.0.1:{p1}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();

    let n1 = ShardNode::start(
        &tmp.path().join("src_n1"),
        p1,
        &backup_root,
        &two_shard_cluster_xml("shard-a", "sec-a", "shard-b", addr2, "sec-b"),
    );
    let n2 = ShardNode::start(
        &tmp.path().join("src_n2"),
        p2,
        &backup_root,
        &two_shard_cluster_xml("shard-b", "sec-b", "shard-a", addr1, "sec-a"),
    );

    // Wait deterministically for both nodes to report each other alive.
    n1.wait_all_nodes_alive(2);
    n2.wait_all_nodes_alive(2);

    // Create database & partitioned table across both shards, then insert distinct rows on each shard.
    n1.query_ok("CREATE DATABASE app");
    n1.query_ok(
        "CREATE TABLE app.events (id Int64, ym Int64, origin String) \
         ENGINE = ColumnStore PARTITION BY ym ORDER BY id",
    );
    // `fill_local_first` places each shard's inserts locally so both shards hold unique partitions.
    n1.query_ok("INSERT INTO app.events VALUES (1, 202601, 'from-a'), (2, 202601, 'from-a')");
    n2.query_ok("INSERT INTO app.events VALUES (3, 202601, 'from-b'), (4, 202601, 'from-b')");

    let total = n1.query_ok("SELECT count() FROM app.events FORMAT TSV");
    assert_eq!(total, "4");

    // 1. Full distributed cluster BACKUP DATABASE.
    let bk_full = backup_root.join("cluster_full");
    let bk_full_sql = bk_full.to_string_lossy().replace('\'', "''");
    n1.query_ok(&format!(
        "BACKUP DATABASE app TO File('{bk_full_sql}') SETTINGS id = 'cl_full_1'"
    ));

    // Verify `cluster_backup.json` and per-shard `shards/<shard_id>/backup.json` manifests.
    let cm_bytes =
        fs::read(bk_full.join("cluster_backup.json")).expect("cluster_backup.json must be written");
    let cm: serde_json::Value = serde_json::from_slice(&cm_bytes).expect("valid cluster json");
    assert_eq!(cm["format"], "CDBCLUSTERBACKUP1");
    assert_eq!(cm["backup_id"], "cl_full_1");
    let shards = cm["shards"].as_array().expect("shards array");
    assert_eq!(shards.len(), 2);
    for shard in shards {
        let rel_manifest = shard["manifest_path"].as_str().expect("manifest_path");
        assert!(
            bk_full.join(rel_manifest).is_file(),
            "missing shard manifest {rel_manifest}"
        );
    }

    // Verify `system.backups` recorded the coordinator job with `is_cluster = 1`.
    let sys_row = n1.query_ok(
        "SELECT status, is_cluster FROM system.backups WHERE id = 'cl_full_1' FORMAT TSV",
    );
    assert_eq!(sys_row, "completed\ttrue");

    // 2. Incremental distributed cluster BACKUP (`SETTINGS base_backup = ...`).
    n1.query_ok("INSERT INTO app.events VALUES (5, 202602, 'from-a-inc')");
    n2.query_ok("INSERT INTO app.events VALUES (6, 202602, 'from-b-inc')");

    let bk_inc = backup_root.join("cluster_inc");
    let bk_inc_sql = bk_inc.to_string_lossy().replace('\'', "''");
    n1.query_ok(&format!(
        "BACKUP DATABASE app TO File('{bk_inc_sql}') \
         SETTINGS id = 'cl_inc_1', base_backup = '{bk_full_sql}'"
    ));

    let inc_bytes = fs::read(bk_inc.join("cluster_backup.json"))
        .expect("incremental cluster_backup.json must exist");
    let inc_cm: serde_json::Value = serde_json::from_slice(&inc_bytes).expect("valid inc json");
    let files_reused = inc_cm["stats"]["files_reused"].as_u64().unwrap_or(0);
    let files_copied = inc_cm["stats"]["files_copied"].as_u64().unwrap_or(0);
    assert!(
        files_reused > 0,
        "expected incremental cluster backup to reuse files, got {inc_cm}"
    );
    assert!(
        files_copied > 0,
        "expected incremental cluster backup to copy new partition files, got {inc_cm}"
    );

    // Stop source cluster before starting fresh destination clusters.
    drop(n1);
    drop(n2);

    // 3. Full cluster RESTORE onto a fresh 2-shard cluster with matching shard IDs.
    let dp1 = pick_free_port();
    let dp2 = pick_free_port();
    let daddr1: SocketAddr = format!("127.0.0.1:{dp1}").parse().unwrap();
    let daddr2: SocketAddr = format!("127.0.0.1:{dp2}").parse().unwrap();

    let d1 = ShardNode::start(
        &tmp.path().join("dst_n1"),
        dp1,
        &backup_root,
        &two_shard_cluster_xml("shard-a", "dsec-a", "shard-b", daddr2, "dsec-b"),
    );
    let d2 = ShardNode::start(
        &tmp.path().join("dst_n2"),
        dp2,
        &backup_root,
        &two_shard_cluster_xml("shard-b", "dsec-b", "shard-a", daddr1, "dsec-a"),
    );
    d1.wait_all_nodes_alive(2);
    d2.wait_all_nodes_alive(2);

    d1.query_ok(&format!(
        "RESTORE DATABASE app FROM File('{bk_inc_sql}') SETTINGS id = 'cl_restore_1'"
    ));

    let restored_rows = d1.query_ok("SELECT id, origin FROM app.events ORDER BY id FORMAT TSV");
    assert_eq!(
        restored_rows,
        "1\tfrom-a\n2\tfrom-a\n3\tfrom-b\n4\tfrom-b\n5\tfrom-a-inc\n6\tfrom-b-inc"
    );

    drop(d1);
    drop(d2);

    // 4. Cross-topology check: fresh cluster with different shard IDs (`new-x`, `new-y`).
    let xp1 = pick_free_port();
    let xp2 = pick_free_port();
    let xaddr1: SocketAddr = format!("127.0.0.1:{xp1}").parse().unwrap();
    let xaddr2: SocketAddr = format!("127.0.0.1:{xp2}").parse().unwrap();

    let x1 = ShardNode::start(
        &tmp.path().join("x_n1"),
        xp1,
        &backup_root,
        &two_shard_cluster_xml("new-x", "xsec-1", "new-y", xaddr2, "xsec-2"),
    );
    let x2 = ShardNode::start(
        &tmp.path().join("x_n2"),
        xp2,
        &backup_root,
        &two_shard_cluster_xml("new-y", "xsec-2", "new-x", xaddr1, "xsec-1"),
    );
    x1.wait_all_nodes_alive(2);
    x2.wait_all_nodes_alive(2);

    // `strict_topology = 1` must reject the mismatched shard IDs with `BACKUP_SCHEMA_MISMATCH`.
    let strict_out = x1.query(&format!(
        "RESTORE DATABASE app FROM File('{bk_inc_sql}') SETTINGS strict_topology = 1"
    ));
    assert!(!strict_out.status.success());
    let strict_err = String::from_utf8_lossy(&strict_out.stderr);
    assert!(
        strict_err.contains("BACKUP_SCHEMA_MISMATCH"),
        "expected BACKUP_SCHEMA_MISMATCH, got: {strict_err}"
    );

    // Non-strict cross-topology restore succeeds and recovers all 6 rows!
    x1.query_ok(&format!("RESTORE DATABASE app FROM File('{bk_inc_sql}')"));
    let cross_cnt = x1.query_ok("SELECT count() FROM app.events FORMAT TSV");
    assert_eq!(cross_cnt, "6");
}
