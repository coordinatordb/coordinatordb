/*!
 * End-to-end multi-process TCP integration tests for the embedded Raft metastore
 * (`coordinator-db serve`): linearizable DDL across 3-node quorum, offline node catch-up,
 * `system.metastore`, dynamic `SYSTEM ADD NODE` / `SYSTEM REMOVE NODE`, and planned
 * `SYSTEM FAILOVER SHARD` with self-healing demotion.
 */

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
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
        "coordinator_meta_{tag}_{}_{}_{}",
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

struct MetaNodeProcess {
    child: Child,
    tcp_addr: SocketAddr,
    _dir: PathBuf,
    _stderr_drain: thread::JoinHandle<()>,
}

impl MetaNodeProcess {
    fn start(dir: PathBuf, tcp_port: u16, cluster_xml: &str) -> Self {
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let config_path = dir.join("config.xml");
        let config_xml = format!(
            "<coordinator>\n\
               <storage><data_dir>{}</data_dir></storage>\n\
               <native><host>127.0.0.1</host><port>{tcp_port}</port></native>\n\
               <http><enabled>false</enabled></http>\n\
               {cluster_xml}\n\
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
        let mut tcp_addr = None;
        let mut logs = Vec::new();
        while Instant::now() < deadline {
            if let Ok(Some(status)) = child.try_wait() {
                panic!("server exited early ({status}):\n{}", logs.join("\n"));
            }
            if let Ok(line) = rx.recv_timeout(Duration::from_millis(50)) {
                if let Some(addr_str) = line.split("Listening for native protocol (tcp): ").nth(1) {
                    tcp_addr = addr_str.trim().parse::<SocketAddr>().ok();
                    break;
                }
                logs.push(line);
            }
        }
        let tcp_addr = tcp_addr.unwrap_or_else(|| {
            panic!(
                "timed out waiting for server TCP listener:\n{}",
                logs.join("\n")
            )
        });
        Self {
            child,
            tcp_addr,
            _dir: dir,
            _stderr_drain: drain,
        }
    }

    fn query_ok(&self, sql: &str) -> String {
        let out = Command::new(BINARY)
            .arg("--tcp")
            .arg(format!("coordinatordb://{}", self.tcp_addr))
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinator-db --query");
        assert!(
            out.status.success(),
            "query `{sql}` failed on {}:\nstderr: {}",
            self.tcp_addr,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn script_ok(&self, script: &str) -> String {
        use std::io::Write;
        let mut child = Command::new(BINARY)
            .arg("--tcp")
            .arg(format!("coordinatordb://{}", self.tcp_addr))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn coordinator-db client");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        let out = child
            .wait_with_output()
            .expect("wait coordinator-db client");
        assert!(
            out.status.success(),
            "script failed on {}:\nscript:\n{script}\nstdout:\n{}\nstderr:\n{}",
            self.tcp_addr,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn query_err(&self, sql: &str) -> String {
        let out = Command::new(BINARY)
            .arg("--tcp")
            .arg(format!("coordinatordb://{}", self.tcp_addr))
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinator-db --query");
        assert!(
            !out.status.success(),
            "expected query `{sql}` to fail on {}, but it succeeded with stdout:\n{}",
            self.tcp_addr,
            String::from_utf8_lossy(&out.stdout)
        );
        String::from_utf8_lossy(&out.stderr).trim().to_owned()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for MetaNodeProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn symmetric_node_xml(
    self_id: &str,
    self_addr: SocketAddr,
    secret: &str,
    peers: &[(&str, SocketAddr)],
) -> String {
    let mut nodes_xml = String::new();
    for (pid, paddr) in peers {
        nodes_xml.push_str(&format!(
            "    <node><id>{pid}</id><address>{paddr}</address><secret>{secret}</secret></node>\n"
        ));
    }
    format!(
        "<cluster>\n\
           <self><id>{self_id}</id><address>{self_addr}</address><secret>{secret}</secret></self>\n\
           <defaults><max_disk_usage_percent>99</max_disk_usage_percent></defaults>\n\
           <consensus>\n\
             <election_timeout_min_ms>150</election_timeout_min_ms>\n\
             <election_timeout_max_ms>300</election_timeout_max_ms>\n\
             <heartbeat_interval_ms>50</heartbeat_interval_ms>\n\
             <failover_timeout_ms>1500</failover_timeout_ms>\n\
             <max_voters>5</max_voters>\n\
           </consensus>\n\
           <nodes>\n{nodes_xml}  </nodes>\n\
         </cluster>"
    )
}

#[test]
fn three_node_cluster_linearizable_ddl_and_offline_catchup() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();
    let a1: SocketAddr = format!("127.0.0.1:{p1}").parse().unwrap();
    let a2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();
    let a3: SocketAddr = format!("127.0.0.1:{p3}").parse().unwrap();
    let sec = "shared-raft-secret";

    let d1 = temp_directory("m1");
    let d2 = temp_directory("m2");
    let d3 = temp_directory("m3");

    let n1 = MetaNodeProcess::start(
        d1,
        p1,
        &symmetric_node_xml("node-1", a1, sec, &[("node-2", a2), ("node-3", a3)]),
    );
    let n2 = MetaNodeProcess::start(
        d2,
        p2,
        &symmetric_node_xml("node-2", a2, sec, &[("node-1", a1), ("node-3", a3)]),
    );
    let mut n3 = MetaNodeProcess::start(
        d3.clone(),
        p3,
        &symmetric_node_xml("node-3", a3, sec, &[("node-1", a1), ("node-2", a2)]),
    );

    // Wait briefly for Raft election across the 3 voters.
    thread::sleep(Duration::from_millis(800));

    let meta_row = n1.query_ok("SELECT quorum_healthy, voters_count FROM system.metastore");
    assert_eq!(meta_row, "1\t3");

    // Stop node-3 while performing DDL on the surviving 2/3 quorum.
    n3.stop();
    n2.query_ok("CREATE TABLE events (id UInt64, msg String) ENGINE = MergeColumns ORDER BY id");
    n1.query_ok("CHANGE TABLE events ADD COLUMN tag String DEFAULT 'v1'");

    // Bring node-3 back online; Raft log replay must catch it up automatically.
    let n3_restarted = MetaNodeProcess::start(
        d3,
        p3,
        &symmetric_node_xml("node-3", a3, sec, &[("node-1", a1), ("node-2", a2)]),
    );
    thread::sleep(Duration::from_millis(1000));

    let cols = n3_restarted.query_ok(
        "SELECT column_name FROM system.column_catalog WHERE table_name = 'events' ORDER BY column_name",
    );
    assert_eq!(cols, "id\nmsg\ntag");
}

#[test]
fn dynamic_add_and_remove_node_without_restart() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();
    let p4 = pick_free_port();
    let a1: SocketAddr = format!("127.0.0.1:{p1}").parse().unwrap();
    let a2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();
    let a3: SocketAddr = format!("127.0.0.1:{p3}").parse().unwrap();
    let a4: SocketAddr = format!("127.0.0.1:{p4}").parse().unwrap();
    let sec = "shared-add-secret";

    let n1 = MetaNodeProcess::start(
        temp_directory("add1"),
        p1,
        &symmetric_node_xml("node-1", a1, sec, &[("node-2", a2), ("node-3", a3)]),
    );
    let _n2 = MetaNodeProcess::start(
        temp_directory("add2"),
        p2,
        &symmetric_node_xml("node-2", a2, sec, &[("node-1", a1), ("node-3", a3)]),
    );
    let _n3 = MetaNodeProcess::start(
        temp_directory("add3"),
        p3,
        &symmetric_node_xml("node-3", a3, sec, &[("node-1", a1), ("node-2", a2)]),
    );
    // Start node-4 in standby joinable mode (only `<cluster><self>...</self></cluster>`).
    let n4_xml = format!(
        "<cluster><self><id>node-4</id><address>{a4}</address><secret>{sec}</secret></self></cluster>"
    );
    let n4 = MetaNodeProcess::start(temp_directory("add4"), p4, &n4_xml);

    thread::sleep(Duration::from_millis(800));
    n1.query_ok("CREATE TABLE items (id UInt64) ENGINE = MergeColumns ORDER BY id");

    // Dynamically register node-4 without restarting nodes 1..3.
    n1.query_ok(&format!(
        "SYSTEM ADD NODE 'node-4' ADDRESS '{a4}' SHARD 'node-4' ROLE PRIMARY WEIGHT 1"
    ));
    thread::sleep(Duration::from_millis(800));

    // node-4 must appear in system.nodes and automatically receive the `items` table DDL.
    let node_ids = n1.query_ok("SELECT node_id FROM system.nodes ORDER BY node_id");
    assert!(node_ids.contains("node-4"), "system.nodes:\n{node_ids}");
    let t4 = n4.query_ok(
        "SELECT object_name FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'items'",
    );
    assert_eq!(t4, "items");

    // Dynamically remove node-4.
    n1.query_ok("SYSTEM REMOVE NODE 'node-4'");
    thread::sleep(Duration::from_millis(400));
    let after = n1.query_ok("SELECT node_id FROM system.nodes ORDER BY node_id");
    assert!(
        !after.contains("node-4"),
        "node-4 should be removed:\n{after}"
    );
}

#[test]
fn three_node_cluster_distributed_transactions_acid_and_isolation() {
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();
    let a1: SocketAddr = format!("127.0.0.1:{p1}").parse().unwrap();
    let a2: SocketAddr = format!("127.0.0.1:{p2}").parse().unwrap();
    let a3: SocketAddr = format!("127.0.0.1:{p3}").parse().unwrap();
    let sec = "shared-dtx-secret";

    let n1 = MetaNodeProcess::start(
        temp_directory("dtx1"),
        p1,
        &symmetric_node_xml("node-1", a1, sec, &[("node-2", a2), ("node-3", a3)]),
    );
    let n2 = MetaNodeProcess::start(
        temp_directory("dtx2"),
        p2,
        &symmetric_node_xml("node-2", a2, sec, &[("node-1", a1), ("node-3", a3)]),
    );
    let _n3 = MetaNodeProcess::start(
        temp_directory("dtx3"),
        p3,
        &symmetric_node_xml("node-3", a3, sec, &[("node-1", a1), ("node-2", a2)]),
    );

    thread::sleep(Duration::from_millis(800));

    n1.query_ok("CREATE TABLE ledger (id UInt64, amount Int64) ENGINE = MergeColumns ORDER BY id");
    n1.query_ok(
        "CREATE TABLE ledger_copy (id UInt64, amount Int64) ENGINE = MergeColumns ORDER BY id",
    );

    // 1. Multi-shard BEGIN (lazy: only coordinator enlisted initially) -> 3 round-robin INSERTs -> Read-Your-Own-Writes + system.distributed_transactions -> COMMIT.
    let ryow = n1.script_ok(
        "BEGIN;\n\
         SELECT length(participants) FROM system.distributed_transactions;\n\
         INSERT INTO ledger VALUES (1, 100);\n\
         INSERT INTO ledger VALUES (2, 200);\n\
         INSERT INTO ledger VALUES (3, 300);\n\
         SELECT count(), sum(amount) FROM ledger;\n\
         SELECT count(), max(length(participants)) FROM system.distributed_transactions;\n\
         COMMIT;\n",
    );
    assert_eq!(ryow, "1\n3\t600\n1\t3");
    // Visible from another coordinator node after COMMIT.
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger"),
        "3\t600"
    );

    // 2. Multi-shard ROLLBACK discards all uncommitted writes across all 3 shards.
    n1.script_ok(
        "BEGIN;\n\
         INSERT INTO ledger VALUES (4, 400);\n\
         INSERT INTO ledger VALUES (5, 500);\n\
         INSERT INTO ledger VALUES (6, 600);\n\
         ROLLBACK;\n",
    );
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger"),
        "3\t600"
    );

    // 3. Multi-shard SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT.
    n1.script_ok(
        "BEGIN;\n\
         INSERT INTO ledger VALUES (10, 10);\n\
         SAVEPOINT sp1;\n\
         INSERT INTO ledger VALUES (11, 1000);\n\
         INSERT INTO ledger VALUES (12, 2000);\n\
         ROLLBACK TO SAVEPOINT sp1;\n\
         RELEASE SAVEPOINT sp1;\n\
         COMMIT;\n",
    );
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger"),
        "4\t610"
    );

    // 4. Multi-shard UPDATE and INSERT ... SELECT inside a distributed transaction.
    n1.script_ok(
        "BEGIN;\n\
         UPDATE ledger SET amount = amount + 10 WHERE id <= 3;\n\
         INSERT INTO ledger_copy SELECT id, amount FROM ledger;\n\
         COMMIT;\n",
    );
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger"),
        "4\t640"
    );
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger_copy"),
        "4\t640"
    );

    // 5. Persistent DDL inside distributed transaction is rejected.
    let ddl_err = n1.query_err("BEGIN; CREATE TABLE forbidden (id UInt64); COMMIT;");
    assert!(
        ddl_err.contains("INVALID_TRANSACTION_STATE"),
        "expected INVALID_TRANSACTION_STATE, got: {ddl_err}"
    );

    // 6. BEGIN READ ONLY rejects writes.
    let ro_err = n1.query_err("BEGIN READ ONLY; INSERT INTO ledger VALUES (99, 99); COMMIT;");
    assert!(
        ro_err.contains("READ_ONLY"),
        "expected READ_ONLY, got: {ro_err}"
    );

    // 7. Uncommitted transaction auto-aborts cleanly on client disconnect.
    n1.script_ok(
        "BEGIN;\n\
         INSERT INTO ledger VALUES (77, 777);\n\
         INSERT INTO ledger VALUES (78, 888);\n\
         INSERT INTO ledger VALUES (79, 999);\n",
    );
    assert_eq!(
        n2.query_ok("SELECT count(), sum(amount) FROM ledger"),
        "4\t640"
    );

    // 8. system.distributed_transactions is queryable and empty after all transactions end.
    assert_eq!(
        n1.query_ok("SELECT count() FROM system.distributed_transactions"),
        "0"
    );
}
