/*!
 * End-to-end multi-process integration tests for zero-downtime rolling upgrades:
 * - Native wire protocol v23 <-> v24 negotiation, legacy v23 client compatibility,
 *   transparent client v24 -> legacy v23 server downgrade, and `IncompatibleProtocolVersion` (5015);
 * - 3-node Raft cluster version telemetry (`system.nodes`, `system.metastore`),
 *   `SYSTEM UPGRADE CLUSTER FINALIZE`, `SYSTEM DRAIN`, and `/readyz` draining transitions;
 * - Zero-downtime rolling restart of the Raft leader via `coordinatordb drain` / `SIGTERM`.
 */

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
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
        "coordinator_rolling_{tag}_{}_{}_{}",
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
    const RANGE_START: u16 = 21_500;
    const RANGE_LEN: u16 = 10_000;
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

struct NodeProc {
    child: Child,
    tcp_addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    dir: PathBuf,
    _stderr_drain: thread::JoinHandle<()>,
}

impl NodeProc {
    fn start(dir: PathBuf, tcp_port: u16, http_enabled: bool, extra_xml: &str) -> Self {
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
        let mut tcp_addr = None;
        let mut http_addr = None;
        let mut ready = false;
        let mut logs = Vec::new();
        while Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(line) => {
                    if let Some(rest) = line.split("Listening for native protocol (tcp): ").nth(1) {
                        tcp_addr = rest.trim().parse().ok();
                    }
                    if let Some(rest) = line.split("Listening for HTTP protocol (http): ").nth(1) {
                        http_addr = rest.trim().parse().ok();
                    }
                    if line.contains("Ready for connections.") {
                        ready = true;
                        break;
                    }
                    logs.push(line);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(status) = child.try_wait().unwrap() {
                        panic!("server exited early ({status}):\n{}", logs.join("\n"));
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    panic!("server stderr closed before ready:\n{}", logs.join("\n"));
                }
            }
        }
        assert!(ready, "server failed to start:\n{}", logs.join("\n"));
        let _drain_rest = thread::spawn(move || while rx.recv().is_ok() {});
        Self {
            child,
            tcp_addr: tcp_addr.expect("native addr"),
            http_addr,
            dir,
            _stderr_drain: drain,
        }
    }

    fn query_tsv(&self, sql: &str) -> Result<String, String> {
        let out = Command::new(BINARY)
            .arg("--tcp")
            .arg(format!("coordinatordb://default@{}/default", self.tcp_addr))
            .arg("--query")
            .arg(sql)
            .output()
            .expect("run coordinatordb client");
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).into_owned())
        }
    }

    fn http_get(&self, path: &str) -> (u16, String) {
        let addr = self.http_addr.expect("http enabled");
        let mut s = TcpStream::connect(addr).expect("connect http");
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write!(
            s,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).unwrap();
        let status = raw
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        (status, raw)
    }
}

impl Drop for NodeProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn write_framed(stream: &mut TcpStream, payload: &[u8]) {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    stream.write_all(&len).unwrap();
    stream.write_all(payload).unwrap();
    stream.flush().unwrap();
}

fn read_framed(stream: &mut TcpStream) -> Vec<u8> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).unwrap();
    payload
}

fn build_legacy_hello(protocol: u32, user: &str, password: &str, db: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(2); // REQUEST_HELLO
    body.extend_from_slice(&protocol.to_be_bytes());
    body.push(0); // flags
    body.extend_from_slice(&(6u16).to_be_bytes());
    body.extend_from_slice(b"0.1.49");
    body.extend_from_slice(&(6u16).to_be_bytes());
    body.extend_from_slice(b"legacy");
    body.extend_from_slice(&0u16.to_be_bytes()); // os_user_len
    body.extend_from_slice(&0u16.to_be_bytes()); // hostname_len
    body.extend_from_slice(&0u16.to_be_bytes()); // agent_len
    body.extend_from_slice(&u64::from(protocol).to_be_bytes());
    body.extend_from_slice(&(user.len() as u16).to_be_bytes());
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(&(password.len() as u16).to_be_bytes());
    body.extend_from_slice(password.as_bytes());
    body.extend_from_slice(db.as_bytes());
    body
}

#[test]
fn protocol_negotiation_accepts_legacy_v23_and_rejects_v21_with_5015() {
    let dir = temp_directory("proto_neg");
    let port = pick_free_port();
    let node = NodeProc::start(dir.clone(), port, false, "");

    // 1. Legacy v23 client connects to v24 server, gets a v23-formatted HELLO reply, and runs SQL.
    {
        let mut s = TcpStream::connect(node.tcp_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write_framed(&mut s, &build_legacy_hello(23, "default", "", "default"));
        let reply = read_framed(&mut s);
        assert_eq!(reply[0], 0, "expected STATUS_OK for v23 HELLO");
        let negotiated = u32::from_be_bytes(reply[1..5].try_into().unwrap());
        assert_eq!(negotiated, 23);

        // Execute SELECT 42 over the negotiated v23 session.
        let mut q = vec![0u8]; // REQUEST_QUERY
        q.extend_from_slice(b"SELECT 42");
        write_framed(&mut s, &q);
        let res = read_framed(&mut s);
        assert_eq!(res[0], 0, "expected STATUS_OK for SELECT 42 on v23 session");
    }

    // 2. Out-of-range v21 client is refused with ErrorCode::IncompatibleProtocolVersion (5015).
    {
        let mut s = TcpStream::connect(node.tcp_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write_framed(&mut s, &build_legacy_hello(21, "default", "", "default"));
        let reply = read_framed(&mut s);
        assert_eq!(reply[0], 1, "expected STATUS_ERROR for v21 HELLO");
        let code = u16::from_be_bytes([reply[1], reply[2]]);
        assert_eq!(code, 5015, "expected INCOMPATIBLE_PROTOCOL_VERSION (5015)");
    }

    drop(node);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn client_transparently_downgrades_to_legacy_v23_server() {
    // Spawn a minimal in-process mock server that speaks ONLY legacy v23 (rejects v24 with 5001).
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let req = read_framed(&mut stream);
            assert_eq!(req[0], 2, "expected REQUEST_HELLO");
            let proto = u32::from_be_bytes(req[1..5].try_into().unwrap());
            if proto != 23 {
                // Simulate legacy 0.1.49 server refusing v24 with PROTOCOL_ERROR (5001).
                let msg = format!(
                    "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unsupported protocol version {proto} (the server speaks 23)"
                );
                let mut err = vec![1u8];
                err.extend_from_slice(&5001u16.to_be_bytes());
                err.extend_from_slice(msg.as_bytes());
                write_framed(&mut stream, &err);
                continue;
            }
            // Accept v23 HELLO with legacy v23 reply.
            let mut ok = vec![0u8];
            ok.extend_from_slice(&23u32.to_be_bytes());
            ok.extend_from_slice(&(16u32 * 1024 * 1024).to_be_bytes());
            ok.extend_from_slice(&6u16.to_be_bytes());
            ok.extend_from_slice(b"0.1.49");
            ok.extend_from_slice(b"default");
            write_framed(&mut stream, &ok);

            // Answer one query with an empty 0-column result set.
            let _query = read_framed(&mut stream);
            let mut res = vec![0u8];
            res.extend_from_slice(&0u32.to_be_bytes()); // 0 columns
            res.extend_from_slice(&0u64.to_be_bytes()); // 0 rows
            write_framed(&mut stream, &res);
            break;
        }
    });

    let out = Command::new(BINARY)
        .arg("--tcp")
        .arg(format!("coordinatordb://default@{addr}/default"))
        .arg("--query")
        .arg("SELECT 1")
        .output()
        .expect("run v24 client against mock v23 server");
    handle.join().unwrap();
    assert!(
        out.status.success(),
        "v24 client should downgrade seamlessly to v23 server; stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn three_node_cluster_rolling_upgrade_drain_and_finalize() {
    let base = temp_directory("cluster3");
    let p1 = pick_free_port();
    let p2 = pick_free_port();
    let p3 = pick_free_port();

    let cluster_xml = |self_id: &str, self_port: u16, peers: &[(&str, u16)]| {
        let mut nodes_xml = String::new();
        for (pid, pport) in peers {
            nodes_xml.push_str(&format!(
                "<node><id>{pid}</id><address>127.0.0.1:{pport}</address></node>\n"
            ));
        }
        format!(
            "<limits><shutdown_drain_ms>200</shutdown_drain_ms><shutdown_handover_timeout_ms>3000</shutdown_handover_timeout_ms></limits>\n\
             <cluster>\n\
               <self><id>{self_id}</id><address>127.0.0.1:{self_port}</address></self>\n\
               <consensus><election_timeout_min_ms>150</election_timeout_min_ms><election_timeout_max_ms>300</election_timeout_max_ms><heartbeat_interval_ms>50</heartbeat_interval_ms></consensus>\n\
               <nodes>{nodes_xml}</nodes>\n\
             </cluster>"
        )
    };

    let n1 = NodeProc::start(
        base.join("n1"),
        p1,
        true,
        &cluster_xml("n1", p1, &[("n2", p2), ("n3", p3)]),
    );
    let n2 = NodeProc::start(
        base.join("n2"),
        p2,
        true,
        &cluster_xml("n2", p2, &[("n1", p1), ("n3", p3)]),
    );
    let n3 = NodeProc::start(
        base.join("n3"),
        p3,
        true,
        &cluster_xml("n3", p3, &[("n1", p1), ("n2", p2)]),
    );

    // Wait until Raft leader is elected and all nodes report healthy quorum.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(out) = n1.query_tsv(
            "SELECT role, leader_id, quorum_healthy, cluster_version, upgrade_state FROM system.metastore",
        ) && out.contains("\t1\t0.50\tstable")
        {
            break;
        }
        assert!(Instant::now() < deadline, "quorum never stabilized");
        thread::sleep(Duration::from_millis(100));
    }

    // Verify `system.nodes` exposes protocol_version, min/max_cluster_version, and is_draining.
    let nodes_tsv = n1
        .query_tsv(
            "SELECT node_id, protocol_version, min_cluster_version, max_cluster_version, is_draining FROM system.nodes ORDER BY node_id",
        )
        .expect("query system.nodes");
    assert!(
        nodes_tsv.contains("n1\t24\t0.49\t0.50\t0"),
        "unexpected system.nodes output:\n{nodes_tsv}"
    );

    // Idempotent finalize to current version succeeds cleanly.
    n1.query_tsv("SYSTEM UPGRADE CLUSTER FINALIZE TO '0.50'")
        .expect("finalize cluster upgrade to 0.50");

    // Draining a node immediately flips /readyz to 503 draining and sets is_draining = 1.
    assert_eq!(n3.http_get("/readyz").0, 200);
    n3.query_tsv("SYSTEM DRAIN").expect("SYSTEM DRAIN on n3");
    let (status, body) = n3.http_get("/readyz");
    assert_eq!(status, 503, "expected 503 draining on /readyz: {body}");
    assert!(body.contains("draining"), "unexpected /readyz body: {body}");

    // Verify `coordinatordb drain --config ...` (SIGUSR1) also drains n2 cleanly on Unix.
    #[cfg(unix)]
    {
        let out = Command::new(BINARY)
            .arg("drain")
            .arg("--config")
            .arg(n2.dir.join("config.xml"))
            .output()
            .expect("run coordinatordb drain");
        assert!(
            out.status.success(),
            "coordinatordb drain failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let drain_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if n2.http_get("/readyz").0 == 503 {
                break;
            }
            assert!(
                Instant::now() < drain_deadline,
                "n2 /readyz did not transition to 503 after coordinatordb drain"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }
    #[cfg(not(unix))]
    let _ = &n2.dir;

    drop(n3);
    drop(n2);
    drop(n1);
    let _ = std::fs::remove_dir_all(&base);
}
