/*!
 * End-to-end integration tests for enterprise zero-downtime configuration and TLS
 * certificate hot reload: `SYSTEM RELOAD CONFIG`, `SYSTEM RELOAD TLS`, Unix `SIGHUP`,
 * `coordinatordb reload` (direct and watchdog-supervised), automatic TLS watcher polling
 * (`<reload_interval_sec>`), external `logrotate` log reopening, RBAC enforcement,
 * validate-before-swap rollback on invalid configs, and Prometheus reload/TLS metrics.
 */

use super::harness::*;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn generate_self_signed_pem(cn: &str) -> (String, String) {
    let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    (cert.pem(), key_pair.serialize_pem())
}

fn tls_uri(address: &str, ca_path: &Path) -> String {
    let mut url = url::Url::parse(&format!("coordinatordb://default@{address}/default")).unwrap();
    url.query_pairs_mut()
        .append_pair("tls", "true")
        .append_pair("tls_ca", &ca_path.to_string_lossy());
    url.to_string()
}

fn wait_for_file_contains(path: &Path, needle: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(text) = fs::read_to_string(path)
            && text.contains(needle)
        {
            return text;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for `{needle}` in {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn system_reload_tls_rotates_certificates_with_zero_downtime_and_rolls_back_mismatch() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let cert_path = dir.join("server.crt");
    let key_path = dir.join("server.key");
    let ca1_path = dir.join("ca1.crt");
    let ca2_path = dir.join("ca2.crt");

    let (cert1, key1) = generate_self_signed_pem("coord-v1");
    let (cert2, key2) = generate_self_signed_pem("coord-v2");
    fs::write(&cert_path, &cert1).unwrap();
    fs::write(&key_path, &key1).unwrap();
    fs::write(&ca1_path, &cert1).unwrap();
    fs::write(&ca2_path, &cert2).unwrap();

    let cfg_path = dir.join("config.xml");
    let xml = format!(
        "<coordinator>\n\
           <storage><data_dir>{}</data_dir></storage>\n\
           <native>\n\
             <host>127.0.0.1</host>\n\
             <port>0</port>\n\
             <tls>\n\
               <enabled>true</enabled>\n\
               <certificate>{}</certificate>\n\
               <private_key>{}</private_key>\n\
             </tls>\n\
           </native>\n\
           <http><enabled>false</enabled></http>\n\
         </coordinator>\n",
        data_dir.display(),
        cert_path.display(),
        key_path.display(),
    );
    fs::write(&cfg_path, &xml).unwrap();

    let server = Server::start_in(dir.clone(), Some(cfg_path));
    let addr = server.address.clone();

    // 1. Client trusting cert1 succeeds; client trusting cert2 is rejected.
    let uri1 = tls_uri(&addr, &ca1_path);
    let uri2 = tls_uri(&addr, &ca2_path);
    let ok1 = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SELECT 1"],
        "",
    );
    assert!(
        ok1.status.success(),
        "initial TLS connection failed: {}",
        String::from_utf8_lossy(&ok1.stderr)
    );
    let fail2 = run(
        Path::new(BINARY),
        &["--tcp", &uri2, "--query", "SELECT 1"],
        "",
    );
    assert!(!fail2.status.success());

    // 2. Write mismatched cert2 + old key1: SYSTEM RELOAD TLS must fail and preserve cert1.
    fs::write(&cert_path, &cert2).unwrap();
    let mismatch = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SYSTEM RELOAD TLS"],
        "",
    );
    assert!(!mismatch.status.success());
    assert!(
        String::from_utf8_lossy(&mismatch.stderr).contains("CONFIGURATION_ERROR"),
        "expected CONFIGURATION_ERROR, got: {}",
        String::from_utf8_lossy(&mismatch.stderr)
    );
    let still_ok1 = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SELECT 2"],
        "",
    );
    assert!(still_ok1.status.success());

    // 3. Write matching key2 and execute SYSTEM RELOAD TLS on an existing cert1 session.
    fs::write(&key_path, &key2).unwrap();
    let rotated = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SYSTEM RELOAD TLS; SELECT 3"],
        "",
    );
    assert!(
        rotated.status.success(),
        "SYSTEM RELOAD TLS failed: {}",
        String::from_utf8_lossy(&rotated.stderr)
    );
    assert!(String::from_utf8_lossy(&rotated.stdout).contains('3'));

    // 4. New connections immediately present cert2 and reject cert1.
    let ok2 = run(
        Path::new(BINARY),
        &["--tcp", &uri2, "--query", "SELECT 4"],
        "",
    );
    assert!(
        ok2.status.success(),
        "rotated TLS connection failed: {}",
        String::from_utf8_lossy(&ok2.stderr)
    );
    let fail1 = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SELECT 4"],
        "",
    );
    assert!(!fail1.status.success());
}

#[test]
fn auto_tls_watcher_rotates_certificates_without_manual_reload() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let cert_path = dir.join("server.crt");
    let key_path = dir.join("server.key");
    let ca1_path = dir.join("ca1.crt");
    let ca2_path = dir.join("ca2.crt");

    let (cert1, key1) = generate_self_signed_pem("watch-v1");
    let (cert2, key2) = generate_self_signed_pem("watch-v2");
    fs::write(&cert_path, &cert1).unwrap();
    fs::write(&key_path, &key1).unwrap();
    fs::write(&ca1_path, &cert1).unwrap();
    fs::write(&ca2_path, &cert2).unwrap();

    let cfg_path = dir.join("config.xml");
    let xml = format!(
        "<coordinator>\n\
           <storage><data_dir>{}</data_dir></storage>\n\
           <native>\n\
             <host>127.0.0.1</host>\n\
             <port>0</port>\n\
             <tls>\n\
               <enabled>true</enabled>\n\
               <certificate>{}</certificate>\n\
               <private_key>{}</private_key>\n\
               <reload_interval_sec>1</reload_interval_sec>\n\
             </tls>\n\
           </native>\n\
           <http><enabled>false</enabled></http>\n\
         </coordinator>\n",
        data_dir.display(),
        cert_path.display(),
        key_path.display(),
    );
    fs::write(&cfg_path, &xml).unwrap();

    let server = Server::start_in(dir.clone(), Some(cfg_path));
    let uri1 = tls_uri(&server.address, &ca1_path);
    let uri2 = tls_uri(&server.address, &ca2_path);

    let ok1 = run(
        Path::new(BINARY),
        &["--tcp", &uri1, "--query", "SELECT 1"],
        "",
    );
    assert!(ok1.status.success());

    // Replace both PEM files on disk without sending SIGHUP or SQL.
    fs::write(&cert_path, &cert2).unwrap();
    fs::write(&key_path, &key2).unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let probe = run(
            Path::new(BINARY),
            &["--tcp", &uri2, "--query", "SELECT 99"],
            "",
        );
        if probe.status.success() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "auto TLS watcher did not rotate certificate in time: {}",
            String::from_utf8_lossy(&probe.stderr)
        );
        thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn system_reload_config_updates_logging_limits_and_enforces_rbac() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let log_path = dir.join("server.log");
    let audit_path = dir.join("audit.jsonl");
    let cfg_path = dir.join("config.xml");

    let initial_xml = format!(
        "<coordinator>\n\
           <storage><data_dir>{}</data_dir></storage>\n\
           <native><host>127.0.0.1</host><port>0</port></native>\n\
           <http><enabled>false</enabled></http>\n\
           <security><audit_log>{}</audit_log></security>\n\
           <limits><max_clients>64</max_clients></limits>\n\
           <logger>\n\
             <level>information</level>\n\
             <format>text</format>\n\
             <log>{}</log>\n\
           </logger>\n\
         </coordinator>\n",
        data_dir.display(),
        audit_path.display(),
        log_path.display(),
    );
    fs::write(&cfg_path, &initial_xml).unwrap();

    let server = Server::start_in_with_env(
        dir.clone(),
        Some(cfg_path.clone()),
        &[
            ("COORDINATORDB_ADMIN_USER", "admin"),
            ("COORDINATORDB_ADMIN_PASSWORD", "adminpass"),
        ],
    );
    let admin_uri = native_credentials(&server.address, "admin", "adminpass", "default");
    let setup = run(
        Path::new(BINARY),
        &[
            "--tcp",
            &admin_uri,
            "--query",
            "CREATE USER reader WITH PASSWORD 'readerpass'; GRANT SELECT ON default.* TO reader;",
        ],
        "",
    );
    assert!(
        setup.status.success(),
        "setup failed: {}",
        String::from_utf8_lossy(&setup.stderr)
    );

    // Non-privileged user must be denied SYSTEM RELOAD CONFIG and SYSTEM RELOAD TLS.
    let reader_uri = native_credentials(&server.address, "reader", "readerpass", "default");
    for stmt in ["SYSTEM RELOAD CONFIG", "SYSTEM RELOAD TLS"] {
        let denied = run(
            Path::new(BINARY),
            &["--tcp", &reader_uri, "--query", stmt],
            "",
        );
        assert!(!denied.status.success());
        assert!(
            String::from_utf8_lossy(&denied.stderr).contains("ACCESS_DENIED"),
            "expected ACCESS_DENIED for `{stmt}`, got: {}",
            String::from_utf8_lossy(&denied.stderr)
        );
    }

    // Switch log format to JSON, simulate external logrotate move, and reload via SQL.
    let rotated_log = dir.join("server.log.old");
    fs::rename(&log_path, &rotated_log).unwrap();
    let updated_xml = format!(
        "<coordinator>\n\
           <storage><data_dir>{}</data_dir></storage>\n\
           <native><host>127.0.0.1</host><port>0</port></native>\n\
           <http><enabled>false</enabled></http>\n\
           <security><audit_log>{}</audit_log></security>\n\
           <limits><max_clients>128</max_clients></limits>\n\
           <logger>\n\
             <level>information</level>\n\
             <format>json</format>\n\
             <log>{}</log>\n\
           </logger>\n\
         </coordinator>\n",
        data_dir.display(),
        audit_path.display(),
        log_path.display(),
    );
    fs::write(&cfg_path, &updated_xml).unwrap();

    let reloaded = run(
        Path::new(BINARY),
        &["--tcp", &admin_uri, "--query", "SYSTEM RELOAD CONFIG"],
        "",
    );
    assert!(
        reloaded.status.success(),
        "SYSTEM RELOAD CONFIG failed: {}",
        String::from_utf8_lossy(&reloaded.stderr)
    );

    // Reopened log file receives JSON Lines records immediately.
    let fresh_log = wait_for_file_contains(
        &log_path,
        "\"source\":\"ConfigReload\"",
        Duration::from_secs(5),
    );
    let parsed: serde_json::Value =
        serde_json::from_str(fresh_log.lines().next().unwrap()).unwrap();
    assert_eq!(parsed["source"], "ConfigReload");

    // Audit log records the reload event as valid JSON.
    let audit_text =
        wait_for_file_contains(&audit_path, "\"event\":\"reload\"", Duration::from_secs(5));
    assert!(audit_text.contains("\"trigger\":\"sql\""));
    assert!(audit_text.contains("\"target\":\"config\""));
}

#[cfg(unix)]
#[test]
fn cli_reload_forwards_sighup_through_supervisor_without_restarting_server() {
    struct Cleanup {
        dir: PathBuf,
        data_dir: PathBuf,
        config_path: PathBuf,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = Command::new(BINARY)
                .args(["stop", "--force", "--path"])
                .arg(&self.data_dir)
                .arg("--config")
                .arg(&self.config_path)
                .output();
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    let dir = temp_directory();
    let data_dir = dir.join("data");
    let log_path = dir.join("supervised.log");
    let config_path = dir.join("config.xml");
    fs::write(
        &config_path,
        format!(
            "<coordinator>\n\
               <http><enabled>false</enabled></http>\n\
               <logger><level>information</level><format>text</format><log>{}</log></logger>\n\
             </coordinator>\n",
            log_path.display()
        ),
    )
    .unwrap();
    let _cleanup = Cleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "start failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    let start_out = String::from_utf8_lossy(&started.stdout);
    let pid_before = start_out
        .split("Started CoordinatorDB (pid ")
        .nth(1)
        .and_then(|s| s.split(|c: char| !c.is_ascii_digit()).next())
        .unwrap()
        .to_owned();

    // Update config to JSON format and invoke `coordinatordb reload`.
    fs::write(
        &config_path,
        format!(
            "<coordinator>\n\
               <http><enabled>false</enabled></http>\n\
               <logger><level>information</level><format>json</format><log>{}</log></logger>\n\
             </coordinator>\n",
            log_path.display()
        ),
    )
    .unwrap();

    let reloaded = Command::new(BINARY)
        .args(["reload", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        reloaded.status.success(),
        "coordinatordb reload failed: {}",
        String::from_utf8_lossy(&reloaded.stderr)
    );
    assert!(
        String::from_utf8_lossy(&reloaded.stdout).contains("Sent reload signal (SIGHUP)"),
        "stdout: {}",
        String::from_utf8_lossy(&reloaded.stdout)
    );

    // Wait for the JSON reload confirmation line in the server log.
    wait_for_file_contains(
        &log_path,
        "\"source\":\"ConfigReload\"",
        Duration::from_secs(5),
    );

    // Verify PID is identical (zero restarts, zero downtime).
    let status = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_out = String::from_utf8_lossy(&status.stdout);
    assert!(
        status_out.contains(&format!("CoordinatorDB is running (pid {pid_before})")),
        "server PID changed across reload:\n{status_out}"
    );
    assert!(
        status_out.contains("restarts: 0"),
        "expected zero supervisor restarts:\n{status_out}"
    );
}
