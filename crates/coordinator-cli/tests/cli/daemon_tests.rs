/*!
 * End-to-end tests for `coordinatordb start/status/stop/restart` daemon management and watchdog recovery.
 */

use super::harness::*;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
struct DaemonCleanup {
    dir: PathBuf,
    data_dir: PathBuf,
    config_path: PathBuf,
}

#[cfg(unix)]
impl Drop for DaemonCleanup {
    fn drop(&mut self) {
        let _ = Command::new(BINARY)
            .args(["stop", "--force", "--path"])
            .arg(&self.data_dir)
            .arg("--config")
            .arg(&self.config_path)
            .output();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(unix)]
fn extract_labeled_field<'a>(stdout: &'a str, label: &str) -> &'a str {
    stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix(label))
        .map(str::trim)
        .unwrap_or_else(|| panic!("missing `{label}` in output:\n{stdout}"))
}

#[cfg(unix)]
#[test]
fn daemon_start_status_query_stop_and_restart() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>true</enabled><host>127.0.0.1</host><port>0</port></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    // Before start, status and stop report not running with exit code 1.
    let status_before = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!status_before.status.success());
    assert!(
        String::from_utf8_lossy(&status_before.stdout).contains("is not running"),
        "stdout: {}",
        String::from_utf8_lossy(&status_before.stdout)
    );

    let stop_before = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stop_before.status.success());
    assert!(
        String::from_utf8_lossy(&stop_before.stdout).contains("is not running"),
        "stdout: {}",
        String::from_utf8_lossy(&stop_before.stdout)
    );

    // Start in background on ephemeral TCP and HTTP ports.
    let started = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "start failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&started.stdout),
        String::from_utf8_lossy(&started.stderr)
    );
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(start_out.contains("Started CoordinatorDB (pid "));
    let tcp_addr = extract_labeled_field(&start_out, "Native TCP:").to_owned();
    let http_url = extract_labeled_field(&start_out, "HTTP:").to_owned();
    let log_path = PathBuf::from(extract_labeled_field(&start_out, "Log file:"));
    assert!(http_url.starts_with("http://127.0.0.1:"));
    assert!(log_path.exists());

    // `status` reports running with matching endpoints.
    let running = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(running.status.success());
    let status_out = String::from_utf8_lossy(&running.stdout);
    assert!(status_out.contains("CoordinatorDB is running (pid "));
    assert_eq!(extract_labeled_field(&status_out, "Native TCP:"), tcp_addr);
    assert_eq!(extract_labeled_field(&status_out, "HTTP:"), http_url);

    // Second `start` on the same data directory is refused with DATABASE_IN_USE.
    let duplicate = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    assert!(
        String::from_utf8_lossy(&duplicate.stderr).contains("code=3002 name=DATABASE_IN_USE"),
        "stderr: {}",
        String::from_utf8_lossy(&duplicate.stderr)
    );

    // Execute real SQL against the detached background server.
    let uri = format!("coordinatordb://default@{tcp_addr}/default");
    let query = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &uri,
            "--query",
            "CREATE TABLE bg_items (id UInt64, label String) ORDER BY id; INSERT INTO bg_items VALUES (1, 'alive'), (2, 'durable'); SELECT count() FROM bg_items;",
        ])
        .output()
        .unwrap();
    assert!(
        query.status.success(),
        "query failed: {}",
        String::from_utf8_lossy(&query.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&query.stdout).trim(), "2");

    // Graceful `stop` sends SIGTERM, flushes storage, and removes coordinatordb.pid.
    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        stopped.status.success(),
        "stop failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&stopped.stdout),
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(String::from_utf8_lossy(&stopped.stdout).contains("Stopped CoordinatorDB (pid "));
    assert!(!data_dir.join("coordinatordb.pid").exists());

    let log_text = std::fs::read_to_string(&log_path).unwrap();
    assert!(log_text.contains("Received SIGTERM; shutting down."));
    assert!(log_text.contains("Shutdown complete."));

    // Restart immediately on the same data directory and confirm data persisted.
    let restarted = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        restarted.status.success(),
        "restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    let restart_out = String::from_utf8_lossy(&restarted.stdout);
    let restart_tcp = extract_labeled_field(&restart_out, "Native TCP:");
    let check = Command::new(BINARY)
        .args([
            "--tcp",
            &format!("coordinatordb://default@{restart_tcp}/default"),
            "--query",
            "SELECT label FROM bg_items ORDER BY id",
        ])
        .output()
        .unwrap();
    assert!(check.status.success());
    assert_eq!(
        String::from_utf8_lossy(&check.stdout).trim(),
        "alive\ndurable"
    );

    let final_stop = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(final_stop.status.success());
}

#[cfg(unix)]
#[test]
fn daemon_stop_force_terminates_server_and_cleans_pid_file() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(started.status.success());

    let forced = Command::new(BINARY)
        .args(["stop", "--force", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        forced.status.success(),
        "force stop failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&forced.stdout),
        String::from_utf8_lossy(&forced.stderr)
    );
    assert!(String::from_utf8_lossy(&forced.stdout).contains("Force-stopped CoordinatorDB (pid "));
    assert!(!data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());

    let status_after = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!status_after.status.success());

    // A fresh start recovers cleanly after SIGKILL.
    let restarted = Command::new(BINARY)
        .args(["start", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        restarted.status.success(),
        "restart after force stop failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
}

#[cfg(unix)]
#[test]
fn daemon_start_forwards_startup_errors_and_handles_stale_pid_files() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    // Occupy a port so the background server cannot bind native TCP.
    let blocker = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied = blocker.local_addr().unwrap();

    let failed = Command::new(BINARY)
        .args(["start", "--addr", &occupied.to_string(), "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("code=3000 name=IO_ERROR"),
        "stderr: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
    drop(blocker);

    // Plant an unlocked stale PID file and verify `status` and `stop` handle it safely.
    std::fs::create_dir_all(&data_dir).unwrap();
    let pid_path = data_dir.join("coordinatordb.pid");
    std::fs::write(
        &pid_path,
        format!(
            "{{\"pid\":999999,\"data_dir\":\"{}\",\"native_addr\":\"127.0.0.1:24700\",\"playground\":false}}\n",
            data_dir.display()
        ),
    )
    .unwrap();

    let stale_status = Command::new(BINARY)
        .args(["status", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stale_status.status.success());
    assert!(String::from_utf8_lossy(&stale_status.stdout).contains("stale PID file"));

    let stale_stop = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(!stale_stop.status.success());
    assert!(String::from_utf8_lossy(&stale_stop.stdout).contains("removed stale PID file"));
    assert!(!pid_path.exists());
}

#[cfg(unix)]
fn extract_running_pid(stdout: &str) -> Option<u32> {
    let first = stdout.lines().next()?;
    let rest = first
        .strip_prefix("CoordinatorDB is running (pid ")
        .or_else(|| first.strip_prefix("Started CoordinatorDB (pid "))?;
    rest.strip_suffix(')')?.parse::<u32>().ok()
}

#[cfg(unix)]
fn wait_for_restarted_pid(
    data_dir: &Path,
    config_path: &Path,
    previous_pid: u32,
    expected_restarts: &str,
    timeout: Duration,
) -> (u32, String, String) {
    let deadline = Instant::now() + timeout;
    loop {
        let output = Command::new(BINARY)
            .args(["status", "--path"])
            .arg(data_dir)
            .arg("--config")
            .arg(config_path)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        if output.status.success()
            && let Some(pid) = extract_running_pid(&stdout)
            && pid != previous_pid
            && stdout.contains(expected_restarts)
        {
            let tcp = extract_labeled_field(&stdout, "Native TCP:").to_owned();
            return (pid, tcp, stdout);
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for supervisor recovery past pid {previous_pid}; last status:\n{stdout}"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(unix)]
#[test]
fn daemon_watchdog_recovers_from_crash_and_hang() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args([
            "start",
            "--addr",
            "127.0.0.1:0",
            "--watchdog-interval",
            "1",
            "--watchdog-failures",
            "2",
            "--path",
        ])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "start failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&started.stdout),
        String::from_utf8_lossy(&started.stderr)
    );
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(start_out.contains("Supervisor: pid "));
    let pid1 = extract_running_pid(&start_out).expect("initial server pid");
    let tcp1 = extract_labeled_field(&start_out, "Native TCP:").to_owned();

    // Persist a row before simulating failures.
    let write = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp1}/default"),
            "--query",
            "CREATE TABLE watchdog_items (id UInt64, tag String) ORDER BY id; INSERT INTO watchdog_items VALUES (1, 'resilient');",
        ])
        .output()
        .unwrap();
    assert!(
        write.status.success(),
        "write failed: {}",
        String::from_utf8_lossy(&write.stderr)
    );

    // 1. Simulate a sudden crash with SIGKILL directly on the server process.
    let kill_crash = Command::new("kill")
        .args(["-KILL", &pid1.to_string()])
        .status()
        .unwrap();
    assert!(kill_crash.success());

    let (pid2, tcp2, status2) = wait_for_restarted_pid(
        &data_dir,
        &config_path,
        pid1,
        "restarts: 1",
        Duration::from_secs(20),
    );
    assert!(status2.contains("signal 9"), "status2:\n{status2}");
    let read_after_crash = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp2}/default"),
            "--query",
            "SELECT tag FROM watchdog_items",
        ])
        .output()
        .unwrap();
    assert!(read_after_crash.status.success());
    assert_eq!(
        String::from_utf8_lossy(&read_after_crash.stdout).trim(),
        "resilient"
    );

    // 2. Simulate a hung/frozen server process with SIGSTOP.
    let freeze = Command::new("kill")
        .args(["-STOP", &pid2.to_string()])
        .status()
        .unwrap();
    assert!(freeze.success());

    let (_pid3, tcp3, status3) = wait_for_restarted_pid(
        &data_dir,
        &config_path,
        pid2,
        "restarts: 2",
        Duration::from_secs(25),
    );
    assert!(status3.contains("missed heartbeat"), "status3:\n{status3}");
    let read_after_hang = Command::new(BINARY)
        .stdin(Stdio::null())
        .args([
            "--tcp",
            &format!("coordinatordb://default@{tcp3}/default"),
            "--query",
            "SELECT tag FROM watchdog_items",
        ])
        .output()
        .unwrap();
    assert!(read_after_hang.status.success());
    assert_eq!(
        String::from_utf8_lossy(&read_after_hang.stdout).trim(),
        "resilient"
    );

    // 3. Clean stop shuts down both the server and supervisor and removes both PID files.
    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(stopped.status.success());
    assert!(!data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());
}

#[cfg(unix)]
#[test]
fn daemon_no_watchdog_runs_without_supervisor() {
    let dir = temp_directory();
    let data_dir = dir.join("data");
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><enabled>false</enabled></http></coordinator>\n",
    )
    .unwrap();
    let _cleanup = DaemonCleanup {
        dir: dir.clone(),
        data_dir: data_dir.clone(),
        config_path: config_path.clone(),
    };

    let started = Command::new(BINARY)
        .args(["start", "--no-watchdog", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(started.status.success());
    let start_out = String::from_utf8_lossy(&started.stdout);
    assert!(!start_out.contains("Supervisor:"));
    assert!(data_dir.join("coordinatordb.pid").exists());
    assert!(!data_dir.join("coordinatordb.supervisor.pid").exists());

    let stopped = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .output()
        .unwrap();
    assert!(stopped.status.success());
    assert!(!data_dir.join("coordinatordb.pid").exists());
}
