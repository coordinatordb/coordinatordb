/*! Process, container, volume, and temporary-data cleanup, including SIGINT. */

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock};

#[derive(Default)]
struct Resources {
    coordinator_pid: Option<u32>,
    child_pids: Vec<u32>,
    containers: Vec<String>,
    volumes: Vec<String>,
    temporary_directory: Option<PathBuf>,
}

static RESOURCES: OnceLock<Mutex<Resources>> = OnceLock::new();

fn resources() -> &'static Mutex<Resources> {
    RESOURCES.get_or_init(|| Mutex::new(Resources::default()))
}

pub fn install_signal_handler() -> Result<(), String> {
    ctrlc::set_handler(|| {
        cleanup();
        std::process::exit(130);
    })
    .map_err(|error| format!("Cannot install benchmark signal handler: {error}"))
}

pub fn temporary_directory(path: PathBuf) {
    resources()
        .lock()
        .expect("cleanup resources")
        .temporary_directory = Some(path);
}

pub fn coordinator(pid: u32) {
    resources()
        .lock()
        .expect("cleanup resources")
        .coordinator_pid = Some(pid);
}

pub fn coordinator_stopped() {
    resources()
        .lock()
        .expect("cleanup resources")
        .coordinator_pid = None;
}

pub fn duckdb(pid: u32) {
    child(pid);
}

/** Register an auxiliary child process PID to terminate during cleanup. */
pub fn child(pid: u32) {
    resources()
        .lock()
        .expect("cleanup resources")
        .child_pids
        .push(pid);
}

pub fn clickhouse(container: String, volume: String) {
    docker(container, volume);
}

/** Register a Docker container and its persistent volume for forced removal during cleanup. */
pub fn docker(container: String, volume: String) {
    let mut resources = resources().lock().expect("cleanup resources");
    resources.containers.push(container);
    resources.volumes.push(volume);
}

/** Unregister a Docker container after an adapter has already removed it cleanly. */
pub fn docker_container_removed(container: &str) {
    resources()
        .lock()
        .expect("cleanup resources")
        .containers
        .retain(|name| name != container);
}

/** Register an additional Docker container without adding a duplicate volume entry. */
pub fn docker_container(container: String) {
    resources()
        .lock()
        .expect("cleanup resources")
        .containers
        .push(container);
}

pub fn cleanup() {
    let resources = {
        let mut resources = resources().lock().expect("cleanup resources");
        Resources {
            coordinator_pid: resources.coordinator_pid.take(),
            child_pids: std::mem::take(&mut resources.child_pids),
            containers: std::mem::take(&mut resources.containers),
            volumes: std::mem::take(&mut resources.volumes),
            temporary_directory: resources.temporary_directory.take(),
        }
    };
    if let Some(pid) = resources.coordinator_pid {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
    }
    for pid in resources.child_pids {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
    }
    for container in resources.containers {
        let _ = Command::new("docker")
            .args(["rm", "--force", &container])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    for volume in resources.volumes {
        let _ = Command::new("docker")
            .args(["volume", "rm", &volume])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    if let Some(path) = resources.temporary_directory {
        let _ = std::fs::remove_dir_all(path);
    }
}
