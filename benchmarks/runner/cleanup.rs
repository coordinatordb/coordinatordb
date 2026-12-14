/*! Process, container, volume, and temporary-data cleanup, including SIGINT. */

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock};

#[derive(Default)]
struct Resources {
    coordinator_pid: Option<u32>,
    duckdb_pid: Option<u32>,
    container: Option<String>,
    volume: Option<String>,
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
    resources().lock().expect("cleanup resources").duckdb_pid = Some(pid);
}

pub fn clickhouse(container: String, volume: String) {
    let mut resources = resources().lock().expect("cleanup resources");
    resources.container = Some(container);
    resources.volume = Some(volume);
}

pub fn cleanup() {
    let resources = {
        let mut resources = resources().lock().expect("cleanup resources");
        Resources {
            coordinator_pid: resources.coordinator_pid.take(),
            duckdb_pid: resources.duckdb_pid.take(),
            container: resources.container.take(),
            volume: resources.volume.take(),
            temporary_directory: resources.temporary_directory.take(),
        }
    };
    if let Some(pid) = resources.coordinator_pid {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
    }
    if let Some(pid) = resources.duckdb_pid {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
    }
    if let Some(container) = resources.container {
        let _ = Command::new("docker")
            .args(["rm", "--force", &container])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    if let Some(volume) = resources.volume {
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
