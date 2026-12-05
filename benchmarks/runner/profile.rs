/*! CPU sampling of selected scenarios against the isolated release server. */

use crate::coordinator::Coordinator;
use crate::dataset::Dataset;
use crate::http::parse_json_lines;
use crate::model::{Config, Database, Scenario, invalid, io};
use crate::{allocate_listeners, cleanup, rust_version, scenario, unix_seconds};
use coordinator_types::Result;
use serde::Serialize;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Serialize)]
struct Manifest {
    schema_version: u32,
    created_unix_seconds: u64,
    os: String,
    architecture: String,
    rust: String,
    coordinator: String,
    profile_seconds: u64,
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    scenarios: Vec<ProfiledScenario>,
}

#[derive(Serialize)]
struct ProfiledScenario {
    name: String,
    sql: String,
    attempts: u64,
    elapsed_seconds: f64,
    sample: String,
}

pub fn run(config: Config, output: PathBuf, seconds: u64) -> Result<bool> {
    if env::consts::OS != "macos" {
        return Err(invalid(format!(
            "--profile currently requires macOS sample; {} is unsupported",
            env::consts::OS
        )));
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("benchmarks has a repository parent")
        .to_path_buf();
    let scenarios = if config.scenarios.is_empty() {
        scenario::load_core(&root.join("benchmarks/scenarios"))?
    } else {
        scenario::load(&root.join("benchmarks/scenarios"), &config.scenarios)?
    };
    let temporary = tempfile::tempdir()?;
    cleanup::temporary_directory(temporary.path().to_path_buf());
    let listeners = allocate_listeners()?;
    let ports: Vec<u16> = listeners
        .iter()
        .take(2)
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);

    let coordinator = Coordinator::start(&root, temporary.path(), ports[0], ports[1])?;
    let mut manifest = Manifest {
        schema_version: 1,
        created_unix_seconds: unix_seconds()?,
        os: env::consts::OS.into(),
        architecture: env::consts::ARCH.into(),
        rust: rust_version(),
        coordinator: coordinator.version()?.to_owned(),
        profile_seconds: seconds,
        scales: Vec::new(),
    };
    fs::create_dir_all(output.join("cpu"))?;
    for rows in &config.rows {
        println!("Preparing {rows} rows for CPU profiling...");
        let dataset = Dataset::generate(temporary.path(), *rows)?;
        coordinator.prepare(&dataset)?;
        let mut scale = Scale {
            rows: *rows,
            scenarios: Vec::new(),
        };
        for selected in &scenarios {
            validate(&coordinator, selected)?;
            println!("Profiling {} for {seconds} seconds...", selected.name);
            let sample = PathBuf::from("cpu").join(format!("{}.sample.txt", selected.name));
            let path = output.join(&sample);
            let mut sampler = Command::new("sample")
                .arg(coordinator.pid().to_string())
                .arg(seconds.to_string())
                .arg("10")
                .arg("-file")
                .arg(&path)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|error| io(format!("Cannot start macOS sample: {error}")))?;
            let measured = measure(&coordinator, selected, &mut sampler, seconds);
            if measured.is_err() {
                let _ = sampler.kill();
                let _ = sampler.wait();
            }
            let (attempts, elapsed_seconds) = measured?;
            let compressed = Command::new("gzip")
                .arg("-f")
                .arg(&path)
                .status()
                .map_err(|error| io(format!("Cannot compress CPU profile: {error}")))?;
            if !compressed.success() {
                return Err(io(format!(
                    "gzip failed for {} with {compressed}",
                    selected.name
                )));
            }
            let sample = sample.with_extension("txt.gz");
            let path = path.with_extension("txt.gz");
            let metadata = fs::metadata(&path)?;
            if metadata.len() == 0 {
                return Err(io(format!(
                    "macOS sample produced an empty profile for {}",
                    selected.name
                )));
            }
            scale.scenarios.push(ProfiledScenario {
                name: selected.name.clone(),
                sql: selected.sql.clone(),
                attempts,
                elapsed_seconds,
                sample: sample.to_string_lossy().into_owned(),
            });
        }
        manifest.scales.push(scale);
    }
    coordinator.stop();
    let json = serde_json::to_string_pretty(&manifest)
        .map_err(|error| io(format!("Cannot encode profile manifest: {error}")))?;
    fs::write(output.join("manifest.json"), format!("{json}\n"))?;
    println!("CPU profiles: {}", output.display());
    Ok(true)
}

fn validate(coordinator: &Coordinator, scenario: &Scenario) -> Result<()> {
    let response = coordinator
        .client()
        .sql(&format!("{}\nFORMAT json_lines", scenario.sql))?;
    parse_json_lines(&response)?;
    Ok(())
}

fn measure(
    coordinator: &Coordinator,
    scenario: &Scenario,
    sampler: &mut Child,
    seconds: u64,
) -> Result<(u64, f64)> {
    let started = Instant::now();
    let timeout = Duration::from_secs(seconds.saturating_add(60));
    let mut attempts = 0u64;
    loop {
        if let Some(status) = sampler.try_wait()? {
            if !status.success() {
                return Err(io(format!(
                    "macOS sample failed for {} with {status}",
                    scenario.name
                )));
            }
            break;
        }
        if started.elapsed() > timeout {
            return Err(io(format!(
                "macOS sample did not finish for {} within {} seconds",
                scenario.name,
                timeout.as_secs()
            )));
        }
        validate(coordinator, scenario)?;
        attempts += 1;
    }
    if attempts == 0 {
        return Err(io(format!(
            "macOS sample finished before any query completed for {}",
            scenario.name
        )));
    }
    Ok((attempts, started.elapsed().as_secs_f64()))
}
